// Package client is the connection manager behind the amqp transitions.
//
// A workflow is a series of separate steps, so an AMQP connection has to
// outlive any one step. Open returns an opaque handle; the later steps pass it
// back. Everything here is plain Go with no engine types, so it is tested on
// its own.
package client

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"

	amqp "github.com/Azure/go-amqp"
)

// Limits that keep a forgetful workflow from leaking.
const (
	MaxUnsettled = 10000
	DefaultWait  = 30 * time.Second
)

// OpenOptions describe one connection. Empty URL/User/Password fall back to
// AMQP_URL, AMQP_USER and AMQP_PASSWORD, so a secret never has to appear in a
// workflow file.
type OpenOptions struct {
	URL, User, Password, ContainerID string
	Insecure                         bool // skip TLS verification (amqps only)
}

type Conn struct {
	Handle   string
	URL      string
	User     string
	OpenedAt time.Time

	c         *amqp.Conn
	s         *amqp.Session
	mu        sync.Mutex
	senders   map[string]*amqp.Sender
	receivers map[string]*recv
	unsettled map[string]*pending
	next      uint64
}

// recv is a receiver link plus whether one credit is currently outstanding.
// Credit is handed out by hand, one message at a time: with automatic credit
// the library tops the link up after every settle, so the broker pushes the
// next message to a link the workflow is about to close.
type recv struct {
	r        *amqp.Receiver
	credited bool
}

type pending struct {
	rcv *amqp.Receiver
	msg *amqp.Message
}

type Manager struct {
	mu    sync.Mutex
	conns map[string]*Conn
}

var Default = &Manager{conns: map[string]*Conn{}}

func env(v, name string) string {
	if v != "" {
		return v
	}
	return os.Getenv(name)
}

func newHandle() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return "amqp-" + hex.EncodeToString(b)
}

// Open dials the broker, authenticates and returns a handle.
func (m *Manager) Open(ctx context.Context, o OpenOptions) (*Conn, error) {
	url := env(o.URL, "AMQP_URL")
	if url == "" {
		return nil, errors.New("amqp: no url (pass url or set AMQP_URL)")
	}
	opts := &amqp.ConnOptions{ContainerID: o.ContainerID}
	if user := env(o.User, "AMQP_USER"); user != "" {
		opts.SASLType = amqp.SASLTypePlain(user, env(o.Password, "AMQP_PASSWORD"))
	}
	if o.Insecure {
		opts.TLSConfig = insecureTLS()
	}
	c, err := amqp.Dial(ctx, url, opts)
	if err != nil {
		return nil, fmt.Errorf("amqp: connect %s: %w", redact(url), err)
	}
	s, err := c.NewSession(ctx, nil)
	if err != nil {
		_ = c.Close()
		return nil, fmt.Errorf("amqp: session: %w", err)
	}
	cn := &Conn{Handle: newHandle(), URL: redact(url), User: env(o.User, "AMQP_USER"), OpenedAt: time.Now(),
		c: c, s: s, senders: map[string]*amqp.Sender{}, receivers: map[string]*recv{}, unsettled: map[string]*pending{}}
	m.mu.Lock()
	m.conns[cn.Handle] = cn
	m.mu.Unlock()
	return cn, nil
}

// redact drops any user:password@ from a URL before it is stored or shown.
func redact(u string) string {
	i := strings.Index(u, "://")
	if i < 0 {
		return u
	}
	rest := u[i+3:]
	authority := rest
	if j := strings.IndexAny(rest, "/?#"); j >= 0 {
		authority = rest[:j]
	}
	if at := strings.LastIndex(authority, "@"); at >= 0 { // userinfo is only ever in the authority
		rest = rest[at+1:]
	}
	return u[:i+3] + rest
}

func (m *Manager) Get(handle string) (*Conn, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if c, ok := m.conns[handle]; ok {
		return c, nil
	}
	return nil, fmt.Errorf("amqp: unknown or closed connection %q", handle)
}

// Close ends one connection. Messages received but never settled go back to
// the broker, which is the AMQP way of saying "not processed".
func (m *Manager) Close(handle string) (unsettled int, err error) {
	m.mu.Lock()
	c, ok := m.conns[handle]
	delete(m.conns, handle)
	m.mu.Unlock()
	if !ok {
		return 0, fmt.Errorf("amqp: unknown or closed connection %q", handle)
	}
	c.mu.Lock()
	unsettled = len(c.unsettled)
	c.mu.Unlock()
	return unsettled, c.c.Close()
}

func (m *Manager) CloseAll() {
	m.mu.Lock()
	hs := make([]string, 0, len(m.conns))
	for h := range m.conns {
		hs = append(hs, h)
	}
	m.mu.Unlock()
	for _, h := range hs {
		_, _ = m.Close(h)
	}
}

type Info struct {
	Handle, URL, User string
	OpenedAt          time.Time
	Senders           int
	Receivers         int
	Unsettled         int
}

func (m *Manager) List() []Info {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]Info, 0, len(m.conns))
	for _, c := range m.conns {
		c.mu.Lock()
		out = append(out, Info{c.Handle, c.URL, c.User, c.OpenedAt, len(c.senders), len(c.receivers), len(c.unsettled)})
		c.mu.Unlock()
	}
	return out
}

func withTimeout(ctx context.Context, ms int) (context.Context, context.CancelFunc) {
	d := DefaultWait
	if ms > 0 {
		d = time.Duration(ms) * time.Millisecond
	}
	return context.WithTimeout(ctx, d)
}
