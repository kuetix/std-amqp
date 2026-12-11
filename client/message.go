package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	amqp "github.com/Azure/go-amqp"
)

// SendOptions: everything but Address is optional.
type SendOptions struct {
	Address       string
	Body          interface{} // string -> AMQP value; map/slice -> JSON in a data section
	Subject       string
	ContentType   string
	MessageID     string
	CorrelationID string
	ReplyTo       string
	TTLMs         int
	Durable       bool
	Priority      int
	Properties    map[string]interface{} // application-properties
	TimeoutMs     int
}

func (c *Conn) sender(ctx context.Context, addr string) (*amqp.Sender, error) {
	c.mu.Lock()
	s := c.senders[addr]
	c.mu.Unlock()
	if s != nil {
		return s, nil
	}
	s, err := c.s.NewSender(ctx, addr, nil)
	if err != nil {
		return nil, fmt.Errorf("amqp: attach sender %q: %w", addr, err)
	}
	c.mu.Lock()
	if old := c.senders[addr]; old != nil { // lost a race: keep the first link
		c.mu.Unlock()
		_ = s.Close(ctx)
		return old, nil
	}
	c.senders[addr] = s
	c.mu.Unlock()
	return s, nil
}

// Send delivers one message and waits for the broker's outcome. A rejected or
// released message is an error: it was not accepted.
func (c *Conn) Send(ctx context.Context, o SendOptions) error {
	if o.Address == "" {
		return errors.New("amqp: address is required")
	}
	ctx, cancel := withTimeout(ctx, o.TimeoutMs)
	defer cancel()
	msg, err := buildMessage(o)
	if err != nil {
		return err
	}
	s, err := c.sender(ctx, o.Address)
	if err != nil {
		return err
	}
	if err := s.Send(ctx, msg, nil); err != nil {
		var le *amqp.LinkError
		var ce *amqp.ConnError
		var se *amqp.SessionError
		if errors.As(err, &le) || errors.As(err, &ce) || errors.As(err, &se) { // link is dead: do not reuse it
			c.mu.Lock()
			delete(c.senders, o.Address)
			c.mu.Unlock()
		}
		return fmt.Errorf("amqp: send to %q: %w", o.Address, err)
	}
	return nil
}

func buildMessage(o SendOptions) (*amqp.Message, error) {
	m := &amqp.Message{Properties: &amqp.MessageProperties{}, Header: &amqp.MessageHeader{Durable: o.Durable}}
	switch b := o.Body.(type) {
	case nil:
		m.Data = [][]byte{{}}
	case string:
		m.Value = b
	case []byte:
		m.Data = [][]byte{b}
	default: // objects and arrays travel as JSON, labelled so a reader can tell
		raw, err := json.Marshal(b)
		if err != nil {
			return nil, fmt.Errorf("amqp: body is not JSON-encodable: %w", err)
		}
		m.Data = [][]byte{raw}
		if o.ContentType == "" {
			o.ContentType = "application/json"
		}
	}
	p := m.Properties
	if o.Subject != "" {
		p.Subject = &o.Subject
	}
	if o.ContentType != "" {
		ct := o.ContentType
		p.ContentType = &ct
	}
	if o.MessageID != "" {
		p.MessageID = o.MessageID
	}
	if o.CorrelationID != "" {
		p.CorrelationID = o.CorrelationID
	}
	if o.ReplyTo != "" {
		p.ReplyTo = &o.ReplyTo
	}
	if o.TTLMs > 0 {
		m.Header.TTL = time.Duration(o.TTLMs) * time.Millisecond
	}
	if o.Priority > 0 {
		if o.Priority > 255 {
			return nil, errors.New("amqp: priority must be 0-255")
		}
		m.Header.Priority = uint8(o.Priority)
	}
	if len(o.Properties) > 0 {
		m.ApplicationProperties = o.Properties
	}
	return m, nil
}

// ReceiveOptions: Durable names a durable subscription (topic addresses).
type ReceiveOptions struct {
	Address    string
	Durable    string
	TimeoutMs  int
	AutoAccept bool
}

type Received struct {
	DeliveryID                                              string
	Body                                                    string
	BodyKind                                                string      // value | data | sequence
	JSON                                                    interface{} // parsed Body when the content type or shape says JSON
	Subject, ContentType, MessageID, CorrelationID, ReplyTo string
	Durable                                                 bool
	Priority                                                int
	Properties                                              map[string]interface{}
	Redelivered                                             bool
	DeliveryCount                                           int
}

func (c *Conn) receiver(ctx context.Context, o ReceiveOptions) (*recv, error) {
	key := o.Address + "\x00" + o.Durable
	c.mu.Lock()
	have := c.receivers[key]
	c.mu.Unlock()
	if have != nil {
		return have, nil
	}
	ro := &amqp.ReceiverOptions{Credit: -1, Name: o.Durable} // negative = manual credit, none issued yet
	if o.Durable != "" {
		ro.Durability = amqp.DurabilityUnsettledState
		ro.ExpiryPolicy = amqp.ExpiryPolicyNever
	}
	r, err := c.s.NewReceiver(ctx, o.Address, ro)
	if err != nil {
		return nil, fmt.Errorf("amqp: attach receiver %q: %w", o.Address, err)
	}
	c.mu.Lock()
	if old := c.receivers[key]; old != nil {
		c.mu.Unlock()
		_ = r.Close(ctx)
		return old, nil
	}
	nr := &recv{r: r}
	c.receivers[key] = nr
	c.mu.Unlock()
	return nr, nil
}

// Receive waits up to the timeout for one message. found=false (nil, nil) means
// the wait ended with nothing to deliver, which is not an error.
func (c *Conn) Receive(ctx context.Context, o ReceiveOptions) (*Received, error) {
	if o.Address == "" {
		return nil, errors.New("amqp: address is required")
	}
	c.mu.Lock()
	if !o.AutoAccept && len(c.unsettled) >= MaxUnsettled {
		c.mu.Unlock()
		return nil, fmt.Errorf("amqp: %d messages received and not settled; accept, release or reject them first", MaxUnsettled)
	}
	c.mu.Unlock()
	rc, err := c.receiver(ctx, o)
	if err != nil {
		return nil, err
	}
	rcv := rc.r
	c.mu.Lock()
	need := !rc.credited
	rc.credited = true
	c.mu.Unlock()
	if need { // one credit outstanding at a time; a wait that timed out keeps its credit
		if err := rcv.IssueCredit(1); err != nil {
			return nil, fmt.Errorf("amqp: issue credit on %q: %w", o.Address, err)
		}
	}
	wctx, cancel := withTimeout(ctx, o.TimeoutMs)
	defer cancel()
	msg, err := rcv.Receive(wctx, nil)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, nil
		}
		c.mu.Lock()
		delete(c.receivers, o.Address+"\x00"+o.Durable) // dead link: next call re-attaches
		c.mu.Unlock()
		return nil, fmt.Errorf("amqp: receive from %q: %w", o.Address, err)
	}
	c.mu.Lock()
	rc.credited = false // the one credit was spent on this message
	c.mu.Unlock()
	out := toReceived(msg)
	if o.AutoAccept {
		sctx, sc := withTimeout(ctx, 0)
		defer sc()
		if err := rcv.AcceptMessage(sctx, msg); err != nil {
			return nil, fmt.Errorf("amqp: accept: %w", err)
		}
		return out, nil
	}
	c.mu.Lock()
	c.next++
	out.DeliveryID = fmt.Sprintf("d-%d", c.next)
	c.unsettled[out.DeliveryID] = &pending{rcv: rcv, msg: msg}
	c.mu.Unlock()
	return out, nil
}

func toReceived(m *amqp.Message) *Received {
	r := &Received{Properties: map[string]interface{}{}}
	switch {
	case m.Value != nil:
		r.BodyKind = "value"
		if s, ok := m.Value.(string); ok {
			r.Body = s
		} else if b, err := json.Marshal(m.Value); err == nil {
			r.Body = string(b)
		}
	case len(m.Data) > 0:
		r.BodyKind = "data"
		var sb strings.Builder
		for _, d := range m.Data {
			sb.Write(d)
		}
		r.Body = sb.String()
	case len(m.Sequence) > 0:
		r.BodyKind = "sequence"
		if b, err := json.Marshal(m.Sequence); err == nil {
			r.Body = string(b)
		}
	default:
		r.BodyKind = "data"
	}
	if p := m.Properties; p != nil {
		r.MessageID, r.CorrelationID = idString(p.MessageID), idString(p.CorrelationID)
		if p.Subject != nil {
			r.Subject = *p.Subject
		}
		if p.ContentType != nil {
			r.ContentType = *p.ContentType
		}
		if p.ReplyTo != nil {
			r.ReplyTo = *p.ReplyTo
		}
	}
	if h := m.Header; h != nil {
		r.Durable, r.Priority, r.DeliveryCount = h.Durable, int(h.Priority), int(h.DeliveryCount)
		r.Redelivered = h.DeliveryCount > 0
	}
	for k, v := range m.ApplicationProperties {
		r.Properties[k] = v
	}
	if strings.Contains(strings.ToLower(r.ContentType), "json") || looksLikeJSON(r.Body) {
		var v interface{}
		if json.Unmarshal([]byte(r.Body), &v) == nil {
			r.JSON = v
		}
	}
	return r
}

func looksLikeJSON(s string) bool {
	s = strings.TrimSpace(s)
	return len(s) > 1 && (s[0] == '{' && s[len(s)-1] == '}' || s[0] == '[' && s[len(s)-1] == ']')
}

func idString(v any) string {
	if v == nil {
		return ""
	}
	return fmt.Sprint(v)
}

// Outcome settles a received message.
type Outcome string

const (
	Accept  Outcome = "accept"  // processed
	Release Outcome = "release" // not processed: redeliver, count unchanged
	Reject  Outcome = "reject"  // cannot be processed: broker dead-letters it
)

func (c *Conn) Settle(ctx context.Context, deliveryID string, o Outcome) error {
	c.mu.Lock()
	p := c.unsettled[deliveryID]
	delete(c.unsettled, deliveryID)
	c.mu.Unlock()
	if p == nil {
		return fmt.Errorf("amqp: no unsettled delivery %q (already settled, or the connection was reopened)", deliveryID)
	}
	ctx, cancel := withTimeout(ctx, 0)
	defer cancel()
	switch o {
	case Accept:
		return p.rcv.AcceptMessage(ctx, p.msg)
	case Release:
		return p.rcv.ReleaseMessage(ctx, p.msg)
	case Reject:
		return p.rcv.RejectMessage(ctx, p.msg, nil)
	}
	return fmt.Errorf("amqp: unknown outcome %q", o)
}

// Detach closes the links for one address. Closing a receiver on a durable
// subscription DESTROYS it (AMQP detach with close=true); to keep the
// subscription collecting messages, close the connection instead.
func (c *Conn) Detach(ctx context.Context, address, durable string) (closed int, err error) {
	ctx, cancel := withTimeout(ctx, 0)
	defer cancel()
	c.mu.Lock()
	s := c.senders[address]
	delete(c.senders, address)
	key := address + "\x00" + durable
	rc := c.receivers[key]
	delete(c.receivers, key)
	c.mu.Unlock()
	var r *amqp.Receiver
	if rc != nil {
		r = rc.r
	}
	if s != nil {
		if e := s.Close(ctx); e != nil {
			err = e
		}
		closed++
	}
	if r != nil {
		if e := r.Close(ctx); e != nil && err == nil {
			err = e
		}
		closed++
	}
	return closed, err
}
