package client

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"
)

// Live tests run against any AMQP 1.0 broker. Set AMQP_URL (and AMQP_USER /
// AMQP_PASSWORD); skipped otherwise. kqm: AMQP_URL=amqp://127.0.0.1:5672
func live(t *testing.T) (*Manager, *Conn) {
	if os.Getenv("AMQP_URL") == "" {
		t.Skip("AMQP_URL not set")
	}
	m := &Manager{conns: map[string]*Conn{}}
	c, err := m.Open(context.Background(), OpenOptions{ContainerID: "std-amqp-test"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = m.Close(c.Handle) })
	return m, c
}

func queue(t *testing.T) string {
	return fmt.Sprintf("queue://amqp-pkg-%s-%d", strings.ToLower(t.Name()), time.Now().UnixNano())
}

func TestRedactStripsCredentials(t *testing.T) {
	for in, want := range map[string]string{
		"amqp://u:p@host:5672": "amqp://host:5672",
		"amqps://host/vhost":   "amqps://host/vhost",
		"amqp://a:b@h/x@y":     "amqp://h/x@y",
	} {
		if got := redact(in); got != want {
			t.Errorf("redact(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestOpenNeedsURL(t *testing.T) {
	t.Setenv("AMQP_URL", "")
	if _, err := (&Manager{conns: map[string]*Conn{}}).Open(context.Background(), OpenOptions{}); err == nil {
		t.Fatal("no url must be an error")
	}
}

func TestUnknownHandle(t *testing.T) {
	m := &Manager{conns: map[string]*Conn{}}
	if _, err := m.Get("nope"); err == nil {
		t.Fatal("unknown handle must fail")
	}
	if _, err := m.Close("nope"); err == nil {
		t.Fatal("closing an unknown handle must fail")
	}
}

func TestSendReceiveAccept(t *testing.T) {
	_, c := live(t)
	q := queue(t)
	ctx := context.Background()
	if err := c.Send(ctx, SendOptions{Address: q, Body: "hello", Subject: "greet", CorrelationID: "c1", Properties: map[string]interface{}{"k": "v"}}); err != nil {
		t.Fatal(err)
	}
	r, err := c.Receive(ctx, ReceiveOptions{Address: q, TimeoutMs: 5000})
	if err != nil || r == nil {
		t.Fatalf("receive: %v %v", r, err)
	}
	if r.Body != "hello" || r.Subject != "greet" || r.CorrelationID != "c1" || r.Properties["k"] != "v" || r.DeliveryID == "" {
		t.Fatalf("%+v", r)
	}
	if err := c.Settle(ctx, r.DeliveryID, Accept); err != nil {
		t.Fatal(err)
	}
	if err := c.Settle(ctx, r.DeliveryID, Accept); err == nil {
		t.Fatal("settling twice must fail")
	}
	if r2, err := c.Receive(ctx, ReceiveOptions{Address: q, TimeoutMs: 400}); err != nil || r2 != nil {
		t.Fatalf("queue must be empty after accept: %v %v", r2, err)
	}
}

func TestJSONBodyAndTimeoutIsNotAnError(t *testing.T) {
	_, c := live(t)
	q := queue(t)
	ctx := context.Background()
	start := time.Now()
	if r, err := c.Receive(ctx, ReceiveOptions{Address: q, TimeoutMs: 300}); err != nil || r != nil || time.Since(start) < 250*time.Millisecond {
		t.Fatalf("empty queue: want (nil, nil) after the wait, got %v %v", r, err)
	}
	if err := c.Send(ctx, SendOptions{Address: q, Body: map[string]interface{}{"order": 7, "ok": true}}); err != nil {
		t.Fatal(err)
	}
	r, err := c.Receive(ctx, ReceiveOptions{Address: q, TimeoutMs: 5000, AutoAccept: true})
	if err != nil || r == nil {
		t.Fatal(r, err)
	}
	j, _ := r.JSON.(map[string]interface{})
	if j["order"] != float64(7) || r.BodyKind != "data" || !strings.Contains(r.ContentType, "json") {
		t.Fatalf("%+v", r)
	}
}

func TestReleaseRedeliversRejectDeadLetters(t *testing.T) {
	_, c := live(t)
	q := queue(t)
	ctx := context.Background()
	_ = c.Send(ctx, SendOptions{Address: q, Body: "again"})
	r, _ := c.Receive(ctx, ReceiveOptions{Address: q, TimeoutMs: 5000})
	if r == nil {
		t.Fatal("no message")
	}
	if err := c.Settle(ctx, r.DeliveryID, Release); err != nil {
		t.Fatal(err)
	}
	r2, err := c.Receive(ctx, ReceiveOptions{Address: q, TimeoutMs: 5000})
	if err != nil || r2 == nil || r2.Body != "again" {
		t.Fatalf("released message must come back: %v %v", r2, err)
	}
	if err := c.Settle(ctx, r2.DeliveryID, Reject); err != nil {
		t.Fatal(err)
	}
	if r3, _ := c.Receive(ctx, ReceiveOptions{Address: q, TimeoutMs: 400}); r3 != nil {
		t.Fatalf("a rejected message must not come back to the queue: %+v", r3)
	}
}

func TestUnsettledGoBackOnClose(t *testing.T) {
	m, c := live(t)
	q := queue(t)
	ctx := context.Background()
	_ = c.Send(ctx, SendOptions{Address: q, Body: "keep"})
	if r, _ := c.Receive(ctx, ReceiveOptions{Address: q, TimeoutMs: 5000}); r == nil {
		t.Fatal("no message")
	}
	n, err := m.Close(c.Handle)
	if err != nil || n != 1 {
		t.Fatalf("close: released=%d err=%v", n, err)
	}
	c2, err := m.Open(ctx, OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close(c2.Handle)
	r, err := c2.Receive(ctx, ReceiveOptions{Address: q, TimeoutMs: 5000, AutoAccept: true})
	if err != nil || r == nil || r.Body != "keep" {
		t.Fatalf("an unsettled message must be redelivered after the connection closes: %v %v", r, err)
	}
}

func TestBadPasswordAndEmptyAddress(t *testing.T) {
	if os.Getenv("AMQP_URL") == "" {
		t.Skip("AMQP_URL not set")
	}
	m := &Manager{conns: map[string]*Conn{}}
	if _, err := m.Open(context.Background(), OpenOptions{User: "app", Password: "wrong"}); err == nil {
		t.Fatal("bad password must be refused")
	}
	_, c := live(t)
	if err := c.Send(context.Background(), SendOptions{Body: "x"}); err == nil {
		t.Fatal("empty address must be refused")
	}
}

// One-shot consumers (the kqm CLI) open, take ONE message and close. With
// automatic credit the broker pushed the next message to the closing link and
// it came back late and out of order.
func TestOneShotConsumersSeeMessagesInOrder(t *testing.T) {
	m, c := live(t)
	q := queue(t)
	ctx := context.Background()
	for _, b := range []string{"one", "two", "three"} {
		if err := c.Send(ctx, SendOptions{Address: q, Body: b}); err != nil {
			t.Fatal(err)
		}
	}
	for _, want := range []string{"one", "two", "three"} {
		cn, err := m.Open(ctx, OpenOptions{})
		if err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		r, err := cn.Receive(ctx, ReceiveOptions{Address: q, TimeoutMs: 3000, AutoAccept: true})
		_, _ = m.Close(cn.Handle)
		if err != nil || r == nil || r.Body != want {
			t.Fatalf("want %q, got %+v err=%v", want, r, err)
		}
		if time.Since(start) > 2*time.Second {
			t.Fatalf("%q took %v: the broker was holding it for the previous link", want, time.Since(start))
		}
	}
}
