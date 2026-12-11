package amqp

import (
	"os"
	"testing"
	"time"

	"github.com/kuetix/std-amqp/modules"

	"github.com/kuetix/engine"
	"github.com/kuetix/engine/engine/domain"
	engineModule "github.com/kuetix/engine/modules"
)

func run(t *testing.T, name string, args map[string]interface{}) (int, map[string]interface{}) {
	t.Helper()
	engineModule.Enable()
	modules.Enable()
	res := engine.RunWorkflow("production", &domain.Options{
		EngineName: "amqp-test", ConfigName: "engine", Workflow: "@amqp/" + name,
		Amount: 1, Retry: 1, LogPath: "stdout", Context: map[string]interface{}{"args": args},
	})
	r, ok := res[name]
	if !ok {
		t.Fatalf("workflow %q: no response", name)
	}
	m, _ := r.Response.(map[string]interface{})
	return r.StatusCode, m
}

// Needs a live AMQP 1.0 broker: AMQP_URL / AMQP_USER / AMQP_PASSWORD.
func TestSendThenReceiveThroughWorkflows(t *testing.T) {
	if os.Getenv("AMQP_URL") == "" {
		t.Skip("AMQP_URL not set")
	}
	defer modules.Shutdown()
	q := "queue://pkg-wf-" + time.Now().Format("150405.000000")

	if code, resp := run(t, "send", map[string]interface{}{"address": q, "body": "from a workflow",
		"subject": "hi", "correlationId": "c-1"}); code != 200 {
		t.Fatalf("send: %d %#v", code, resp)
	}
	code, resp := run(t, "receive", map[string]interface{}{"address": q, "timeoutMs": 5000})
	if code != 200 || resp["found"] != true || resp["body"] != "from a workflow" || resp["subject"] != "hi" || resp["correlationId"] != "c-1" {
		t.Fatalf("receive: %d %#v", code, resp)
	}
	// The one-shot receive accepted it, so the queue is empty now.
	if code, resp := run(t, "receive", map[string]interface{}{"address": q, "timeoutMs": 300}); code != 200 || resp["found"] != false {
		t.Fatalf("second receive must find nothing: %d %#v", code, resp)
	}
	// A bad address shape still closes its connection and answers a clean failure.
	if code, _ := run(t, "send", map[string]interface{}{"address": "", "body": "x"}); code != 502 {
		t.Fatalf("empty address: want 502, got %d", code)
	}
}
