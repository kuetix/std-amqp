package transitions

import (
	"context"
	"github.com/kuetix/std-amqp/client"
	"net/http"
	"strings"
	"time"

	"github.com/kuetix/engine/engine/domain"
)

type m = map[string]interface{}

func okResult(resp interface{}) (r domain.FlowStepResult) {
	r.Success = true
	r.StatusCode = http.StatusOK
	r.Response = resp
	return
}

func failResult(err error) (r domain.FlowStepResult) {
	r.Error = err
	r.StatusCode = http.StatusBadGateway
	return
}

// Steps carry no request context of their own; every operation is bounded by
// its own timeout inside the client.
func ctx() context.Context { return context.Background() }

// str reads an optional string out of a WSL object argument.
func str(o map[string]interface{}, k string) string {
	s, _ := o[k].(string)
	return s
}

func num(o map[string]interface{}, k string) int {
	switch v := o[k].(type) {
	case int:
		return v
	case int64:
		return int(v)
	case float64:
		return int(v)
	}
	return 0
}

// flag reads a boolean option. A command line (kue run durable=true) delivers text, so
// "true", "1" and "yes" count as true as well.
func flag(o map[string]interface{}, k string) bool {
	switch v := o[k].(type) {
	case bool:
		return v
	case string:
		switch strings.ToLower(strings.TrimSpace(v)) {
		case "true", "1", "yes", "y":
			return true
		}
	}
	return false
}

func ctxTimeout(ms int) (context.Context, context.CancelFunc) {
	if ms <= 0 {
		ms = int(client.DefaultWait.Milliseconds())
	}
	return context.WithTimeout(context.Background(), time.Duration(ms)*time.Millisecond)
}
