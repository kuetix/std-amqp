package transitions

import (
	"github.com/kuetix/engine/engine/domain"
	"github.com/kuetix/engine/engine/domain/interfaces"
	"github.com/kuetix/engine/engine/workflow"
	"github.com/kuetix/std-amqp/client"
)

type connTransitions struct{ workflow.BaseServiceTransition }

func NewConnTransitions() interfaces.ServiceTransitions { return &connTransitions{} }

// Open connects and returns {handle, url, user}.
//
// config keys, all optional: url, user, password, containerId, insecure,
// timeoutMs. Empty url/user/password fall back to AMQP_URL, AMQP_USER and
// AMQP_PASSWORD, so secrets stay out of workflow files. insecure=true skips
// TLS verification (amqps only). A whole object is taken, not positional
// arguments, because the engine fails a step whose named argument is absent.
func (t *connTransitions) Open(config map[string]interface{}) domain.FlowStepResult {
	c, cancel := ctxTimeout(num(config, "timeoutMs"))
	defer cancel()
	cn, err := client.Default.Open(c, client.OpenOptions{URL: str(config, "url"), User: str(config, "user"), Password: str(config, "password"),
		ContainerID: str(config, "containerId"), Insecure: flag(config, "insecure")})
	if err != nil {
		return failResult(err)
	}
	return okResult(m{"handle": cn.Handle, "url": cn.URL, "user": cn.User})
}

// Close ends the connection; unsettled messages go back to the broker.
func (t *connTransitions) Close(handle string) domain.FlowStepResult {
	n, err := client.Default.Close(handle)
	if err != nil {
		return failResult(err)
	}
	return okResult(m{"closed": true, "released": n})
}

// List reports open connections (never the password).
func (t *connTransitions) List() domain.FlowStepResult {
	rows := []interface{}{}
	for _, i := range client.Default.List() {
		rows = append(rows, m{"handle": i.Handle, "url": i.URL, "user": i.User, "openedAt": i.OpenedAt.UTC().Format("2006-01-02T15:04:05Z"),
			"senders": i.Senders, "receivers": i.Receivers, "unsettled": i.Unsettled})
	}
	return okResult(m{"connections": rows, "count": len(rows)})
}
