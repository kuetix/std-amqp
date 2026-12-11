package transitions

import (
	"github.com/kuetix/engine/engine/domain"
	"github.com/kuetix/engine/engine/domain/interfaces"
	"github.com/kuetix/engine/engine/workflow"
	"github.com/kuetix/std-amqp/client"
)

type producerTransitions struct{ workflow.BaseServiceTransition }

func NewProducerTransitions() interfaces.ServiceTransitions { return &producerTransitions{} }

// Send delivers one message and waits for the broker to accept it.
//
// body: a string travels as an AMQP value; an object or array travels as JSON
// in a data section with content-type application/json.
// config (all optional): subject, contentType, messageId, correlationId,
// replyTo, ttlMs, durable, priority (0-255), properties {}, timeoutMs.
// A rejected or released message fails the step.
func (t *producerTransitions) Send(handle, address string, body interface{}, config map[string]interface{}) domain.FlowStepResult {
	cn, err := client.Default.Get(handle)
	if err != nil {
		return failResult(err)
	}
	props, _ := config["properties"].(map[string]interface{})
	err = cn.Send(ctx(), client.SendOptions{
		Address: address, Body: body,
		Subject: str(config, "subject"), ContentType: str(config, "contentType"), MessageID: str(config, "messageId"),
		CorrelationID: str(config, "correlationId"), ReplyTo: str(config, "replyTo"),
		TTLMs: num(config, "ttlMs"), Durable: flag(config, "durable"), Priority: num(config, "priority"),
		Properties: props, TimeoutMs: num(config, "timeoutMs"),
	})
	if err != nil {
		return failResult(err)
	}
	return okResult(m{"sent": true, "address": address})
}
