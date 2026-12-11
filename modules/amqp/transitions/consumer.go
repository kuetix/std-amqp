package transitions

import (
	"github.com/kuetix/engine/engine/domain"
	"github.com/kuetix/engine/engine/domain/interfaces"
	"github.com/kuetix/engine/engine/workflow"
	"github.com/kuetix/std-amqp/client"
)

type consumerTransitions struct{ workflow.BaseServiceTransition }

func NewConsumerTransitions() interfaces.ServiceTransitions { return &consumerTransitions{} }

// Receive waits for one message. Nothing arriving in time is NOT an error: the
// answer is {found: false}, so a polling workflow loops on it.
//
// config (all optional): timeoutMs (default 30000), durable (subscription name
// for a topic address), autoAccept (settle on receipt; default false, so the
// message stays unsettled until Accept, Release or Reject).
//
// found=true answers {deliveryId, body, bodyKind, json, subject, contentType,
// messageId, correlationId, replyTo, durable, priority, properties,
// redelivered, deliveryCount}. json is the parsed body when it is JSON.
func (t *consumerTransitions) Receive(handle, address string, config map[string]interface{}) domain.FlowStepResult {
	return t.receive(handle, address, config, flag(config, "autoAccept"))
}

// Take is Receive that settles on receipt: one step for a consumer that does
// not need to decide later. Same options and answer as Receive (autoAccept is
// implied); the answer has no deliveryId because nothing is left to settle.
func (t *consumerTransitions) Take(handle, address string, config map[string]interface{}) domain.FlowStepResult {
	return t.receive(handle, address, config, true)
}

func (t *consumerTransitions) receive(handle, address string, config map[string]interface{}, auto bool) domain.FlowStepResult {
	cn, err := client.Default.Get(handle)
	if err != nil {
		return failResult(err)
	}
	r, err := cn.Receive(ctx(), client.ReceiveOptions{Address: address, Durable: str(config, "durable"), TimeoutMs: num(config, "timeoutMs"), AutoAccept: auto})
	if err != nil {
		return failResult(err)
	}
	if r == nil {
		return okResult(m{"found": false})
	}
	return okResult(m{"found": true, "deliveryId": r.DeliveryID, "body": r.Body, "bodyKind": r.BodyKind, "json": r.JSON,
		"subject": r.Subject, "contentType": r.ContentType, "messageId": r.MessageID, "correlationId": r.CorrelationID,
		"replyTo": r.ReplyTo, "durable": r.Durable, "priority": r.Priority, "properties": r.Properties,
		"redelivered": r.Redelivered, "deliveryCount": r.DeliveryCount})
}

func (t *consumerTransitions) settle(handle, deliveryId string, o client.Outcome) domain.FlowStepResult {
	cn, err := client.Default.Get(handle)
	if err != nil {
		return failResult(err)
	}
	if err := cn.Settle(ctx(), deliveryId, o); err != nil {
		return failResult(err)
	}
	return okResult(m{"settled": true, "outcome": string(o), "deliveryId": deliveryId})
}

// Accept: the message was processed; the broker removes it.
func (t *consumerTransitions) Accept(handle, deliveryId string) domain.FlowStepResult {
	return t.settle(handle, deliveryId, client.Accept)
}

// Release: not processed; the broker redelivers it.
func (t *consumerTransitions) Release(handle, deliveryId string) domain.FlowStepResult {
	return t.settle(handle, deliveryId, client.Release)
}

// Reject: cannot be processed; the broker dead-letters it.
func (t *consumerTransitions) Reject(handle, deliveryId string) domain.FlowStepResult {
	return t.settle(handle, deliveryId, client.Reject)
}

// Detach closes the links for an address. On a durable subscription this
// DESTROYS it; to keep it collecting, close the connection instead.
func (t *consumerTransitions) Detach(handle, address, durable string) domain.FlowStepResult {
	cn, err := client.Default.Get(handle)
	if err != nil {
		return failResult(err)
	}
	n, err := cn.Detach(ctx(), address, durable)
	if err != nil {
		return failResult(err)
	}
	return okResult(m{"detached": n})
}
