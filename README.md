# std-amqp

AMQP 1.0 client transitions for Kuetix. A WSL workflow can publish to and consume from any AMQP 1.0
broker: **kqm**, ActiveMQ Classic/Artemis, RabbitMQ (with the AMQP 1.0 plugin), Azure Service Bus.
Built on [Azure/go-amqp](https://github.com/Azure/go-amqp).

A workflow is a series of separate steps, so a connection must outlive any one step: `conn.Open` returns
a **handle**, later steps pass it back, `conn.Close` ends it.

```wsl
import amqp

state Connect {
  action amqp/conn.Open(config: {url: "amqp://127.0.0.1:5672"}) as conn
  on success -> Publish
}
state Publish {
  action amqp/producer.Send(handle: $conn.handle, address: "queue://orders", body: {id: 7}, config: {subject: "new"}) as sent
  on success -> Next
}
state Next {
  action amqp/consumer.Receive(handle: $conn.handle, address: "queue://orders", config: {timeoutMs: 5000}) as msg
  on success -> Done
}
// ... then amqp/consumer.Accept(handle: $conn.handle, deliveryId: $msg.deliveryId)
```

| group | transition | what it does |
|---|---|---|
| `conn` | `Open(config)` `Close(handle)` `List()` | connect (SASL PLAIN), close, list open connections |
| `producer` | `Send(handle, address, body, config)` | send one message, wait for the broker to accept it |
| `consumer` | `Receive(handle, address, config)` | wait for one message; nothing in time = `{found: false}`, not an error |
| | `Take(handle, address, config)` | `Receive` that settles on receipt (one step) |
| | `Accept` `Release` `Reject` `(handle, deliveryId)` | settle: processed / redeliver / dead-letter |
| | `Detach(handle, address, durable)` | close the links for an address |

Ready-made published workflows: `@amqp/send` and `@amqp/receive` (open, do one thing, close).

## Conventions

- **Map arguments are named `config`.** The engine passes a map parameter with that name straight
  through; any other name arrives wrapped. Keys you leave out are simply absent, whereas a missing
  *named scalar* argument fails the step.
- **Secrets stay out of workflows.** Empty `url` / `user` / `password` fall back to the environment:
  `AMQP_URL`, `AMQP_USER`, `AMQP_PASSWORD`. Passwords are never returned or listed, and credentials
  embedded in a URL are stripped from what `Open` and `List` report.
- **Body:** a string is sent as an AMQP value; an object or array as JSON in a data section with
  `content-type: application/json`. Received messages give `body` (string), `bodyKind`
  (`value`/`data`/`sequence`) and `json` (parsed when the body is JSON).
- **Settling.** `Receive` leaves the message unsettled until you call `Accept`, `Release` or `Reject`.
  Closing the connection with messages still unsettled hands them back to the broker (AMQP "not
  processed"); `Close` reports how many. At most 10 000 may be outstanding per connection.
- **Credit 1:** each receiver pulls exactly one message at a time, so a slow workflow never hoards
  messages other consumers could process.
- **Durable topic subscription:** `config: {durable: "name"}` on `Receive`. `Detach` on it destroys the
  subscription (AMQP detach with close=true); to keep it collecting, just `Close` the connection.

`conn.Open` config keys: `url`, `user`, `password`, `containerId`, `insecure` (skip TLS verification,
`amqps` only), `timeoutMs`. `producer.Send` config keys: `subject`, `contentType`, `messageId`,
`correlationId`, `replyTo`, `ttlMs`, `durable`, `priority` (0-255), `properties` {}, `timeoutMs`.
`consumer.Receive` config keys: `timeoutMs` (default 30 000), `durable`, `autoAccept`.

Failures (refused login, rejected message, dead link, unknown handle) fail the step with status 502, so
`on fail` handles them. A dead sender or receiver link is dropped from the cache and re-attached on the
next call.

## Not supported

Transactions, dynamic nodes, selectors/filters, link resume, and request/reply helpers. Use
`correlationId` / `replyTo` yourself for request/reply.

## Tests

```
go test ./...                                    # unit tests, no broker needed
AMQP_URL=amqp://127.0.0.1:5672 AMQP_USER=app AMQP_PASSWORD=... go test -race ./...   # + live tests
```

The live tests cover send/receive/accept, release redelivery, reject, redelivery of unsettled messages
after a close, a refused login, and the `@amqp/send` + `@amqp/receive` workflows end to end.
