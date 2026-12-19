# JetStream

`GlutenFree.Akka.Streams.Nats.JetStream` covers consuming, publishing and acknowledging. Everything is in the static
class `JetStream`. Streams and consumers must exist already: create them with the NATS client or the `nats` tool.

> Inside a namespace that starts with `Akka.Streams.Nats`, `JetStream` means the namespace. Use an alias there:
> `using JetStreamDsl = Akka.Streams.Nats.JetStream.JetStream;`

## Consume

| Source | Emits | Completes |
| --- | --- | --- |
| `Consume` | the messages of a consumer | when stopped |
| `ConsumeOrdered` | the messages of a stream, in order, without acknowledgements | when stopped |
| `Fetch` | up to `maxMsgs` messages of a consumer | when it has them, or when the fetch expires |
| `Next` | one message of a consumer | after the message, or when the request expires |

Several streams can use `Consume` with the same consumer to share its messages. `ConsumeOrdered` is for reading a stream
from some point on:

```csharp
var sinceYesterday = JetStream.ConsumeOrdered<Order>(
    connection,
    stream: "ORDERS",
    opts: new NatsJSOrderedConsumerOpts
    {
        DeliverPolicy = ConsumerConfigDeliverPolicy.ByStartTime,
        OptStartTime = DateTimeOffset.UtcNow.AddDays(-1)
    });
```

## Acknowledge

Except for `ConsumeOrdered`, every message needs an answer. Without one, the server delivers the message again after the
`AckWait` of the consumer. Turn each message into a `JsAck` and end the stream with `JsAckSink`:

```csharp
var done = JetStream.Consume<Order>(connection, stream: "ORDERS", consumer: "billing")
    .SelectAsync(4, async message =>
    {
        try
        {
            await ProcessAsync(message.Data!);
            return JsAck.Ack(message);
        }
        catch (TimeoutException)
        {
            return JsAck.Nak(message, delay: TimeSpan.FromSeconds(30));
        }
        catch (FormatException)
        {
            return JsAck.Terminate(message, "unusable");
        }
    })
    .RunWith(JetStream.JsAckSink(parallelism: 4), materializer);
```

| Answer | Meaning |
| --- | --- |
| `Ack` | The message is processed. |
| `Nak` | Deliver it again, after an optional delay. |
| `Terminate` | Never deliver it again. |
| `InProgress` | Still working on it. The ack wait starts again. |

`JsAckFlow` does the same in the middle of a stream. Pass `confirm: true` to wait until the server confirms each answer.

A message can be delivered more than once, for example when the process stops before the acknowledgement. Processing must
be able to cope with that.

## Publish

`JsPublish` and `JsPublishSink` publish to one subject, and their `Dynamic` variants pick a subject per element. Use
`JsPublishMessageFlow` or `JsPublishMessageSink` if a message needs its own headers, ID or options:

```csharp
long stored = await Source.From(orders)
    .Select(order => JsPublishMessage.Create("orders.new", order) with { MsgId = order.Id })
    .RunWith(JetStream.JsPublishMessageSink<Order, NotUsed>(connection, parallelism: 8), materializer);
```

The server stores a message only once if it sees the same `MsgId` again within the duplicate window of the stream. Such a
duplicate is not a failure, and the sinks count it.

A message that the server rejects fails the stream with `NatsJSApiException`. Pass `failOnRejection: false` to look at
`PubAckResponse.Error` yourself. The sinks then count only the accepted messages.

### Consume, publish, acknowledge

The last argument of `JsPublishMessage.Create` comes out of the flow with the result. Pass the consumed message along, and
acknowledge it only after the new one is stored:

```csharp
var pipeline = JetStream.Consume<Order>(connection, stream: "ORDERS", consumer: "billing")
    .Select(message => JsPublishMessage.Create("invoices.new", $"Invoice for {message.Data!.Id}", message) with
    {
        MsgId = $"invoice-{message.Data!.Id}"
    })
    .Via(JetStream.JsPublishMessageFlow<string, INatsJSMsg<Order>>(connection, parallelism: 8))
    .Select(result => JsAck.Ack(result.PassThrough))
    .RunWith(JetStream.JsAckSink(parallelism: 8), materializer);
```

## Stop

The sources materialize an `ISourceControl`. Combine it with the result of the sink to stop without leaving work half
done:

```csharp
var running = JetStream.Consume<Order>(connection, stream: "ORDERS", consumer: "billing")
    .Select(JsAck.Ack)
    .ToMaterialized(JetStream.JsAckSink(), DrainingControl.Create)
    .Run(materializer);

// Stops the source, and waits until the messages in the stream are processed.
await running.DrainAsync();
```

Messages that were delivered to the client but had not entered the stream are delivered again after the ack wait.

## Unreadable messages

A message that cannot be deserialized fails the stream. The sources take `unreadable` to change that:

| Value | Effect |
| --- | --- |
| `Fail` (default) | The stream fails with `NatsDeserializeException`. The message is delivered again later. |
| `Skip` | The message is left out. `Consume`, `Fetch` and `Next` also terminate it, so it does not come back. |
| `Emit` | The message is emitted without data. Check `message.Error`. |

With `Fail`, a supervision strategy that resumes passes over the message without terminating it.
