# Core NATS

`GlutenFree.Akka.Streams.Nats.PubSub` covers publish, subscribe and request/reply. Everything is in the static class
`NatsDsl`. The flows also exist as extension methods, so `source.Request<…>(…)` is the same as
`source.Via(NatsDsl.Request<…>(…))`.

Core NATS does not store messages. A message that nobody receives in time is lost. If that is a problem, use
[JetStream](jetstream.md).

## Subscribe

```csharp
var temperatures = NatsDsl.Subscribe<double>(connection, "sensors.*.temperature", queueGroup: "monitoring")
    .Select(message => $"{message.Subject}: {message.Data}");
```

- `*` in a subject stands for one token, and `>` at the end for all that follow.
- Each message goes to only one subscriber of a queue group. Use that to share work.
- The subscription starts with the stream and ends with it. NATS needs a moment to activate it, so messages that are
  published right after the stream starts can be missed.

### When the stream is too slow

NATS never slows down a publisher. A subscription buffers up to 16,384 messages for a slow stream. Once the buffer is
full, new messages are dropped. By default, nothing in the stream shows it. You can make the buffer larger, and fail the
stream when messages were dropped:

```csharp
var source = NatsDsl.Subscribe<string>(
    connection,
    "events.>",
    opts: new NatsSubOpts { ChannelOpts = new NatsSubChannelOpts { Capacity = 100_000 } },
    failOnDroppedMessages: true);
```

The stream then fails with `NatsMessagesDroppedException`, whose `Count` says how many messages were lost. With a
resuming supervision strategy, the stream goes on after each loss.

## Publish

| You want to | Use |
| --- | --- |
| publish every element to one subject | `Publish` |
| pick the subject per element | `PublishDynamic` |
| publish, and go on with the elements | `PublishFlow`, `PublishFlowDynamic` |
| set headers or a reply subject, or carry a value along | `PublishMessageFlow`, `PublishMessageSink` |

```csharp
long count = await Source.From(["a", "b"])
    .RunWith(NatsDsl.PublishDynamic<string>(connection, text => $"letters.{text}"), materializer);
```

The sinks return the number of published messages. If a message cannot be published, the returned task faults.

A `NatsPublishMessage` carries its own subject and headers. Its last argument is passed through: the flow emits it once
the message is published.

```csharp
var flow = Flow.Create<Order>()
    .Select(order => NatsPublishMessage.Create("orders.new", order.Id, order) with
    {
        Headers = new NatsHeaders { ["priority"] = "high" }
    })
    .Via(NatsDsl.PublishMessageFlow<string, Order>(connection));
```

## Request and reply

```csharp
var prices = Source.From(["apple", "fig"])
    .Via(NatsDsl.Request<string, decimal>(
        connection, "prices.get", timeout: TimeSpan.FromSeconds(2), parallelism: 8));
```

The stream fails if nobody listens on the subject, if no reply arrives in time, or if a reply cannot be deserialized.

To answer requests, subscribe and call `ReplyAsync` on each message. The
[request-reply example](../src/Akka.Streams.Nats.Examples/RequestReplyExample.cs) shows both sides.

## Parallelism

Publish and request operations run one at a time by default. Raise `parallelism` for more throughput. Results keep the
order of the input, but with more than one operation at a time, messages can reach the server out of order.
