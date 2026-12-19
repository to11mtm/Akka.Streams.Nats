# Akka.Streams.Nats

[Akka.Streams](https://getakka.net/articles/streams/introduction.html) sources, flows and sinks for
[NATS](https://nats.io), built on the official [NATS.Net](https://github.com/nats-io/nats.net) client.

| Package | What it covers |
| --- | --- |
| `GlutenFree.Akka.Streams.Nats.PubSub` | Subscribe, publish and request/reply |
| `GlutenFree.Akka.Streams.Nats.JetStream` | Consume, fetch and publish with acknowledgements |
| `GlutenFree.Akka.Streams.Nats.KeyValueStore` | Watch keys, put, and update by revision with retries |

`GlutenFree.Akka.Streams.Nats.Shared` holds code the others share. You don't need to reference it yourself.

The packages are prereleases and come in two lines. Both need NATS.Net 3.4 or later.

| Package version | Branch | Akka.Streams | .NET |
| --- | --- | --- | --- |
| 0.1.x | `main` | 1.5 | 8 or later |
| 0.2.x | `akka-1.6` | 1.6 (beta) | 10 or later |

## Publish and subscribe

```csharp
using Akka.Actor;
using Akka.Streams;
using Akka.Streams.Dsl;
using Akka.Streams.Nats.PubSub;
using NATS.Client.Core;

using var system = ActorSystem.Create("example");
var materializer = system.Materializer();
await using var connection = new NatsConnection(new NatsOpts { Url = "nats://localhost:4222" });

var firstThree = NatsDsl.Subscribe<string>(connection, "greetings.*")
    .Select(message => message.Data!)
    .Take(3)
    .RunWith(Sink.Seq<string>(), materializer);

long published = await Source.From(["hello", "hej", "hola"])
    .RunWith(NatsDsl.Publish<string>(connection, "greetings.all"), materializer);
```

Core NATS does not store messages: a subscriber only gets what is published after it has subscribed.

## JetStream

```csharp
using Akka.Streams.Nats.JetStream;

await Source.From(["order 1", "order 2"])
    .RunWith(JetStream.JsPublishSink<string>(connection, "orders.new", parallelism: 8), materializer);

await JetStream.Consume<string>(connection, stream: "ORDERS", consumer: "billing")
    .SelectAsync(1, async message =>
    {
        Console.WriteLine(message.Data);
        await message.AckAsync();
        return message.Subject;
    })
    .Take(2)
    .RunWith(Sink.Ignore<string>(), materializer);
```

The stream and the consumer must already exist.

### Consume, publish, acknowledge

`JsPublishMessage` gives each message its own subject, headers and message ID, and carries a value through to the
result. Pass the consumed message along to acknowledge it only after the new one is stored:

```csharp
var running = JetStream.Consume<string>(connection, stream: "ORDERS", consumer: "billing")
    .Select(order => JsPublishMessage.Create("invoices.new", $"Invoice for {order.Data}", order) with
    {
        MsgId = $"invoice-{order.Metadata!.Value.Sequence.Stream}"
    })
    .Via(JetStream.JsPublishMessageFlow<string, INatsJSMsg<string>>(connection, parallelism: 8))
    .Select(result => JsAck.Ack(result.PassThrough))
    .ToMaterialized(JetStream.JsAckSink(parallelism: 8), DrainingControl.Create)
    .Run(materializer);

// Later: stop consuming, finish what is in the stream, then shut down.
await running.DrainAsync();
```

`JsAck` also has `Nak` (deliver again, with an optional delay), `Terminate` (never deliver again) and `InProgress`.
This example also needs `using NATS.Client.JetStream;` and `using Akka.Streams.Nats;`.

## Key-value store

```csharp
using Akka.Streams.Nats.KeyValueStore;

await NatsKVDsl.WatchPattern<string>(connection, "settings", "app.>")
    .Take(1)
    .RunForeach(entry => Console.WriteLine($"{entry.Key} = {entry.Value}"), materializer);
```

## Serialization

NATS.Net serializes the payloads. A plain connection handles strings, numbers and bytes; add
`NATS.Client.Serializers.Json` for your own types. If your messages already have Akka serializers, NATS can use those
instead: pass an `AkkaNatsSerializer<T>` to an operation, or set an `AkkaNatsSerializerRegistry` for a whole connection.
Both are opt-in. On the 0.2.x line they work with Akka's `SerializerV2` without extra copies.

## Guides and examples

- [Core NATS](https://github.com/to11mtm/Akka.Streams.Nats/blob/main/docs/core-nats.md)
- [JetStream](https://github.com/to11mtm/Akka.Streams.Nats/blob/main/docs/jetstream.md)
- [Key-value store](https://github.com/to11mtm/Akka.Streams.Nats/blob/main/docs/key-value.md)
- [Serialization](https://github.com/to11mtm/Akka.Streams.Nats/blob/main/docs/serialization.md)
- [Runnable examples](https://github.com/to11mtm/Akka.Streams.Nats/tree/main/src/Akka.Streams.Nats.Examples)

## Behaviour to know about

- **Failures.** A publish that throws fails the stream, and the task of a publish sink faults. A message that JetStream
  rejects does the same with `NatsJSApiException`. Pass `failOnRejection: false` to inspect `PubAckResponse.Error`
  yourself; the sinks then count only accepted messages. A message the server recognises as a duplicate is not a failure.
- **Unreadable payloads.** A message or reply that cannot be deserialized fails the stream. Sources take
  `unreadable: UnreadablePayload.Skip` to leave such messages out, or `Emit` to check `message.Error` yourself. With
  `Skip`, `Consume`, `Fetch` and `Next` also terminate the message, so the server does not deliver it again.
- **Slow subscribers.** Core NATS does not wait for a slow subscriber. Once the buffer of a subscription is full (16,384
  messages by default), new messages are dropped. Pass `failOnDroppedMessages: true` to `Subscribe` to fail the stream
  when that happens, or use JetStream if you cannot lose messages.
- **Parallelism.** Publish and request flows and sinks run one operation at a time by default. Raise `parallelism` for
  more throughput. Results keep the input order, but messages can reach the server out of order.
- **Stopping.** JetStream sources materialize an `ISourceControl` to stop them from outside the stream. Stopping a
  JetStream or key-value source cancels its open pull or watch on the server. Messages that
  were already delivered but not acknowledged are redelivered after the consumer's ack wait.

## Building

You need the .NET 10 SDK, the .NET 8 runtime, and Docker for the tests.

```shell
cd src
dotnet test Akka.Streams.Nats.Tests
dotnet pack Akka.Streams.Nats.sln -c Release -o ../artifacts
```

## License

[Apache 2.0](https://github.com/to11mtm/Akka.Streams.Nats/blob/main/LICENSE)
