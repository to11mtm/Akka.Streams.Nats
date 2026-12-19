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

## Key-value store

```csharp
using Akka.Streams.Nats.KeyValueStore;

await NatsKVDsl.WatchPattern<string>(connection, "settings", "app.>")
    .Take(1)
    .RunForeach(entry => Console.WriteLine($"{entry.Key} = {entry.Value}"), materializer);
```

## Behaviour to know about

- **Failures.** A publish that throws fails the stream, and the task of a publish sink faults. A message that JetStream
  rejects does the same with `NatsJSApiException`. Pass `failOnRejection: false` to inspect `PubAckResponse.Error`
  yourself; the sinks then count only accepted messages. A message the server recognises as a duplicate is not a failure.
- **Parallelism.** Publish and request flows and sinks run one operation at a time by default. Raise `parallelism` for
  more throughput. Results keep the input order, but messages can reach the server out of order.
- **Cancellation.** Stopping a JetStream or key-value source cancels its open pull or watch on the server. Messages that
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
