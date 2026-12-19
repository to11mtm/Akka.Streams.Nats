# Akka.Streams.Nats.JetStream 🚀✨

Super kawaii DSL for integrating NATS JetStream with Akka.Streams~! uwu

## Features (◕‿◕)♡

### Sources - Consuming Messages 📥

- **Consume** - Continuously consume messages from a JetStream consumer
- **Fetch** - Fetch a bounded batch of messages and complete
- **Next** - Get the next single message

### Flows - Publishing Messages 📤

- **JsPublish** - Publish to a fixed subject with full control over mapping
- **JsPublishDynamic** - Publish to dynamic subjects selected per element

## Installation 📦

```bash
dotnet add package Akka.Streams.Nats.JetStream
```

## Quick Start! ✨

```csharp
using Akka.Streams.Dsl;
using Akka.Streams.Nats.JetStream;
using NATS.Client.Core;

// Connect to NATS with JetStream enabled! (◕‿◕)♡
var natsConnection = new NatsConnection(new NatsOpts { Url = "nats://localhost:4222" });
await natsConnection.ConnectAsync();

// Create an Akka.NET actor system and materializer! ✨
var system = ActorSystem.Create("MySystem");
var materializer = system.Materializer();
```

### Consuming Messages 📨

```csharp
// Consume messages from a JetStream consumer~! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧
var source = DSL.Consume<MyMessage>(
    connection: natsConnection,
    stream: "MY_STREAM",
    consumer: "my-consumer"
);

await source
    .RunForeach(async msg => 
    {
        Console.WriteLine($"Received: {msg.Data}");
        await msg.AckAsync();  // Don't forget to ack! uwu~
    }, materializer);
```

### Publishing Messages 📤

```csharp
// Publish messages to JetStream~! ✨
var publishFlow = DSL.JsPublish<MyMessage, MyMessage, ulong>(
    connection: natsConnection,
    subject: "my.subject",
    mapMsg: msg => msg,
    mapOutput: (msg, ack) => ack.Seq
);

await Source.From(messages)
    .Via(publishFlow)
    .RunForeach(seq => Console.WriteLine($"Published with seq: {seq}"), materializer);
```

### Publishing with Sink 🎯

```csharp
// Publish directly to a Sink~! (◕‿◕)♡
var sink = DSL.JsPublishSink<MyMessage>(
    connection: natsConnection,
    subject: "my.subject"
);

var count = await Source.From(messages)
    .RunWith(sink, materializer);
Console.WriteLine($"Published {count} messages!");
```

### Fluent Extension Methods! ✨

Chain operations directly on Sources and Flows for a more readable style~!

```csharp
using Akka.Streams.Nats.JetStream;  // For extension methods! ✨

await Source.From(messages)
    .JsPublish(
        connection: natsConnection,
        subject: "my.subject",
        mapMsg: msg => msg,
        mapOutput: (msg, ack) => ack.Seq
    )
    .RunForeach(seq => Console.WriteLine($"Seq: {seq}"), materializer);

// Or with dynamic routing! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧
await Source.From(events)
    .JsPublishDynamic(
        connection: natsConnection,
        subjectSelector: evt => $"events.{evt.Type}",
        mapMsg: evt => evt,
        mapOutput: (evt, ack) => ack.Seq
    )
    .RunForeach(seq => Console.WriteLine($"Published {seq}!"), materializer);
```

## Documentation! 📚

- [Publish Flow Examples](PUBLISH_EXAMPLES.md) - Detailed examples for publishing to JetStream! ✨
- [Extension Methods Guide](EXTENSIONS_README.md) - Fluent API guide for chaining operations! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧

## API Overview 🌸

### DSL.Consume&lt;T&gt;

Creates a Source that continuously consumes messages from a JetStream consumer.

**Parameters:**
- `connection` - NATS connection (must be connected!)
- `stream` - JetStream stream name
- `consumer` - Consumer name (must be a durable consumer)
- `serializer` - Optional custom serializer
- `opts` - Optional consume options (NatsJSConsumeOpts)
- `jsOpts` - Optional JetStream context options
- `cancellationToken` - Optional cancellation token

**Returns:** `Source<INatsJSMsg<T>, ISourceControl>`

**Note:** You must explicitly acknowledge messages using `msg.AckAsync()` or other ack methods! (◕‿◕)♡

### DSL.Fetch&lt;T&gt;

Creates a Source that fetches a specific number of messages and completes.

**Parameters:**
- `connection` - NATS connection
- `stream` - JetStream stream name
- `consumer` - Consumer name
- `maxMsgs` - Maximum number of messages to fetch
- `serializer` - Optional custom serializer
- `opts` - Optional fetch options (NatsJSFetchOpts)
- `jsOpts` - Optional JetStream context options
- `cancellationToken` - Optional cancellation token

**Returns:** `Source<INatsJSMsg<T>, ISourceControl>`

**Perfect for batch processing!** uwu~

### DSL.Next&lt;T&gt;

Creates a Source that fetches the next single message and completes.

**Parameters:**
- `connection` - NATS connection
- `stream` - JetStream stream name
- `consumer` - Consumer name
- `serializer` - Optional custom serializer
- `opts` - Optional next options (NatsJSNextOpts)
- `jsOpts` - Optional JetStream context options
- `cancellationToken` - Optional cancellation token

**Returns:** `Source<INatsJSMsg<T>, ISourceControl>`

**Can be combined with Source.Repeat for polling patterns!** ✨

### DSL.JsPublish&lt;TIn, TMsg, TOut&gt;

Creates a Flow that publishes to a fixed JetStream subject.

**Parameters:**
- `connection` - NATS connection
- `subject` - Subject to publish to (fixed)
- `mapMsg` - Function to map input to message: `TIn => TMsg`
- `mapOutput` - Function to map result: `(TIn, PubAckResponse) => TOut`
- `serializer` - Optional custom serializer
- `opts` - Optional publish options (NatsJSPubOpts)
- `jsOpts` - Optional JetStream context options
- `cancellationToken` - Optional cancellation token

**Returns:** `Flow<TIn, TOut, NotUsed>`

**The JetStream context is created once and reused for all publishes!** (◕‿◕)✨

### DSL.JsPublishDynamic&lt;TIn, TMsg, TOut&gt;

Creates a Flow that publishes to dynamic subjects selected per element.

**Parameters:**
- `connection` - NATS connection
- `subjectSelector` - Function to select subject: `TIn => string`
- `mapMsg` - Function to map input to message: `TIn => TMsg`
- `mapOutput` - Function to map result: `(TIn, PubAckResponse) => TOut`
- `serializer` - Optional custom serializer
- `opts` - Optional publish options (NatsJSPubOpts)
- `jsOpts` - Optional JetStream context options
- `cancellationToken` - Optional cancellation token

**Returns:** `Flow<TIn, TOut, NotUsed>`

**Perfect for routing messages based on content!** (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧

### DSL.JsPublishSink&lt;T&gt;

Creates a Sink that publishes to a fixed JetStream subject.

**Parameters:**
- `connection` - NATS connection
- `subject` - Subject to publish to (fixed)
- `serializer` - Optional custom serializer
- `opts` - Optional publish options (NatsJSPubOpts)
- `jsOpts` - Optional JetStream context options
- `cancellationToken` - Optional cancellation token

**Returns:** `Sink<T, Task<long>>`

**Materializes to the count of successfully published messages!** ✨

### DSL.JsPublishSinkDynamic&lt;T&gt;

Creates a Sink that publishes to dynamic subjects selected per element.

**Parameters:**
- `connection` - NATS connection
- `subjectSelector` - Function to select subject: `T => string`
- `serializer` - Optional custom serializer
- `opts` - Optional publish options (NatsJSPubOpts)
- `jsOpts` - Optional JetStream context options
- `cancellationToken` - Optional cancellation token

**Returns:** `Sink<T, Task<long>>`

**Perfect for routing messages to different subjects based on content!** (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧

## PubAckResponse Properties 📋

When you publish to JetStream, you get a `PubAckResponse` that contains:

- `Stream` - Name of the stream that stored the message
- `Seq` - Sequence number assigned to the message (unique within stream!)
- `Duplicate` - Boolean indicating if this was a duplicate message
- `Domain` - JetStream domain (if using clustering)

## Requirements ⚙️

- .NET 8.0+
- Akka.Streams 1.6.0-beta10+
- NATS.Client.JetStream 3.4.1+
- A NATS server with JetStream enabled! 🚀

## JetStream Setup 🔧

Your NATS server must have JetStream enabled. You can enable it with:

```bash
nats-server -js
```

Or in the config file:

```
jetstream {
  store_dir = "./jetstream"
  max_memory_store = 1GB
  max_file_store = 10GB
}
```

## Testing Tips! 🧪

Use Docker for easy JetStream testing:

```bash
docker run -p 4222:4222 nats:latest -js
```

## Contributing! 💖

Found a bug or want to add a feature? Pull requests are super welcome~! (◕‿◕)♡

Please ensure:
- Code follows the existing kawaii style with emojis and uwu expressions! ✨
- XML docs are complete and helpful
- Tests are included for new features
- Everything builds without errors! uwu~

## License 📜

Same as Akka.NET - Apache 2.0 License

---

Made with love and lots of uwu~! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧

