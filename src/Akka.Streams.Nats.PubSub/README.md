# Akka.Streams.NATS 🌸

Kawaii DSL stages for integrating NATS messaging with Akka.Streams~! ✨

## Features (◕‿◕)♡

- **Subscribe Source** 📬 - Subscribe to NATS subjects and emit messages into your stream
- **Publish Sink** 📤 - Publish stream elements to NATS subjects
- **Request/Response Flow** 🔄 - Send requests and receive responses within your stream
- **Dynamic Routing** 🌟 - Route messages to different subjects based on content

## Installation uwu~

```bash
dotnet add package Akka.Streams
dotnet add package NATS.Net
```

## Quick Start ✨

### Subscribing to Messages 📬

```csharp
using Akka.Streams.NATS;
using NATS.Client.Core;

await using var nats = new NatsConnection();
await nats.ConnectAsync();

var source = Nats.Subscribe<string>(nats, "events.*");

await source.RunForeach(msg => 
{
    Console.WriteLine($"Received: {msg.Data}");
}, materializer);
```

### Publishing Messages 📤

```csharp
var sink = Nats.Publish<string>(nats, "events.test");

var count = await Source
    .From(new[] { "Hello", "World", "!" })
    .RunWith(sink, materializer);

Console.WriteLine($"Published {count} messages~!");
```

### Dynamic Subject Publishing 🌸

```csharp
var messages = new[]
{
    new { Type = "user.created", Data = "Alice" },
    new { Type = "user.updated", Data = "Bob" }
};

var sink = Nats.PublishDynamic(
    nats,
    msg => $"events.{msg.Type}");

await Source.From(messages).RunWith(sink, materializer);
```

### Request/Response Pattern 🔄

```csharp
var flow = Nats.Request<string, string>(
    nats,
    "service.echo",
    timeout: TimeSpan.FromSeconds(5));

await Source
    .From(new[] { "Request1", "Request2" })
    .Via(flow)
    .RunForeach(response => Console.WriteLine(response), materializer);
```

## Complete Stream Pipeline Example ✨

Subscribe, transform, and publish in one kawaii pipeline~!

```csharp
var completion = Nats.Subscribe<string>(nats, "input.*")
    .Select(msg => msg.Data?.ToUpper() ?? "")
    .Where(data => !string.IsNullOrEmpty(data))
    .Throttle(100, TimeSpan.FromSeconds(1), 10, ThrottleMode.Shaping)
    .RunWith(Nats.Publish<string>(nats, "output.processed"), materializer);

var count = await completion;
Console.WriteLine($"Processed {count} messages~!");
```

## API Reference (｡•̀ᴗ-)✧

### Nats.Subscribe<T>

Creates a Source that subscribes to NATS messages.

**Parameters:**
- `connection` - The NATS connection to use
- `subject` - Subject pattern to subscribe to (supports wildcards!)
- `opts` - Optional subscription options (queue groups, etc.)

**Returns:** `Source<NatsMsg<T>, ValueTask>` - A source that emits NATS messages

**Materialized Value:** `ValueTask` - Completes when subscription ends

### Nats.Publish<T>

Creates a Sink that publishes to a fixed subject.

**Parameters:**
- `connection` - The NATS connection to use
- `subject` - Subject to publish messages to
- `opts` - Optional publish options (headers, etc.)

**Returns:** `Sink<T, Task<long>>` - A sink that publishes elements

**Materialized Value:** `Task<long>` - Count of published messages

### Nats.PublishDynamic<T>

Creates a Sink with dynamic subject routing.

**Parameters:**
- `connection` - The NATS connection to use
- `subjectMapper` - Function to determine subject for each message
- `opts` - Optional publish options

**Returns:** `Sink<T, Task<long>>` - A sink that publishes elements

**Materialized Value:** `Task<long>` - Count of published messages

### Nats.Request<TRequest, TResponse>

Creates a Flow for request/response pattern.

**Parameters:**
- `connection` - The NATS connection to use
- `subject` - Subject to send requests to
- `timeout` - Optional timeout (default 5 seconds)
- `requestOpts` - Optional request options

**Returns:** `Flow<TRequest, TResponse, NotUsed>` - A flow that transforms requests to responses

### Nats.RequestDynamic<TRequest, TResponse>

Creates a Flow with dynamic subject routing.

**Parameters:**
- `connection` - The NATS connection to use
- `subjectMapper` - Function to determine subject for each request
- `timeout` - Optional timeout (default 5 seconds)
- `requestOpts` - Optional request options

**Returns:** `Flow<TRequest, TResponse, NotUsed>` - A flow that transforms requests to responses

## Advanced Patterns ヾ(≧▽≦*)o

### Batching Messages

```csharp
Nats.Subscribe<string>(nats, "events.*")
    .Select(msg => msg.Data!)
    .Grouped(10) // Batch into groups of 10
    .Select(batch => string.Join(", ", batch))
    .RunWith(Nats.Publish<string>(nats, "events.batched"), materializer);
```

### Rate Limiting with Throttling

```csharp
Nats.Subscribe<string>(nats, "events.*")
    .Throttle(100, TimeSpan.FromSeconds(1), 10, ThrottleMode.Shaping)
    .RunWith(Nats.Publish<string>(nats, "events.throttled"), materializer);
```

### Fan-out to Multiple Subjects

```csharp
var source = Nats.Subscribe<string>(nats, "input");

source.RunWith(Nats.Publish<string>(nats, "output1"), materializer);
source.RunWith(Nats.Publish<string>(nats, "output2"), materializer);
```

## Architecture Notes 🏗️

### CopilotNotes for AI Assistants:

- All stages use `GetAsyncCallback` to bridge async NATS operations with Akka.Streams' synchronous handler model
- `NatsSubscribeSource` buffers messages when downstream is slow (pull-based backpressure)
- `Publish` sends one message at a time by default; raise `parallelism` to send more at once
- `Request` sends one request at a time by default; raise `parallelism` to send more at once (responses stay in order)
- All stages properly clean up NATS subscriptions on stage completion

### Error Handling

Errors from NATS operations (connection lost, timeout, etc.) will fail the stage and propagate downstream as exceptions.

## License uwu~

Same as your project! ✨

---

Built with love and kawaii energy~! (◕‿◕)♡

For more examples, check out the `Examples.cs` file! ヾ(≧▽≦*)o

