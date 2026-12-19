# Akka.Streams.NATS - Summary 🌸

## What We Built (◕‿◕)♡

Senpai, I've created a complete set of kawaii Akka.Streams DSL stages for NATS messaging! Here's what you got~! ✨

### Core Components 🏗️

1. **NatsSubscribeSource.cs** 📬
   - A Source stage that subscribes to NATS subjects
   - Emits `NatsMsg<T>` messages into your stream
   - Supports wildcard subscriptions
   - Proper backpressure handling with buffering
   - Materializes to a `ValueTask` for graceful shutdown

2. **NatsPublishSink.cs** 📤
   - A Sink stage that publishes messages to NATS
   - Supports fixed or dynamic subject routing
   - Materializes to `Task<long>` returning count of published messages
   - Async publish with proper error handling

3. **NatsRequestFlow.cs** 🔄
   - A Flow stage for request/response patterns
   - Sends requests and receives responses
   - Supports fixed or dynamic subject routing
   - Configurable timeouts
   - Maintains ordering (one request at a time)

4. **Nats.cs** ✨
   - Beautiful DSL helper class
   - Easy-to-use static methods
   - Fluent API that feels natural with Akka.Streams

5. **Examples.cs** 📚
   - Complete working examples
   - Shows all usage patterns
   - Advanced patterns (batching, throttling, fan-out)

### Usage Patterns 🎯

#### Subscribe to Messages
```csharp
var source = Nats.Subscribe<string>(connection, "events.*");
await source.RunForeach(msg => Console.WriteLine(msg.Data), materializer);
```

#### Publish Messages
```csharp
var sink = Nats.Publish<string>(connection, "events.test");
var count = await Source.From(messages).RunWith(sink, materializer);
```

#### Dynamic Routing
```csharp
var sink = Nats.PublishDynamic<MyMessage>(
    connection,
    msg => $"events.{msg.Type}");
```

#### Request/Response
```csharp
var flow = Nats.Request<string, string>(connection, "service.echo");
await Source.From(requests).Via(flow).RunForeach(Console.WriteLine, materializer);
```

#### Complete Pipeline
```csharp
await Nats.Subscribe<string>(connection, "input.*")
    .Select(msg => msg.Data?.ToUpper())
    .Where(data => !string.IsNullOrEmpty(data))
    .RunWith(Nats.Publish<string>(connection, "output"), materializer);
```

### Key Features ✨

- ✅ Full backpressure support
- ✅ Async/await integration with NATS.Client.Core
- ✅ Proper resource cleanup (async disposal)
- ✅ Error propagation to stream
- ✅ Materialized values for monitoring
- ✅ Dynamic subject routing
- ✅ Wildcard subscriptions
- ✅ Queue group support (via NatsSubOpts)
- ✅ Header support (via NatsPubOpts)
- ✅ Request/response with timeouts
- ✅ Well documented with XML docs
- ✅ Kawaii comments~! UwU

### Technical Highlights 🎓

1. **Async Callback Bridge**: All stages use `GetAsyncCallback` to safely bridge NATS's async operations with Akka.Streams' synchronous handler model

2. **Backpressure Handling**: The subscribe source buffers messages when downstream is slow, respecting Akka.Streams' pull-based backpressure

3. **Resource Management**: All stages properly dispose NATS subscriptions using async disposal in PostStop

4. **Error Handling**: NATS exceptions (timeouts, disconnects) properly fail the stage and propagate downstream

5. **Ordering Guarantees**: Request flow sends one request at a time to maintain ordering

### Files Created 📁

- `NatsSubscribeSource.cs` - Source stage (316 lines)
- `NatsPublishSink.cs` - Sink stage (159 lines)
- `NatsRequestFlow.cs` - Flow stage (151 lines)
- `Nats.cs` - DSL helpers (135 lines)
- `Examples.cs` - Usage examples (178 lines)
- `README.md` - Complete documentation
- `SUMMARY.md` - This file!

### Dependencies 📦

- `Akka.Streams` (v1.5.55)
- `NATS.Net` (v2.5.3) - uses `NATS.Client.Core` namespace

### What's Next? 🚀

You can now:
1. Build the project: `dotnet build`
2. Use the stages in your Akka.Streams pipelines
3. Extend with additional patterns (e.g., Core.KeyValueStore, ObjectStore)
4. Add unit tests
5. Publish as a NuGet package!

---

Built with love, expert C# knowledge, and lots of kawaii energy~! (◕‿◕)♡

UwU ✨

