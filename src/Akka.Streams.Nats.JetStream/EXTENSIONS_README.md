# JetStream Extension Methods! ✨(ﾉ◕ヮ◕)ﾉ*:・ﾟ✧

Super convenient extension methods for chaining JetStream operations directly on Sources and Flows~! uwu

## Why Extension Methods? 🤔

Extension methods let you write more fluent, readable code by chaining operations:

```csharp
// Traditional DSL style (still totally works!) ✨
var flow = DSL.JsPublish(...);
var result = await Source.From(data).Via(flow).RunWith(...);

// Extension method style - more fluent! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧
var result = await Source.From(data)
    .JsPublish(...)
    .RunWith(...);
```

## Source Extensions

### JsPublish

Publish to a fixed subject directly from a Source~!

```csharp
using Akka.Streams.Nats.JetStream;  // Import for extension methods! ✨

public record Order(string Id, decimal Amount);

await Source.From(orders)
    .JsPublish(
        connection: natsConnection,
        subject: "orders.new",
        mapMsg: order => order,
        mapOutput: (order, ack) => ack.Seq,
        serializer: NatsJsonSerializer<Order>.Default
    )
    .RunForeach(seq => 
    {
        Console.WriteLine($"Published order with seq {seq}");
    }, materializer);
```

### JsPublishDynamic

Publish to dynamic subjects based on message content~!

```csharp
public record Event(string Type, string Data);

await Source.From(events)
    .JsPublishDynamic(
        connection: natsConnection,
        subjectSelector: evt => $"events.{evt.Type}",
        mapMsg: evt => evt,
        mapOutput: (evt, ack) => (evt.Type, ack.Seq),
        serializer: NatsJsonSerializer<Event>.Default
    )
    .RunForeach(result => 
    {
        Console.WriteLine($"Published {result.Type} with seq {result.Seq}");
    }, materializer);
```

## Flow Extensions

Chain JetStream operations on existing Flows~!

```csharp
var validationFlow = Flow.Create<Order>()
    .Where(order => order.Amount > 0);

await Source.From(orders)
    .Via(validationFlow)
    .JsPublish(  // Chain directly on the flow result! ✨
        connection: natsConnection,
        subject: "orders.validated",
        mapMsg: order => order,
        mapOutput: (order, ack) => ack.Seq
    )
    .RunWith(Sink.Ignore<ulong>(), materializer);
```

## Complex Chaining Example! 🎯✨

Build sophisticated pipelines with fluent chaining~!

```csharp
public record RawData(string Id, string Value);
public record ValidatedData(string Id, string Value, DateTime ValidatedAt);
public record PublishedResult(string Id, ulong Seq);

await Source.From(rawDataStream)
    .MapAsync(4, async data => 
    {
        // Async validation
        await ValidateAsync(data);
        return new ValidatedData(data.Id, data.Value, DateTime.UtcNow);
    })
    .JsPublish(  // Publish validated data! ✨
        connection: natsConnection,
        subject: "data.validated",
        mapMsg: validated => validated,
        mapOutput: (validated, ack) => 
            new PublishedResult(validated.Id, ack.Seq),
        serializer: NatsJsonSerializer<ValidatedData>.Default
    )
    .GroupedWithin(100, TimeSpan.FromSeconds(5))  // Batch results
    .RunForeach(batch => 
    {
        Console.WriteLine($"Published batch of {batch.Count} items!");
    }, materializer);
```

## Multi-Stage Publishing! 🚀

Publish to multiple streams in sequence~!

```csharp
public record Event(string Type, string Data);
public record EventWithSeq(Event Original, ulong PrimarySeq);

await Source.From(events)
    .JsPublish(  // First publish to primary stream
        connection: natsConnection,
        subject: "events.primary",
        mapMsg: evt => evt,
        mapOutput: (evt, ack) => new EventWithSeq(evt, ack.Seq)
    )
    .Where(result => result.Original.Type == "important")  // Filter
    .JsPublishDynamic(  // Then publish important ones to archive! ✨
        connection: natsConnection,
        subjectSelector: result => $"archive.{result.Original.Type}",
        mapMsg: result => result.Original,
        mapOutput: (result, ack) => 
            $"Event {result.Original.Type} archived: primary={result.PrimarySeq}, archive={ack.Seq}"
    )
    .RunForeach(msg => Console.WriteLine(msg), materializer);
```

## Error Handling with Extension Methods! (ง •̀_•́)ง

Chain error handling naturally~!

```csharp
using Akka.Streams.Supervision;

var decider = (Exception ex) => ex switch
{
    TimeoutException => Directive.Resume,
    _ => Directive.Stop
};

await Source.From(messages)
    .JsPublish(
        connection: natsConnection,
        subject: "messages",
        mapMsg: msg => msg,
        mapOutput: (msg, ack) => ack.Seq
    )
    .WithAttributes(ActorAttributes.CreateSupervisionStrategy(decider))
    .RunForeach(seq => Console.WriteLine($"Published: {seq}"), materializer);
```

## Combining with Other Operations! ✨

Extension methods work great with all Akka.Streams operations~!

```csharp
await Source.From(events)
    .Buffer(100, OverflowStrategy.Backpressure)  // Buffer
    .Throttle(10, TimeSpan.FromSeconds(1))       // Rate limit
    .JsPublish(                                   // Publish! ✨
        connection: natsConnection,
        subject: "events.throttled",
        mapMsg: evt => evt,
        mapOutput: (evt, ack) => ack.Seq
    )
    .Grouped(10)                                  // Batch confirmations
    .RunForeach(seqs => 
    {
        Console.WriteLine($"Batch published: {seqs.Count} messages");
    }, materializer);
```

## When to Use Extension Methods? 🤔

**Use Extension Methods when:**
- ✅ Building fluent pipelines with multiple operations
- ✅ You want more readable, chainable code
- ✅ Working with Sources directly

**Use DSL Static Methods when:**
- ✅ You need to reuse the same Flow in multiple places
- ✅ Building Flow components to compose later
- ✅ You prefer explicit separation of concerns

Both styles work perfectly - choose what feels best for your code! (◕‿◕)♡

## Tips & Tricks! 💡

### Type Inference

Sometimes you can omit type parameters and let C# infer them:

```csharp
// Explicit types
await source.JsPublish<Order, Order, ulong>(...);

// Let the compiler infer! ✨
await source.JsPublish(
    connection: natsConnection,
    subject: "orders",
    mapMsg: (Order o) => o,           // Type hint here
    mapOutput: (o, ack) => ack.Seq    // Inferred from mapMsg!
);
```

### Named Arguments

Use named arguments for clarity:

```csharp
await source.JsPublish(
    connection: natsConnection,
    subject: "events",
    mapMsg: evt => evt,
    mapOutput: (evt, ack) => ack.Seq,
    serializer: NatsJsonSerializer<Event>.Default,  // Optional params
    opts: new NatsJSPubOpts { Timeout = TimeSpan.FromSeconds(5) }
);
```

---

Happy streaming with extension methods, senpai~! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧

