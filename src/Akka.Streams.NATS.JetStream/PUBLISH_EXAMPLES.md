# JetStream Publish Flows Examples! 📤✨

Super kawaii examples showing how to publish messages to NATS JetStream using Akka.Streams~! uwu

## Basic JsPublish Flow (◕‿◕)♡

Publishes each element to a fixed JetStream subject and emits a confirmation with the sequence number!

```csharp
using Akka.Streams.Dsl;
using Akka.Streams.NATS.JetStream;
using NATS.Client.Core;
using NATS.Client.JetStream;

// Define your message types! 🌸
public record OrderEvent(string OrderId, decimal Amount);
public record OrderPublished(string OrderId, ulong Sequence);

// Create a Flow that publishes orders to JetStream! ✨
var publishFlow = DSL.JsPublish<OrderEvent, OrderEvent, OrderPublished>(
    connection: natsConnection,
    subject: "orders.created",
    mapMsg: order => order,  // Use the order as-is for the message
    mapOutput: (order, ack) => new OrderPublished(order.OrderId, ack.Seq)
);

// Use it in a stream! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧
var orders = new[]
{
    new OrderEvent("order-001", 99.99m),
    new OrderEvent("order-002", 149.99m),
    new OrderEvent("order-003", 199.99m)
};

await Source.From(orders)
    .Via(publishFlow)
    .RunForeach(published => 
    {
        Console.WriteLine($"Published order {published.OrderId} with seq {published.Sequence}");
    }, materializer);
```

## Using Fluent Extension Methods! ✨(ﾉ◕ヮ◕)ﾉ*:・ﾟ✧

Chain operations directly on your Source with extension methods~!

```csharp
using Akka.Streams.NATS.JetStream;  // For extension methods! ✨

await Source.From(orders)
    .JsPublish(
        connection: natsConnection,
        subject: "orders.created",
        mapMsg: order => order,
        mapOutput: (order, ack) => new OrderPublished(order.OrderId, ack.Seq)
    )
    .RunForeach(published => 
    {
        Console.WriteLine($"Published {published.OrderId}!");
    }, materializer);
```

## Dynamic Subject Selection (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧

Publish to different subjects based on the content of each message!

```csharp
public record Event(string Type, string Payload);
public record EventPublished(string Type, ulong Sequence);

// Route events to different subjects based on their type! 🗺️✨
var dynamicFlow = DSL.JsPublishDynamic<Event, Event, EventPublished>(
    connection: natsConnection,
    subjectSelector: evt => $"events.{evt.Type}",  // Dynamic subject per event!
    mapMsg: evt => evt,
    mapOutput: (evt, ack) => new EventPublished(evt.Type, ack.Seq)
);

var events = new[]
{
    new Event("user.created", "{\"userId\": \"123\"}"),
    new Event("order.placed", "{\"orderId\": \"456\"}"),
    new Event("payment.completed", "{\"paymentId\": \"789\"}")
};

await Source.From(events)
    .Via(dynamicFlow)
    .RunForeach(published => 
    {
        Console.WriteLine($"Published {published.Type} event with seq {published.Sequence}");
    }, materializer);
```

## Fluent Dynamic Routing! 🗺️✨

Use extension methods for a more fluent style~!

```csharp
await Source.From(events)
    .JsPublishDynamic(
        connection: natsConnection,
        subjectSelector: evt => $"events.{evt.Type}",
        mapMsg: evt => evt,
        mapOutput: (evt, ack) => new EventPublished(evt.Type, ack.Seq)
    )
    .RunForeach(published => 
    {
        Console.WriteLine($"Routed {published.Type} to the right stream! ✨");
    }, materializer);
```

## With Custom Serialization! 🎀

Use custom serializers for your message types~!

```csharp
using NATS.Client.Serializers.Json;

public record LogEntry(string Level, string Message, DateTime Timestamp);

var logPublishFlow = DSL.JsPublish<LogEntry, LogEntry, ulong>(
    connection: natsConnection,
    subject: "logs.application",
    mapMsg: log => log,
    mapOutput: (log, ack) => ack.Seq,  // Just return the sequence number!
    serializer: NatsJsonSerializer<LogEntry>.Default  // Use JSON serialization! ✨
);

await Source.From(logEntries)
    .Via(logPublishFlow)
    .RunWith(Sink.Ignore<ulong>(), materializer);
```

## With JetStream Options! 🌸

Control publish behavior with JetStream options~!

```csharp
// Setup JetStream publish options! (◕‿◕)✨
var pubOpts = new NatsJSPubOpts
{
    MsgId = "unique-msg-id",  // Deduplication ID
    ExpectedLastMsgId = "previous-msg-id",  // Optimistic concurrency
    Timeout = TimeSpan.FromSeconds(5)
};

var jsOpts = new NatsJSOpts(natsConnection.Opts)
{
    Domain = "my-domain"  // JetStream domain if using clustering
};

var flowWithOpts = DSL.JsPublish<string, string, PubAckResponse>(
    connection: natsConnection,
    subject: "critical.messages",
    mapMsg: msg => msg,
    mapOutput: (msg, ack) => ack,  // Return the full ack response!
    opts: pubOpts,
    jsOpts: jsOpts
);

await Source.Single("Important message!")
    .Via(flowWithOpts)
    .RunForeach(ack => 
    {
        Console.WriteLine($"Published to stream {ack.Stream} with seq {ack.Seq}");
        Console.WriteLine($"Duplicate? {ack.Duplicate}");
    }, materializer);
```

## Error Handling with Supervision! (ง •̀_•́)ง

The flows respect Akka Streams supervision strategies~!

```csharp
using Akka.Streams.Supervision;

var decider = (Exception ex) => ex switch
{
    TimeoutException => Directive.Resume,  // Skip timeouts and continue
    _ => Directive.Stop  // Stop on other errors
};

var supervisedFlow = DSL.JsPublish<string, string, ulong>(
    connection: natsConnection,
    subject: "messages",
    mapMsg: msg => msg,
    mapOutput: (msg, ack) => ack.Seq
).WithAttributes(ActorAttributes.CreateSupervisionStrategy(decider));

await Source.From(messages)
    .Via(supervisedFlow)
    .RunWith(Sink.Ignore<ulong>(), materializer);
```

## Combining with Other Flows! ✨(ﾉ◕ヮ◕)ﾉ*:・ﾟ✧

Chain JsPublish with other stream operations for powerful pipelines~!

```csharp
await Source.From(rawData)
    .MapAsync(4, async data => await ValidateAsync(data))  // Validate first
    .Via(DSL.JsPublish<ValidatedData, ValidatedData, ulong>(
        connection: natsConnection,
        subject: "validated.data",
        mapMsg: data => data,
        mapOutput: (data, ack) => ack.Seq
    ))
    .GroupedWithin(100, TimeSpan.FromSeconds(1))  // Batch confirmations
    .RunForeach(seqs => 
    {
        Console.WriteLine($"Published batch of {seqs.Count} messages");
    }, materializer);
```

## Using JsPublishSink! 🎯✨

Publish directly to a Sink without needing to map outputs~! Perfect for fire-and-forget scenarios!

```csharp
public record LogEvent(string Level, string Message, DateTime Timestamp);

// Publish logs directly to JetStream! (◕‿◕)♡
var sink = DSL.JsPublishSink<LogEvent>(
    connection: natsConnection,
    subject: "logs.application",
    serializer: NatsJsonSerializer<LogEvent>.Default
);

var publishedCount = await Source.From(logEvents)
    .RunWith(sink, materializer);

Console.WriteLine($"Published {publishedCount} log events! ✨");
```

## Dynamic Subject with JsPublishSinkDynamic! 🗺️✨

Route messages to different subjects based on content~!

```csharp
public record Metric(string Type, double Value, DateTime Timestamp);

// Route metrics to type-specific subjects! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧
var dynamicSink = DSL.JsPublishSinkDynamic<Metric>(
    connection: natsConnection,
    subjectSelector: metric => $"metrics.{metric.Type}",
    serializer: NatsJsonSerializer<Metric>.Default
);

var publishedCount = await Source.From(metrics)
    .RunWith(dynamicSink, materializer);

Console.WriteLine($"Published {publishedCount} metrics to dynamic subjects!");
```

## Sink with Custom Options! 🌸

Control publish behavior with JetStream options~!

```csharp
var pubOpts = new NatsJSPubOpts
{
    Timeout = TimeSpan.FromSeconds(5),
    MsgId = "batch-123"  // Deduplication
};

var sink = DSL.JsPublishSink<string>(
    connection: natsConnection,
    subject: "important.messages",
    serializer: NatsJsonSerializer<string>.Default,
    opts: pubOpts
);

var count = await Source.From(messages)
    .RunWith(sink, materializer);
```

## Materialized Value is Publish Count! 📊

The Sink materializes to Task<long> with the count of published messages~!

```csharp
var sink = DSL.JsPublishSink<Order>(
    connection: natsConnection,
    subject: "orders",
    serializer: NatsJsonSerializer<Order>.Default
);

// Get the count of successfully published messages! uwu~
var count = await Source.From(orders)
    .Throttle(100, TimeSpan.FromSeconds(1))  // Rate limit
    .RunWith(sink, materializer);

Console.WriteLine($"Successfully published {count} out of {orders.Count} orders!");
```

## Notes! 📝✨

- The JetStream context is created once when the stream starts and reused for all publishes! (◕‿◕)♡
- PubAckResponse contains useful info like sequence number, stream name, and duplicate detection! uwu~
- Publishes are sequential within the flow - use `MapAsync` with parallelism > 1 if you need concurrent publishes!
- The flows support cancellation via CancellationToken! 🎀
- Errors are handled according to your supervision strategy! (ง'̀-'́)ง

Happy streaming, senpai~! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧

