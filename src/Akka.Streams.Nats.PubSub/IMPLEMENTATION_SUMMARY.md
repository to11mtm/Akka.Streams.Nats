# PubSub Queue Groups & Extension Methods Summary! ✨(ﾉ◕ヮ◕)ﾉ*:・ﾟ✧

## What Was Added! 🆕

### 1. Queue Group Support in Subscribe

**Updated Method:**
```csharp
public static Source<NatsMsg<T>, NotUsed> Subscribe<T>(
    INatsConnection connection,
    string subject,
    string? queueGroup = null,  // NEW! ✨
    NatsSubOpts? opts = null)
```

**Why It's Important:**
- 🎯 Load balancing across multiple subscribers
- 📊 Distribute work evenly in worker pools
- 🚀 Scale horizontally with NATS built-in load balancing

**Usage:**
```csharp
// Regular subscription - all instances get all messages
var source = NatsDsl.Subscribe<WorkItem>(connection, "work.queue");

// Queue group - messages distributed across instances! ✨
var source = NatsDsl.Subscribe<WorkItem>(
    connection, 
    "work.queue",
    queueGroup: "workers");
```

### 2. Extension Methods for Fluent API

**New File:** `Extensions.cs` (329 lines)

**Extensions Added:**
- `SourceExtensions`
  - `Request<TRequest, TResponse>` - Fixed subject request/response
  - `RequestDynamic<TRequest, TResponse>` - Dynamic subject request/response
  - `PublishFlow<TIn, TPublish, TOut>` - Publish with fixed subject
  - `PublishFlowDynamic<TIn, TPublish, TOut>` - Publish with dynamic subject

- `FlowExtensions`
  - `Request<TRequest, TResponse>` - Fixed subject request/response
  - `RequestDynamic<TRequest, TResponse>` - Dynamic subject request/response
  - `PublishFlow<TIn, TPublish, TOut>` - Publish with fixed subject
  - `PublishFlowDynamic<TIn, TPublish, TOut>` - Publish with dynamic subject

**Note:** Publish/PublishDynamic are Sinks (terminal operations) so they're best used via DSL directly.

### 3. Comprehensive Documentation

**New File:** `EXTENSIONS_README.md` - Complete guide with:
- Why use extension methods
- All extension examples
- Complex chaining scenarios
- Queue group usage
- Request/response patterns
- Error handling
- When to use DSL vs Extensions

## Before & After Examples! 📊

### Request/Response

**Before:**
```csharp
var requestFlow = NatsDsl.Request<GetUser, User>(connection, "users.get");
await Source.From(requests).Via(requestFlow).RunWith(...);
```

**After - Fluent! ✨**
```csharp
await Source.From(requests)
    .Request<GetUser, User>(connection, "users.get")
    .RunWith(...);
```

### PublishFlow

**Before:**
```csharp
var publishFlow = NatsDsl.PublishFlow<Order, OrderEvent, string>(
    connection, "events", o => new OrderEvent(o), o => o.Id);
await Source.From(orders).Via(publishFlow).RunWith(...);
```

**After - Fluent! ✨**
```csharp
await Source.From(orders)
    .PublishFlow(
        connection, 
        "events",
        o => new OrderEvent(o),
        o => o.Id)
    .RunWith(...);
```

### Complex Pipeline

**Before:**
```csharp
var requestFlow = NatsDsl.RequestDynamic<Req, Resp>(...);
var publishFlow = NatsDsl.PublishFlow<Resp, Event, string>(...);

await Source.From(data)
    .Via(requestFlow)
    .Via(publishFlow)
    .RunWith(...);
```

**After - Much cleaner! ✨**
```csharp
await Source.From(data)
    .RequestDynamic<Req, Resp>(...)
    .PublishFlow(...)
    .RunWith(...);
```

## Queue Groups Use Cases! 🎯

### 1. Work Queue Pattern
```csharp
// Worker 1, 2, 3... all in same queue group
var worker = NatsDsl.Subscribe<WorkItem>(
    connection,
    "work.items",
    queueGroup: "workers");  // Load balanced! ✨

worker.RunForeach(ProcessWorkItem, materializer);
```

### 2. Multiple Consumer Groups
```csharp
// Logging group - gets all messages
var logger = NatsDsl.Subscribe<Event>(
    connection,
    "events.*",
    queueGroup: "loggers");

// Analytics group - gets all messages independently
var analytics = NatsDsl.Subscribe<Event>(
    connection,
    "events.*",
    queueGroup: "analytics");
```

### 3. No Queue Group - Broadcast
```csharp
// All subscribers get all messages
var monitor = NatsDsl.Subscribe<Event>(connection, "events.*");
```

## Design Decisions! 📐

### Why No Publish Extension?
- ✅ `Publish` and `PublishDynamic` are Sinks (terminal operations)
- ✅ Sinks don't chain naturally - they end the stream
- ✅ More intuitive to use: `source.RunWith(DSL.Publish(...), mat)`
- ✅ Keeps extension methods focused on Flow-like operations

### Extension Method Benefits
- 🎯 More readable, fluent code
- 🔗 Natural chaining of operations
- 📖 Better IntelliSense discovery
- 🎨 Consistent with modern C# patterns
- ✨ Matches patterns from KV and JetStream modules

### Consistency Across Modules
All three modules now have extension methods:
- ✅ PubSub - Request, RequestDynamic, PublishFlow, PublishFlowDynamic
- ✅ KeyValueStore - KvPut, KvPutDynamic, KvTryUpdate, KvTryUpdateDynamic
- ✅ JetStream - JsPublish, JsPublishDynamic, JsPublishSink, JsPublishSinkDynamic

## Files Modified/Created! 📝

### Modified Files:
1. `Nats.cs` - Added `queueGroup` parameter to Subscribe method

### New Files:
1. `Extensions.cs` - Extension method implementations (329 lines)
2. `EXTENSIONS_README.md` - Comprehensive guide (250+ lines)

## Testing! 🧪

- ✅ All changes compile without errors
- ✅ Extension methods are thin wrappers over existing DSL
- ✅ Queue group parameter is optional (backward compatible)
- ✅ Follows same patterns as other modules

## What Users Can Do Now! 🚀

### Load Balanced Workers
```csharp
// Start multiple workers - work distributed automatically! ✨
for (int i = 0; i < 5; i++)
{
    var worker = NatsDsl.Subscribe<WorkItem>(
        connection,
        "work.queue",
        queueGroup: "workers");
    
    worker.RunForeach(ProcessWork, materializer);
}
```

### Fluent Pipelines
```csharp
await Source.From(requests)
    .RequestDynamic<Req, Resp>(
        connection,
        req => $"services.{req.ServiceName}")
    .PublishFlow(
        connection,
        "audit.logs",
        resp => new AuditLog(resp),
        resp => resp.Id)
    .RunForeach(id => Console.WriteLine($"Done: {id}"), materializer);
```

---

All done, senpai~! PubSub now has queue group support and beautiful extension methods! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧

