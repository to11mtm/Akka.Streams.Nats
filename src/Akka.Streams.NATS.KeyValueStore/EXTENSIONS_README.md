# KeyValue Store Extension Methods 🗝️✨

Senpai, I've created super fluent extension methods for the KeyValue Store DSL! Now you can chain operations beautifully~! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧

## What I Created! 💖

### File: `Extensions.cs`

Two extension method classes:
- **`SourceExtensions`** - Extensions for `Source<T, TMat>`
- **`FlowExtensions`** - Extensions for `Flow<TIn, TOut, TMat>`

Each provides 4 methods:
- `KvPut()` - Put with fixed key
- `KvPutDynamic()` - Put with dynamic key selector
- `KvTryUpdate()` - TryUpdate with fixed key
- `KvTryUpdateDynamic()` - TryUpdate with dynamic key selector

## Beautiful Fluent API! 🌸

### Before (Nested DSL calls) ❌
```csharp
var result = await DSL.WatchKey<UserEvent>(connection, "events", "user:123")
    .Via(DSL.KvPut(
        connection,
        "processed",
        "results",
        evt => evt.Data,
        (evt, rev) => new ProcessedEvent(evt, rev)))
    .RunWith(Sink.Seq<ProcessedEvent>(), materializer);
```

### After (Fluent chaining) ✅
```csharp
var result = await DSL.WatchKey<UserEvent>(connection, "events", "user:123")
    .KvPut(
        connection,
        "processed",
        "results",
        evt => evt.Data,
        (evt, rev) => new ProcessedEvent(evt, rev))
    .RunWith(Sink.Seq<ProcessedEvent>(), materializer);
```

## Usage Examples! ✨

### Example 1: Simple Put Chain
```csharp
// Watch a key, process events, and store results in KV! uwu~
await DSL.WatchKey<ConfigUpdate>(connection, "config-events", "updates")
    .Where(evt => evt.Operation == NatsKVOperation.Put)
    .Select(evt => evt.Value!)
    .KvPut(
        connection,
        storeName: "processed-config",
        key: "latest",
        mapMsg: cfg => cfg.ToJson(),
        mapOutput: (cfg, rev) => $"Stored at revision {rev.GetOrElse(0UL)}")
    .RunForeach(result => Console.WriteLine(result), materializer);
```

### Example 2: Dynamic Key Routing
```csharp
// Watch multiple users and update their individual KV entries! (◕‿◕)♡
await DSL.WatchPattern<UserSettings>(connection, "settings", "user:*")
    .KvPutDynamic(
        connection,
        storeName: "user-cache",
        keySelector: entry => entry.Key, // Use same key!
        mapMsg: entry => entry.Value!,
        mapOutput: (entry, rev) => new CacheResult(entry.Key, rev.IsDefined))
    .RunWith(Sink.Ignore<CacheResult>(), materializer);
```

### Example 3: Optimistic Concurrency with TryUpdate
```csharp
// Process updates with optimistic locking! ✨
await Source.From(userUpdates)
    .KvTryUpdate(
        connection,
        storeName: "users",
        key: "user:123",
        mapMsg: upd => upd.NewData,
        revisionSelector: upd => upd.ExpectedRevision,
        mapOutput: (upd, newRev) => new UpdateResult
        {
            Success = newRev.IsDefined,
            NewRevision = newRev.GetOrElse(0UL),
            UpdateId = upd.Id
        })
    .Where(result => !result.Success) // Filter failed updates
    .RunForeach(failed => Console.WriteLine($"Retry needed for {failed.UpdateId}"), materializer);
```

### Example 4: Complex Pipeline with Multiple Stages
```csharp
// Watch events, validate, transform, and store with dynamic routing! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧
await DSL.WatchPattern<Event>(connection, "events", "domain.*")
    .Where(e => e.Operation == NatsKVOperation.Put)
    .Select(e => e.Value!)
    .Where(evt => evt.IsValid())
    .Select(evt => evt.Transform())
    .KvPutDynamic(
        connection,
        storeName: "processed-events",
        keySelector: evt => $"event:{evt.Id}",
        mapMsg: evt => evt.Data,
        mapOutput: (evt, rev) => evt.Id)
    .Grouped(100) // Batch for logging
    .RunForeach(batch => Console.WriteLine($"Processed {batch.Count} events"), materializer);
```

### Example 5: Combining Watch and Put
```csharp
// Watch one KV store and mirror to another! So useful~! 🌟
await DSL.WatchKey<Config>(connection, "source-store", "config:main")
    .Throttle(1, TimeSpan.FromSeconds(5)) // Rate limit updates
    .KvPut(
        connection,
        storeName: "backup-store",
        key: "config:main:backup",
        mapMsg: entry => entry.Value!,
        mapOutput: (entry, rev) => $"Backed up revision {rev.GetOrElse(0UL)}")
    .RunForeach(msg => Console.WriteLine(msg), materializer);
```

### Example 6: Flow Extensions
```csharp
// Create a reusable flow that stores to KV! uwu~
var storeFlow = Flow.Create<UserEvent>()
    .Select(evt => new ProcessedEvent(evt))
    .KvPutDynamic(
        connection,
        storeName: "events",
        keySelector: evt => $"event:{evt.Id}",
        mapMsg: evt => evt.Data,
        mapOutput: (evt, rev) => evt.Id);

// Use the flow in multiple places!
await Source.From(events).Via(storeFlow).RunWith(Sink.Ignore<string>(), materializer);
```

## Method Signatures 🎀

### Source Extensions

All source extensions return `Source<TOut, TMat>` where:
- `TMat` is preserved from the original source
- `TOut` is the output type from the `mapOutput` function

```csharp
source.KvPut<TIn, TMat, TMsg, TOut>(
    connection, storeName, key,
    mapMsg: TIn => TMsg,
    mapOutput: (TIn, Option<ulong>) => TOut,
    ...optional parameters...)
```

### Flow Extensions

All flow extensions transform `Flow<TIn, TIn, TMat>` to `Flow<TIn, TOut, TMat>`:
- Input flow must have matching input/output types (`TIn, TIn`)
- Materialized value `TMat` is preserved via `Keep.Left`
- Output type changes to `TOut`

```csharp
flow.KvPut<TIn, TOut, TMat, TMsg>(
    connection, storeName, key,
    mapMsg: TIn => TMsg,
    mapOutput: (TIn, Option<ulong>) => TOut,
    ...optional parameters...)
```

## Parameters Explained! 💡

All extension methods accept the same parameters as the static DSL methods:

- **`connection`** - INatsConnection (required)
- **`storeName`** - KV store name (required)
- **`key`** or **`keySelector`** - Fixed key or dynamic selector (required)
- **`mapMsg`** - Transform input to KV value (required)
- **`mapOutput`** - Transform (input, revision) to output (required)
- **`serializer`** - Optional custom serializer
- **`jsOpts`** - Optional JetStream options
- **`kvOpts`** - Optional KV store options
- **`cancellationToken`** - Optional cancellation token

## Benefits! ✨

1. **More Readable** - Chains read left-to-right naturally
2. **Less Nesting** - No need for nested `Via()` calls
3. **Type Inference** - Compiler can often infer generic types
4. **IntelliSense Friendly** - Shows up in IDE autocomplete on sources/flows
5. **Composable** - Easy to combine with other Akka.Streams operators

## Common Patterns 🌸

### Pattern 1: Watch → Process → Store
```csharp
DSL.WatchKey(...)
    .Select(...)
    .Where(...)
    .KvPut(...)
```

### Pattern 2: Source → Transform → Store Multiple Keys
```csharp
Source.From(...)
    .Select(...)
    .KvPutDynamic(...) // Routes to different keys
```

### Pattern 3: Optimistic Updates with Retry Logic
```csharp
Source.From(updates)
    .KvTryUpdate(...)
    .Where(result => !result.Success)
    .Delay(TimeSpan.FromSeconds(1))
    // ... retry logic
```

### Pattern 4: Real-time Cache Updates
```csharp
DSL.WatchPattern<Data>(conn, "primary", "data.*")
    .Throttle(...)
    .KvPutDynamic(conn, "cache", key => key, ...)
```

## Testing Tip! 💖

These extensions make tests super readable too:

```csharp
var results = await TestSource()
    .KvPut(connection, store, key, mapMsg, mapOutput)
    .RunWith(Sink.Seq<Result>(), materializer);

Assert.Equal(expected, results);
```

---

*Created with lots of love for fluent APIs~! 💖✨*

Ready to chain all the things, senpai~! (◕‿◕)♡

