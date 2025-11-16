# NATS KeyValue Store DSL for Akka.Streams 🗝️✨

Senpai, I've created a super kawaii DSL for watching NATS KeyValue Store keys with Akka.Streams! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧

## What I Created! 💖

### Files Created ✨

1. **`NatsKV.cs`** - The main DSL with three Source factories:
   - `WatchKey<T>()` - Watch a single key
   - `WatchKeys<T>()` - Watch multiple specific keys
   - `WatchPattern<T>()` - Watch keys matching a wildcard pattern

2. **`Examples.cs`** - Comprehensive examples showing real-world usage patterns!

## API Overview 🌸

### 1. WatchKey - Single Key Watching

```csharp
var source = DSL.WatchKey<UserSettings>(
    connection,
    storeName: "user-settings",
    key: "user:12345");

await source.RunForeach(entry => 
{
    Console.WriteLine($"User settings changed!");
    Console.WriteLine($"  Theme: {entry.Value?.Theme}");
    Console.WriteLine($"  Operation: {entry.Operation}");
}, materializer);
```

**Parameters**:
- `connection` - INatsConnection (required)
- `storeName` - Name of the KV store (required)
- `key` - Single key to watch (required)
- `serializer` - Optional custom serializer
- `watchOpts` - Optional watch options (history, etc.)
- `jsOpts` - Optional JetStream options
- `kvOpts` - Optional KV store options

### 2. WatchKeys - Multiple Keys

```csharp
var keys = new[] 
{ 
    "config:database", 
    "config:cache", 
    "config:api" 
};

var source = DSL.WatchKeys<ConfigValue>(
    connection,
    storeName: "app-config",
    keys: keys);

await source.RunForeach(entry =>
{
    Console.WriteLine($"Config changed: {entry.Key}");
    ReloadConfig(entry.Key, entry.Value);
}, materializer);
```

**Use Cases**:
- Watch related configuration keys
- Monitor a specific set of important keys
- Track changes to multiple user sessions

### 3. WatchPattern - Wildcard Watching

```csharp
// Watch all users
var source = DSL.WatchPattern<UserSettings>(
    connection,
    storeName: "user-settings",
    keyPattern: "user:*");

// Watch entire config namespace
var source2 = DSL.WatchPattern<Config>(
    connection,
    storeName: "config",
    keyPattern: "app.prod.>");
```

**Wildcards**:
- `*` - Matches exactly one token (e.g., `user:*` matches `user:123`)
- `>` - Matches one or more tokens (e.g., `app.>` matches `app.prod.db`)

## Implementation Details 🎀

### Uses UnfoldResourceAsync Pattern

Just like the Subscribe DSL, this uses `Source.UnfoldResourceAsync` for proper lifecycle management:

```csharp
Source.UnfoldResourceAsync<NatsKVEntry<T>, (INatsKVStore, IAsyncEnumerator<NatsKVEntry<T>>)>(
    create: async () =>
    {
        // Set up JetStream context
        // Get KV store
        // Start watching
        // Return (store, enumerator)
    },
    read: async state =>
    {
        // Pull next entry from watcher
        // Return Option.Create(entry) or Option.None
    },
    close: async state =>
    {
        // Dispose enumerator
        // Return Done.Instance
    });
```

**Benefits**:
- ✅ Automatic resource cleanup
- ✅ Proper backpressure handling
- ✅ Clean separation of lifecycle phases
- ✅ No manual task management needed!

### What Gets Watched? 👀

The watcher emits `NatsKVEntry<T>` which contains:
- `Key` - The key that changed
- `Value` - The new value (deserialized to `T`)
- `Operation` - PUT, DEL, or PURGE
- `Revision` - The revision number
- `Created` - When the entry was created
- `Delta` - The delta since last update

## Example Use Cases! ✨

### 1. Real-time Configuration Updates

```csharp
DSL.WatchKey<DatabaseConfig>(conn, "config", "database")
    .RunForeach(entry => {
        // Hot-reload database config!
        UpdateDatabasePool(entry.Value);
    }, mat);
```

### 2. User Session Monitoring

```csharp
DSL.WatchPattern<Session>(conn, "sessions", "session:*")
    .Where(e => e.Operation == NatsKVOperation.Del)
    .RunForeach(entry => {
        // Session expired! Clean up resources
        CleanupSession(entry.Key);
    }, mat);
```

### 3. Feature Flag Updates

```csharp
DSL.WatchKeys<bool>(conn, "flags", featureFlagKeys)
    .RunForeach(entry => {
        // Update feature flag cache
        FeatureFlags.Update(entry.Key, entry.Value);
    }, mat);
```

### 4. Batch Config Updates

```csharp
DSL.WatchPattern<Config>(conn, "config", "app.prod.>")
    .Where(e => e.Operation != NatsKVOperation.Del)
    .GroupedWithin(10, TimeSpan.FromSeconds(5))
    .RunForeach(batch => {
        // Apply config changes in batches!
        ApplyConfigBatch(batch);
    }, mat);
```

### 5. Initial State + Live Updates

```csharp
var watchOpts = new NatsKVWatchOpts 
{ 
    IncludeHistory = true  // Get current value first!
};

DSL.WatchKey<Settings>(conn, "settings", "app", watchOpts: watchOpts)
    .RunForeach(entry => {
        // First emission = current value
        // Subsequent emissions = live updates
        UpdateSettings(entry.Value);
    }, mat);
```

## Comparison with Your Examples 🎯

Your examples:
```csharp
public static async ValueTask<IAsyncEnumerable<NatsKVEntry<T>>> Example<T>(...)
{
    var jsOpts = opts == null ? new NatsJSOpts(natsConnection.Opts) : opts;
    var jsContext = new NatsJSContext(natsConnection, jsOpts);
    var kvContext = kvOpts == null ? new NatsKVContext(jsContext) : new NatsKVContext(jsContext, kvOpts);
    var store = await kvContext.GetStoreAsync(storeName, cancellationToken);
    return store.WatchAsync(keyName, natsSerializer, watchOptions, cancellationToken: cancellationToken);
}
```

My DSL does the exact same thing but:
- ✅ Returns an Akka.Streams `Source` (composable!)
- ✅ Handles resource lifecycle automatically
- ✅ Integrates with Akka.Streams operators (Filter, GroupedWithin, etc.)
- ✅ Proper backpressure support
- ✅ Clean shutdown when stream completes

## Why UnfoldResourceAsync is Perfect Here! (◕‿◕)♡

1. **Resource Creation** - Sets up JetStream context and KV store
2. **Async Streaming** - Pulls entries from the async enumerator
3. **Clean Disposal** - Automatically disposes enumerator when stream completes
4. **No GraphStage Needed** - Much simpler than writing custom GraphStage!
5. **Backpressure** - Built-in backpressure handling

## Testing Ideas 🧪

If you want to add tests, here are some scenarios:
1. Watch a key and verify entries are received
2. Watch multiple keys and verify all emit
3. Test with IncludeHistory to get initial state
4. Test filtering by Operation (PUT vs DEL)
5. Test pattern matching with wildcards
6. Test cleanup when stream completes

## What's Next? 🌟

This gives you reactive KeyValue Store watching! You can now:
- Build real-time configuration systems
- Monitor user sessions reactively
- Implement feature flags with live updates
- Create audit trails from KV changes
- Combine with PublishFlow to propagate changes!

All with the power of Akka.Streams backpressure and composition! uwu ✨

---

*Created with lots of love and understanding of NATS KV patterns~! 💖*

