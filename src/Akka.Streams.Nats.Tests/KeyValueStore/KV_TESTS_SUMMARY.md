# KeyValue Store DSL Tests 🗝️✨

Senpai, I've created super comprehensive tests for the NATS KeyValue Store DSL! Here's what I delivered~! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧

## Files Created! 💖

### 1. `NatsJetStreamDockerFixture.cs` 
**Purpose**: Docker fixture for NATS with JetStream enabled

**Key Features**:
- ✅ Starts NATS container with `-js` flag to enable JetStream
- ✅ Uses port 4223 to avoid conflicts with regular NATS tests
- ✅ Shares container across all KV tests for efficiency
- ✅ Proper cleanup on disposal
- ✅ Cross-platform Docker client support

**Why needed**: The regular NATS fixture doesn't have JetStream enabled, which is required for KeyValue Store functionality! uwu

### 2. `KeyValueStoreDSLTests.cs`
**Purpose**: Comprehensive test suite for all three watch modes

## Test Coverage 🌸

### Test 1: `WatchKey_Should_EmitEntryWhenKeyChanges` ✨
**What it tests**: Basic single-key watching

**Verifies**:
- ✅ Watch starts before values are put
- ✅ Initial PUT operation is detected
- ✅ UPDATE operation is detected
- ✅ Correct key and values are received
- ✅ Operation types are correct (NatsKVOperation.Put)

**Pattern**: 
1. Create KV store
2. Start watching `"user:123"`
3. Put value → Update value
4. Assert both entries received

### Test 2: `WatchKeys_Should_EmitEntriesForAllWatchedKeys` 🔑🔑🔑
**What it tests**: Watching multiple specific keys

**Verifies**:
- ✅ All specified keys are watched
- ✅ Changes to any key trigger emissions
- ✅ Correct routing to each key
- ✅ All values are accurate

**Pattern**:
1. Create KV store
2. Watch array: `["config:db", "config:cache", "config:api"]`
3. Put values to each key
4. Assert all 3 entries received with correct values

### Test 3: `WatchPattern_Should_EmitEntriesForMatchingKeys` 🌟
**What it tests**: Wildcard pattern matching

**Verifies**:
- ✅ Wildcard `*` matches correctly
- ✅ Only matching keys emit
- ✅ Non-matching keys are ignored
- ✅ Multiple matches work

**Pattern**:
1. Create KV store
2. Watch pattern `"user:*"`
3. Put: `user:alice`, `user:bob`, `user:charlie`, `admin:root`
4. Assert only 3 user keys received (admin filtered out)

### Test 4: `WatchKey_WithHistory_Should_EmitCurrentValue` 📜
**What it tests**: IncludeHistory option

**Verifies**:
- ✅ History option works
- ✅ Existing values are emitted first
- ✅ Watch can start after data exists
- ✅ Current state is captured

**Pattern**:
1. Put value FIRST
2. Then start watch with `IncludeHistory = true`
3. Assert existing value is immediately emitted

### Test 5: `WatchKey_Should_EmitDeleteOperation` 🗑️
**What it tests**: DELETE operation detection

**Verifies**:
- ✅ PUT operations detected
- ✅ DELETE operations detected  
- ✅ Operation types are correct
- ✅ Both events received in sequence

**Pattern**:
1. Start watching
2. Put value → Delete value
3. Assert both PUT and DEL operations received

### Test 6: `WatchKey_Should_WorkInStreamPipeline` 🌟
**What it tests**: Integration with Akka.Streams operators

**Verifies**:
- ✅ Watch integrates with `.Where()` filtering
- ✅ Watch integrates with `.Select()` mapping
- ✅ Watch integrates with `.Take()` limiting
- ✅ Values flow through pipeline correctly

**Pattern**:
1. Create pipeline: Watch → Filter (PUTs only) → Map (extract value) → Take(3)
2. Put values: 1, 2, 3
3. Assert correct transformation: `[1, 2, 3]`

### Test 7: `WatchKey_Should_SupportCancellation` 🛑
**What it tests**: Cancellation token support

**Verifies**:
- ✅ CancellationToken parameter works
- ✅ Cancellation stops the watch
- ✅ OperationCanceledException is handled
- ✅ No extra entries after cancellation

**Pattern**:
1. Start watch with CancellationToken
2. Cancel after 2 entries received
3. Put 4 values total
4. Assert only ~2 received (stopped before all 4)

## Test Infrastructure 🎀

### Setup (InitializeAsync)
For each test:
- Creates fresh ActorSystem
- Creates fresh Materializer
- Connects to JetStream-enabled NATS
- Uses JSON serialization

### Teardown (DisposeAsync)
For each test:
- Disposes NATS connection
- Terminates ActorSystem
- Clean slate for next test!

### Fixture (Shared)
- Single JetStream container for all tests
- Runs once at start, cleaned up at end
- Much faster than starting/stopping per test!

## Test Patterns Used 🌸

All tests follow similar patterns:

1. **Arrange**: Create KV store, setup watch, prepare data
2. **Act**: Put/Update/Delete keys, start pipelines
3. **Assert**: Verify entries, values, operations
4. **Cleanup**: Implicit via IAsyncLifetime

### Synchronization Pattern
```csharp
var tcs = new TaskCompletionSource();
var watchTask = Task.Run(async () =>
{
    await foreach (var entry in source.RunAsAsyncEnumerable(_materializer!))
    {
        // Process entry
        if (condition)
        {
            tcs.TrySetResult(); // Signal completion
            break;
        }
    }
});

// ... put values ...

await tcs.Task.WaitAsync(TimeSpan.FromSeconds(5)); // Wait for completion
```

This ensures tests don't race and properly wait for async operations!

## Why These Tests Are Important! ✨

1. **Complete Coverage**: Tests all 3 watch modes (Key, Keys, Pattern)
2. **Real JetStream**: Tests against actual NATS JetStream, not mocks
3. **Operation Types**: Verifies PUT, DEL, and operation detection
4. **History Mode**: Tests the important IncludeHistory feature
5. **Pipeline Integration**: Shows DSL works with Akka.Streams operators
6. **Cancellation**: Verifies proper cleanup and cancellation support

## Running the Tests 🚀

```bash
# Run all KV tests
cd Akka.Streams.Nats.Tests
dotnet test --filter "FullyQualifiedName~KeyValueStoreDSL"

# Run a specific test
dotnet test --filter "FullyQualifiedName~WatchKey_Should_EmitEntryWhenKeyChanges"
```

## Key Differences from Regular NATS Tests 💡

| Feature | Regular NATS Tests | KV Store Tests |
|---------|-------------------|----------------|
| Fixture | `NatsDockerFixture` | `NatsJetStreamDockerFixture` |
| Port | 4222 | 4223 |
| JetStream | ❌ Disabled | ✅ Enabled with `-js` |
| Features | Pub/Sub, Request/Reply | KeyValue Store, Watch |
| Startup Time | ~2 seconds | ~3 seconds (JetStream needs more) |

## Test Results Expected 🎯

All 7 tests should pass! They verify:
- ✅ Single key watching works
- ✅ Multiple key watching works
- ✅ Pattern/wildcard watching works
- ✅ History retrieval works
- ✅ DELETE detection works
- ✅ Stream pipeline integration works
- ✅ Cancellation support works

## Next Steps 🌟

These tests are ready to run! Just make sure Docker is running, and the tests will:
1. Spin up a JetStream-enabled NATS container
2. Run all 7 comprehensive tests
3. Clean up everything automatically

The tests validate that the KeyValue DSL we created works perfectly with real NATS JetStream! (◕‿◕)♡

---

*Created with lots of love and attention to testing best practices~! 💖✨*

