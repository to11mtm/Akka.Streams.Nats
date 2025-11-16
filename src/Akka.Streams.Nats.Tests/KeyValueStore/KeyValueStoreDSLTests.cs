using System.Threading.Channels;
using Akka.Actor;
using Akka.Streams.Dsl;
using Akka.Streams.NATS.KeyValueStore;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.KeyValueStore;
using NATS.Client.Serializers.Json;

namespace Akka.Streams.Nats.Tests.KeyValueStore;

/// <summary>
/// Super comprehensive tests for the KeyValue Store DSL~! 🗝️✨
/// These tests verify that all watch modes work correctly with a real NATS JetStream server! uwu
/// </summary>
/// <remarks>
/// CopilotNotes: Uses IClassFixture to share the Docker JetStream instance across all tests.
/// Each test gets a fresh ActorSystem, materializer, and connection. Tests create KV stores,
/// put values, and verify the watch DSL emits the correct entries.
/// </remarks>
public class KeyValueStoreDSLTests : IClassFixture<NatsJetStreamDockerFixture>, IAsyncLifetime
{
    private readonly NatsJetStreamDockerFixture _fixture;
    private ActorSystem? _system;
    private ActorMaterializer? _materializer;
    private NatsConnection? _connection;

    public KeyValueStoreDSLTests(NatsJetStreamDockerFixture fixture)
    {
        _fixture = fixture;
    }

    /// <summary>
    /// Set up our Akka.Streams infrastructure before each test! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧
    /// </summary>
    public async Task InitializeAsync()
    {
        _system = ActorSystem.Create("KVTestSystem");
        _materializer = _system.Materializer();
        
        // Connect to our dockerized NATS server with JSON serialization~! 📬✨
        _connection = new NatsConnection(new NatsOpts 
        { 
            Url = _fixture.NatsUrl,
            SerializerRegistry = NatsJsonSerializerRegistry.Default
        });
        await _connection.ConnectAsync();
    }

    /// <summary>
    /// Clean up after each test! Keep things tidy~! 🧹✨
    /// </summary>
    public async Task DisposeAsync()
    {
        if (_connection != null)
        {
            await _connection.DisposeAsync();
        }
        
        if (_system != null)
        {
            await _system.Terminate();
        }
    }

    /// <summary>
    /// Test WatchKey - watch a single key and receive updates~! 🔑✨
    /// </summary>
    [Fact]
    public async Task WatchKey_Should_EmitEntryWhenKeyChanges()
    {
        // Arrange - Create a KV store and set up the watch! uwu~
        const string storeName = "test-watch-key";
        const string key = "user_123";
        
        var js = new NatsJSContext(_connection!);
        var kv = new NatsKVContext(js);
        var store = await kv.CreateStoreAsync(new NatsKVConfig(storeName));

        var receivedEntries = new List<NatsKVEntry<string>>();
        var tcs = new TaskCompletionSource();

        // Act - Start watching BEFORE we put the value! (◕‿◕)♡
        var source = NatsKVDsl.WatchKey<string>(_connection!, storeName, key);
        
        var watchTask = Task.Run(async () =>
        {
            await foreach (var entry in source.RunAsAsyncEnumerable(_materializer!))
            {
                receivedEntries.Add(entry);
                if (receivedEntries.Count >= 2) // Initial put + update
                {
                    tcs.TrySetResult();
                    break;
                }
            }
        });

        // Give the watch a moment to establish! uwu
        await Task.Delay(300);

        // Put a value and then update it! ✨
        await store.PutAsync(key, "initial-value");
        await Task.Delay(200);
        await store.PutAsync(key, "updated-value");

        // Wait for entries to be received! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧
        await tcs.Task.WaitAsync(TimeSpan.FromSeconds(5));

        // Assert - Check we got the entries! uwu~
        Assert.True(receivedEntries.Count >= 2);
        Assert.Equal(key, receivedEntries[0].Key);
        Assert.Equal("initial-value", receivedEntries[0].Value);
        Assert.Equal("updated-value", receivedEntries[1].Value);
        Assert.Equal(NatsKVOperation.Put, receivedEntries[0].Operation);
    }

    /// <summary>
    /// Test WatchKeys - watch multiple specific keys~! 🔑🔑🔑
    /// </summary>
    [Fact]
    public async Task WatchKeys_Should_EmitEntriesForAllWatchedKeys()
    {
        // Arrange - Create a KV store with multiple keys! 🌸
        const string storeName = "test-watch-keys";
        var keys = new[] { "config__db", "config__cache", "config__api" };
        
        var js = new NatsJSContext(_connection!);
        var kv = new NatsKVContext(js);
        var store = await kv.CreateStoreAsync(new NatsKVConfig(storeName));

        var receivedEntries = new List<NatsKVEntry<string>>();
        var tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        // Act - Start watching multiple keys! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧
        var source = NatsKVDsl.WatchKeys<string>(_connection!, storeName, keys);
        
        var watchTask = Task.Run(async () =>
        {
            await foreach (var entry in source
                               .ToMaterialized(
                                   Sink.ChannelReader<NatsKVEntry<string>>(20, false, BoundedChannelFullMode.Wait),
                                   Keep.Right).Run(_materializer!).ReadAllAsync())
            {
                receivedEntries.Add(entry);
                if (receivedEntries.Count >= 3) // One for each key
                {
                    tcs.TrySetResult();
                    break;
                }
            }
        });

        await Task.Delay(300);

        // Put values to all watched keys! ✨
        await store.PutAsync("config__db", "postgres://localhost");
        await Task.Delay(100);
        await store.PutAsync("config__cache", "redis://localhost");
        await Task.Delay(100);
        await store.PutAsync("config__api", "https://api.example.com");

        await tcs.Task.WaitAsync(TimeSpan.FromSeconds(5));

        // Assert - All keys should have emitted! uwu~
        Assert.Equal(3, receivedEntries.Count);
        Assert.Contains(receivedEntries, e => e.Key == "config__db" && e.Value == "postgres://localhost");
        Assert.Contains(receivedEntries, e => e.Key == "config__cache" && e.Value == "redis://localhost");
        Assert.Contains(receivedEntries, e => e.Key == "config__api" && e.Value == "https://api.example.com");
    }

    /// <summary>
    /// Test WatchPattern - watch keys matching a wildcard pattern~! 🌟✨
    /// </summary>
    [Fact]
    public async Task WatchPattern_Should_EmitEntriesForMatchingKeys()
    {
        // Arrange - Create a KV store and use wildcard watching! uwu~
        const string storeName = "test-watch-pattern";
        const string pattern = "user.*";
        
        var js = new NatsJSContext(_connection!);
        var kv = new NatsKVContext(js);
        var store = await kv.CreateStoreAsync(new NatsKVConfig(storeName));

        var receivedEntries = new List<NatsKVEntry<string>>();
        var tcs = new TaskCompletionSource();

        // Act - Watch all keys matching "user:*"! (◕‿◕)♡
        var source = NatsKVDsl.WatchPattern<string>(_connection!, storeName, pattern);
        
        var watchTask = Task.Run(async () =>
        {
            await foreach (var entry in source.ToMaterialized(Sink.ChannelReader<NatsKVEntry<string>>(20,false), Keep.Right).Run(_materializer!).ReadAllAsync())
            {
                receivedEntries.Add(entry);
                if (receivedEntries.Count >= 3)
                {
                    tcs.TrySetResult();
                    break;
                }
            }
        });

        await Task.Delay(300);

        // Put values with keys matching the pattern! ✨
        await store.PutAsync("user.alice", "Alice");
        await Task.Delay(100);
        await store.PutAsync("user.bob", "Bob");
        await Task.Delay(100);
        await store.PutAsync("user.charlie", "Charlie");
        await Task.Delay(100);
        // This one shouldn't match!
        await store.PutAsync("admin.root", "Root");

        await tcs.Task.WaitAsync(TimeSpan.FromSeconds(5));

        // Assert - Only matching keys should be received! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧
        Assert.Equal(3, receivedEntries.Count);
        Assert.All(receivedEntries, entry => Assert.StartsWith("user.", entry.Key));
        Assert.Contains(receivedEntries, e => e.Key == "user.alice");
        Assert.Contains(receivedEntries, e => e.Key == "user.bob");
        Assert.Contains(receivedEntries, e => e.Key == "user.charlie");
        Assert.DoesNotContain(receivedEntries, e => e.Key == "admin.root");
    }

    /// <summary>
    /// Test watch with history - get current value first~! 📜✨
    /// </summary>
    [Fact]
    public async Task WatchKey_WithHistory_Should_EmitCurrentValue()
    {
        // Arrange - Create store and put a value BEFORE watching! uwu~
        const string storeName = "test-watch-history";
        const string key = "settings";
        
        var js = new NatsJSContext(_connection!);
        var kv = new NatsKVContext(js);
        var store = await kv.CreateStoreAsync(new NatsKVConfig(storeName));

        // Put the value FIRST! ✨
        await store.PutAsync(key, "existing-value");
        await Task.Delay(200);

        var receivedEntries = new List<NatsKVEntry<string>>();
        var tcs = new TaskCompletionSource();

        // Act - Watch with history enabled! (◕‿◕)♡
        var watchOpts = new NatsKVWatchOpts { IncludeHistory = true };
        var source = NatsKVDsl.WatchKey<string>(_connection!, storeName, key, watchOpts: watchOpts);
        
        var watchTask = Task.Run(async () =>
        {
            await foreach (var entry in source.RunAsAsyncEnumerable(_materializer!))
            {
                receivedEntries.Add(entry);
                tcs.TrySetResult();
                break; // Just get the first (historical) entry!
            }
        });

        await tcs.Task.WaitAsync(TimeSpan.FromSeconds(5));

        // Assert - Should receive the existing value! uwu~
        Assert.Single(receivedEntries);
        Assert.Equal(key, receivedEntries[0].Key);
        Assert.Equal("existing-value", receivedEntries[0].Value);
    }

    /// <summary>
    /// Test detecting DELETE operations~! 🗑️✨
    /// </summary>
    [Fact]
    public async Task WatchKey_Should_EmitDeleteOperation()
    {
        // Arrange - Create store with a value! uwu~
        const string storeName = "test-watch-delete";
        const string key = "temp-data";
        
        var js = new NatsJSContext(_connection!);
        var kv = new NatsKVContext(js);
        var store = await kv.CreateStoreAsync(new NatsKVConfig(storeName));

        var receivedEntries = new List<NatsKVEntry<string>>();
        var tcs = new TaskCompletionSource();

        // Act - Start watching! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧
        var source = NatsKVDsl.WatchKey<string>(_connection!, storeName, key);
        
        var watchTask = Task.Run(async () =>
        {
            await foreach (var entry in source.RunAsAsyncEnumerable(_materializer!))
            {
                receivedEntries.Add(entry);
                if (entry.Operation == NatsKVOperation.Del)
                {
                    tcs.TrySetResult();
                    break;
                }
            }
        });

        await Task.Delay(300);

        // Put a value then delete it! ✨
        await store.PutAsync(key, "temporary");
        await Task.Delay(200);
        await store.DeleteAsync(key);

        await tcs.Task.WaitAsync(TimeSpan.FromSeconds(5));

        // Assert - Should have received both PUT and DEL! (◕‿◕)♡
        Assert.True(receivedEntries.Count >= 2);
        Assert.Equal(NatsKVOperation.Put, receivedEntries[0].Operation);
        Assert.Equal(NatsKVOperation.Del, receivedEntries[1].Operation);
        Assert.Equal(key, receivedEntries[1].Key);
    }

    /// <summary>
    /// Test using watch in an Akka.Streams pipeline~! 🌟
    /// </summary>
    [Fact]
    public async Task WatchKey_Should_WorkInStreamPipeline()
    {
        // Arrange - Create store! uwu~
        const string storeName = "test-watch-pipeline";
        const string key = "counter";
        
        var js = new NatsJSContext(_connection!);
        var kv = new NatsKVContext(js);
        var store = await kv.CreateStoreAsync(new NatsKVConfig(storeName));

        var tcs = new TaskCompletionSource<List<int>>();

        // Act - Create a pipeline that watches, filters, and transforms! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧
        var source = NatsKVDsl.WatchKey<int>(_connection!, storeName, key);
        
        var pipelineTask = source
            .Where(entry => entry.Operation == NatsKVOperation.Put) // Only PUT operations!
            .Select(entry => entry.Value) // Extract the value
            .Take(3) // Take first 3 values
            .RunWith(Sink.Seq<int>(), _materializer!);

        await Task.Delay(300);

        // Put several values! ✨
        await store.PutAsync(key, 1);
        await Task.Delay(100);
        await store.PutAsync(key, 2);
        await Task.Delay(100);
        await store.PutAsync(key, 3);

        var results = await pipelineTask.WaitAsync(TimeSpan.FromSeconds(5));

        // Assert - Pipeline should have transformed correctly! uwu~
        Assert.Equal(3, results.Count);
        Assert.Equal(new[] { 1, 2, 3 }, results);
    }

    /// <summary>
    /// Test cancellation token support~! 🛑✨
    /// </summary>
    [Fact]
    public async Task WatchKey_Should_SupportCancellation()
    {
        // Arrange - Create store and cancellation token! uwu~
        const string storeName = "test-watch-cancel";
        const string key = "data";
        
        var js = new NatsJSContext(_connection!);
        var kv = new NatsKVContext(js);
        var store = await kv.CreateStoreAsync(new NatsKVConfig(storeName));

        var cts = new CancellationTokenSource();
        var receivedCount = 0;

        // Act - Start watching with cancellation! (◕‿◕)♡
        var source = NatsKVDsl.WatchKey<string>(_connection!, storeName, key, cancellationToken: cts.Token);
        
        var watchTask = Task.Run(async () =>
        {
            try
            {
                await foreach (var entry in source.RunAsAsyncEnumerable(_materializer!))
                {
                    receivedCount++;
                    if (receivedCount >= 2)
                    {
                        cts.Cancel(); // Cancel after 2 entries! ✨
                    }
                }
            }
            catch (OperationCanceledException)
            {
                // Expected! This is what we want~! uwu
            }
        });

        await Task.Delay(300);

        // Put values! Some should be missed due to cancellation! 
        await store.PutAsync(key, "value1");
        await Task.Delay(100);
        await store.PutAsync(key, "value2");
        await Task.Delay(100);
        await store.PutAsync(key, "value3");
        await Task.Delay(100);
        await store.PutAsync(key, "value4");

        await Task.Delay(500); // Give it time to process

        // Assert - Should have stopped after cancellation! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧
        Assert.True(receivedCount >= 2);
        Assert.True(receivedCount < 4); // Shouldn't get all 4!
    }

    #region KvPut Flow Tests

    /// <summary>
    /// Test KvPut flow with fixed key - stores values and emits outputs~! 📝✨
    /// </summary>
    [Fact]
    public async Task KvPut_Should_StoreValuesAndEmitOutputs()
    {
        // Arrange - Create a KV store! uwu~
        const string storeName = "test-kvput";
        const string key = "counter";
        
        var js = new NatsJSContext(_connection!);
        var kv = new NatsKVContext(js);
        var store = await kv.CreateStoreAsync(new NatsKVConfig(storeName));

        // Act - Use the flow to store values! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧
        var results = await Source.From(new[] { 1, 2, 3 })
            .KvPut(
                _connection!,
                storeName,
                key,
                mapMsg: num => num.ToString(),
                mapOutput: (num, rev) => $"stored-{num}-rev-{rev.GetOrElse(0UL)}")
            .RunWith(Sink.Seq<string>(), _materializer!);

        // Verify the values were stored! ✨
        var finalEntry = await store.GetEntryAsync<string>(key);

        // Assert - Check outputs and final stored value! (◕‿◕)♡
        Assert.Equal(3, results.Count);
        Assert.All(results, r => Assert.StartsWith("stored-", r));
        Assert.NotNull(finalEntry.Value);
        Assert.Equal("3", finalEntry.Value); // Last value stored
    }

    /// <summary>
    /// Test KvPut flow using extension method - so fluent~! 🌸✨
    /// </summary>
    [Fact]
    public async Task KvPut_Extension_Should_Work()
    {
        // Arrange - Create store! uwu~
        const string storeName = "test-kvput-ext";
        const string key = "data";
        
        var js = new NatsJSContext(_connection!);
        var kv = new NatsKVContext(js);
        await kv.CreateStoreAsync(new NatsKVConfig(storeName));

        // Act - Use extension method for fluent chaining! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧
        var results = await Source.From(new[] { "a", "b", "c" })
            .KvPut(
                _connection!,
                storeName,
                key,
                mapMsg: s => s.ToUpper(),
                mapOutput: (s, rev) => $"{s}:{rev.HasValue}")
            .RunWith(Sink.Seq<string>(), _materializer!);

        // Assert - All stored successfully! ✨
        Assert.Equal(3, results.Count);
        Assert.All(results, r => Assert.EndsWith(":True", r));
    }

    /// <summary>
    /// Test KvPutDynamic flow - routes to different keys~! 🗝️✨
    /// </summary>
    [Fact]
    public async Task KvPutDynamic_Should_RouteToCorrectKeys()
    {
        // Arrange - Create store! (◕‿◕)♡
        const string storeName = "test-kvput-dynamic";
        
        var js = new NatsJSContext(_connection!);
        var kv = new NatsKVContext(js);
        var store = await kv.CreateStoreAsync(new NatsKVConfig(storeName));

        var inputs = new[]
        {
            new { Id = "user.1", Name = "Alice" },
            new { Id = "user.2", Name = "Bob" },
            new { Id = "user.3", Name = "Charlie" }
        };

        // Act - Use dynamic key selector! ✨
        var results = await Source.From(inputs)
            .KvPutDynamic(
                _connection!,
                storeName,
                keySelector: item => item.Id,
                mapMsg: item => item.Name,
                mapOutput: (item, rev) => $"{item.Id}:{rev.HasValue}")
            .RunWith(Sink.Seq<string>(), _materializer!);

        // Verify all keys were created! uwu~
        var entry1 = await store.GetEntryAsync<string>("user.1");
        var entry2 = await store.GetEntryAsync<string>("user.2");
        var entry3 = await store.GetEntryAsync<string>("user.3");

        // Assert - Each key has correct value! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧
        Assert.Equal(3, results.Count);
        Assert.Equal("Alice", entry1.Value);
        Assert.Equal("Bob", entry2.Value);
        Assert.Equal("Charlie", entry3.Value);
    }

    /// <summary>
    /// Test KvPutDynamic with extension method - maximum fluency~! 💖✨
    /// </summary>
    [Fact]
    public async Task KvPutDynamic_Extension_Should_Work()
    {
        // Arrange - Create store! uwu~
        const string storeName = "test-kvput-dynamic-ext";
        
        var js = new NatsJSContext(_connection!);
        var kv = new NatsKVContext(js);
        var store = await kv.CreateStoreAsync(new NatsKVConfig(storeName));

        // Act - Fluent chaining with dynamic routing! (◕‿◕)♡
        var results = await Source.From(new[] { 1, 2, 3 })
            .KvPutDynamic(
                _connection!,
                storeName,
                keySelector: n => $"number.{n}",
                mapMsg: n => n * 10,
                mapOutput: (n, rev) => n)
            .RunWith(Sink.Seq<int>(), _materializer!);

        var entry1 = await store.GetEntryAsync<int>("number.1");
        var entry2 = await store.GetEntryAsync<int>("number.2");

        // Assert - Values routed correctly! ✨
        Assert.Equal(new[] { 1, 2, 3 }, results);
        Assert.Equal(10, entry1.Value);
        Assert.Equal(20, entry2.Value);
    }

    #endregion

    #region KvTryUpdate Flow Tests

    /// <summary>
    /// Test KvTryUpdate flow - successful update~! 🔄✨
    /// </summary>
    [Fact]
    public async Task KvTryUpdate_Should_SucceedWithCorrectRevision()
    {
        // Arrange - Create store with initial value! uwu~
        const string storeName = "test-kvtryupdate";
        const string key = "data";
        
        var js = new NatsJSContext(_connection!);
        var kv = new NatsKVContext(js);
        var store = await kv.CreateStoreAsync(new NatsKVConfig(storeName));

        // Put initial value and get its revision! ✨
        var initialRev = await store.PutAsync(key, "initial");

        var updates = new[]
        {
            new { ExpectedRev = initialRev, NewValue = "updated" }
        };

        // Act - Try update with correct revision! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧
        var results = await Source.From(updates)
            .KvTryUpdate(
                _connection!,
                storeName,
                key,
                mapMsg: upd => upd.NewValue,
                revisionSelector: upd => upd.ExpectedRev,
                mapOutput: (upd, newRev) => new { Success = newRev.Success, NewRev = newRev.Success ? newRev.Value : 0UL })
            .Select(upd => (upd.Success, upd.NewRev))
            .RunWith(Sink.Seq<(bool Success, ulong NewRev)>(), _materializer!);

        var finalEntry = await store.GetEntryAsync<string>(key);

        // Assert - Update succeeded! (◕‿◕)♡
        Assert.Single(results);
        Assert.True(results[0].Success);
        Assert.Equal("updated", finalEntry.Value);
    }

    /// <summary>
    /// Test KvTryUpdate flow - fails with wrong revision~! ❌✨
    /// </summary>
    [Fact]
    public async Task KvTryUpdate_Should_FailWithWrongRevision()
    {
        // Arrange - Create store with initial value! uwu~
        const string storeName = "test-kvtryupdate-fail";
        const string key = "data";
        
        var js = new NatsJSContext(_connection!);
        var kv = new NatsKVContext(js);
        var store = await kv.CreateStoreAsync(new NatsKVConfig(storeName));

        await store.PutAsync(key, "initial");

        var updates = new[]
        {
            new { ExpectedRev = 999UL, NewValue = "should-fail" } // Wrong revision!
        };

        // Act - Try update with wrong revision! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧
        var results = await Source.From(updates)
            .KvTryUpdate(
                _connection!,
                storeName,
                key,
                mapMsg: upd => upd.NewValue,
                revisionSelector: upd => upd.ExpectedRev,
                mapOutput: (upd, newRev) => newRev.Success)
            .RunWith(Sink.Seq<bool>(), _materializer!);

        var finalEntry = await store.GetEntryAsync<string>(key);

        // Assert - Update failed, value unchanged! uwu~
        Assert.Single(results); 
        Assert.False(results[0]); // Failed!
        Assert.Equal("initial", finalEntry.Value); // Unchanged!
    }

    /// <summary>
    /// Test KvTryUpdateDynamic flow with multiple keys~! 🗝️🔄✨
    /// </summary>
    [Fact]
    public async Task KvTryUpdateDynamic_Should_UpdateMultipleKeys()
    {
        // Arrange - Create store with multiple entries! (◕‿◕)♡
        const string storeName = "test-kvtryupdate-dynamic";
        
        var js = new NatsJSContext(_connection!);
        var kv = new NatsKVContext(js);
        var store = await kv.CreateStoreAsync(new NatsKVConfig(storeName));

        // Put initial values and track revisions! ✨
        var rev1 = await store.PutAsync("key.1", "value1");
        var rev2 = await store.PutAsync("key.2", "value2");

        var updates = new[]
        {
            new { Key = "key.1", ExpectedRev = rev1, NewValue = "updated1" },
            new { Key = "key.2", ExpectedRev = rev2, NewValue = "updated2" }
        };

        // Act - Update both keys! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧
        var results = await Source.From(updates)
            .KvTryUpdateDynamic(
                _connection!,
                storeName,
                keySelector: upd => upd.Key,
                mapMsg: upd => upd.NewValue,
                revisionSelector: upd => upd.ExpectedRev,
                mapOutput: (upd, newRev) => $"{upd.Key}:{newRev.HasValue}")
            .RunWith(Sink.Seq<string>(), _materializer!);

        var entry1 = await store.GetEntryAsync<string>("key.1");
        var entry2 = await store.GetEntryAsync<string>("key.2");

        // Assert - Both updated successfully! uwu~
        Assert.Equal(2, results.Count);
        Assert.All(results, r => Assert.EndsWith(":True", r));
        Assert.Equal("updated1", entry1.Value);
        Assert.Equal("updated2", entry2.Value);
    }

    /// <summary>
    /// Test optimistic concurrency pattern with retry logic~! 💖✨
    /// </summary>
    [Fact]
    public async Task KvTryUpdate_Should_SupportRetryPattern()
    {
        // Arrange - Create store! uwu~
        const string storeName = "test-kvtryupdate-retry";
        const string key = "counter";
        
        var js = new NatsJSContext(_connection!);
        var kv = new NatsKVContext(js);
        var store = await kv.CreateStoreAsync(new NatsKVConfig(storeName));

        var initialRev = await store.PutAsync(key, 0);

        // Act - Update with correct revision, then try wrong one! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧
        var updates = new[]
        {
            new { Attempt = 1, Rev = initialRev, Value = 1 },
            new { Attempt = 2, Rev = initialRev, Value = 2 } // Wrong rev (already updated!)
        };

        var results = await Source.From(updates)
            .KvTryUpdate(
                _connection!,
                storeName,
                key,
                mapMsg: upd => upd.Value,
                revisionSelector: upd => upd.Rev,
                mapOutput: (upd, newRev) => new 
                { 
                    upd.Attempt, 
                    Success = newRev.Success,
                    NewRev = newRev.Success ? newRev.Value : 0UL
                })
            .Select(upd => (upd.Attempt, upd.Success, upd.NewRev))
            .RunWith(Sink.Seq<(int Attempt, bool Success, ulong NewRev)>(), _materializer!);

        // Assert - First succeeds, second fails! (◕‿◕)♡
        Assert.Equal(2, results.Count);
        Assert.True(results[0].Success); // First attempt succeeds!
        Assert.False(results[1].Success); // Second fails (revision mismatch)!
    }

    #endregion

    #region Integration Tests

    /// <summary>
    /// Test combining Watch and Put in a pipeline~! 🌟✨
    /// </summary>
    [Fact]
    public async Task WatchAndPut_Should_WorkInPipeline()
    {
        // Arrange - Create two stores! (◕‿◕)♡
        const string sourceStore = "test-source";
        const string targetStore = "test-target";
        const string key = "data";
        
        var js = new NatsJSContext(_connection!);
        var kv = new NatsKVContext(js);
        await kv.CreateStoreAsync(new NatsKVConfig(sourceStore));
        var targetKv = await kv.CreateStoreAsync(new NatsKVConfig(targetStore));

        var tcs = new TaskCompletionSource();
        var processedCount = 0;

        // Act - Watch source and put to target! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧
        var pipelineTask = Task.Run(async () =>
        {
            await foreach (var result in NatsKVDsl.WatchKey<string>(_connection!, sourceStore, key)
                .Take(2)
                .KvPut(
                    _connection!,
                    targetStore,
                    "mirror",
                    mapMsg: entry => entry.Value!,
                    mapOutput: (entry, rev) => entry.Value!)
                .RunAsAsyncEnumerable(_materializer!))
            {
                processedCount++;
                if (processedCount >= 2)
                {
                    tcs.TrySetResult();
                }
            }
        });

        await Task.Delay(300);

        // Trigger the pipeline by putting values! ✨
        var sourceKv = await kv.GetStoreAsync(sourceStore);
        await sourceKv.PutAsync(key, "hello");
        await Task.Delay(200);
        await sourceKv.PutAsync(key, "world");

        await tcs.Task.WaitAsync(TimeSpan.FromSeconds(5));

        var mirroredEntry = await targetKv.GetEntryAsync<string>("mirror");

        // Assert - Values mirrored successfully! uwu~
        Assert.Equal(2, processedCount);
        Assert.Equal("world", mirroredEntry.Value); // Last value mirrored!
    }

    #endregion
}

