using Akka.Streams.Dsl;
using Akka.Streams.NATS.Shared;
using Akka.Util;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.KeyValueStore;

namespace Akka.Streams.NATS.KeyValueStore;

/// <summary>
/// Retry decision for KV TryUpdate operations! 🔄✨
/// Tells the retry loop whether to continue or stop! uwu~
/// </summary>
/// <typeparam name="TMsg">The message type to store in KV! 🌸</typeparam>
/// <remarks>
/// CopilotNotes: This is used by KvTryUpdateWithRetry to let users decide whether to
/// retry with a new value/revision or give up. Pattern matching friendly! (◕‿◕)♡
/// </remarks>
public abstract record KvRetryDecision<TMsg>
{
    /// <summary>
    /// Stop retrying and emit the result! 🛑
    /// </summary>
    /// <param name="FinalResult">The final result to emit (success or failure)! ✨</param>
    public sealed record Stop(NatsResult<ulong> FinalResult) : KvRetryDecision<TMsg>;
    
    /// <summary>
    /// Retry the update with new parameters! 🔄✨
    /// </summary>
    /// <param name="NewValue">The new value to try updating with! 📝</param>
    /// <param name="NewRevision">The new expected revision! 🔢</param>
    public sealed record Retry(TMsg NewValue, ulong NewRevision) : KvRetryDecision<TMsg>;
}

/// <summary>
/// Context passed to the retry decision function! 📊✨
/// Contains all the info needed to make smart retry decisions! uwu~
/// </summary>
/// <typeparam name="TIn">The original input type! 🌸</typeparam>
/// <typeparam name="TMsg">The message type being stored! 📝</typeparam>
/// <remarks>
/// CopilotNotes: Provides complete context about the retry attempt including attempt count,
/// original input, what was tried, and the current KV store state! (◕‿◕)♡
/// </remarks>
public sealed record KvRetryContext<TIn, TMsg>
{
    /// <summary>
    /// The original input element that started this update! 🎯
    /// </summary>
    public required TIn OriginalInput { get; init; }
    
    /// <summary>
    /// The key being updated! 🔑
    /// </summary>
    public required string Key { get; init; }
    
    /// <summary>
    /// Current retry attempt number (0-based)! 🔢
    /// </summary>
    public required int AttemptNumber { get; init; }
    
    /// <summary>
    /// The value that was just attempted! 📝
    /// </summary>
    public required TMsg AttemptedValue { get; init; }
    
    /// <summary>
    /// The revision that was expected! ✨
    /// </summary>
    public required ulong ExpectedRevision { get; init; }
    
    /// <summary>
    /// The result of the attempt (failed if we're here)! ❌
    /// </summary>
    public required NatsResult<ulong> AttemptResult { get; init; }
    
    /// <summary>
    /// The KV store reference for reading current state! 📦
    /// Users can call GetEntryAsync to see what's actually there! uwu~
    /// </summary>
    public required INatsKVStore Store { get; init; }
}

/// <summary>
/// Super kawaii DSL for NATS KeyValue Store operations with Akka.Streams~! 🗝️✨
/// Watch for changes to keys and stream them into your pipelines! So cool~! uwu
/// </summary>
/// <remarks>
/// CopilotNotes: This provides Source factories for watching NATS KV store keys.
/// Uses UnfoldResourceAsync for proper lifecycle management of the watch subscription.
/// Supports both single key and multi-key watching! (◕‿◕)♡
/// </remarks>
public static class NatsKVDsl
{
    /// <summary>
    /// Creates a Source that watches a single key in a NATS KeyValue store~! 🗝️✨
    /// Emits a new entry whenever the key changes! So reactive~! uwu
    /// </summary>
    /// <typeparam name="T">The type to deserialize key values into! 🌸</typeparam>
    /// <param name="connection">The NATS connection to use (must be connected!) ✨</param>
    /// <param name="storeName">The name of the KeyValue store to watch! 📦</param>
    /// <param name="key">The key to watch for changes! 🔑</param>
    /// <param name="serializer">Optional serializer for custom types~! uwu</param>
    /// <param name="watchOpts">Optional watch options for history and stuff~! 🎀</param>
    /// <param name="jsOpts">Optional JetStream options! 🌸</param>
    /// <param name="kvOpts">Optional KeyValue store options! ✨</param>
    /// <param name="cancellationToken">Optional cancellation token to stop watching! (◕‿◕)♡</param>
    /// <returns>A Source that emits KV entries when the key changes! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧</returns>
    /// <example>
    /// var source = DSL.WatchKey&lt;UserSettings&gt;(connection, "user-settings", "user:123");
    /// source.RunForeach(entry => Console.WriteLine($"Settings updated: {entry.Value}"), materializer);
    /// </example>
    /// <remarks>
    /// CopilotNotes: Uses UnfoldResourceAsync to manage the watch lifecycle.
    /// The watch is created, entries are pulled from the async enumerable, and cleanup happens automatically! ✨
    /// </remarks>
    public static Source<NatsKVEntry<T>, NotUsed> WatchKey<T>(
        INatsConnection connection,
        string storeName,
        string key,
        INatsSerializer<T>? serializer = null,
        NatsKVWatchOpts? watchOpts = null,
        NatsJSOpts? jsOpts = null,
        NatsKVOpts? kvOpts = null,
        CancellationToken cancellationToken = default)
    {
        return Source.UnfoldResourceAsync<NatsKVEntry<T>, (INatsKVStore, IAsyncEnumerator<NatsKVEntry<T>>)>(
            // Create: Set up the KV context and start watching~! ✨
            create: async () =>
            {
                var js = jsOpts == null 
                    ? new NatsJSOpts(connection.Opts) 
                    : jsOpts;
                
                var jsContext = new NatsJSContext(connection, js);
                var kvContext = kvOpts == null 
                    ? new NatsKVContext(jsContext) 
                    : new NatsKVContext(jsContext, kvOpts);
                
                var store = await kvContext.GetStoreAsync(storeName);
                
                // Start watching the key~! (◕‿◕)♡
                var watcher = store.WatchAsync(key, serializer, watchOpts);
                var enumerator = watcher.GetAsyncEnumerator(cancellationToken);
                
                return (store, enumerator);
            },
            // Read: Pull the next entry from the watcher! uwu~
            read: async state =>
            {
                var (_, enumerator) = state;
                
                if (await enumerator.MoveNextAsync())
                {
                    return Option<NatsKVEntry<T>>.Create(enumerator.Current);
                }
                
                return Option<NatsKVEntry<T>>.None;
            },
            // Close: Clean up the watcher and store! 🧹✨
            close: async state =>
            {
                var (_, enumerator) = state;
                
                await enumerator.DisposeAsync();
                // Store doesn't need disposal in NATS.Net v2
                return Done.Instance;
            });
    }

    /// <summary>
    /// Creates a Source that watches multiple keys in a NATS KeyValue store~! 🗝️✨
    /// Emits entries whenever any of the watched keys change! Super versatile~! ヾ(≧▽≦*)o
    /// </summary>
    /// <typeparam name="T">The type to deserialize key values into! 🌸</typeparam>
    /// <param name="connection">The NATS connection to use (must be connected!) ✨</param>
    /// <param name="storeName">The name of the KeyValue store to watch! 📦</param>
    /// <param name="keys">The list of keys to watch for changes! 🔑🔑🔑</param>
    /// <param name="serializer">Optional serializer for custom types~! uwu</param>
    /// <param name="watchOpts">Optional watch options for history and stuff~! 🎀</param>
    /// <param name="jsOpts">Optional JetStream options! 🌸</param>
    /// <param name="kvOpts">Optional KeyValue store options! ✨</param>
    /// <param name="cancellationToken">Optional cancellation token to stop watching! (◕‿◕)♡</param>
    /// <returns>A Source that emits KV entries when any watched key changes! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧</returns>
    /// <example>
    /// var keys = new[] { "config:db", "config:cache", "config:api" };
    /// var source = DSL.WatchKeys&lt;ConfigValue&gt;(connection, "app-config", keys);
    /// source.RunForeach(entry => Console.WriteLine($"{entry.Key} changed!"), materializer);
    /// </example>
    /// <remarks>
    /// CopilotNotes: Watches multiple keys and emits all changes from any of them.
    /// Perfect for watching configuration groups or related keys! (◕‿◕)♡
    /// </remarks>
    public static Source<NatsKVEntry<T>, NotUsed> WatchKeys<T>(
        INatsConnection connection,
        string storeName,
        IReadOnlyList<string> keys,
        INatsSerializer<T>? serializer = null,
        NatsKVWatchOpts? watchOpts = null,
        NatsJSOpts? jsOpts = null,
        NatsKVOpts? kvOpts = null,
        CancellationToken cancellationToken = default)
    {
        return Source.UnfoldResourceAsync<NatsKVEntry<T>, (INatsKVStore, IAsyncEnumerator<NatsKVEntry<T>>)>(
            // Create: Set up the KV context and start watching multiple keys~! ✨
            create: async () =>
            {
                var js = jsOpts == null 
                    ? new NatsJSOpts(connection.Opts) 
                    : jsOpts;
                
                var jsContext = new NatsJSContext(connection, js);
                var kvContext = kvOpts == null 
                    ? new NatsKVContext(jsContext) 
                    : new NatsKVContext(jsContext, kvOpts);
                
                var store = await kvContext.GetStoreAsync(storeName, cancellationToken);
                
                // Start watching all the keys~! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧
                var watcher = store.WatchAsync(keys, serializer, watchOpts, cancellationToken);
                var enumerator = watcher.GetAsyncEnumerator(cancellationToken);
                
                return (store, enumerator);
            },
            // Read: Pull the next entry from any watched key! uwu~
            read: async state =>
            {
                var (_, enumerator) = state;
                
                if (await enumerator.MoveNextAsync())
                {
                    return Option<NatsKVEntry<T>>.Create(enumerator.Current);
                }
                
                return Option<NatsKVEntry<T>>.None;
            },
            // Close: Clean up the watcher and store! 🧹✨
            close: async state =>
            {
                var (_, enumerator) = state;
                
                await enumerator.DisposeAsync();
                // Store doesn't need disposal in NATS.Net v2
                return Done.Instance;
            });
    }

    /// <summary>
    /// Creates a Source that watches all keys matching a wildcard pattern in a NATS KeyValue store~! 🗝️✨
    /// Uses NATS subject wildcards (* and >) to match multiple keys! Maximum flexibility~! uwu
    /// </summary>
    /// <typeparam name="T">The type to deserialize key values into! 🌸</typeparam>
    /// <param name="connection">The NATS connection to use (must be connected!) ✨</param>
    /// <param name="storeName">The name of the KeyValue store to watch! 📦</param>
    /// <param name="keyPattern">The wildcard pattern to match keys (e.g., "users.*", "config.>") 🌟</param>
    /// <param name="serializer">Optional serializer for custom types~! uwu</param>
    /// <param name="watchOpts">Optional watch options for history and stuff~! 🎀</param>
    /// <param name="jsOpts">Optional JetStream options! 🌸</param>
    /// <param name="kvOpts">Optional KeyValue store options! ✨</param>
    /// <param name="cancellationToken">Optional cancellation token to stop watching! (◕‿◕)♡</param>
    /// <returns>A Source that emits KV entries for all matching keys! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧</returns>
    /// <example>
    /// // Watch all user settings
    /// var source = DSL.WatchPattern&lt;Settings&gt;(connection, "settings", "users.*");
    /// 
    /// // Watch all config under a namespace
    /// var source2 = DSL.WatchPattern&lt;Config&gt;(connection, "config", "app.prod.>");
    /// </example>
    /// <remarks>
    /// CopilotNotes: Perfect for watching entire namespaces or categories of keys!
    /// Uses NATS wildcards: * matches one token, > matches one or more tokens. (◕‿◕)♡
    /// </remarks>
    public static Source<NatsKVEntry<T>, NotUsed> WatchPattern<T>(
        INatsConnection connection,
        string storeName,
        string keyPattern,
        INatsSerializer<T>? serializer = null,
        NatsKVWatchOpts? watchOpts = null,
        NatsJSOpts? jsOpts = null,
        NatsKVOpts? kvOpts = null,
        CancellationToken cancellationToken = default)
    {
        // Use the single-key watch with the pattern!
        // NATS KV WatchAsync supports wildcards in the key parameter~! ✨
        return WatchKey(connection, storeName, keyPattern, serializer, watchOpts, jsOpts, kvOpts, cancellationToken);
    }

    /// <summary>
    /// Creates a Flow that performs a KV Put operation for each input element, then emits a mapped output value.
    /// Only emits after the Put succeeds. Uses a fixed key name. 📝✨
    /// </summary>
    /// <typeparam name="TIn">Input element type</typeparam>
    /// <typeparam name="TMsg">Serialized value type to store in KV</typeparam>
    /// <typeparam name="TOut">Output element type</typeparam>
    /// <param name="connection">Connected NATS connection</param>
    /// <param name="storeName">KV store name</param>
    /// <param name="key">Key to write to</param>
    /// <param name="mapMsg">Maps input to value to store</param>
    /// <param name="mapOutput">Maps (input, revision) to output. revision is Option&lt;ulong&gt; from PutAsync.</param>
    /// <param name="serializer">Optional serializer for stored value</param>
    /// <param name="jsOpts">Optional JetStream options</param>
    /// <param name="kvOpts">Optional KV options</param>
    /// <param name="cancellationToken">Optional cancellation token</param>
    /// <remarks>
    /// CopilotNotes: Now uses FlowWithResourceAsync for proper lifecycle management! The KV store
    /// is created once on stream start, reused for all elements, and no explicit cleanup needed! uwu~
    /// </remarks>
    public static Flow<TIn, TOut, NotUsed> KvPut<TIn, TMsg, TOut>(
        INatsConnection connection,
        string storeName,
        string key,
        Func<TIn, TMsg> mapMsg,
        Func<TIn, Option<ulong>, TOut> mapOutput,
        INatsSerializer<TMsg>? serializer = null,
        NatsJSOpts? jsOpts = null,
        NatsKVOpts? kvOpts = null,
        CancellationToken cancellationToken = default)
    {
        return FlowWithResourceAsyncDsl.FlowWithResourceAsync<TIn, TOut, INatsKVStore>(
            // Create: Initialize the KV store once when the stream starts! (◕‿◕)✨
            create: async () =>
            {
                var js = jsOpts == null ? new NatsJSOpts(connection.Opts) : jsOpts;
                var jsContext = new NatsJSContext(connection, js);
                var kvContext = kvOpts == null ? new NatsKVContext(jsContext) : new NatsKVContext(jsContext, kvOpts);
                return await kvContext.GetStoreAsync(storeName, cancellationToken);
            },
            // Process: Use the store to perform Put for each element! uwu~
            process: async (store, input) =>
            {
                var value = mapMsg(input);
                var revision = await store.PutAsync(key, value, serializer, cancellationToken: cancellationToken);
                return mapOutput(input, revision);
            },
            // Close: No explicit cleanup needed for INatsKVStore in NATS.Net v2! 🧹
            close: _ => Task.CompletedTask);
    }

    /// <summary>
    /// Creates a Flow that performs a KV Put operation with a dynamic key selector per element, then emits a mapped output value.
    /// Only emits after the Put succeeds. 📝✨
    /// </summary>
    /// <remarks>
    /// CopilotNotes: Now uses FlowWithResourceAsync for proper lifecycle management! The KV store
    /// is created once on stream start and reused for all elements. Perfect for dynamic key patterns! uwu~
    /// </remarks>
    public static Flow<TIn, TOut, NotUsed> KvPutDynamic<TIn, TMsg, TOut>(
        INatsConnection connection,
        string storeName,
        Func<TIn, string> keySelector,
        Func<TIn, TMsg> mapMsg,
        Func<TIn, Option<ulong>, TOut> mapOutput,
        INatsSerializer<TMsg>? serializer = null,
        NatsJSOpts? jsOpts = null,
        NatsKVOpts? kvOpts = null,
        CancellationToken cancellationToken = default)
    {
        return FlowWithResourceAsyncDsl.FlowWithResourceAsync<TIn, TOut, INatsKVStore>(
            // Create: Initialize the KV store once when the stream starts! (◕‿◕)✨
            create: async () =>
            {
                var js = jsOpts == null ? new NatsJSOpts(connection.Opts) : jsOpts;
                var jsContext = new NatsJSContext(connection, js);
                var kvContext = kvOpts == null ? new NatsKVContext(jsContext) : new NatsKVContext(jsContext, kvOpts);
                return await kvContext.GetStoreAsync(storeName, cancellationToken);
            },
            // Process: Use the store to perform Put with dynamic key for each element! uwu~
            process: async (store, input) =>
            {
                var key = keySelector(input);
                var value = mapMsg(input);
                var revision = await store.PutAsync(key, value, serializer, cancellationToken: cancellationToken);
                return mapOutput(input, revision);
            },
            // Close: No explicit cleanup needed for INatsKVStore in NATS.Net v2! 🧹
            close: _ => Task.CompletedTask);
    }

    /// <summary>
    /// Creates a Flow that performs a KV TryUpdate operation for each input element against a fixed key, then emits a mapped output value.
    /// Only emits after the TryUpdate completes (success or failure depending on revision match). 🎯✨
    /// </summary>
    /// <remarks>
    /// CopilotNotes: Now uses FlowWithResourceAsync for proper lifecycle management! The KV store
    /// is created once on stream start, reused for all elements, and no explicit cleanup needed! uwu~
    /// </remarks>
    public static Flow<TIn, TOut, NotUsed> KvTryUpdate<TIn, TMsg, TOut>(
        INatsConnection connection,
        string storeName,
        string key,
        Func<TIn, TMsg> mapMsg,
        Func<TIn, ulong> revisionSelector,
        Func<TIn, NatsResult<ulong>, TOut> mapOutput,
        INatsSerializer<TMsg>? serializer = null,
        NatsJSOpts? jsOpts = null,
        NatsKVOpts? kvOpts = null,
        CancellationToken cancellationToken = default)
    {
        return FlowWithResourceAsyncDsl.FlowWithResourceAsync<TIn, TOut, INatsKVStore>(
            // Create: Initialize the KV store once when the stream starts! (◕‿◕)✨
            create: async () =>
            {
                var js = jsOpts == null ? new NatsJSOpts(connection.Opts) : jsOpts;
                var jsContext = new NatsJSContext(connection, js);
                var kvContext = kvOpts == null ? new NatsKVContext(jsContext) : new NatsKVContext(jsContext, kvOpts);
                return await kvContext.GetStoreAsync(storeName, cancellationToken);
            },
            // Process: Use the store to perform TryUpdate for each element! uwu~
            process: async (store, input) =>
            {
                var value = mapMsg(input);
                var expectedRevision = revisionSelector(input);
                var result = await store.TryUpdateAsync(key, value, expectedRevision, serializer, cancellationToken: cancellationToken);
                // CopilotNotes: TryUpdateAsync returns NatsResult<ulong> (new revision on success)! ✨
                return mapOutput(input, result);
            },
            // Close: No explicit cleanup needed for INatsKVStore in NATS.Net v2! 🧹
            close: _ => Task.CompletedTask);
    }

    /// <summary>
    /// Creates a Flow that performs a KV TryUpdate operation with a dynamic key selector per element, then emits a mapped output value.
    /// Only emits after the TryUpdate completes (success or failure depending on revision match). 🎯✨
    /// </summary>
    /// <remarks>
    /// CopilotNotes: Now uses FlowWithResourceAsync for proper lifecycle management! The KV store
    /// is created once on stream start and reused for all elements. Perfect for dynamic key patterns! uwu~
    /// </remarks>
    public static Flow<TIn, TOut, NotUsed> KvTryUpdateDynamic<TIn, TMsg, TOut>(
        INatsConnection connection,
        string storeName,
        Func<TIn, string> keySelector,
        Func<TIn, TMsg> mapMsg,
        Func<TIn, ulong> revisionSelector,
        Func<TIn, Option<ulong>, TOut> mapOutput,
        INatsSerializer<TMsg>? serializer = null,
        NatsJSOpts? jsOpts = null,
        NatsKVOpts? kvOpts = null,
        CancellationToken cancellationToken = default)
    {
        return FlowWithResourceAsyncDsl.FlowWithResourceAsync<TIn, TOut, INatsKVStore>(
            // Create: Initialize the KV store once when the stream starts! (◕‿◕)✨
            create: async () =>
            {
                var js = jsOpts == null ? new NatsJSOpts(connection.Opts) : jsOpts;
                var jsContext = new NatsJSContext(connection, js);
                var kvContext = kvOpts == null ? new NatsKVContext(jsContext) : new NatsKVContext(jsContext, kvOpts);
                return await kvContext.GetStoreAsync(storeName, cancellationToken);
            },
            // Process: Use the store to perform TryUpdate with dynamic key for each element! uwu~
            process: async (store, input) =>
            {
                var key = keySelector(input);
                var value = mapMsg(input);
                var expectedRevision = revisionSelector(input);
                var result = await store.TryUpdateAsync(key, value, expectedRevision, serializer, cancellationToken: cancellationToken);
                // CopilotNotes: Converting NatsResult to Option for backward compatibility! ✨
                return mapOutput(input, result.Success ? result.Value : Option<ulong>.None);
            },
            // Close: No explicit cleanup needed for INatsKVStore in NATS.Net v2! 🧹
            close: _ => Task.CompletedTask);
    }

    /// <summary>
    /// Creates a Flow that performs a KV TryUpdate with automatic retries and custom retry logic~! 🔄✨
    /// On update failure, calls your async decision function to decide whether to retry with new params or give up! Super flexible~! uwu
    /// </summary>
    /// <typeparam name="TIn">Input element type! 🌸</typeparam>
    /// <typeparam name="TMsg">Serialized value type to store in KV! 📝</typeparam>
    /// <typeparam name="TOut">Output element type! ✨</typeparam>
    /// <param name="connection">Connected NATS connection! 🚀</param>
    /// <param name="storeName">KV store name! 📦</param>
    /// <param name="key">Key to update! 🔑</param>
    /// <param name="mapMsg">Maps input to initial value to store! 📝</param>
    /// <param name="revisionSelector">Selects the initial expected revision! 🔢</param>
    /// <param name="onRetryDecision">Async function that decides whether to retry after a failure! Gets full context! 💫</param>
    /// <param name="mapOutput">Maps (input, final result) to output! ✨</param>
    /// <param name="maxRetries">Maximum number of retry attempts (default 3)! 🎯</param>
    /// <param name="serializer">Optional serializer for stored value! uwu</param>
    /// <param name="jsOpts">Optional JetStream options! 🌸</param>
    /// <param name="kvOpts">Optional KV options! 💖</param>
    /// <param name="cancellationToken">Optional cancellation token! (◕‿◕)♡</param>
    /// <returns>A Flow that attempts updates with smart retry logic! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧</returns>
    /// <example>
    /// // Read-modify-write pattern with retries!
    /// var flow = NatsKVDsl.KvTryUpdateWithRetry&lt;MyInput, Counter, MyOutput&gt;(
    ///     connection,
    ///     "counters",
    ///     "my-counter",
    ///     input => new Counter { Value = input.Increment },
    ///     input => input.ExpectedRev,
    ///     onRetryDecision: async ctx =>
    ///     {
    ///         // Read the current value from the store!
    ///         var current = await ctx.Store.GetEntryAsync&lt;Counter&gt;("my-counter");
    ///         if (current.Value == null)
    ///             return new KvRetryDecision&lt;Counter&gt;.Stop(ctx.AttemptResult);
    ///         
    ///         // Retry with the current revision + our increment!
    ///         var newValue = new Counter { Value = current.Value.Value + ctx.OriginalInput.Increment };
    ///         return new KvRetryDecision&lt;Counter&gt;.Retry(newValue, current.Revision);
    ///     },
    ///     mapOutput: (input, result) => new MyOutput { Success = result.Success },
    ///     maxRetries: 5
    /// );
    /// </example>
    /// <remarks>
    /// CopilotNotes: This is PERFECT for optimistic locking patterns! The retry function gets the KV store
    /// reference so it can read the current state and decide whether/how to retry. Max flexibility! (◕‿◕)♡
    /// Common pattern: read current value, merge with your changes, retry with new revision. So reactive~! ✨
    /// </remarks>
    public static Flow<TIn, TOut, NotUsed> KvTryUpdateWithRetry<TIn, TMsg, TOut>(
        INatsConnection connection,
        string storeName,
        string key,
        Func<TIn, TMsg> mapMsg,
        Func<TIn, ulong> revisionSelector,
        Func<KvRetryContext<TIn, TMsg>, Task<KvRetryDecision<TMsg>>> onRetryDecision,
        Func<TIn, NatsResult<ulong>, TOut> mapOutput,
        int maxRetries = 3,
        INatsSerializer<TMsg>? serializer = null,
        NatsJSOpts? jsOpts = null,
        NatsKVOpts? kvOpts = null,
        CancellationToken cancellationToken = default)
    {
        return FlowWithResourceAsyncDsl.FlowWithResourceAsync<TIn, TOut, INatsKVStore>(
            // Create: Initialize the KV store once when the stream starts! (◕‿◕)✨
            create: async () =>
            {
                var js = jsOpts == null ? new NatsJSOpts(connection.Opts) : jsOpts;
                var jsContext = new NatsJSContext(connection, js);
                var kvContext = kvOpts == null ? new NatsKVContext(jsContext) : new NatsKVContext(jsContext, kvOpts);
                return await kvContext.GetStoreAsync(storeName, cancellationToken);
            },
            // Process: Try update with retry loop! uwu~
            process: async (store, input) =>
            {
                var currentValue = mapMsg(input);
                var currentRevision = revisionSelector(input);
                var attemptNumber = 0;
                
                while (true)
                {
                    // Try the update! 🎯
                    var result = await store.TryUpdateAsync(key, currentValue, currentRevision, serializer, cancellationToken: cancellationToken);
                    
                    // Success! Emit the result! ✨
                    if (result.Success)
                    {
                        return mapOutput(input, result);
                    }
                    
                    // Failed! Check if we should retry! 🔄
                    if (attemptNumber >= maxRetries)
                    {
                        // Max retries reached, give up! 🛑
                        return mapOutput(input, result);
                    }
                    
                    // Ask the user what to do! 💭
                    var context = new KvRetryContext<TIn, TMsg>
                    {
                        OriginalInput = input,
                        Key = key,
                        AttemptNumber = attemptNumber,
                        AttemptedValue = currentValue,
                        ExpectedRevision = currentRevision,
                        AttemptResult = result,
                        Store = store
                    };
                    
                    var decision = await onRetryDecision(context);
                    
                    switch (decision)
                    {
                        case KvRetryDecision<TMsg>.Stop stop:
                            // User says stop! Emit their final result! 🛑
                            return mapOutput(input, stop.FinalResult);
                        
                        case KvRetryDecision<TMsg>.Retry retry:
                            // User says retry! Update params and loop! 🔄✨
                            currentValue = retry.NewValue;
                            currentRevision = retry.NewRevision;
                            attemptNumber++;
                            break;
                        
                        default:
                            // Shouldn't happen but be safe! uwu
                            return mapOutput(input, result);
                    }
                }
            },
            // Close: No explicit cleanup needed for INatsKVStore in NATS.Net v2! 🧹
            close: _ => Task.CompletedTask);
    }

    /// <summary>
    /// Creates a Flow that performs a KV TryUpdate with automatic retries and custom retry logic, with dynamic key selection~! 🔄✨
    /// On update failure, calls your async decision function to decide whether to retry with new params or give up! Maximum flexibility~! uwu
    /// </summary>
    /// <typeparam name="TIn">Input element type! 🌸</typeparam>
    /// <typeparam name="TMsg">Serialized value type to store in KV! 📝</typeparam>
    /// <typeparam name="TOut">Output element type! ✨</typeparam>
    /// <param name="connection">Connected NATS connection! 🚀</param>
    /// <param name="storeName">KV store name! 📦</param>
    /// <param name="keySelector">Selects the key to update for each input! 🔑</param>
    /// <param name="mapMsg">Maps input to initial value to store! 📝</param>
    /// <param name="revisionSelector">Selects the initial expected revision! 🔢</param>
    /// <param name="onRetryDecision">Async function that decides whether to retry after a failure! Gets full context! 💫</param>
    /// <param name="mapOutput">Maps (input, final result) to output! ✨</param>
    /// <param name="maxRetries">Maximum number of retry attempts (default 3)! 🎯</param>
    /// <param name="serializer">Optional serializer for stored value! uwu</param>
    /// <param name="jsOpts">Optional JetStream options! 🌸</param>
    /// <param name="kvOpts">Optional KV options! 💖</param>
    /// <param name="cancellationToken">Optional cancellation token! (◕‿◕)♡</param>
    /// <returns>A Flow that attempts updates with smart retry logic! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧</returns>
    /// <example>
    /// // Dynamic key with retry logic!
    /// var flow = NatsKVDsl.KvTryUpdateWithRetryDynamic&lt;Transaction, Account, Result&gt;(
    ///     connection,
    ///     "accounts",
    ///     tx => $"account:{tx.AccountId}",
    ///     tx => new Account { Balance = tx.NewBalance },
    ///     tx => tx.ExpectedRevision,
    ///     onRetryDecision: async ctx =>
    ///     {
    ///         // Re-read the account and recompute!
    ///         var current = await ctx.Store.GetEntryAsync&lt;Account&gt;(ctx.Key);
    ///         if (current.Value == null)
    ///             return new KvRetryDecision&lt;Account&gt;.Stop(ctx.AttemptResult);
    ///         
    ///         // Apply transaction to current balance!
    ///         var newAccount = new Account 
    ///         { 
    ///             Balance = current.Value.Balance + ctx.OriginalInput.Amount 
    ///         };
    ///         return new KvRetryDecision&lt;Account&gt;.Retry(newAccount, current.Revision);
    ///     },
    ///     mapOutput: (tx, result) => new Result { TransactionId = tx.Id, Success = result.Success }
    /// );
    /// </example>
    /// <remarks>
    /// CopilotNotes: Dynamic version lets you route to different keys per input! Perfect for
    /// multi-tenant scenarios where each input targets a different entity. So versatile~! (◕‿◕)♡
    /// </remarks>
    public static Flow<TIn, TOut, NotUsed> KvTryUpdateWithRetryDynamic<TIn, TMsg, TOut>(
        INatsConnection connection,
        string storeName,
        Func<TIn, string> keySelector,
        Func<TIn, TMsg> mapMsg,
        Func<TIn, ulong> revisionSelector,
        Func<KvRetryContext<TIn, TMsg>, Task<KvRetryDecision<TMsg>>> onRetryDecision,
        Func<TIn, NatsResult<ulong>, TOut> mapOutput,
        int maxRetries = 3,
        INatsSerializer<TMsg>? serializer = null,
        NatsJSOpts? jsOpts = null,
        NatsKVOpts? kvOpts = null,
        CancellationToken cancellationToken = default)
    {
        return FlowWithResourceAsyncDsl.FlowWithResourceAsync<TIn, TOut, INatsKVStore>(
            // Create: Initialize the KV store once when the stream starts! (◕‿◕)✨
            create: async () =>
            {
                var js = jsOpts == null ? new NatsJSOpts(connection.Opts) : jsOpts;
                var jsContext = new NatsJSContext(connection, js);
                var kvContext = kvOpts == null ? new NatsKVContext(jsContext) : new NatsKVContext(jsContext, kvOpts);
                return await kvContext.GetStoreAsync(storeName, cancellationToken);
            },
            // Process: Try update with retry loop and dynamic key! uwu~
            process: async (store, input) =>
            {
                var key = keySelector(input);
                var currentValue = mapMsg(input);
                var currentRevision = revisionSelector(input);
                var attemptNumber = 0;
                
                while (true)
                {
                    // Try the update! 🎯
                    var result = await store.TryUpdateAsync(key, currentValue, currentRevision, serializer, cancellationToken: cancellationToken);
                    
                    // Success! Emit the result! ✨
                    if (result.Success)
                    {
                        return mapOutput(input, result);
                    }
                    
                    // Failed! Check if we should retry! 🔄
                    if (attemptNumber >= maxRetries)
                    {
                        // Max retries reached, give up! 🛑
                        return mapOutput(input, result);
                    }
                    
                    // Ask the user what to do! 💭
                    var context = new KvRetryContext<TIn, TMsg>
                    {
                        OriginalInput = input,
                        Key = key,
                        AttemptNumber = attemptNumber,
                        AttemptedValue = currentValue,
                        ExpectedRevision = currentRevision,
                        AttemptResult = result,
                        Store = store
                    };
                    
                    var decision = await onRetryDecision(context);
                    
                    switch (decision)
                    {
                        case KvRetryDecision<TMsg>.Stop stop:
                            // User says stop! Emit their final result! 🛑
                            return mapOutput(input, stop.FinalResult);
                        
                        case KvRetryDecision<TMsg>.Retry retry:
                            // User says retry! Update params and loop! 🔄✨
                            currentValue = retry.NewValue;
                            currentRevision = retry.NewRevision;
                            attemptNumber++;
                            break;
                        
                        default:
                            // Shouldn't happen but be safe! uwu
                            return mapOutput(input, result);
                    }
                }
            },
            // Close: No explicit cleanup needed for INatsKVStore in NATS.Net v2! 🧹
            close: _ => Task.CompletedTask);
    }
}

