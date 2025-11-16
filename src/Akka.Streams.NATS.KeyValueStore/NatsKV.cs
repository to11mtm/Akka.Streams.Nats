using Akka.Streams.Dsl;
using Akka.Streams.NATS.Shared;
using Akka.Util;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.KeyValueStore;

namespace Akka.Streams.NATS.KeyValueStore;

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
}

