using Akka.Streams.Dsl;
using Akka.Streams.Nats.Shared;
using Akka.Util;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.KeyValueStore;

namespace Akka.Streams.Nats.KeyValueStore;

/// <summary>What to do after an update failed.</summary>
public abstract record KvRetryDecision<TMsg>
{
    /// <summary>Give up.</summary>
    /// <param name="FinalResult">The result to pass on.</param>
    public sealed record Stop(NatsResult<ulong> FinalResult) : KvRetryDecision<TMsg>;

    /// <summary>Try again.</summary>
    /// <param name="NewValue">The value to store.</param>
    /// <param name="NewRevision">The revision that the key must have.</param>
    public sealed record Retry(TMsg NewValue, ulong NewRevision) : KvRetryDecision<TMsg>;
}

/// <summary>Describes a failed attempt to update a key.</summary>
public sealed record KvRetryContext<TIn, TMsg>
{
    /// <summary>The stream element that started the update.</summary>
    public required TIn OriginalInput { get; init; }

    /// <summary>The key.</summary>
    public required string Key { get; init; }

    /// <summary>The number of retries before this attempt. 0 for the first attempt.</summary>
    public required int AttemptNumber { get; init; }

    /// <summary>The value that was not stored.</summary>
    public required TMsg AttemptedValue { get; init; }

    /// <summary>The revision that the attempt expected.</summary>
    public required ulong ExpectedRevision { get; init; }

    /// <summary>The result of the attempt, with the error.</summary>
    public required NatsResult<ulong> AttemptResult { get; init; }

    /// <summary>The bucket, to read the current value and revision from.</summary>
    public required INatsKVStore Store { get; init; }
}

/// <summary>Sources and flows for the NATS key-value store.</summary>
/// <remarks>Buckets must exist already.</remarks>
public static class NatsKVDsl
{
    /// <summary>Creates a source that emits the changes of one key.</summary>
    /// <remarks>
    /// Emits the current value first, then every change. Deleting a key emits an entry too: check
    /// <c>entry.Operation</c>.
    /// </remarks>
    /// <param name="connection">The NATS connection.</param>
    /// <param name="storeName">The name of the bucket. It must exist.</param>
    /// <param name="key">The key to watch.</param>
    /// <param name="serializer">The serializer of the values. Defaults to the one of the connection.</param>
    /// <param name="watchOpts">
    /// Watch options, such as whether to include the history or to leave out deleted keys.
    /// </param>
    /// <param name="jsOpts">JetStream options, such as the domain. Defaults to the settings of the connection.</param>
    /// <param name="kvOpts">Key-value options.</param>
    /// <param name="unreadable">What to do with an entry whose value cannot be deserialized.</param>
    /// <param name="cancellationToken">Completes the stream when cancelled.</param>
    public static Source<NatsKVEntry<T>, NotUsed> WatchKey<T>(
        INatsConnection connection,
        string storeName,
        string key,
        INatsSerializer<T>? serializer = null,
        NatsKVWatchOpts? watchOpts = null,
        NatsJSOpts? jsOpts = null,
        NatsKVOpts? kvOpts = null,
        UnreadablePayload unreadable = UnreadablePayload.Fail,
        CancellationToken cancellationToken = default)
    {
        return AsyncEnumerableSource.Create(async stop =>
        {
            var jsContext = new NatsJSContext(connection, jsOpts ?? new NatsJSOpts(connection.Opts));
            var kvContext = kvOpts == null ? new NatsKVContext(jsContext) : new NatsKVContext(jsContext, kvOpts);
            var store = await kvContext.GetStoreAsync(storeName, stop);
            return store.WatchAsync(key, serializer, watchOpts, stop);
        }, cancellationToken)
            .MapMaterializedValue(_ => NotUsed.Instance)
            .HandleUnreadable(unreadable, entry => entry.Error);
    }

    /// <summary>Creates a source that emits the changes of several keys.</summary>
    /// <remarks>
    /// Emits the current value first, then every change. Deleting a key emits an entry too: check
    /// <c>entry.Operation</c>.
    /// </remarks>
    /// <param name="connection">The NATS connection.</param>
    /// <param name="storeName">The name of the bucket. It must exist.</param>
    /// <param name="keys">The keys to watch. They can contain wildcards.</param>
    /// <param name="serializer">The serializer of the values. Defaults to the one of the connection.</param>
    /// <param name="watchOpts">
    /// Watch options, such as whether to include the history or to leave out deleted keys.
    /// </param>
    /// <param name="jsOpts">JetStream options, such as the domain. Defaults to the settings of the connection.</param>
    /// <param name="kvOpts">Key-value options.</param>
    /// <param name="unreadable">What to do with an entry whose value cannot be deserialized.</param>
    /// <param name="cancellationToken">Completes the stream when cancelled.</param>
    public static Source<NatsKVEntry<T>, NotUsed> WatchKeys<T>(
        INatsConnection connection,
        string storeName,
        IReadOnlyList<string> keys,
        INatsSerializer<T>? serializer = null,
        NatsKVWatchOpts? watchOpts = null,
        NatsJSOpts? jsOpts = null,
        NatsKVOpts? kvOpts = null,
        UnreadablePayload unreadable = UnreadablePayload.Fail,
        CancellationToken cancellationToken = default)
    {
        return AsyncEnumerableSource.Create(async stop =>
        {
            var jsContext = new NatsJSContext(connection, jsOpts ?? new NatsJSOpts(connection.Opts));
            var kvContext = kvOpts == null ? new NatsKVContext(jsContext) : new NatsKVContext(jsContext, kvOpts);
            var store = await kvContext.GetStoreAsync(storeName, stop);
            return store.WatchAsync(keys, serializer, watchOpts, stop);
        }, cancellationToken)
            .MapMaterializedValue(_ => NotUsed.Instance)
            .HandleUnreadable(unreadable, entry => entry.Error);
    }

    /// <summary>Creates a source that emits the changes of all keys that match a pattern.</summary>
    /// <remarks>
    /// Emits the current value first, then every change. Deleting a key emits an entry too: check
    /// <c>entry.Operation</c>.
    /// </remarks>
    /// <param name="connection">The NATS connection.</param>
    /// <param name="storeName">The name of the bucket. It must exist.</param>
    /// <param name="keyPattern">The pattern: <c>*</c> stands for one token, <c>&gt;</c> for all that follow.</param>
    /// <param name="serializer">The serializer of the values. Defaults to the one of the connection.</param>
    /// <param name="watchOpts">
    /// Watch options, such as whether to include the history or to leave out deleted keys.
    /// </param>
    /// <param name="jsOpts">JetStream options, such as the domain. Defaults to the settings of the connection.</param>
    /// <param name="kvOpts">Key-value options.</param>
    /// <param name="unreadable">What to do with an entry whose value cannot be deserialized.</param>
    /// <param name="cancellationToken">Completes the stream when cancelled.</param>
    public static Source<NatsKVEntry<T>, NotUsed> WatchPattern<T>(
        INatsConnection connection,
        string storeName,
        string keyPattern,
        INatsSerializer<T>? serializer = null,
        NatsKVWatchOpts? watchOpts = null,
        NatsJSOpts? jsOpts = null,
        NatsKVOpts? kvOpts = null,
        UnreadablePayload unreadable = UnreadablePayload.Fail,
        CancellationToken cancellationToken = default)
    {
        // Use the single-key watch with the pattern.
        // NATS KV WatchAsync supports wildcards in the key parameter.
        return WatchKey(connection, storeName, keyPattern, serializer, watchOpts, jsOpts, kvOpts, unreadable, cancellationToken);
    }

    /// <summary>Creates a flow that stores a value for every element under one key.</summary>
    /// <param name="connection">The NATS connection.</param>
    /// <param name="storeName">The name of the bucket. It must exist.</param>
    /// <param name="key">The key to write.</param>
    /// <param name="mapMsg">Returns the value to store for an element.</param>
    /// <param name="mapOutput">Returns what the flow emits for an element and its new revision.</param>
    /// <param name="serializer">The serializer of the values. Defaults to the one of the connection.</param>
    /// <param name="jsOpts">JetStream options, such as the domain. Defaults to the settings of the connection.</param>
    /// <param name="kvOpts">Key-value options.</param>
    /// <param name="cancellationToken">Fails the stream when cancelled.</param>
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
            // Create: Initialize the KV store once when the stream starts.
            create: async () =>
            {
                var js = jsOpts == null ? new NatsJSOpts(connection.Opts) : jsOpts;
                var jsContext = new NatsJSContext(connection, js);
                var kvContext = kvOpts == null ? new NatsKVContext(jsContext) : new NatsKVContext(jsContext, kvOpts);
                return await kvContext.GetStoreAsync(storeName, cancellationToken);
            },
            // Process: Use the store to perform Put for each element.
            process: async (store, input) =>
            {
                var value = mapMsg(input);
                var revision = await store.PutAsync(key, value, serializer, cancellationToken: cancellationToken);
                return mapOutput(input, revision);
            },
            // Close: No explicit cleanup needed for INatsKVStore in NATS.Net.
            close: _ => Task.CompletedTask);
    }

    /// <summary>Creates a flow that stores a value for every element under a key of its own.</summary>
    /// <param name="connection">The NATS connection.</param>
    /// <param name="storeName">The name of the bucket. It must exist.</param>
    /// <param name="keySelector">Returns the key for an element.</param>
    /// <param name="mapMsg">Returns the value to store for an element.</param>
    /// <param name="mapOutput">Returns what the flow emits for an element and its new revision.</param>
    /// <param name="serializer">The serializer of the values. Defaults to the one of the connection.</param>
    /// <param name="jsOpts">JetStream options, such as the domain. Defaults to the settings of the connection.</param>
    /// <param name="kvOpts">Key-value options.</param>
    /// <param name="cancellationToken">Fails the stream when cancelled.</param>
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
            // Create: Initialize the KV store once when the stream starts.
            create: async () =>
            {
                var js = jsOpts == null ? new NatsJSOpts(connection.Opts) : jsOpts;
                var jsContext = new NatsJSContext(connection, js);
                var kvContext = kvOpts == null ? new NatsKVContext(jsContext) : new NatsKVContext(jsContext, kvOpts);
                return await kvContext.GetStoreAsync(storeName, cancellationToken);
            },
            // Process: Use the store to perform Put with dynamic key for each element.
            process: async (store, input) =>
            {
                var key = keySelector(input);
                var value = mapMsg(input);
                var revision = await store.PutAsync(key, value, serializer, cancellationToken: cancellationToken);
                return mapOutput(input, revision);
            },
            // Close: No explicit cleanup needed for INatsKVStore in NATS.Net.
            close: _ => Task.CompletedTask);
    }

    /// <summary>Creates a flow that updates one key for every element, if its revision matches.</summary>
    /// <remarks>
    /// Updates a key only if it still has the expected revision, so that concurrent changes are not overwritten.
    /// </remarks>
    /// <param name="connection">The NATS connection.</param>
    /// <param name="storeName">The name of the bucket. It must exist.</param>
    /// <param name="key">The key to write.</param>
    /// <param name="mapMsg">Returns the value to store for an element.</param>
    /// <param name="revisionSelector">
    /// Returns the revision that the key must still have. Use 0 for a key that must not exist.
    /// </param>
    /// <param name="mapOutput">
    /// Returns what the flow emits for an element and the result of the update. A failed update does not fail the
    /// stream.
    /// </param>
    /// <param name="serializer">The serializer of the values. Defaults to the one of the connection.</param>
    /// <param name="jsOpts">JetStream options, such as the domain. Defaults to the settings of the connection.</param>
    /// <param name="kvOpts">Key-value options.</param>
    /// <param name="cancellationToken">Fails the stream when cancelled.</param>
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
            // Create: Initialize the KV store once when the stream starts.
            create: async () =>
            {
                var js = jsOpts == null ? new NatsJSOpts(connection.Opts) : jsOpts;
                var jsContext = new NatsJSContext(connection, js);
                var kvContext = kvOpts == null ? new NatsKVContext(jsContext) : new NatsKVContext(jsContext, kvOpts);
                return await kvContext.GetStoreAsync(storeName, cancellationToken);
            },
            // Process: Use the store to perform TryUpdate for each element.
            process: async (store, input) =>
            {
                var value = mapMsg(input);
                var expectedRevision = revisionSelector(input);
                var result = await store.TryUpdateAsync(key, value, expectedRevision, serializer, cancellationToken: cancellationToken);
                // TryUpdateAsync returns NatsResult<ulong> (new revision on success).
                return mapOutput(input, result);
            },
            // Close: No explicit cleanup needed for INatsKVStore in NATS.Net.
            close: _ => Task.CompletedTask);
    }

    /// <summary>Creates a flow that updates a key of its own for every element, if its revision matches.</summary>
    /// <remarks>
    /// Updates a key only if it still has the expected revision, so that concurrent changes are not overwritten.
    /// </remarks>
    /// <param name="connection">The NATS connection.</param>
    /// <param name="storeName">The name of the bucket. It must exist.</param>
    /// <param name="keySelector">Returns the key for an element.</param>
    /// <param name="mapMsg">Returns the value to store for an element.</param>
    /// <param name="revisionSelector">
    /// Returns the revision that the key must still have. Use 0 for a key that must not exist.
    /// </param>
    /// <param name="mapOutput">
    /// Returns what the flow emits for an element and its new revision, which is empty if the update failed. A
    /// failed update does not fail the stream.
    /// </param>
    /// <param name="serializer">The serializer of the values. Defaults to the one of the connection.</param>
    /// <param name="jsOpts">JetStream options, such as the domain. Defaults to the settings of the connection.</param>
    /// <param name="kvOpts">Key-value options.</param>
    /// <param name="cancellationToken">Fails the stream when cancelled.</param>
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
            // Create: Initialize the KV store once when the stream starts.
            create: async () =>
            {
                var js = jsOpts == null ? new NatsJSOpts(connection.Opts) : jsOpts;
                var jsContext = new NatsJSContext(connection, js);
                var kvContext = kvOpts == null ? new NatsKVContext(jsContext) : new NatsKVContext(jsContext, kvOpts);
                return await kvContext.GetStoreAsync(storeName, cancellationToken);
            },
            // Process: Use the store to perform TryUpdate with dynamic key for each element.
            process: async (store, input) =>
            {
                var key = keySelector(input);
                var value = mapMsg(input);
                var expectedRevision = revisionSelector(input);
                var result = await store.TryUpdateAsync(key, value, expectedRevision, serializer, cancellationToken: cancellationToken);
                // Converting NatsResult to Option for backward compatibility.
                return mapOutput(input, result.Success ? result.Value : Option<ulong>.None);
            },
            // Close: No explicit cleanup needed for INatsKVStore in NATS.Net.
            close: _ => Task.CompletedTask);
    }

    /// <summary>
    /// Creates a flow that updates one key for every element, and tries again if its revision does not match.
    /// </summary>
    /// <remarks>
    /// Updates a key only if it still has the expected revision, so that concurrent changes are not overwritten.
    /// </remarks>
    /// <param name="connection">The NATS connection.</param>
    /// <param name="storeName">The name of the bucket. It must exist.</param>
    /// <param name="key">The key to write.</param>
    /// <param name="mapMsg">Returns the value to store for an element.</param>
    /// <param name="revisionSelector">
    /// Returns the revision that the key must still have. Use 0 for a key that must not exist.
    /// </param>
    /// <param name="onRetryDecision">
    /// Decides after each failed attempt whether to try again, and with which value and revision.
    /// </param>
    /// <param name="mapOutput">
    /// Returns what the flow emits for an element and the result of the update. A failed update does not fail the
    /// stream.
    /// </param>
    /// <param name="maxRetries">How often to try again after the first attempt.</param>
    /// <param name="serializer">The serializer of the values. Defaults to the one of the connection.</param>
    /// <param name="jsOpts">JetStream options, such as the domain. Defaults to the settings of the connection.</param>
    /// <param name="kvOpts">Key-value options.</param>
    /// <param name="cancellationToken">Fails the stream when cancelled.</param>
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
            // Create: Initialize the KV store once when the stream starts.
            create: async () =>
            {
                var js = jsOpts == null ? new NatsJSOpts(connection.Opts) : jsOpts;
                var jsContext = new NatsJSContext(connection, js);
                var kvContext = kvOpts == null ? new NatsKVContext(jsContext) : new NatsKVContext(jsContext, kvOpts);
                return await kvContext.GetStoreAsync(storeName, cancellationToken);
            },
            // Process: Try update with retry loop.
            process: async (store, input) =>
            {
                var currentValue = mapMsg(input);
                var currentRevision = revisionSelector(input);
                var attemptNumber = 0;

                while (true)
                {
                    // Try the update.
                    var result = await store.TryUpdateAsync(key, currentValue, currentRevision, serializer, cancellationToken: cancellationToken);

                    // Success. Emit the result.
                    if (result.Success)
                    {
                        return mapOutput(input, result);
                    }

                    // Failed. Check if we should retry.
                    if (attemptNumber >= maxRetries)
                    {
                        // Max retries reached, give up.
                        return mapOutput(input, result);
                    }

                    // Ask the user what to do.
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
                            // User says stop. Emit their final result.
                            return mapOutput(input, stop.FinalResult);

                        case KvRetryDecision<TMsg>.Retry retry:
                            // User says retry. Update params and loop.
                            currentValue = retry.NewValue;
                            currentRevision = retry.NewRevision;
                            attemptNumber++;
                            break;

                        default:
                            // Shouldn't happen but be safe.
                            return mapOutput(input, result);
                    }
                }
            },
            // Close: No explicit cleanup needed for INatsKVStore in NATS.Net.
            close: _ => Task.CompletedTask);
    }

    /// <summary>
    /// Creates a flow that updates a key of its own for every element, and tries again if its revision does not
    /// match.
    /// </summary>
    /// <remarks>
    /// Updates a key only if it still has the expected revision, so that concurrent changes are not overwritten.
    /// </remarks>
    /// <param name="connection">The NATS connection.</param>
    /// <param name="storeName">The name of the bucket. It must exist.</param>
    /// <param name="keySelector">Returns the key for an element.</param>
    /// <param name="mapMsg">Returns the value to store for an element.</param>
    /// <param name="revisionSelector">
    /// Returns the revision that the key must still have. Use 0 for a key that must not exist.
    /// </param>
    /// <param name="onRetryDecision">
    /// Decides after each failed attempt whether to try again, and with which value and revision.
    /// </param>
    /// <param name="mapOutput">
    /// Returns what the flow emits for an element and the result of the update. A failed update does not fail the
    /// stream.
    /// </param>
    /// <param name="maxRetries">How often to try again after the first attempt.</param>
    /// <param name="serializer">The serializer of the values. Defaults to the one of the connection.</param>
    /// <param name="jsOpts">JetStream options, such as the domain. Defaults to the settings of the connection.</param>
    /// <param name="kvOpts">Key-value options.</param>
    /// <param name="cancellationToken">Fails the stream when cancelled.</param>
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
            // Create: Initialize the KV store once when the stream starts.
            create: async () =>
            {
                var js = jsOpts == null ? new NatsJSOpts(connection.Opts) : jsOpts;
                var jsContext = new NatsJSContext(connection, js);
                var kvContext = kvOpts == null ? new NatsKVContext(jsContext) : new NatsKVContext(jsContext, kvOpts);
                return await kvContext.GetStoreAsync(storeName, cancellationToken);
            },
            // Process: Try update with retry loop and dynamic key.
            process: async (store, input) =>
            {
                var key = keySelector(input);
                var currentValue = mapMsg(input);
                var currentRevision = revisionSelector(input);
                var attemptNumber = 0;

                while (true)
                {
                    // Try the update.
                    var result = await store.TryUpdateAsync(key, currentValue, currentRevision, serializer, cancellationToken: cancellationToken);

                    // Success. Emit the result.
                    if (result.Success)
                    {
                        return mapOutput(input, result);
                    }

                    // Failed. Check if we should retry.
                    if (attemptNumber >= maxRetries)
                    {
                        // Max retries reached, give up.
                        return mapOutput(input, result);
                    }

                    // Ask the user what to do.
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
                            // User says stop. Emit their final result.
                            return mapOutput(input, stop.FinalResult);

                        case KvRetryDecision<TMsg>.Retry retry:
                            // User says retry. Update params and loop.
                            currentValue = retry.NewValue;
                            currentRevision = retry.NewRevision;
                            attemptNumber++;
                            break;

                        default:
                            // Shouldn't happen but be safe.
                            return mapOutput(input, result);
                    }
                }
            },
            // Close: No explicit cleanup needed for INatsKVStore in NATS.Net.
            close: _ => Task.CompletedTask);
    }
}

