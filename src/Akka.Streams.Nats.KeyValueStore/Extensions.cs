using Akka.Streams.Dsl;
using Akka.Util;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.KeyValueStore;

namespace Akka.Streams.Nats.KeyValueStore;

/// <summary>
/// Super kawaii extension methods for fluent NATS KeyValue Store operations~! 🗝️✨
/// These make it easy to chain KV operations directly on Sources and Flows! So convenient~! uwu
/// </summary>
/// <remarks>
/// CopilotNotes: These extensions wrap the static DSL methods to provide a more fluent API.
/// Users can now chain like: source.KvPut(...).KvWatchKey(...) instead of nested DSL calls.
/// All parameters match the static DSL methods for consistency! (◕‿◕)♡
/// </remarks>
public static class SourceExtensions
{
    #region KV Put Extensions

    /// <summary>
    /// Performs a KV Put operation for each element using a fixed key~! 📝✨
    /// </summary>
    public static Source<TOut, TMat> KvPut<TIn, TMat, TMsg, TOut>(
        this Source<TIn, TMat> source,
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
        return source.Via(NatsKVDsl.KvPut(
            connection, 
            storeName, 
            key, 
            mapMsg, 
            mapOutput, 
            serializer, 
            jsOpts, 
            kvOpts, 
            cancellationToken));
    }

    /// <summary>
    /// Performs a KV Put operation for each element with dynamic key selection~! 📝✨
    /// </summary>
    public static Source<TOut, TMat> KvPutDynamic<TIn, TMat, TMsg, TOut>(
        this Source<TIn, TMat> source,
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
        return source.Via(NatsKVDsl.KvPutDynamic(
            connection,
            storeName,
            keySelector,
            mapMsg,
            mapOutput,
            serializer,
            jsOpts,
            kvOpts,
            cancellationToken));
    }

    #endregion

    #region KV TryUpdate Extensions

    /// <summary>
    /// Performs a KV TryUpdate operation for each element using a fixed key~! 🔄✨
    /// </summary>
    public static Source<TOut, TMat> KvTryUpdate<TIn, TMat, TMsg, TOut>(
        this Source<TIn, TMat> source,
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
        return source.Via(NatsKVDsl.KvTryUpdate(
            connection,
            storeName,
            key,
            mapMsg,
            revisionSelector,
            mapOutput,
            serializer,
            jsOpts,
            kvOpts,
            cancellationToken));
    }

    /// <summary>
    /// Performs a KV TryUpdate operation for each element with dynamic key selection~! 🔄✨
    /// </summary>
    public static Source<TOut, TMat> KvTryUpdateDynamic<TIn, TMat, TMsg, TOut>(
        this Source<TIn, TMat> source,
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
        return source.Via(NatsKVDsl.KvTryUpdateDynamic(
            connection,
            storeName,
            keySelector,
            mapMsg,
            revisionSelector,
            mapOutput,
            serializer,
            jsOpts,
            kvOpts,
            cancellationToken));
    }

    #endregion

    #region KV TryUpdate With Retry Extensions

    /// <summary>
    /// Performs a KV TryUpdate with automatic retries using a fixed key~! 🔄✨
    /// </summary>
    public static Source<TOut, TMat> KvTryUpdateWithRetry<TIn, TMat, TMsg, TOut>(
        this Source<TIn, TMat> source,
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
        return source.Via(NatsKVDsl.KvTryUpdateWithRetry(
            connection,
            storeName,
            key,
            mapMsg,
            revisionSelector,
            onRetryDecision,
            mapOutput,
            maxRetries,
            serializer,
            jsOpts,
            kvOpts,
            cancellationToken));
    }

    /// <summary>
    /// Performs a KV TryUpdate with automatic retries with dynamic key selection~! 🔄✨
    /// </summary>
    public static Source<TOut, TMat> KvTryUpdateWithRetryDynamic<TIn, TMat, TMsg, TOut>(
        this Source<TIn, TMat> source,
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
        return source.Via(NatsKVDsl.KvTryUpdateWithRetryDynamic(
            connection,
            storeName,
            keySelector,
            mapMsg,
            revisionSelector,
            onRetryDecision,
            mapOutput,
            maxRetries,
            serializer,
            jsOpts,
            kvOpts,
            cancellationToken));
    }

    #endregion
}

/// <summary>
/// Super kawaii extension methods for fluent NATS KeyValue Store operations on Flows~! 🗝️✨
/// </summary>
public static class FlowExtensions
{
    #region KV Put Extensions

    /// <summary>
    /// Performs a KV Put operation for each element using a fixed key~! 📝✨
    /// </summary>
    public static Flow<TIn, TOut, TMat> KvPut<TIn, TOut, TMat, TMsg>(
        this Flow<TIn, TIn, TMat> flow,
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
        return flow.ViaMaterialized(NatsKVDsl.KvPut(
            connection,
            storeName,
            key,
            mapMsg,
            mapOutput,
            serializer,
            jsOpts,
            kvOpts,
            cancellationToken), Keep.Left);
    }

    /// <summary>
    /// Performs a KV Put operation for each element with dynamic key selection~! 📝✨
    /// </summary>
    public static Flow<TIn, TOut, TMat> KvPutDynamic<TIn, TOut, TMat, TMsg>(
        this Flow<TIn, TIn, TMat> flow,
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
        return flow.ViaMaterialized(NatsKVDsl.KvPutDynamic(
            connection,
            storeName,
            keySelector,
            mapMsg,
            mapOutput,
            serializer,
            jsOpts,
            kvOpts,
            cancellationToken), Keep.Left);
    }

    #endregion

    #region KV TryUpdate Extensions

    /// <summary>
    /// Performs a KV TryUpdate operation for each element using a fixed key~! 🔄✨
    /// </summary>
    public static Flow<TIn, TOut, TMat> KvTryUpdate<TIn, TOut, TMat, TMsg>(
        this Flow<TIn, TIn, TMat> flow,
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
        return flow.ViaMaterialized(NatsKVDsl.KvTryUpdate(
            connection,
            storeName,
            key,
            mapMsg,
            revisionSelector,
            mapOutput,
            serializer,
            jsOpts,
            kvOpts,
            cancellationToken), Keep.Left);
    }

    /// <summary>
    /// Performs a KV TryUpdate operation for each element with dynamic key selection~! 🔄✨
    /// </summary>
    public static Flow<TIn, TOut, TMat> KvTryUpdateDynamic<TIn, TOut, TMat, TMsg>(
        this Flow<TIn, TIn, TMat> flow,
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
        return flow.ViaMaterialized(NatsKVDsl.KvTryUpdateDynamic(
            connection,
            storeName,
            keySelector,
            mapMsg,
            revisionSelector,
            mapOutput,
            serializer,
            jsOpts,
            kvOpts,
            cancellationToken), Keep.Left);
    }

    #endregion

    #region KV TryUpdate With Retry Extensions

    /// <summary>
    /// Performs a KV TryUpdate with automatic retries using a fixed key~! 🔄✨
    /// </summary>
    public static Flow<TIn, TOut, TMat> KvTryUpdateWithRetry<TIn, TOut, TMat, TMsg>(
        this Flow<TIn, TIn, TMat> flow,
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
        return flow.ViaMaterialized(NatsKVDsl.KvTryUpdateWithRetry(
            connection,
            storeName,
            key,
            mapMsg,
            revisionSelector,
            onRetryDecision,
            mapOutput,
            maxRetries,
            serializer,
            jsOpts,
            kvOpts,
            cancellationToken), Keep.Left);
    }

    /// <summary>
    /// Performs a KV TryUpdate with automatic retries with dynamic key selection~! 🔄✨
    /// </summary>
    public static Flow<TIn, TOut, TMat> KvTryUpdateWithRetryDynamic<TIn, TOut, TMat, TMsg>(
        this Flow<TIn, TIn, TMat> flow,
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
        return flow.ViaMaterialized(NatsKVDsl.KvTryUpdateWithRetryDynamic(
            connection,
            storeName,
            keySelector,
            mapMsg,
            revisionSelector,
            onRetryDecision,
            mapOutput,
            maxRetries,
            serializer,
            jsOpts,
            kvOpts,
            cancellationToken), Keep.Left);
    }

    #endregion
}

