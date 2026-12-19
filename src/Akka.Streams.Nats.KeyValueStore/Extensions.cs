using Akka.Streams.Dsl;
using Akka.Util;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.KeyValueStore;

namespace Akka.Streams.Nats.KeyValueStore;

/// <summary>The flows of <see cref="NatsKVDsl"/> as methods of a source.</summary>
public static class SourceExtensions
{
    /// <inheritdoc cref="NatsKVDsl.KvPut{TIn,TMsg,TOut}"/>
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

    /// <inheritdoc cref="NatsKVDsl.KvPutDynamic{TIn,TMsg,TOut}"/>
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

    /// <inheritdoc cref="NatsKVDsl.KvTryUpdate{TIn,TMsg,TOut}"/>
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

    /// <inheritdoc cref="NatsKVDsl.KvTryUpdateDynamic{TIn,TMsg,TOut}"/>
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

    /// <inheritdoc cref="NatsKVDsl.KvTryUpdateWithRetry{TIn,TMsg,TOut}"/>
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

    /// <inheritdoc cref="NatsKVDsl.KvTryUpdateWithRetryDynamic{TIn,TMsg,TOut}"/>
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
}

/// <summary>The flows of <see cref="NatsKVDsl"/> as methods of a flow.</summary>
public static class FlowExtensions
{
    /// <inheritdoc cref="NatsKVDsl.KvPut{TIn,TMsg,TOut}"/>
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

    /// <inheritdoc cref="NatsKVDsl.KvPutDynamic{TIn,TMsg,TOut}"/>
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

    /// <inheritdoc cref="NatsKVDsl.KvTryUpdate{TIn,TMsg,TOut}"/>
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

    /// <inheritdoc cref="NatsKVDsl.KvTryUpdateDynamic{TIn,TMsg,TOut}"/>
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

    /// <inheritdoc cref="NatsKVDsl.KvTryUpdateWithRetry{TIn,TMsg,TOut}"/>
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

    /// <inheritdoc cref="NatsKVDsl.KvTryUpdateWithRetryDynamic{TIn,TMsg,TOut}"/>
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
}
