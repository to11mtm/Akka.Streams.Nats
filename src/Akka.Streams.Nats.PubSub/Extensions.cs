using Akka.Streams.Dsl;
using NATS.Client.Core;

namespace Akka.Streams.Nats.PubSub;

/// <summary>The flows of <see cref="NatsDsl"/> as methods of a source.</summary>
public static class SourceExtensions
{
    /// <inheritdoc cref="NatsDsl.Request{TRequest,TResponse}"/>
    public static Source<TResponse, TMat> Request<TRequest, TResponse, TMat>(
        this Source<TRequest, TMat> source,
        INatsConnection connection,
        string subject,
        TimeSpan? timeout = null,
        NatsSubOpts? requestOpts = null,
        int parallelism = 1,
        INatsSerialize<TRequest>? requestSerializer = null,
        INatsDeserialize<TResponse>? replySerializer = null)
    {
        return source.Via(NatsDsl.Request<TRequest, TResponse>(
            connection,
            subject,
            timeout,
            requestOpts,
            parallelism,
            requestSerializer,
            replySerializer));
    }

    /// <inheritdoc cref="NatsDsl.RequestDynamic{TRequest,TResponse}"/>
    public static Source<TResponse, TMat> RequestDynamic<TRequest, TResponse, TMat>(
        this Source<TRequest, TMat> source,
        INatsConnection connection,
        Func<TRequest, string> subjectMapper,
        TimeSpan? timeout = null,
        NatsSubOpts? requestOpts = null,
        int parallelism = 1,
        INatsSerialize<TRequest>? requestSerializer = null,
        INatsDeserialize<TResponse>? replySerializer = null)
    {
        return source.Via(NatsDsl.RequestDynamic<TRequest, TResponse>(
            connection,
            subjectMapper,
            timeout,
            requestOpts,
            parallelism,
            requestSerializer,
            replySerializer));
    }

    /// <inheritdoc cref="NatsDsl.PublishFlow{TIn,TPublish,TOut}"/>
    public static Source<TOut, TMat> PublishFlow<TIn, TPublish, TOut, TMat>(
        this Source<TIn, TMat> source,
        INatsConnection connection,
        string subject,
        Func<TIn, TPublish> publishMapper,
        Func<TIn, TOut> outputMapper,
        NatsPubOpts? opts = null,
        int parallelism = 1,
        INatsSerialize<TPublish>? serializer = null)
    {
        return source.Via(NatsDsl.PublishFlow<TIn, TPublish, TOut>(
            connection,
            subject,
            publishMapper,
            outputMapper,
            opts,
            parallelism,
            serializer));
    }

    /// <inheritdoc cref="NatsDsl.PublishFlowDynamic{TIn,TPublish,TOut}"/>
    public static Source<TOut, TMat> PublishFlowDynamic<TIn, TPublish, TOut, TMat>(
        this Source<TIn, TMat> source,
        INatsConnection connection,
        Func<TIn, string> subjectMapper,
        Func<TIn, TPublish> publishMapper,
        Func<TIn, TOut> outputMapper,
        NatsPubOpts? opts = null,
        int parallelism = 1,
        INatsSerialize<TPublish>? serializer = null)
    {
        return source.Via(NatsDsl.PublishFlowDynamic<TIn, TPublish, TOut>(
            connection,
            subjectMapper,
            publishMapper,
            outputMapper,
            opts,
            parallelism,
            serializer));
    }
}

/// <summary>The flows of <see cref="NatsDsl"/> as methods of a flow.</summary>
public static class FlowExtensions
{
    /// <inheritdoc cref="NatsDsl.Request{TRequest,TResponse}"/>
    public static Flow<TRequest, TResponse, TMat> Request<TRequest, TResponse, TMat>(
        this Flow<TRequest, TRequest, TMat> flow,
        INatsConnection connection,
        string subject,
        TimeSpan? timeout = null,
        NatsSubOpts? requestOpts = null,
        int parallelism = 1,
        INatsSerialize<TRequest>? requestSerializer = null,
        INatsDeserialize<TResponse>? replySerializer = null)
    {
        return flow.ViaMaterialized(NatsDsl.Request<TRequest, TResponse>(
            connection,
            subject,
            timeout,
            requestOpts,
            parallelism,
            requestSerializer,
            replySerializer), Keep.Left);
    }

    /// <inheritdoc cref="NatsDsl.RequestDynamic{TRequest,TResponse}"/>
    public static Flow<TRequest, TResponse, TMat> RequestDynamic<TRequest, TResponse, TMat>(
        this Flow<TRequest, TRequest, TMat> flow,
        INatsConnection connection,
        Func<TRequest, string> subjectMapper,
        TimeSpan? timeout = null,
        NatsSubOpts? requestOpts = null,
        int parallelism = 1,
        INatsSerialize<TRequest>? requestSerializer = null,
        INatsDeserialize<TResponse>? replySerializer = null)
    {
        return flow.ViaMaterialized(NatsDsl.RequestDynamic<TRequest, TResponse>(
            connection,
            subjectMapper,
            timeout,
            requestOpts,
            parallelism,
            requestSerializer,
            replySerializer), Keep.Left);
    }

    /// <inheritdoc cref="NatsDsl.PublishFlow{TIn,TPublish,TOut}"/>
    public static Flow<TIn, TOut, TMat> PublishFlow<TIn, TOut, TMat, TPublish>(
        this Flow<TIn, TIn, TMat> flow,
        INatsConnection connection,
        string subject,
        Func<TIn, TPublish> publishMapper,
        Func<TIn, TOut> outputMapper,
        NatsPubOpts? opts = null,
        int parallelism = 1,
        INatsSerialize<TPublish>? serializer = null)
    {
        return flow.ViaMaterialized(NatsDsl.PublishFlow<TIn, TPublish, TOut>(
            connection,
            subject,
            publishMapper,
            outputMapper,
            opts,
            parallelism,
            serializer), Keep.Left);
    }

    /// <inheritdoc cref="NatsDsl.PublishFlowDynamic{TIn,TPublish,TOut}"/>
    public static Flow<TIn, TOut, TMat> PublishFlowDynamic<TIn, TOut, TMat, TPublish>(
        this Flow<TIn, TIn, TMat> flow,
        INatsConnection connection,
        Func<TIn, string> subjectMapper,
        Func<TIn, TPublish> publishMapper,
        Func<TIn, TOut> outputMapper,
        NatsPubOpts? opts = null,
        int parallelism = 1,
        INatsSerialize<TPublish>? serializer = null)
    {
        return flow.ViaMaterialized(NatsDsl.PublishFlowDynamic<TIn, TPublish, TOut>(
            connection,
            subjectMapper,
            publishMapper,
            outputMapper,
            opts,
            parallelism,
            serializer), Keep.Left);
    }
}
