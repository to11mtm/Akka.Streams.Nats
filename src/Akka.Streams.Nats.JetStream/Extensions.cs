using Akka.Streams.Dsl;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;

namespace Akka.Streams.Nats.JetStream;

/// <summary>The flows of <see cref="JetStream"/> as methods of a source.</summary>
public static class SourceExtensions
{
    /// <inheritdoc cref="JetStream.JsPublish{TIn,TMsg,TOut}"/>
    public static Source<TOut, TMat> JsPublish<TIn, TMat, TMsg, TOut>(
        this Source<TIn, TMat> source,
        INatsConnection connection,
        string subject,
        Func<TIn, TMsg> mapMsg,
        Func<TIn, PubAckResponse, TOut> mapOutput,
        INatsSerialize<TMsg>? serializer = null,
        NatsJSPubOpts? opts = null,
        NatsJSOpts? jsOpts = null,
        int parallelism = 1,
        bool failOnRejection = true,
        CancellationToken cancellationToken = default)
    {
        return source.Via(JetStream.JsPublish(
            connection,
            subject,
            mapMsg,
            mapOutput,
            serializer,
            opts,
            jsOpts,
            parallelism,
            failOnRejection,
            cancellationToken));
    }

    /// <inheritdoc cref="JetStream.JsPublishDynamic{TIn,TMsg,TOut}"/>
    public static Source<TOut, TMat> JsPublishDynamic<TIn, TMat, TMsg, TOut>(
        this Source<TIn, TMat> source,
        INatsConnection connection,
        Func<TIn, string> subjectSelector,
        Func<TIn, TMsg> mapMsg,
        Func<TIn, PubAckResponse, TOut> mapOutput,
        INatsSerialize<TMsg>? serializer = null,
        NatsJSPubOpts? opts = null,
        NatsJSOpts? jsOpts = null,
        int parallelism = 1,
        bool failOnRejection = true,
        CancellationToken cancellationToken = default)
    {
        return source.Via(JetStream.JsPublishDynamic(
            connection,
            subjectSelector,
            mapMsg,
            mapOutput,
            serializer,
            opts,
            jsOpts,
            parallelism,
            failOnRejection,
            cancellationToken));
    }
}

/// <summary>The flows of <see cref="JetStream"/> as methods of a flow.</summary>
public static class FlowExtensions
{
    /// <inheritdoc cref="JetStream.JsPublish{TIn,TMsg,TOut}"/>
    public static Flow<TIn, TOut, TMat> JsPublish<TIn, TOut, TMat, TMsg>(
        this Flow<TIn, TIn, TMat> flow,
        INatsConnection connection,
        string subject,
        Func<TIn, TMsg> mapMsg,
        Func<TIn, PubAckResponse, TOut> mapOutput,
        INatsSerialize<TMsg>? serializer = null,
        NatsJSPubOpts? opts = null,
        NatsJSOpts? jsOpts = null,
        int parallelism = 1,
        bool failOnRejection = true,
        CancellationToken cancellationToken = default)
    {
        return flow.ViaMaterialized(JetStream.JsPublish(
            connection,
            subject,
            mapMsg,
            mapOutput,
            serializer,
            opts,
            jsOpts,
            parallelism,
            failOnRejection,
            cancellationToken), Keep.Left);
    }

    /// <inheritdoc cref="JetStream.JsPublishDynamic{TIn,TMsg,TOut}"/>
    public static Flow<TIn, TOut, TMat> JsPublishDynamic<TIn, TOut, TMat, TMsg>(
        this Flow<TIn, TIn, TMat> flow,
        INatsConnection connection,
        Func<TIn, string> subjectSelector,
        Func<TIn, TMsg> mapMsg,
        Func<TIn, PubAckResponse, TOut> mapOutput,
        INatsSerialize<TMsg>? serializer = null,
        NatsJSPubOpts? opts = null,
        NatsJSOpts? jsOpts = null,
        int parallelism = 1,
        bool failOnRejection = true,
        CancellationToken cancellationToken = default)
    {
        return flow.ViaMaterialized(JetStream.JsPublishDynamic(
            connection,
            subjectSelector,
            mapMsg,
            mapOutput,
            serializer,
            opts,
            jsOpts,
            parallelism,
            failOnRejection,
            cancellationToken), Keep.Left);
    }
}
