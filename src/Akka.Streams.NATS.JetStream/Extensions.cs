using Akka.Streams.Dsl;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;

namespace Akka.Streams.NATS.JetStream;

/// <summary>
/// Super kawaii extension methods for fluent NATS JetStream operations~! 🚀✨
/// These make it easy to chain JetStream operations directly on Sources and Flows! So convenient~! uwu
/// </summary>
/// <remarks>
/// CopilotNotes: These extensions wrap the static DSL methods to provide a more fluent API.
/// Users can now chain like: source.JsPublish(...).JsPublishDynamic(...) instead of nested DSL calls.
/// All parameters match the static DSL methods for consistency! (◕‿◕)♡
/// </remarks>
public static class SourceExtensions
{
    #region JsPublish Extensions

    /// <summary>
    /// Publishes each element to a fixed JetStream subject~! 📤✨
    /// </summary>
    /// <typeparam name="TIn">Input element type</typeparam>
    /// <typeparam name="TMat">Materialized value type</typeparam>
    /// <typeparam name="TMsg">Message type to publish</typeparam>
    /// <typeparam name="TOut">Output element type</typeparam>
    /// <param name="source">The source to extend</param>
    /// <param name="connection">NATS connection</param>
    /// <param name="subject">Subject to publish to (fixed)</param>
    /// <param name="mapMsg">Function to map input to message</param>
    /// <param name="mapOutput">Function to map (input, ack) to output</param>
    /// <param name="serializer">Optional serializer</param>
    /// <param name="opts">Optional publish options</param>
    /// <param name="jsOpts">Optional JetStream options</param>
    /// <param name="parallelism">How many publishes may be in flight at once. Results keep the input order. With more than one, messages can reach the server out of order.</param>
    /// <param name="failOnRejection">Fail the stream when the server rejects a message. Defaults to true.</param>
    /// <param name="cancellationToken">Optional cancellation token</param>
    /// <returns>A source that emits mapped outputs after publishing! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧</returns>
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

    /// <summary>
    /// Publishes each element to a dynamically selected JetStream subject~! 📤✨
    /// </summary>
    /// <typeparam name="TIn">Input element type</typeparam>
    /// <typeparam name="TMat">Materialized value type</typeparam>
    /// <typeparam name="TMsg">Message type to publish</typeparam>
    /// <typeparam name="TOut">Output element type</typeparam>
    /// <param name="source">The source to extend</param>
    /// <param name="connection">NATS connection</param>
    /// <param name="subjectSelector">Function to select subject per element</param>
    /// <param name="mapMsg">Function to map input to message</param>
    /// <param name="mapOutput">Function to map (input, ack) to output</param>
    /// <param name="serializer">Optional serializer</param>
    /// <param name="opts">Optional publish options</param>
    /// <param name="jsOpts">Optional JetStream options</param>
    /// <param name="parallelism">How many publishes may be in flight at once. Results keep the input order. With more than one, messages can reach the server out of order.</param>
    /// <param name="failOnRejection">Fail the stream when the server rejects a message. Defaults to true.</param>
    /// <param name="cancellationToken">Optional cancellation token</param>
    /// <returns>A source that emits mapped outputs with dynamic routing! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧</returns>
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

    #endregion
}

/// <summary>
/// Super kawaii extension methods for fluent NATS JetStream operations on Flows~! 🚀✨
/// </summary>
public static class FlowExtensions
{
    #region JsPublish Extensions

    /// <summary>
    /// Publishes each element to a fixed JetStream subject~! 📤✨
    /// </summary>
    /// <typeparam name="TIn">Input element type</typeparam>
    /// <typeparam name="TOut">Output element type</typeparam>
    /// <typeparam name="TMat">Materialized value type</typeparam>
    /// <typeparam name="TMsg">Message type to publish</typeparam>
    /// <param name="flow">The flow to extend</param>
    /// <param name="connection">NATS connection</param>
    /// <param name="subject">Subject to publish to (fixed)</param>
    /// <param name="mapMsg">Function to map input to message</param>
    /// <param name="mapOutput">Function to map (input, ack) to output</param>
    /// <param name="serializer">Optional serializer</param>
    /// <param name="opts">Optional publish options</param>
    /// <param name="jsOpts">Optional JetStream options</param>
    /// <param name="parallelism">How many publishes may be in flight at once. Results keep the input order. With more than one, messages can reach the server out of order.</param>
    /// <param name="failOnRejection">Fail the stream when the server rejects a message. Defaults to true.</param>
    /// <param name="cancellationToken">Optional cancellation token</param>
    /// <returns>A flow that publishes and emits mapped outputs! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧</returns>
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

    /// <summary>
    /// Publishes each element to a dynamically selected JetStream subject~! 📤✨
    /// </summary>
    /// <typeparam name="TIn">Input element type</typeparam>
    /// <typeparam name="TOut">Output element type</typeparam>
    /// <typeparam name="TMat">Materialized value type</typeparam>
    /// <typeparam name="TMsg">Message type to publish</typeparam>
    /// <param name="flow">The flow to extend</param>
    /// <param name="connection">NATS connection</param>
    /// <param name="subjectSelector">Function to select subject per element</param>
    /// <param name="mapMsg">Function to map input to message</param>
    /// <param name="mapOutput">Function to map (input, ack) to output</param>
    /// <param name="serializer">Optional serializer</param>
    /// <param name="opts">Optional publish options</param>
    /// <param name="jsOpts">Optional JetStream options</param>
    /// <param name="parallelism">How many publishes may be in flight at once. Results keep the input order. With more than one, messages can reach the server out of order.</param>
    /// <param name="failOnRejection">Fail the stream when the server rejects a message. Defaults to true.</param>
    /// <param name="cancellationToken">Optional cancellation token</param>
    /// <returns>A flow that publishes with dynamic routing! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧</returns>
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

    #endregion
}

