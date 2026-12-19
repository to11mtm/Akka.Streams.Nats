using Akka.Streams.Dsl;
using Akka.Streams.Nats.Shared;
using Microsoft.Extensions.Primitives;
using NATS.Client.Core;
using NATS.Client.JetStream;

namespace Akka.Streams.Nats.JetStream;

public static partial class JetStream
{
    /// <summary>
    /// Creates a flow that publishes messages which carry their own subject, headers and message ID, and emits the
    /// answer of the server together with their pass-through values.
    /// </summary>
    /// <param name="connection">The NATS connection.</param>
    /// <param name="serializer">The payload serializer. Defaults to the one of the connection.</param>
    /// <param name="opts">Publish options for messages that have none of their own.</param>
    /// <param name="jsOpts">JetStream options.</param>
    /// <param name="parallelism">How many publishes may be in flight at once. Results keep the input order. With more than one, messages can reach the server out of order.</param>
    /// <param name="failOnRejection">
    /// When true (the default), a message that the server rejects fails the stream with <see cref="NatsJSApiException"/>.
    /// When false, check the error of <see cref="JsPublishResult{TPassThrough}.Ack"/>.
    /// </param>
    /// <param name="cancellationToken">Fails the stream when cancelled.</param>
    public static Flow<JsPublishMessage<T, TPassThrough>, JsPublishResult<TPassThrough>, NotUsed>
        JsPublishMessageFlow<T, TPassThrough>(
            INatsConnection connection,
            INatsSerialize<T>? serializer = null,
            NatsJSPubOpts? opts = null,
            NatsJSOpts? jsOpts = null,
            int parallelism = 1,
            bool failOnRejection = true,
            CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(connection);
        RejectSharedMessageId(opts);

        var context = CreateContext(connection, jsOpts);

        return AsyncFlow.Create<JsPublishMessage<T, TPassThrough>, JsPublishResult<TPassThrough>>(
            parallelism,
            async message =>
            {
                var messageOpts = message.Opts ?? opts;
                if (message.MsgId != null)
                    messageOpts = (messageOpts ?? new NatsJSPubOpts()) with { MsgId = message.MsgId };

                var ack = await context.PublishAsync(
                    message.Subject,
                    message.Data,
                    serializer,
                    messageOpts,
                    // The client adds its own headers to the instance it gets, so give it a copy.
                    message.Headers == null ? null : new NatsHeaders(new Dictionary<string, StringValues>(message.Headers)),
                    cancellationToken);

                ThrowIfRejected(ack, failOnRejection);

                return new JsPublishResult<TPassThrough>(ack, message.PassThrough);
            });
    }

    /// <summary>
    /// Creates a sink that publishes messages which carry their own subject, headers and message ID, and counts the
    /// accepted ones.
    /// </summary>
    /// <param name="connection">The NATS connection.</param>
    /// <param name="serializer">The payload serializer. Defaults to the one of the connection.</param>
    /// <param name="opts">Publish options for messages that have none of their own.</param>
    /// <param name="jsOpts">JetStream options.</param>
    /// <param name="parallelism">How many publishes may be in flight at once. With more than one, messages can reach the server out of order.</param>
    /// <param name="failOnRejection">
    /// When true (the default), a message that the server rejects fails the stream with <see cref="NatsJSApiException"/>.
    /// When false, rejected messages are left out of the count.
    /// </param>
    /// <param name="cancellationToken">Fails the stream when cancelled.</param>
    public static Sink<JsPublishMessage<T, TPassThrough>, Task<long>> JsPublishMessageSink<T, TPassThrough>(
        INatsConnection connection,
        INatsSerialize<T>? serializer = null,
        NatsJSPubOpts? opts = null,
        NatsJSOpts? jsOpts = null,
        int parallelism = 1,
        bool failOnRejection = true,
        CancellationToken cancellationToken = default)
    {
        return JsPublishMessageFlow<T, TPassThrough>(
                connection, serializer, opts, jsOpts, parallelism, failOnRejection, cancellationToken)
            .Select(result => result.Ack)
            .ToMaterialized(CountAccepted, Keep.Right);
    }

    /// <summary>
    /// Creates a flow that acknowledges, rejects or terminates consumed messages, and emits each <see cref="JsAck"/>
    /// once it is sent.
    /// </summary>
    /// <param name="parallelism">How many acknowledgements may be in flight at once. Results keep the input order.</param>
    /// <param name="confirm">
    /// When true, wait until the server confirms each acknowledgement. Without it, an acknowledgement that gets lost
    /// goes unnoticed and the message is delivered again.
    /// </param>
    /// <param name="cancellationToken">Fails the stream when cancelled.</param>
    public static Flow<JsAck, JsAck, NotUsed> JsAckFlow(
        int parallelism = 1,
        bool confirm = false,
        CancellationToken cancellationToken = default)
    {
        return AsyncFlow.Create<JsAck, JsAck>(parallelism, async ack =>
        {
            await ack.SendAsync(confirm, cancellationToken);
            return ack;
        });
    }

    /// <summary>Creates a sink that acknowledges, rejects or terminates consumed messages.</summary>
    /// <param name="parallelism">How many acknowledgements may be in flight at once.</param>
    /// <param name="confirm">
    /// When true, wait until the server confirms each acknowledgement. Without it, an acknowledgement that gets lost
    /// goes unnoticed and the message is delivered again.
    /// </param>
    /// <param name="cancellationToken">Fails the stream when cancelled.</param>
    public static Sink<JsAck, Task<Done>> JsAckSink(
        int parallelism = 1,
        bool confirm = false,
        CancellationToken cancellationToken = default)
    {
        return JsAckFlow(parallelism, confirm, cancellationToken).ToMaterialized(Sink.Ignore<JsAck>(), Keep.Right);
    }
}
