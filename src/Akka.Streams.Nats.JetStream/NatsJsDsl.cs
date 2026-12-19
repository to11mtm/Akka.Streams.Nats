using System.Runtime.CompilerServices;
using Akka.Streams.Dsl;
using Akka.Streams.Nats.Shared;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;

namespace Akka.Streams.Nats.JetStream;

/// <summary>Sources, flows and sinks for NATS JetStream.</summary>
/// <remarks>
/// Streams and consumers must exist already. The sources do not acknowledge messages: do it with
/// <see cref="JsAckSink"/> or with the methods of the message.
/// </remarks>
public static partial class JetStream
{
    /// <summary>Creates a source that emits the messages of a consumer, and keeps waiting for more.</summary>
    /// <remarks>Acknowledge each message once it is processed. Otherwise the server delivers it again.</remarks>
    /// <param name="connection">The NATS connection.</param>
    /// <param name="stream">The name of the JetStream stream. It must exist.</param>
    /// <param name="consumer">The name of the consumer. It must exist.</param>
    /// <param name="serializer">The payload serializer. Defaults to the one of the connection.</param>
    /// <param name="opts">How many messages to request ahead, and for how long.</param>
    /// <param name="jsOpts">JetStream options, such as the domain. Defaults to the settings of the connection.</param>
    /// <param name="unreadable">What to do with a message whose payload cannot be deserialized.</param>
    /// <param name="cancellationToken">Completes the stream when cancelled.</param>
    public static Source<INatsJSMsg<T>, ISourceControl> Consume<T>(
        INatsConnection connection,
        string stream,
        string consumer,
        INatsDeserialize<T>? serializer = null,
        NatsJSConsumeOpts? opts = null,
        NatsJSOpts? jsOpts = null,
        UnreadablePayload unreadable = UnreadablePayload.Fail,
        CancellationToken cancellationToken = default)
    {
        return AsyncEnumerableSource.Create(async stop =>
        {
            var instance = await CreateContext(connection, jsOpts).GetConsumerAsync(stream, consumer, stop);
            return TerminateSkipped(instance.ConsumeAsync(serializer, opts, stop), unreadable, stop);
        }, cancellationToken).HandleUnreadable(unreadable, message => message.Error);
    }

    /// <summary>Creates a source that emits the messages of a stream in order, and keeps waiting for more.</summary>
    /// <remarks>
    /// It creates its own temporary consumer, which needs no acknowledgements. Use it to read a stream from some
    /// point on, not to share work.
    /// </remarks>
    /// <param name="connection">The NATS connection.</param>
    /// <param name="stream">The name of the JetStream stream. It must exist.</param>
    /// <param name="serializer">The payload serializer. Defaults to the one of the connection.</param>
    /// <param name="opts">Where to start, and which subjects to include.</param>
    /// <param name="consumeOpts">How many messages to request ahead, and for how long.</param>
    /// <param name="jsOpts">JetStream options, such as the domain. Defaults to the settings of the connection.</param>
    /// <param name="unreadable">What to do with a message whose payload cannot be deserialized.</param>
    /// <param name="cancellationToken">Completes the stream when cancelled.</param>
    public static Source<INatsJSMsg<T>, ISourceControl> ConsumeOrdered<T>(
        INatsConnection connection,
        string stream,
        INatsDeserialize<T>? serializer = null,
        NatsJSOrderedConsumerOpts? opts = null,
        NatsJSConsumeOpts? consumeOpts = null,
        NatsJSOpts? jsOpts = null,
        UnreadablePayload unreadable = UnreadablePayload.Fail,
        CancellationToken cancellationToken = default)
    {
        return AsyncEnumerableSource.Create(async stop =>
        {
            var instance = await CreateContext(connection, jsOpts).CreateOrderedConsumerAsync(stream, opts, stop);
            return instance.ConsumeAsync(serializer, consumeOpts, stop);
        }, cancellationToken).HandleUnreadable(unreadable, message => message.Error);
    }

    /// <summary>Creates a source that emits a limited number of messages of a consumer, then completes.</summary>
    /// <remarks>It completes with fewer messages when no more arrive before the fetch expires.</remarks>
    /// <param name="connection">The NATS connection.</param>
    /// <param name="stream">The name of the JetStream stream. It must exist.</param>
    /// <param name="consumer">The name of the consumer. It must exist.</param>
    /// <param name="maxMsgs">The largest number of messages to fetch. Ignored if <c>opts</c> sets it.</param>
    /// <param name="serializer">The payload serializer. Defaults to the one of the connection.</param>
    /// <param name="opts">Limits of the fetch, such as how long to wait.</param>
    /// <param name="jsOpts">JetStream options, such as the domain. Defaults to the settings of the connection.</param>
    /// <param name="unreadable">What to do with a message whose payload cannot be deserialized.</param>
    /// <param name="cancellationToken">Completes the stream when cancelled.</param>
    public static Source<INatsJSMsg<T>, ISourceControl> Fetch<T>(
        INatsConnection connection,
        string stream,
        string consumer,
        int maxMsgs,
        INatsDeserialize<T>? serializer = null,
        NatsJSFetchOpts? opts = null,
        NatsJSOpts? jsOpts = null,
        UnreadablePayload unreadable = UnreadablePayload.Fail,
        CancellationToken cancellationToken = default)
    {
        var fetchOpts = opts ?? new NatsJSFetchOpts { MaxMsgs = maxMsgs };
        if (fetchOpts.MaxMsgs == 0)
            fetchOpts = fetchOpts with { MaxMsgs = maxMsgs };

        return AsyncEnumerableSource.Create(async stop =>
        {
            var instance = await CreateContext(connection, jsOpts).GetConsumerAsync(stream, consumer, stop);
            return TerminateSkipped(instance.FetchAsync(fetchOpts, serializer, stop), unreadable, stop);
        }, cancellationToken).HandleUnreadable(unreadable, message => message.Error);
    }

    /// <summary>Creates a source that emits the next message of a consumer, then completes.</summary>
    /// <remarks>It completes without a message when none arrives before the request expires.</remarks>
    /// <param name="connection">The NATS connection.</param>
    /// <param name="stream">The name of the JetStream stream. It must exist.</param>
    /// <param name="consumer">The name of the consumer. It must exist.</param>
    /// <param name="serializer">The payload serializer. Defaults to the one of the connection.</param>
    /// <param name="opts">How long to wait.</param>
    /// <param name="jsOpts">JetStream options, such as the domain. Defaults to the settings of the connection.</param>
    /// <param name="unreadable">What to do with a message whose payload cannot be deserialized.</param>
    /// <param name="cancellationToken">Completes the stream when cancelled.</param>
    public static Source<INatsJSMsg<T>, ISourceControl> Next<T>(
        INatsConnection connection,
        string stream,
        string consumer,
        INatsDeserialize<T>? serializer = null,
        NatsJSNextOpts? opts = null,
        NatsJSOpts? jsOpts = null,
        UnreadablePayload unreadable = UnreadablePayload.Fail,
        CancellationToken cancellationToken = default)
    {
        return AsyncEnumerableSource.Create(
                stop => Task.FromResult(TerminateSkipped(NextOrNone(stop), unreadable, stop)),
                cancellationToken)
            .HandleUnreadable(unreadable, message => message.Error);

        async IAsyncEnumerable<INatsJSMsg<T>> NextOrNone([EnumeratorCancellation] CancellationToken stop)
        {
            var instance = await CreateContext(connection, jsOpts).GetConsumerAsync(stream, consumer, stop);
            if (await instance.NextAsync(serializer, opts, stop) is { } message)
                yield return message;
        }
    }

    /// <summary>
    /// Creates a flow that publishes a message for every element to one subject, and emits a value made from the
    /// element and the answer of the server.
    /// </summary>
    /// <param name="connection">The NATS connection.</param>
    /// <param name="subject">The subject to publish to. A JetStream stream must listen to it.</param>
    /// <param name="mapMsg">Returns the payload for an element.</param>
    /// <param name="mapOutput">Returns what the flow emits for an element and the answer of the server.</param>
    /// <param name="serializer">The payload serializer. Defaults to the one of the connection.</param>
    /// <param name="opts">
    /// Publish options for all messages. A <c>MsgId</c> is not allowed here, because the server would drop all
    /// messages but the first as duplicates. Set it per message with
    /// <see cref="JsPublishMessageFlow{T,TPassThrough}"/>.
    /// </param>
    /// <param name="jsOpts">JetStream options, such as the domain. Defaults to the settings of the connection.</param>
    /// <param name="parallelism">
    /// How many operations may be in flight at once. Results keep the input order, but with more than one, messages
    /// can reach the server out of order.
    /// </param>
    /// <param name="failOnRejection">
    /// When true (the default), a message that the server rejects fails the stream with
    /// <see cref="NatsJSApiException"/>. When false, check <c>PubAckResponse.Error</c>.
    /// </param>
    /// <param name="cancellationToken">Fails the stream when cancelled.</param>
    public static Flow<TIn, TOut, NotUsed> JsPublish<TIn, TMsg, TOut>(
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
        ArgumentNullException.ThrowIfNull(subject);

        return JsPublishDynamic(
            connection,
            _ => subject,
            mapMsg,
            mapOutput,
            serializer,
            opts,
            jsOpts,
            parallelism,
            failOnRejection,
            cancellationToken);
    }

    /// <summary>
    /// Creates a flow that publishes a message for every element to a subject of its own, and emits a value made
    /// from the element and the answer of the server.
    /// </summary>
    /// <param name="connection">The NATS connection.</param>
    /// <param name="subjectSelector">Returns the subject for an element. A JetStream stream must listen to it.</param>
    /// <param name="mapMsg">Returns the payload for an element.</param>
    /// <param name="mapOutput">Returns what the flow emits for an element and the answer of the server.</param>
    /// <param name="serializer">The payload serializer. Defaults to the one of the connection.</param>
    /// <param name="opts">
    /// Publish options for all messages. A <c>MsgId</c> is not allowed here, because the server would drop all
    /// messages but the first as duplicates. Set it per message with
    /// <see cref="JsPublishMessageFlow{T,TPassThrough}"/>.
    /// </param>
    /// <param name="jsOpts">JetStream options, such as the domain. Defaults to the settings of the connection.</param>
    /// <param name="parallelism">
    /// How many operations may be in flight at once. Results keep the input order, but with more than one, messages
    /// can reach the server out of order.
    /// </param>
    /// <param name="failOnRejection">
    /// When true (the default), a message that the server rejects fails the stream with
    /// <see cref="NatsJSApiException"/>. When false, check <c>PubAckResponse.Error</c>.
    /// </param>
    /// <param name="cancellationToken">Fails the stream when cancelled.</param>
    public static Flow<TIn, TOut, NotUsed> JsPublishDynamic<TIn, TMsg, TOut>(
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
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(subjectSelector);
        ArgumentNullException.ThrowIfNull(mapMsg);
        ArgumentNullException.ThrowIfNull(mapOutput);
        RejectSharedMessageId(opts);

        var context = CreateContext(connection, jsOpts);

        return AsyncFlow.Create<TIn, TOut>(parallelism, async input =>
        {
            var ack = await context.PublishAsync(
                subjectSelector(input),
                mapMsg(input),
                serializer,
                opts,
                headers: null,
                cancellationToken);

            ThrowIfRejected(ack, failOnRejection);

            return mapOutput(input, ack);
        });
    }

    /// <summary>Creates a sink that publishes every element to one subject, and counts the accepted ones.</summary>
    /// <param name="connection">The NATS connection.</param>
    /// <param name="subject">The subject to publish to. A JetStream stream must listen to it.</param>
    /// <param name="serializer">The payload serializer. Defaults to the one of the connection.</param>
    /// <param name="opts">
    /// Publish options for all messages. A <c>MsgId</c> is not allowed here, because the server would drop all
    /// messages but the first as duplicates. Set it per message with
    /// <see cref="JsPublishMessageFlow{T,TPassThrough}"/>.
    /// </param>
    /// <param name="jsOpts">JetStream options, such as the domain. Defaults to the settings of the connection.</param>
    /// <param name="parallelism">
    /// How many operations may be in flight at once. Results keep the input order, but with more than one, messages
    /// can reach the server out of order.
    /// </param>
    /// <param name="failOnRejection">
    /// When true (the default), a message that the server rejects fails the stream with
    /// <see cref="NatsJSApiException"/>. When false, rejected messages are left out of the count.
    /// </param>
    /// <param name="cancellationToken">Fails the stream when cancelled.</param>
    public static Sink<T, Task<long>> JsPublishSink<T>(
        INatsConnection connection,
        string subject,
        INatsSerialize<T>? serializer = null,
        NatsJSPubOpts? opts = null,
        NatsJSOpts? jsOpts = null,
        int parallelism = 1,
        bool failOnRejection = true,
        CancellationToken cancellationToken = default)
    {
        // Use the Flow with a Sink.Aggregate to count published messages.
        return JsPublish<T, T, PubAckResponse>(
            connection,
            subject,
            mapMsg: msg => msg,
            mapOutput: (_, ack) => ack,
            serializer,
            opts,
            jsOpts,
            parallelism,
            failOnRejection,
            cancellationToken
        ).ToMaterialized(CountAccepted, Keep.Right);
    }

    /// <summary>
    /// Creates a sink that publishes every element to a subject of its own, and counts the accepted ones.
    /// </summary>
    /// <param name="connection">The NATS connection.</param>
    /// <param name="subjectSelector">Returns the subject for an element. A JetStream stream must listen to it.</param>
    /// <param name="serializer">The payload serializer. Defaults to the one of the connection.</param>
    /// <param name="opts">
    /// Publish options for all messages. A <c>MsgId</c> is not allowed here, because the server would drop all
    /// messages but the first as duplicates. Set it per message with
    /// <see cref="JsPublishMessageFlow{T,TPassThrough}"/>.
    /// </param>
    /// <param name="jsOpts">JetStream options, such as the domain. Defaults to the settings of the connection.</param>
    /// <param name="parallelism">
    /// How many operations may be in flight at once. Results keep the input order, but with more than one, messages
    /// can reach the server out of order.
    /// </param>
    /// <param name="failOnRejection">
    /// When true (the default), a message that the server rejects fails the stream with
    /// <see cref="NatsJSApiException"/>. When false, rejected messages are left out of the count.
    /// </param>
    /// <param name="cancellationToken">Fails the stream when cancelled.</param>
    public static Sink<T, Task<long>> JsPublishSinkDynamic<T>(
        INatsConnection connection,
        Func<T, string> subjectSelector,
        INatsSerialize<T>? serializer = null,
        NatsJSPubOpts? opts = null,
        NatsJSOpts? jsOpts = null,
        int parallelism = 1,
        bool failOnRejection = true,
        CancellationToken cancellationToken = default)
    {
        // Use the dynamic Flow with a Sink.Aggregate to count published messages.
        return JsPublishDynamic<T, T, PubAckResponse>(
            connection,
            subjectSelector,
            mapMsg: msg => msg,
            mapOutput: (_, ack) => ack,
            serializer,
            opts,
            jsOpts,
            parallelism,
            failOnRejection,
            cancellationToken
        ).ToMaterialized(CountAccepted, Keep.Right);
    }

    private static Sink<PubAckResponse, Task<long>> CountAccepted =>
        Sink.Aggregate<PubAckResponse, long>(0L, (count, ack) => ack.Error is null ? count + 1 : count);

    private static async IAsyncEnumerable<INatsJSMsg<T>> TerminateSkipped<T>(
        IAsyncEnumerable<INatsJSMsg<T>> messages,
        UnreadablePayload unreadable,
        [EnumeratorCancellation] CancellationToken stop)
    {
        await foreach (var message in messages.WithCancellation(stop))
        {
            if (message.Error != null && unreadable == UnreadablePayload.Skip)
                await message.AckTerminateAsync(cancellationToken: stop);
            else
                yield return message;
        }
    }

    private static void ThrowIfRejected(PubAckResponse ack, bool failOnRejection)
    {
        // Not EnsureSuccess: it also throws for duplicates, and a deduplicated message is safely stored.
        if (failOnRejection && ack.Error is { } error)
            throw new NatsJSApiException(error);
    }

    private static void RejectSharedMessageId(NatsJSPubOpts? opts)
    {
        if (opts?.MsgId != null)
        {
            throw new ArgumentException(
                "MsgId would apply to every message of the stream, so the server would drop all but the first as " +
                $"duplicates. Set it per message, with {nameof(JsPublishMessageFlow)}.",
                nameof(opts));
        }
    }

    private static NatsJSContext CreateContext(INatsConnection connection, NatsJSOpts? jsOpts) =>
        new(connection, jsOpts ?? new NatsJSOpts(connection.Opts));
}
