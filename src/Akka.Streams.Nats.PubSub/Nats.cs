using Akka.Streams.Dsl;
using Akka.Streams.Nats.Shared;
using NATS.Client.Core;

namespace Akka.Streams.Nats.PubSub;

/// <summary>Sources, flows and sinks for core NATS: publish, subscribe and request/reply.</summary>
/// <remarks>
/// Core NATS does not store messages. A message that nobody receives in time is lost. Use JetStream if that is a
/// problem.
/// </remarks>
public static partial class NatsDsl
{
    /// <summary>Creates a source that emits the messages of a subject.</summary>
    /// <remarks>
    /// The subscription starts with the stream and ends with it. It gets only messages that are published in
    /// between.
    /// </remarks>
    /// <param name="connection">The NATS connection.</param>
    /// <param name="subject">
    /// The subject. It can contain wildcards: <c>*</c> for one token, <c>&gt;</c> for all that follow.
    /// </param>
    /// <param name="queueGroup">The queue group. Each message goes to only one of the subscribers of a group.</param>
    /// <param name="opts">Options of the subscription.</param>
    /// <param name="unreadable">What to do with a message whose payload cannot be deserialized.</param>
    /// <param name="failOnDroppedMessages">
    /// When true, the stream fails with <see cref="NatsMessagesDroppedException"/> after it lost messages because
    /// it was too slow. NATS does not slow down the publisher: once the buffer of the subscription is full, new
    /// messages are dropped. Set its size in <c>opts</c> or with <c>NatsOpts.SubPendingChannelCapacity</c>.
    /// </param>
    /// <param name="serializer">The payload serializer. Defaults to the one of the connection.</param>
    public static Source<NatsMsg<T>, NotUsed> Subscribe<T>(
        INatsConnection connection,
        string subject,
        string? queueGroup = null,
        NatsSubOpts? opts = null,
        UnreadablePayload unreadable = UnreadablePayload.Fail,
        bool failOnDroppedMessages = false,
        INatsDeserialize<T>? serializer = null)
    {
        return Source.UnfoldResourceAsync<NatsMsg<T>, Subscription<T>>(
                create: () => Subscription<T>.OpenAsync(
                    connection, subject, queueGroup, opts, serializer, failOnDroppedMessages),
                read: subscription => subscription.ReadAsync(),
                close: subscription => subscription.CloseAsync())
            .HandleUnreadable(unreadable, message => message.Error);
    }

    /// <summary>Creates a sink that publishes every element to one subject, and counts them.</summary>
    /// <remarks>The returned task faults if a message cannot be published.</remarks>
    /// <param name="connection">The NATS connection.</param>
    /// <param name="subject">The subject to publish to.</param>
    /// <param name="opts">Publish options for all messages.</param>
    /// <param name="parallelism">
    /// How many operations may be in flight at once. Results keep the input order, but with more than one, messages
    /// can reach the server out of order.
    /// </param>
    /// <param name="serializer">The payload serializer. Defaults to the one of the connection.</param>
    public static Sink<T, Task<long>> Publish<T>(
        INatsConnection connection,
        string subject,
        NatsPubOpts? opts = null,
        int parallelism = 1,
        INatsSerialize<T>? serializer = null)
    {
        return CreatePublishSink(connection, FixedSubject<T>(subject), opts, parallelism, serializer);
    }

    /// <summary>Creates a sink that publishes every element to a subject of its own, and counts them.</summary>
    /// <remarks>The returned task faults if a message cannot be published.</remarks>
    /// <param name="connection">The NATS connection.</param>
    /// <param name="subjectMapper">Returns the subject for an element.</param>
    /// <param name="opts">Publish options for all messages.</param>
    /// <param name="parallelism">
    /// How many operations may be in flight at once. Results keep the input order, but with more than one, messages
    /// can reach the server out of order.
    /// </param>
    /// <param name="serializer">The payload serializer. Defaults to the one of the connection.</param>
    public static Sink<T, Task<long>> PublishDynamic<T>(
        INatsConnection connection,
        Func<T, string> subjectMapper,
        NatsPubOpts? opts = null,
        int parallelism = 1,
        INatsSerialize<T>? serializer = null)
    {
        return CreatePublishSink(connection, subjectMapper, opts, parallelism, serializer);
    }

    /// <summary>Creates a flow that sends every element as a request, and emits the replies.</summary>
    /// <remarks>
    /// The stream fails if nobody listens on the subject, if no reply arrives in time, or if a reply cannot be
    /// deserialized.
    /// </remarks>
    /// <param name="connection">The NATS connection.</param>
    /// <param name="subject">The subject to send the requests to.</param>
    /// <param name="timeout">How long to wait for a reply. Defaults to the request timeout of the connection.</param>
    /// <param name="requestOpts">Options for the subscription that receives the reply.</param>
    /// <param name="parallelism">
    /// How many operations may be in flight at once. Results keep the input order, but with more than one, messages
    /// can reach the server out of order.
    /// </param>
    /// <param name="requestSerializer">The serializer of the requests. Defaults to the one of the connection.</param>
    /// <param name="replySerializer">The serializer of the replies. Defaults to the one of the connection.</param>
    public static Flow<TRequest, TResponse, NotUsed> Request<TRequest, TResponse>(
        INatsConnection connection,
        string subject,
        TimeSpan? timeout = null,
        NatsSubOpts? requestOpts = null,
        int parallelism = 1,
        INatsSerialize<TRequest>? requestSerializer = null,
        INatsDeserialize<TResponse>? replySerializer = null)
    {
        return CreateRequestFlow<TRequest, TResponse>(connection, FixedSubject<TRequest>(subject), timeout, requestOpts, parallelism, requestSerializer, replySerializer);
    }

    /// <summary>
    /// Creates a flow that sends every element as a request to a subject of its own, and emits the replies.
    /// </summary>
    /// <remarks>
    /// The stream fails if nobody listens on the subject, if no reply arrives in time, or if a reply cannot be
    /// deserialized.
    /// </remarks>
    /// <param name="connection">The NATS connection.</param>
    /// <param name="subjectMapper">Returns the subject for an element.</param>
    /// <param name="timeout">How long to wait for a reply. Defaults to the request timeout of the connection.</param>
    /// <param name="requestOpts">Options for the subscription that receives the reply.</param>
    /// <param name="parallelism">
    /// How many operations may be in flight at once. Results keep the input order, but with more than one, messages
    /// can reach the server out of order.
    /// </param>
    /// <param name="requestSerializer">The serializer of the requests. Defaults to the one of the connection.</param>
    /// <param name="replySerializer">The serializer of the replies. Defaults to the one of the connection.</param>
    public static Flow<TRequest, TResponse, NotUsed> RequestDynamic<TRequest, TResponse>(
        INatsConnection connection,
        Func<TRequest, string> subjectMapper,
        TimeSpan? timeout = null,
        NatsSubOpts? requestOpts = null,
        int parallelism = 1,
        INatsSerialize<TRequest>? requestSerializer = null,
        INatsDeserialize<TResponse>? replySerializer = null)
    {
        return CreateRequestFlow<TRequest, TResponse>(connection, subjectMapper, timeout, requestOpts, parallelism, requestSerializer, replySerializer);
    }

    /// <summary>
    /// Creates a flow that publishes a message for every element to one subject, and goes on with a value made from
    /// the element.
    /// </summary>
    /// <param name="connection">The NATS connection.</param>
    /// <param name="subject">The subject to publish to.</param>
    /// <param name="publishMapper">Returns the payload for an element.</param>
    /// <param name="outputMapper">Returns what the flow emits for an element, once the message is published.</param>
    /// <param name="opts">Publish options for all messages.</param>
    /// <param name="parallelism">
    /// How many operations may be in flight at once. Results keep the input order, but with more than one, messages
    /// can reach the server out of order.
    /// </param>
    /// <param name="serializer">The payload serializer. Defaults to the one of the connection.</param>
    public static Flow<TIn, TOut, NotUsed> PublishFlow<TIn, TPublish, TOut>(
        INatsConnection connection,
        string subject,
        Func<TIn, TPublish> publishMapper,
        Func<TIn, TOut> outputMapper,
        NatsPubOpts? opts = null,
        int parallelism = 1,
        INatsSerialize<TPublish>? serializer = null)
    {
        return CreatePublishFlow(connection, FixedSubject<TIn>(subject), publishMapper, outputMapper, opts, parallelism, serializer);
    }

    /// <summary>
    /// Creates a flow that publishes a message for every element to a subject of its own, and goes on with a value
    /// made from the element.
    /// </summary>
    /// <param name="connection">The NATS connection.</param>
    /// <param name="subjectMapper">Returns the subject for an element.</param>
    /// <param name="publishMapper">Returns the payload for an element.</param>
    /// <param name="outputMapper">Returns what the flow emits for an element, once the message is published.</param>
    /// <param name="opts">Publish options for all messages.</param>
    /// <param name="parallelism">
    /// How many operations may be in flight at once. Results keep the input order, but with more than one, messages
    /// can reach the server out of order.
    /// </param>
    /// <param name="serializer">The payload serializer. Defaults to the one of the connection.</param>
    public static Flow<TIn, TOut, NotUsed> PublishFlowDynamic<TIn, TPublish, TOut>(
        INatsConnection connection,
        Func<TIn, string> subjectMapper,
        Func<TIn, TPublish> publishMapper,
        Func<TIn, TOut> outputMapper,
        NatsPubOpts? opts = null,
        int parallelism = 1,
        INatsSerialize<TPublish>? serializer = null)
    {
        return CreatePublishFlow(connection, subjectMapper, publishMapper, outputMapper, opts, parallelism, serializer);
    }

    private static Func<T, string> FixedSubject<T>(string subject)
    {
        ArgumentNullException.ThrowIfNull(subject);
        return _ => subject;
    }

    private static Flow<TIn, TOut, NotUsed> CreatePublishFlow<TIn, TPublish, TOut>(
        INatsConnection connection,
        Func<TIn, string> subjectMapper,
        Func<TIn, TPublish> publishMapper,
        Func<TIn, TOut> outputMapper,
        NatsPubOpts? opts,
        int parallelism,
        INatsSerialize<TPublish>? serializer)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(subjectMapper);
        ArgumentNullException.ThrowIfNull(publishMapper);
        ArgumentNullException.ThrowIfNull(outputMapper);

        return AsyncFlow.Create<TIn, TOut>(parallelism, async element =>
        {
            await connection.PublishAsync(
                subjectMapper(element), publishMapper(element), serializer: serializer, opts: opts);
            return outputMapper(element);
        });
    }

    private static Sink<T, Task<long>> CreatePublishSink<T>(
        INatsConnection connection,
        Func<T, string> subjectMapper,
        NatsPubOpts? opts,
        int parallelism,
        INatsSerialize<T>? serializer)
    {
        return CreatePublishFlow(
                connection, subjectMapper, element => element, _ => NotUsed.Instance, opts, parallelism, serializer)
            .ToMaterialized(Sink.Aggregate<NotUsed, long>(0L, (count, _) => count + 1), Keep.Right);
    }

    private static Flow<TRequest, TResponse, NotUsed> CreateRequestFlow<TRequest, TResponse>(
        INatsConnection connection,
        Func<TRequest, string> subjectMapper,
        TimeSpan? timeout,
        NatsSubOpts? requestOpts,
        int parallelism,
        INatsSerialize<TRequest>? requestSerializer,
        INatsDeserialize<TResponse>? replySerializer)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(subjectMapper);

        return AsyncFlow.Create<TRequest, TResponse>(parallelism, async request =>
        {
            using var timeoutSource = timeout.HasValue ? new CancellationTokenSource(timeout.Value) : null;
            var response = await connection.RequestAsync<TRequest, TResponse>(
                subjectMapper(request),
                request,
                requestSerializer: requestSerializer,
                replySerializer: replySerializer,
                replyOpts: requestOpts,
                cancellationToken: timeoutSource?.Token ?? CancellationToken.None);
            response.EnsureSuccess();
            return response.Data!;
        });
    }
}
