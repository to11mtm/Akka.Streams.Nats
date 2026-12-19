using Akka.Streams.Dsl;
using Akka.Streams.Nats.Shared;
using Microsoft.Extensions.Primitives;
using NATS.Client.Core;

namespace Akka.Streams.Nats.PubSub;

public static partial class NatsDsl
{
    /// <summary>
    /// Creates a flow that publishes messages which carry their own subject and headers, and emits their pass-through
    /// values.
    /// </summary>
    /// <param name="connection">The NATS connection.</param>
    /// <param name="serializer">The payload serializer. Defaults to the one of the connection.</param>
    /// <param name="opts">Publish options for all messages.</param>
    /// <param name="parallelism">How many publishes may be in flight at once. Results keep the input order. With more than one, messages can reach the server out of order.</param>
    public static Flow<NatsPublishMessage<T, TPassThrough>, TPassThrough, NotUsed> PublishMessageFlow<T, TPassThrough>(
        INatsConnection connection,
        INatsSerialize<T>? serializer = null,
        NatsPubOpts? opts = null,
        int parallelism = 1)
    {
        ArgumentNullException.ThrowIfNull(connection);

        return AsyncFlow.Create<NatsPublishMessage<T, TPassThrough>, TPassThrough>(parallelism, async message =>
        {
            await connection.PublishAsync(
                message.Subject,
                message.Data,
                headers: message.Headers == null ? null : new NatsHeaders(new Dictionary<string, StringValues>(message.Headers)),
                replyTo: message.ReplyTo,
                serializer: serializer,
                opts: opts);
            return message.PassThrough;
        });
    }

    /// <summary>
    /// Creates a sink that publishes messages which carry their own subject and headers, and counts them.
    /// </summary>
    /// <param name="connection">The NATS connection.</param>
    /// <param name="serializer">The payload serializer. Defaults to the one of the connection.</param>
    /// <param name="opts">Publish options for all messages.</param>
    /// <param name="parallelism">How many publishes may be in flight at once. With more than one, messages can reach the server out of order.</param>
    public static Sink<NatsPublishMessage<T, TPassThrough>, Task<long>> PublishMessageSink<T, TPassThrough>(
        INatsConnection connection,
        INatsSerialize<T>? serializer = null,
        NatsPubOpts? opts = null,
        int parallelism = 1)
    {
        return PublishMessageFlow<T, TPassThrough>(connection, serializer, opts, parallelism)
            .ToMaterialized(Sink.Aggregate<TPassThrough, long>(0L, (count, _) => count + 1), Keep.Right);
    }
}
