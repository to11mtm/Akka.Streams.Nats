using NATS.Client.Core;

namespace Akka.Streams.Nats.PubSub;

/// <summary>A message to publish, with its own subject and headers.</summary>
/// <param name="Subject">The subject to publish to.</param>
/// <param name="Data">The payload.</param>
/// <param name="PassThrough">A value that the publish flow emits once the message is published.</param>
public sealed record NatsPublishMessage<T, TPassThrough>(string Subject, T Data, TPassThrough PassThrough)
{
    /// <summary>The headers. They are copied, so one instance can be used for several messages.</summary>
    public NatsHeaders? Headers { get; init; }

    /// <summary>The subject that replies should go to.</summary>
    public string? ReplyTo { get; init; }
}

/// <summary>Creates <see cref="NatsPublishMessage{T,TPassThrough}"/> instances.</summary>
public static class NatsPublishMessage
{
    /// <summary>Creates a message without a pass-through value.</summary>
    public static NatsPublishMessage<T, NotUsed> Create<T>(string subject, T data) =>
        new(subject, data, NotUsed.Instance);

    /// <summary>Creates a message with a pass-through value.</summary>
    public static NatsPublishMessage<T, TPassThrough> Create<T, TPassThrough>(
        string subject, T data, TPassThrough passThrough) => new(subject, data, passThrough);
}
