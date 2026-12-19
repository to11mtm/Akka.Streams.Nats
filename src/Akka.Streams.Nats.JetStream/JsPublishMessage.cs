using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;

namespace Akka.Streams.Nats.JetStream;

/// <summary>A message to publish to JetStream, with its own subject, headers and options.</summary>
/// <param name="Subject">The subject to publish to.</param>
/// <param name="Data">The payload.</param>
/// <param name="PassThrough">
/// A value that the publish flow emits with the result, such as the consumed message to acknowledge next.
/// </param>
public sealed record JsPublishMessage<T, TPassThrough>(string Subject, T Data, TPassThrough PassThrough)
{
    /// <summary>The headers. They are copied, so one instance can be used for several messages.</summary>
    public NatsHeaders? Headers { get; init; }

    /// <summary>
    /// The unique ID of the message. The server stores a message only once when it sees the same ID again within the
    /// duplicate window of the stream.
    /// </summary>
    public string? MsgId { get; init; }

    /// <summary>Publish options for this message. They replace the options of the flow.</summary>
    public NatsJSPubOpts? Opts { get; init; }
}

/// <summary>Creates <see cref="JsPublishMessage{T,TPassThrough}"/> instances.</summary>
public static class JsPublishMessage
{
    /// <summary>Creates a message without a pass-through value.</summary>
    public static JsPublishMessage<T, NotUsed> Create<T>(string subject, T data) =>
        new(subject, data, NotUsed.Instance);

    /// <summary>Creates a message with a pass-through value.</summary>
    public static JsPublishMessage<T, TPassThrough> Create<T, TPassThrough>(
        string subject, T data, TPassThrough passThrough) => new(subject, data, passThrough);
}

/// <summary>The result of publishing a <see cref="JsPublishMessage{T,TPassThrough}"/>.</summary>
/// <param name="Ack">The answer of the server.</param>
/// <param name="PassThrough">The pass-through value of the message.</param>
public sealed record JsPublishResult<TPassThrough>(PubAckResponse Ack, TPassThrough PassThrough);
