using NATS.Client.Core;

namespace Akka.Streams.Nats.PubSub;

/// <summary>A subscription lost messages because the stream did not keep up.</summary>
public sealed class NatsMessagesDroppedException(string subject, long count)
    : NatsException($"The subscription to '{subject}' dropped {count} message(s), because the stream did not keep up.")
{
    /// <summary>The subject, or subject pattern, of the subscription.</summary>
    public string Subject { get; } = subject;

    /// <summary>How many messages were reported lost since the subscription started, or since the last such failure.</summary>
    public long Count { get; } = count;
}
