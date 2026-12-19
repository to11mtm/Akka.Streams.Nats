using NATS.Client.JetStream;

namespace Akka.Streams.Nats.JetStream;

/// <summary>What to tell the server about a consumed message.</summary>
public sealed class JsAck
{
    private readonly Func<bool, CancellationToken, ValueTask> _send;

    private JsAck(JsAckKind kind, string subject, Func<bool, CancellationToken, ValueTask> send)
    {
        Kind = kind;
        Subject = subject;
        _send = send;
    }

    /// <summary>The kind of acknowledgement.</summary>
    public JsAckKind Kind { get; }

    /// <summary>The subject of the consumed message.</summary>
    public string Subject { get; }

    /// <summary>The message is processed.</summary>
    public static JsAck Ack<T>(INatsJSMsg<T> message) =>
        new(JsAckKind.Ack, message.Subject, (confirm, cancellationToken) =>
            message.AckAsync(new AckOpts { DoubleAck = confirm }, cancellationToken));

    /// <summary>The message could not be processed. The server delivers it again.</summary>
    /// <param name="message">The consumed message.</param>
    /// <param name="delay">How long the server waits before it delivers the message again.</param>
    public static JsAck Nak<T>(INatsJSMsg<T> message, TimeSpan? delay = null) =>
        new(JsAckKind.Nak, message.Subject, (confirm, cancellationToken) =>
            message.NakAsync(new AckOpts { DoubleAck = confirm, NakDelay = delay }, cancellationToken));

    /// <summary>The message can never be processed. The server does not deliver it again.</summary>
    /// <param name="message">The consumed message.</param>
    /// <param name="reason">A reason, which the server includes in its advisory.</param>
    public static JsAck Terminate<T>(INatsJSMsg<T> message, string? reason = null) =>
        new(JsAckKind.Terminate, message.Subject, (confirm, cancellationToken) =>
            message.AckTerminateAsync(
                new AckOpts { DoubleAck = confirm, TerminateReason = reason }, cancellationToken));

    /// <summary>The message is still being processed. The server starts its ack wait again.</summary>
    public static JsAck InProgress<T>(INatsJSMsg<T> message) =>
        new(JsAckKind.InProgress, message.Subject, (confirm, cancellationToken) =>
            message.AckProgressAsync(new AckOpts { DoubleAck = confirm }, cancellationToken));

    /// <inheritdoc />
    public override string ToString() => $"{Kind}({Subject})";

    internal ValueTask SendAsync(bool confirm, CancellationToken cancellationToken) =>
        _send(confirm, cancellationToken);
}

/// <summary>The kinds of <see cref="JsAck"/>.</summary>
public enum JsAckKind
{
    /// <summary>The message is processed.</summary>
    Ack,

    /// <summary>The message should be delivered again.</summary>
    Nak,

    /// <summary>The message should not be delivered again.</summary>
    Terminate,

    /// <summary>The message is still being processed.</summary>
    InProgress
}
