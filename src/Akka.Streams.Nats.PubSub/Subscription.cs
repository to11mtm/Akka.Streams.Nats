using Akka.Util;
using NATS.Client.Core;

namespace Akka.Streams.Nats.PubSub;

/// <summary>A core NATS subscription that can report the messages it loses.</summary>
internal sealed class Subscription<T>
{
    private readonly INatsConnection _connection;
    private readonly INatsSub<T> _subscription;
    private readonly bool _failOnDroppedMessages;
    private long _dropped;

    // Cancelled when a message is dropped.
    private volatile CancellationTokenSource _dropSignal = new();

    private Subscription(INatsConnection connection, INatsSub<T> subscription, bool failOnDroppedMessages)
    {
        _connection = connection;
        _subscription = subscription;
        _failOnDroppedMessages = failOnDroppedMessages;

        if (failOnDroppedMessages)
            _connection.MessageDropped += OnMessageDropped;
    }

    public static async Task<Subscription<T>> OpenAsync(
        INatsConnection connection,
        string subject,
        string? queueGroup,
        NatsSubOpts? opts,
        INatsDeserialize<T>? serializer,
        bool failOnDroppedMessages)
    {
        var subscription = await connection.SubscribeCoreAsync(subject, queueGroup, serializer, opts);
        return new Subscription<T>(connection, subscription, failOnDroppedMessages);
    }

    public async Task<Option<NatsMsg<T>>> ReadAsync()
    {
        while (true)
        {
            var dropSignal = _dropSignal;
            if (dropSignal.IsCancellationRequested)
            {
                // Start over, so that a stream that resumes fails once per loss and not on every read.
                // Replace the signal first: a drop that is counted from here on cancels the new one.
                _dropSignal = new CancellationTokenSource();
                var dropped = Interlocked.Exchange(ref _dropped, 0);
                if (dropped > 0)
                    throw new NatsMessagesDroppedException(_subscription.Subject, dropped);

                continue;
            }

            if (_subscription.Msgs.TryRead(out var message))
                return Option<NatsMsg<T>>.Create(message);

            try
            {
                if (!await _subscription.Msgs.WaitToReadAsync(dropSignal.Token))
                    return Option<NatsMsg<T>>.None;
            }
            catch (OperationCanceledException) when (dropSignal.IsCancellationRequested)
            {
                // Report the loss.
            }
        }
    }

    public async Task<Done> CloseAsync()
    {
        if (_failOnDroppedMessages)
            _connection.MessageDropped -= OnMessageDropped;

        await _subscription.DisposeAsync();
        return Done.Instance;
    }

    // The event covers every subscription of the connection.
    private ValueTask OnMessageDropped(object? sender, NatsMessageDroppedEventArgs args)
    {
        if (ReferenceEquals(args.Subscription, _subscription))
        {
            Interlocked.Increment(ref _dropped);
            _dropSignal.Cancel();
        }

        return ValueTask.CompletedTask;
    }
}
