using System.Threading.Channels;
using Akka.Actor;
using Akka.Streams.Dsl;
using Akka.Streams.Nats.PubSub;
using Akka.Streams.Supervision;
using NATS.Client.Core;

namespace Akka.Streams.Nats.Tests;

/// <summary>Per-message publishing, unreadable payloads and dropped messages of core NATS.</summary>
public class PubSubMessageTests(NatsDockerFixture fixture) : IClassFixture<NatsDockerFixture>, IAsyncLifetime
{
    private const int BufferSize = 10;
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(15);

    private readonly ActorSystem _system = ActorSystem.Create("PubSubMessageTests");
    private readonly string _subject = $"messages.{Guid.NewGuid():N}";
    private NatsConnection _connection = null!;

    public Task InitializeAsync()
    {
        _connection = new NatsConnection(new NatsOpts { Url = fixture.NatsUrl });
        return Task.CompletedTask;
    }

    public async Task DisposeAsync()
    {
        await _connection.DisposeAsync();
        await _system.Terminate();
    }

    [Fact]
    public async Task PublishMessageFlow_sends_headers_and_emits_the_pass_through()
    {
        await using var subscription = await _connection.SubscribeCoreAsync<string>(_subject);

        var passedThrough = await Source.From([1, 2])
            .Select(i => NatsPublishMessage.Create(_subject, $"data {i}", i) with
            {
                Headers = new NatsHeaders { ["number"] = i.ToString() },
                ReplyTo = "answers"
            })
            .Via(NatsDsl.PublishMessageFlow<string, int>(_connection))
            .RunWith(Sink.Seq<int>(), _system.Materializer())
            .WaitAsync(Timeout);

        Assert.Equal([1, 2], passedThrough);
        var message = await subscription.Msgs.ReadAsync().AsTask().WaitAsync(Timeout);
        Assert.Equal("data 1", message.Data);
        Assert.Equal("1", message.Headers!["number"].ToString());
        Assert.Equal("answers", message.ReplyTo);
    }

    [Fact]
    public async Task PublishMessageSink_counts_messages()
    {
        var count = await Source.From(["a", "b"])
            .Select(m => NatsPublishMessage.Create(_subject, m))
            .RunWith(NatsDsl.PublishMessageSink<string, NotUsed>(_connection), _system.Materializer())
            .WaitAsync(Timeout);

        Assert.Equal(2, count);
    }

    [Fact]
    public async Task An_unreadable_reply_fails_the_stream()
    {
        await using var subscription = await _connection.SubscribeCoreAsync<string>(_subject);
        await _connection.PingAsync();
        var responder = Task.Run(async () =>
        {
            var request = await subscription.Msgs.ReadAsync();
            await request.ReplyAsync("not a number");
        });

        var reply = Source.Single("question")
            .Via(NatsDsl.Request<string, int>(_connection, _subject))
            .RunWith(Sink.First<int>(), _system.Materializer());

        await Assert.ThrowsAsync<NatsDeserializeException>(() => reply.WaitAsync(Timeout));
        await responder;
    }

    [Fact]
    public async Task An_unreadable_message_fails_the_subscription()
    {
        var received = NatsDsl.Subscribe<int>(_connection, _subject)
            .RunWith(Sink.First<NatsMsg<int>>(), _system.Materializer());

        await PublishUntilAsync(received, "not a number");

        await Assert.ThrowsAsync<NatsDeserializeException>(() => received);
    }

    [Fact]
    public async Task An_unreadable_message_can_be_left_out()
    {
        var received = NatsDsl.Subscribe<int>(_connection, _subject, unreadable: UnreadablePayload.Skip)
            .RunWith(Sink.First<NatsMsg<int>>(), _system.Materializer());

        await PublishUntilAsync(received, "not a number", "7");

        Assert.Equal(7, (await received).Data);
    }

    [Fact]
    public async Task Dropped_messages_fail_the_stream_when_asked_to()
    {
        var (gate, received) = await StallAsync(failOnDroppedMessages: true, Deciders.StoppingDecider);

        gate.SetResult();

        var exception = await Assert.ThrowsAsync<NatsMessagesDroppedException>(() => received.WaitAsync(Timeout));
        Assert.Equal(_subject, exception.Subject);
        Assert.True(exception.Count > 0);
    }

    [Fact]
    public async Task A_resuming_stream_goes_on_after_dropped_messages()
    {
        var (gate, received) = await StallAsync(failOnDroppedMessages: true, Deciders.ResumingDecider);

        gate.SetResult();

        await PublishUntilAsync(received, "last");
        Assert.Contains("last", await received);
    }

    [Fact]
    public async Task Dropped_messages_do_not_fail_the_stream_by_default()
    {
        var (gate, received) = await StallAsync(failOnDroppedMessages: false, Deciders.StoppingDecider);

        gate.SetResult();

        await PublishUntilAsync(received, "last");
        Assert.Contains("last", await received);
    }

    /// <summary>
    /// Starts a stream that stops at its first message, and publishes until its subscription loses messages.
    /// The stream ends at the message "last".
    /// </summary>
    private async Task<(TaskCompletionSource Gate, Task<System.Collections.Immutable.IImmutableList<string>> Received)>
        StallAsync(bool failOnDroppedMessages, Akka.Streams.Supervision.Decider decider)
    {
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var dropped = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var received = NatsDsl.Subscribe<string>(
                _connection,
                _subject,
                opts: new NatsSubOpts { ChannelOpts = new NatsSubChannelOpts { Capacity = BufferSize } },
                failOnDroppedMessages: failOnDroppedMessages)
            .WithAttributes(ActorAttributes.CreateSupervisionStrategy(decider))
            .SelectAsync(1, async message =>
            {
                started.TrySetResult();
                await gate.Task;
                return message.Data!;
            })
            .TakeWhile(data => data != "last", inclusive: true)
            .RunWith(Sink.Seq<string>(), _system.Materializer());

        await PublishUntilAsync(started.Task, "first");

        // Subscribed after the stream, so the stream has been told as well when this completes.
        _connection.MessageDropped += (_, _) =>
        {
            dropped.TrySetResult();
            return ValueTask.CompletedTask;
        };
        await PublishUntilAsync(dropped.Task, Enumerable.Repeat("more", 100).ToArray());

        return (gate, received);
    }

    /// <summary>Publishes again and again, because it is unknown when the subscription becomes active.</summary>
    private async Task PublishUntilAsync(Task done, params string[] messages)
    {
        using var timeout = new CancellationTokenSource(Timeout);
        while (!done.IsCompleted)
        {
            Assert.False(timeout.IsCancellationRequested, "The stream did not react in time.");
            foreach (var message in messages)
                await _connection.PublishAsync(_subject, message);

            await Task.WhenAny(done, Task.Delay(50));
        }
    }
}
