using Akka.Actor;
using Akka.Streams.Dsl;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;
using static Akka.Streams.Nats.JetStream.JetStream;

namespace Akka.Streams.Nats.Tests.JetStream;

/// <summary>
/// A source that is cancelled while it waits for a message must give up its pull request.
/// Otherwise the server hands the next message to a stream that no longer exists.
/// </summary>
public class IdleCancellationTests(NatsJetStreamDockerFixture fixture)
    : IClassFixture<NatsJetStreamDockerFixture>, IAsyncLifetime
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(10);

    private readonly ActorSystem _system = ActorSystem.Create("IdleCancellationTests");
    private readonly string _stream = $"IDLE_{Guid.NewGuid():N}";
    private readonly string _subject = $"idle.{Guid.NewGuid():N}";
    private NatsConnection _connection = null!;
    private NatsJSContext _js = null!;

    public async Task InitializeAsync()
    {
        _connection = new NatsConnection(new NatsOpts { Url = fixture.NatsUrl });
        _js = new NatsJSContext(_connection);
        await _js.CreateStreamAsync(new StreamConfig { Name = _stream, Subjects = [_subject] });
        await _js.CreateOrUpdateConsumerAsync(_stream, new ConsumerConfig("worker")
        {
            AckPolicy = ConsumerConfigAckPolicy.Explicit
        });
    }

    public async Task DisposeAsync()
    {
        await _connection.DisposeAsync();
        await _system.Terminate();
    }

    [Fact]
    public async Task Consume_cancelled_while_idle_leaves_the_next_message_for_another_consumer()
    {
        await CancelWhileIdleAsync(Consume<string>(_connection, _stream, "worker"));
        await AssertNextMessageIsStillAvailableAsync();
    }

    [Fact]
    public async Task Fetch_cancelled_while_idle_leaves_the_next_message_for_another_consumer()
    {
        await CancelWhileIdleAsync(Fetch<string>(_connection, _stream, "worker", maxMsgs: 10));
        await AssertNextMessageIsStillAvailableAsync();
    }

    [Fact]
    public async Task ConsumeOrdered_cancelled_while_idle_stops_pulling()
    {
        await CancelWhileIdleAsync(ConsumeOrdered<string>(_connection, _stream));
    }

    [Fact]
    public async Task Consume_completes_when_its_token_is_cancelled_while_idle()
    {
        await CancelTokenWhileIdleAsync(token =>
            Consume<string>(_connection, _stream, "worker", cancellationToken: token));
    }

    [Fact]
    public async Task Fetch_completes_when_its_token_is_cancelled_while_idle()
    {
        await CancelTokenWhileIdleAsync(token =>
            Fetch<string>(_connection, _stream, "worker", maxMsgs: 10, cancellationToken: token));
    }

    private async Task CancelTokenWhileIdleAsync<T>(Func<CancellationToken, Source<T, ISourceControl>> createSource)
    {
        using var cts = new CancellationTokenSource();
        var done = createSource(cts.Token).RunWith(Sink.Ignore<T>(), _system.Materializer());
        await WaitForPullsAsync(waiting: true);

        await cts.CancelAsync();

        await done.WaitAsync(Timeout);
        await WaitForPullsAsync(waiting: false);
    }

    private async Task CancelWhileIdleAsync<T>(Source<T, ISourceControl> source)
    {
        var (killSwitch, done) = source
            .ViaMaterialized(KillSwitches.Single<T>(), Keep.Right)
            .ToMaterialized(Sink.Ignore<T>(), Keep.Both)
            .Run(_system.Materializer());
        await WaitForPullsAsync(waiting: true);

        killSwitch.Shutdown();

        await done.WaitAsync(Timeout);
        await WaitForPullsAsync(waiting: false);
    }

    private async Task AssertNextMessageIsStillAvailableAsync()
    {
        (await _js.PublishAsync(_subject, "next")).EnsureSuccess();

        var consumer = await _js.GetConsumerAsync(_stream, "worker");
        var message = await consumer.NextAsync<string>(opts: new NatsJSNextOpts { Expires = TimeSpan.FromSeconds(3) });

        if (message is not { } received)
        {
            Assert.Fail("The message was delivered to the cancelled stream.");
            return;
        }

        Assert.Equal("next", received.Data);
        Assert.Equal(1ul, received.Metadata!.Value.NumDelivered);
    }

    /// <summary>Waits until the server does, or does not, hold a pull request for any consumer of the stream.</summary>
    private async Task WaitForPullsAsync(bool waiting)
    {
        using var timeout = new CancellationTokenSource(Timeout);
        while (true)
        {
            var pulls = 0L;
            await foreach (var consumer in _js.ListConsumersAsync(_stream))
                pulls += consumer.Info.NumWaiting;

            if (pulls > 0 == waiting)
                return;

            Assert.False(timeout.IsCancellationRequested, $"The server still reports {pulls} waiting pull(s).");
            await Task.Delay(50);
        }
    }
}
