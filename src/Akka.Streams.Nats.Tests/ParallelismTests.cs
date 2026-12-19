using Akka.Actor;
using Akka.Streams.Dsl;
using Akka.Streams.Nats.PubSub;
using NATS.Client.Core;
using static Akka.Streams.Nats.JetStream.JetStream;

namespace Akka.Streams.Nats.Tests;

/// <summary>
/// The responder holds its replies until a whole batch has arrived and then answers in reverse order, so a flow only
/// completes when it really sends that many at once, and only keeps its order when it waits for the earlier results.
/// </summary>
public class ParallelismTests(NatsDockerFixture fixture) : IClassFixture<NatsDockerFixture>, IAsyncLifetime
{
    private const int Parallelism = 4;

    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(15);
    private static readonly string[] Inputs = ["1", "2", "3", "4", "5", "6", "7", "8"];

    private readonly ActorSystem _system = ActorSystem.Create("ParallelismTests");
    private readonly string _subject = $"parallel.{Guid.NewGuid():N}";
    private NatsConnection _connection = null!;

    public async Task InitializeAsync()
    {
        _connection = new NatsConnection(new NatsOpts { Url = fixture.NatsUrl });
        await _connection.ConnectAsync();
    }

    public async Task DisposeAsync()
    {
        await _connection.DisposeAsync();
        await _system.Terminate();
    }

    [Fact]
    public async Task Request_sends_several_requests_at_once_and_keeps_the_order()
    {
        await using var responder = await StartBatchResponderAsync(request => $"re:{request}");

        var responses = await Source.From(Inputs)
            .Via(NatsDsl.Request<string, string>(_connection, _subject, Timeout, parallelism: Parallelism))
            .RunWith(Sink.Seq<string>(), _system.Materializer())
            .WaitAsync(Timeout);

        Assert.Equal(Inputs.Select(input => $"re:{input}"), responses);
    }

    [Fact]
    public async Task JsPublish_awaits_several_acks_at_once_and_keeps_the_order()
    {
        await using var server = await StartBatchResponderAsync(seq => $$"""{"stream":"FAKE","seq":{{seq}}}""");

        var sequences = await Source.From(Inputs)
            .Via(JsPublish<string, string, string>(
                _connection, _subject, m => m, (_, ack) => ack.Seq.ToString(), parallelism: Parallelism))
            .RunWith(Sink.Seq<string>(), _system.Materializer())
            .WaitAsync(Timeout);

        Assert.Equal(Inputs, sequences);
    }

    [Fact]
    public async Task PublishFlow_publishes_everything_and_keeps_the_output_order()
    {
        await using var subscription = await _connection.SubscribeCoreAsync<string>(_subject);
        await _connection.PingAsync();

        var outputs = await Source.From(Inputs)
            .Via(NatsDsl.PublishFlow<string, string, string>(
                _connection, _subject, m => m, m => m, parallelism: Parallelism))
            .RunWith(Sink.Seq<string>(), _system.Materializer())
            .WaitAsync(Timeout);

        var received = new List<string?>();
        using var timeout = new CancellationTokenSource(Timeout);
        while (received.Count < Inputs.Length)
            received.Add((await subscription.Msgs.ReadAsync(timeout.Token)).Data);

        Assert.Equal(Inputs, outputs);
        Assert.Equal(Inputs, received.Order());
    }

    [Fact]
    public void Parallelism_must_be_positive()
    {
        Assert.Throws<ArgumentOutOfRangeException>(
            () => NatsDsl.Publish<string>(_connection, _subject, parallelism: 0));
        Assert.Throws<ArgumentOutOfRangeException>(
            () => JsPublishSink<string>(_connection, _subject, parallelism: 0));
    }

    private async Task<IAsyncDisposable> StartBatchResponderAsync(Func<string, string> reply)
    {
        var subscription = await _connection.SubscribeCoreAsync<string>(_subject);
        await _connection.PingAsync();
        _ = Task.Run(async () =>
        {
            var batch = new Stack<NatsMsg<string>>();
            await foreach (var message in subscription.Msgs.ReadAllAsync())
            {
                batch.Push(message);
                if (batch.Count < Parallelism)
                    continue;

                while (batch.TryPop(out var held))
                    await held.ReplyAsync(reply(held.Data!));
            }
        });
        return subscription;
    }
}
