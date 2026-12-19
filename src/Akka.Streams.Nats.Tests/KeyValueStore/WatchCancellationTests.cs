using Akka.Actor;
using Akka.Streams.Dsl;
using Akka.Streams.Nats.KeyValueStore;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.KeyValueStore;

namespace Akka.Streams.Nats.Tests.KeyValueStore;

/// <summary>A watch that is cancelled between updates must drop its subscription on the server.</summary>
public class WatchCancellationTests(NatsJetStreamDockerFixture fixture)
    : IClassFixture<NatsJetStreamDockerFixture>, IAsyncLifetime
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(10);

    private readonly ActorSystem _system = ActorSystem.Create("WatchCancellationTests");
    private readonly string _bucket = $"watch_{Guid.NewGuid():N}";
    private NatsConnection _connection = null!;
    private NatsJSContext _js = null!;

    public async Task InitializeAsync()
    {
        _connection = new NatsConnection(new NatsOpts { Url = fixture.NatsUrl });
        _js = new NatsJSContext(_connection);
        await new NatsKVContext(_js).CreateStoreAsync(_bucket);
    }

    public async Task DisposeAsync()
    {
        await _connection.DisposeAsync();
        await _system.Terminate();
    }

    [Fact]
    public Task WatchKey_cancelled_while_idle_drops_the_server_side_watch() =>
        CancelWhileIdleAsync(NatsKVDsl.WatchKey<string>(_connection, _bucket, "key"));

    [Fact]
    public Task WatchKeys_cancelled_while_idle_drops_the_server_side_watch() =>
        CancelWhileIdleAsync(NatsKVDsl.WatchKeys<string>(_connection, _bucket, ["a", "b"]));

    [Fact]
    public async Task WatchKey_completes_when_its_token_is_cancelled_while_idle()
    {
        using var cts = new CancellationTokenSource();
        var done = NatsKVDsl.WatchKey<string>(_connection, _bucket, "key", cancellationToken: cts.Token)
            .RunWith(Sink.Ignore<NatsKVEntry<string>>(), _system.Materializer());
        await WaitForWatchAsync(active: true);

        await cts.CancelAsync();

        await done.WaitAsync(Timeout);
        await WaitForWatchAsync(active: false);
    }

    private async Task CancelWhileIdleAsync(Source<NatsKVEntry<string>, NotUsed> source)
    {
        var (killSwitch, done) = source
            .ViaMaterialized(KillSwitches.Single<NatsKVEntry<string>>(), Keep.Right)
            .ToMaterialized(Sink.Ignore<NatsKVEntry<string>>(), Keep.Both)
            .Run(_system.Materializer());
        await WaitForWatchAsync(active: true);

        killSwitch.Shutdown();

        await done.WaitAsync(Timeout);
        await WaitForWatchAsync(active: false);
    }

    private async Task WaitForWatchAsync(bool active)
    {
        using var timeout = new CancellationTokenSource(Timeout);
        while (true)
        {
            var bound = 0;
            await foreach (var consumer in _js.ListConsumersAsync($"KV_{_bucket}"))
                bound += consumer.Info.PushBound ? 1 : 0;

            if (bound > 0 == active)
                return;

            Assert.False(timeout.IsCancellationRequested, $"The server still reports {bound} active watch(es).");
            await Task.Delay(50);
        }
    }
}
