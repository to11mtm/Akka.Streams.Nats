using Akka.Actor;
using Akka.Streams.Dsl;
using Akka.Streams.Nats.KeyValueStore;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.KeyValueStore;

namespace Akka.Streams.Nats.Tests.KeyValueStore;

public class UnreadableValueTests(NatsJetStreamDockerFixture fixture)
    : IClassFixture<NatsJetStreamDockerFixture>, IAsyncLifetime
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(15);

    private readonly ActorSystem _system = ActorSystem.Create("UnreadableValueTests");
    private readonly string _bucket = $"unreadable_{Guid.NewGuid():N}";
    private NatsConnection _connection = null!;
    private INatsKVStore _store = null!;

    public async Task InitializeAsync()
    {
        _connection = new NatsConnection(new NatsOpts { Url = fixture.NatsUrl });
        _store = await new NatsKVContext(new NatsJSContext(_connection)).CreateStoreAsync(_bucket);
    }

    public async Task DisposeAsync()
    {
        await _connection.DisposeAsync();
        await _system.Terminate();
    }

    [Fact]
    public async Task An_unreadable_value_fails_the_watch()
    {
        await _store.PutAsync("a", "not a number");

        await Assert.ThrowsAsync<NatsDeserializeException>(() => NatsKVDsl
            .WatchPattern<int>(_connection, _bucket, ">")
            .RunWith(Sink.First<NatsKVEntry<int>>(), _system.Materializer())
            .WaitAsync(Timeout));
    }

    [Fact]
    public async Task An_unreadable_value_can_be_left_out()
    {
        await _store.PutAsync("a", "not a number");
        await _store.PutAsync("b", 7);

        var entry = await NatsKVDsl
            .WatchPattern<int>(_connection, _bucket, ">", unreadable: UnreadablePayload.Skip)
            .RunWith(Sink.First<NatsKVEntry<int>>(), _system.Materializer())
            .WaitAsync(Timeout);

        Assert.Equal(7, entry.Value);
    }

    [Theory]
    [InlineData(UnreadablePayload.Fail)]
    [InlineData(UnreadablePayload.Skip)]
    public async Task A_deleted_key_is_not_an_unreadable_value(UnreadablePayload unreadable)
    {
        await _store.PutAsync("a", 1);
        await _store.DeleteAsync("a");

        var entry = await NatsKVDsl
            .WatchPattern<int>(_connection, _bucket, ">", unreadable: unreadable)
            .RunWith(Sink.First<NatsKVEntry<int>>(), _system.Materializer())
            .WaitAsync(Timeout);

        Assert.Equal(NatsKVOperation.Del, entry.Operation);
    }
}
