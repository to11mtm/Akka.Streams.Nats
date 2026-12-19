using Akka.Actor;
using Akka.Streams.Dsl;
using Akka.Streams.Nats.JetStream;
using Akka.Streams.Nats.KeyValueStore;
using Akka.Streams.Nats.PubSub;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;
using NATS.Client.KeyValueStore;
using static Akka.Streams.Nats.JetStream.JetStream;

namespace Akka.Streams.Nats.Tests.Serialization;

/// <summary>The Akka serializers in every kind of operation, against a NATS server.</summary>
public class AkkaSerializationOverNatsTests(NatsJetStreamDockerFixture fixture)
    : IClassFixture<NatsJetStreamDockerFixture>, IAsyncLifetime
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(15);

    private readonly ActorSystem _system =
        ActorSystem.Create("AkkaSerializationOverNats", AkkaNatsSerializerTests.SerializationConfig);

    private readonly string _name = $"akka_{Guid.NewGuid():N}";
    private NatsConnection _connection = null!;
    private AkkaNatsSerializer<IShape> _serializer = null!;

    public Task InitializeAsync()
    {
        _connection = new NatsConnection(new NatsOpts { Url = fixture.NatsUrl });
        _serializer = new AkkaNatsSerializer<IShape>(_system);
        return Task.CompletedTask;
    }

    public async Task DisposeAsync()
    {
        await _connection.DisposeAsync();
        await _system.Terminate();
    }

    [Fact]
    public async Task Publish_and_subscribe()
    {
        var received = NatsDsl.Subscribe(_connection, _name, serializer: _serializer)
            .Take(2)
            .RunWith(Sink.Seq<NatsMsg<IShape>>(), _system.Materializer());

        // A subscription is active only after some time, so publish until it got both.
        var shapes = new IShape[] { new Circle(1), new Square(2) };
        while (!received.IsCompleted)
        {
            await Source.From(shapes)
                .RunWith(NatsDsl.Publish(_connection, _name, serializer: _serializer), _system.Materializer())
                .WaitAsync(Timeout);
            await Task.WhenAny(received, Task.Delay(50));
        }

        // It can become active between the two.
        Assert.Equal(shapes.ToHashSet(), (await received).Select(m => m.Data!).ToHashSet());
    }

    [Fact]
    public async Task Request_and_reply()
    {
        await using var requests = await _connection.SubscribeCoreAsync(_name, serializer: _serializer);
        await _connection.PingAsync();
        var responder = Task.Run(async () =>
        {
            var request = await requests.Msgs.ReadAsync();
            var circle = Assert.IsType<Circle>(request.Data);
            await request.ReplyAsync(new Square(circle.Radius * 2), serializer: _serializer);
        });

        var reply = await Source.Single<IShape>(new Circle(5))
            .Request<IShape, IShape, NotUsed>(
                _connection, _name, requestSerializer: _serializer, replySerializer: _serializer)
            .RunWith(Sink.First<IShape>(), _system.Materializer())
            .WaitAsync(Timeout);

        Assert.Equal(new Square(10), reply);
        await responder;
    }

    [Fact]
    public async Task JetStream()
    {
        await new NatsJSContext(_connection).CreateStreamAsync(new StreamConfig(_name, [_name]));
        await Source.From<IShape>([new Circle(1), new Square(2)])
            .Select(shape => JsPublishMessage.Create(_name, shape))
            .RunWith(JsPublishMessageSink<IShape, NotUsed>(_connection, _serializer), _system.Materializer())
            .WaitAsync(Timeout);

        var received = await ConsumeOrdered(_connection, _name, _serializer)
            .Take(2)
            .RunWith(Sink.Seq<INatsJSMsg<IShape>>(), _system.Materializer())
            .WaitAsync(Timeout);

        Assert.Equal([new Circle(1), new Square(2)], received.Select(m => m.Data!));
    }

    [Fact]
    public async Task A_registry_covers_a_whole_connection()
    {
        await using var connection = new NatsConnection(new NatsOpts
        {
            Url = fixture.NatsUrl,
            SerializerRegistry = new AkkaNatsSerializerRegistry(_system)
        });
        var store = await new NatsKVContext(new NatsJSContext(connection)).CreateStoreAsync(_name);

        await Source.From<IShape>([new Circle(1), new Square(2)])
            .KvPutDynamic(connection, _name, shape => shape.GetType().Name, shape => shape, (_, revision) => revision)
            .RunWith(Sink.Ignore<Akka.Util.Option<ulong>>(), _system.Materializer())
            .WaitAsync(Timeout);
        await store.DeleteAsync(nameof(Circle));

        var entries = await NatsKVDsl.WatchPattern<IShape>(connection, _name, ">")
            .Take(2)
            .RunWith(Sink.Seq<NatsKVEntry<IShape>>(), _system.Materializer())
            .WaitAsync(Timeout);

        Assert.Equal(new Square(2), entries.Single(e => e.Key == nameof(Square)).Value);
        Assert.Equal(NatsKVOperation.Del, entries.Single(e => e.Key == nameof(Circle)).Operation);
    }

    [Fact]
    public async Task A_registry_can_leave_types_to_NATS()
    {
        var opts = new NatsOpts
        {
            Url = fixture.NatsUrl,
            SerializerRegistry = new AkkaNatsSerializerRegistry(_system, type => typeof(IShape).IsAssignableFrom(type))
        };
        await using var connection = new NatsConnection(opts);
        await using var subscription = await _connection.SubscribeCoreAsync<byte[]>(_name);
        await _connection.PingAsync();

        await connection.PublishAsync(_name, "text");
        await connection.PublishAsync<IShape>(_name, new Circle(1));

        Assert.Equal("text"u8.ToArray(), (await subscription.Msgs.ReadAsync()).Data);
        Assert.Equal(
            AkkaNatsSerializerTests.Write(_serializer, new Circle(1)), (await subscription.Msgs.ReadAsync()).Data);
    }

    [Fact]
    public async Task A_message_that_cannot_be_written_fails_the_stream_and_leaves_the_connection_usable()
    {
        var failed = Source.Single<IShape>(new Square(-1))
            .RunWith(NatsDsl.Publish(_connection, _name, serializer: _serializer), _system.Materializer());
        var exception = await Record.ExceptionAsync(() => failed.WaitAsync(Timeout));
        Assert.Equal("negative", exception?.GetBaseException().Message);

        await Publish_and_subscribe();
    }

    [Fact]
    public async Task A_message_without_the_header_counts_as_unreadable()
    {
        await new NatsJSContext(_connection).CreateStreamAsync(new StreamConfig(_name, [_name]));
        await new NatsJSContext(_connection).PublishAsync(_name, "not from Akka");

        await Assert.ThrowsAsync<NatsDeserializeException>(() => ConsumeOrdered(_connection, _name, _serializer)
            .RunWith(Sink.Ignore<INatsJSMsg<IShape>>(), _system.Materializer())
            .WaitAsync(Timeout));
    }
}
