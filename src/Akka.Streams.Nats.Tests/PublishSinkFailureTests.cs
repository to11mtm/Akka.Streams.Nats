using System.Buffers;
using Akka.Actor;
using Akka.Streams.Dsl;
using Akka.Streams.Nats.PubSub;
using NATS.Client.Core;

namespace Akka.Streams.Nats.Tests;

public class PublishSinkFailureTests(NatsDockerFixture fixture) : IClassFixture<NatsDockerFixture>, IAsyncLifetime
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(15);

    private readonly ActorSystem _system = ActorSystem.Create("PublishSinkFailureTests");
    private NatsConnection _connection = null!;

    public async Task InitializeAsync()
    {
        _connection = new NatsConnection(new NatsOpts
        {
            Url = fixture.NatsUrl,
            SerializerRegistry = new RejectingSerializerRegistry()
        });
        await _connection.ConnectAsync();
    }

    public async Task DisposeAsync()
    {
        await _connection.DisposeAsync();
        await _system.Terminate();
    }

    [Fact]
    public async Task Publish_faults_the_materialized_task_when_a_publish_throws()
    {
        var count = Source.From(["ok", RejectingSerializerRegistry.Poison, "never sent"])
            .RunWith(NatsDsl.Publish<string>(_connection, "failure.fixed"), _system.Materializer());

        await Assert.ThrowsAsync<PoisonException>(() => count.WaitAsync(Timeout));
    }

    [Fact]
    public async Task PublishDynamic_faults_the_materialized_task_when_a_publish_throws()
    {
        var count = Source.From(["ok", RejectingSerializerRegistry.Poison])
            .RunWith(NatsDsl.PublishDynamic<string>(_connection, _ => "failure.dynamic"), _system.Materializer());

        await Assert.ThrowsAsync<PoisonException>(() => count.WaitAsync(Timeout));
    }

    [Fact]
    public async Task PublishDynamic_faults_the_materialized_task_when_the_subject_mapper_throws()
    {
        var count = Source.From(["ok"])
            .RunWith(
                NatsDsl.PublishDynamic<string>(_connection, _ => throw new PoisonException()),
                _system.Materializer());

        await Assert.ThrowsAsync<PoisonException>(() => count.WaitAsync(Timeout));
    }

    private sealed class PoisonException() : Exception("poison");

    private sealed class RejectingSerializerRegistry : INatsSerializerRegistry
    {
        public const string Poison = "poison";

        public INatsSerialize<T> GetSerializer<T>() => new Serializer<T>();

        public INatsDeserialize<T> GetDeserializer<T>() => NatsDefaultSerializer<T>.Default;

        private sealed class Serializer<T> : INatsSerialize<T>
        {
            public void Serialize(IBufferWriter<byte> bufferWriter, T value)
            {
                if (value is Poison)
                    throw new PoisonException();

                NatsDefaultSerializer<T>.Default.Serialize(bufferWriter, value);
            }
        }
    }
}
