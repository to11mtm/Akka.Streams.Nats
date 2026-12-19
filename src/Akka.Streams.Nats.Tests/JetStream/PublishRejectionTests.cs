using Akka.Actor;
using Akka.Streams.Dsl;
using Akka.Streams.Nats.JetStream;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;
using static Akka.Streams.Nats.JetStream.JetStream;

namespace Akka.Streams.Nats.Tests.JetStream;

/// <summary>The stream under test holds two messages and rejects the third.</summary>
public class PublishRejectionTests(NatsJetStreamDockerFixture fixture)
    : IClassFixture<NatsJetStreamDockerFixture>, IAsyncLifetime
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(15);

    private readonly ActorSystem _system = ActorSystem.Create("PublishRejectionTests");
    private readonly string _subject = $"full.{Guid.NewGuid():N}";
    private NatsConnection _connection = null!;

    private static Source<string, NotUsed> ThreeMessages => Source.From(["m1", "m2", "m3"]);

    public async Task InitializeAsync()
    {
        _connection = new NatsConnection(new NatsOpts { Url = fixture.NatsUrl });
        await new NatsJSContext(_connection).CreateStreamAsync(new StreamConfig
        {
            Name = $"FULL_{Guid.NewGuid():N}",
            Subjects = [_subject],
            MaxMsgs = 2,
            Discard = StreamConfigDiscard.New
        });
    }

    public async Task DisposeAsync()
    {
        await _connection.DisposeAsync();
        await _system.Terminate();
    }

    [Fact]
    public async Task JsPublish_fails_the_stream_when_the_server_rejects_a_message()
    {
        var result = ThreeMessages
            .Via(JsPublish<string, string, ulong>(_connection, _subject, m => m, (_, ack) => ack.Seq))
            .RunWith(Sink.Seq<ulong>(), _system.Materializer());

        await AssertRejectedAsync(result);
    }

    [Fact]
    public async Task JsPublishDynamic_fails_the_stream_when_the_server_rejects_a_message()
    {
        var result = ThreeMessages
            .Via(JsPublishDynamic<string, string, ulong>(_connection, _ => _subject, m => m, (_, ack) => ack.Seq))
            .RunWith(Sink.Seq<ulong>(), _system.Materializer());

        await AssertRejectedAsync(result);
    }

    [Fact]
    public async Task JsPublishSink_faults_the_count_when_the_server_rejects_a_message()
    {
        var count = ThreeMessages.RunWith(JsPublishSink<string>(_connection, _subject), _system.Materializer());

        await AssertRejectedAsync(count);
    }

    [Fact]
    public async Task JsPublishSinkDynamic_faults_the_count_when_the_server_rejects_a_message()
    {
        var count = ThreeMessages
            .RunWith(JsPublishSinkDynamic<string>(_connection, _ => _subject), _system.Materializer());

        await AssertRejectedAsync(count);
    }

    [Fact]
    public async Task JsPublish_passes_the_error_to_the_mapper_when_failOnRejection_is_off()
    {
        var rejected = await ThreeMessages
            .Via(JsPublish<string, string, bool>(
                _connection, _subject, m => m, (_, ack) => ack.Error != null, failOnRejection: false))
            .RunWith(Sink.Seq<bool>(), _system.Materializer())
            .WaitAsync(Timeout);

        Assert.Equal([false, false, true], rejected);
    }

    [Fact]
    public async Task JsPublishSink_counts_only_accepted_messages_when_failOnRejection_is_off()
    {
        var count = await ThreeMessages
            .RunWith(JsPublishSink<string>(_connection, _subject, failOnRejection: false), _system.Materializer())
            .WaitAsync(Timeout);

        Assert.Equal(2, count);
    }

    [Fact]
    public async Task JsPublishMessageFlow_fails_the_stream_when_the_server_rejects_a_message()
    {
        var result = ThreeMessages
            .Select(m => JsPublishMessage.Create(_subject, m))
            .Via(JsPublishMessageFlow<string, NotUsed>(_connection))
            .RunWith(Sink.Seq<JsPublishResult<NotUsed>>(), _system.Materializer());

        await AssertRejectedAsync(result);
    }

    [Fact]
    public async Task JsPublishMessageSink_counts_only_accepted_messages_when_failOnRejection_is_off()
    {
        var count = await ThreeMessages
            .Select(m => JsPublishMessage.Create(_subject, m))
            .RunWith(JsPublishMessageSink<string, NotUsed>(_connection, failOnRejection: false), _system.Materializer())
            .WaitAsync(Timeout);

        Assert.Equal(2, count);
    }

    private static async Task AssertRejectedAsync(Task result)
    {
        var exception = await Assert.ThrowsAsync<NatsJSApiException>(() => result.WaitAsync(Timeout));
        Assert.Equal(503, exception.Error.Code);
    }
}
