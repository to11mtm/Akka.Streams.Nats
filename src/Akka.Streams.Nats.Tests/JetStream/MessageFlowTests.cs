using Akka.Actor;
using Akka.Streams.Dsl;
using Akka.Streams.Nats.JetStream;
using Akka.Streams.Supervision;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;
using static Akka.Streams.Nats.JetStream.JetStream;

namespace Akka.Streams.Nats.Tests.JetStream;

/// <summary>Per-message publishing, acknowledging, unreadable payloads and the source control.</summary>
public class MessageFlowTests(NatsJetStreamDockerFixture fixture)
    : IClassFixture<NatsJetStreamDockerFixture>, IAsyncLifetime
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(15);

    private readonly ActorSystem _system = ActorSystem.Create("MessageFlowTests");
    private readonly string _stream = $"MSG_{Guid.NewGuid():N}";
    private readonly string _subject = $"msg.{Guid.NewGuid():N}";
    private NatsConnection _connection = null!;
    private NatsJSContext _js = null!;

    public async Task InitializeAsync()
    {
        _connection = new NatsConnection(new NatsOpts { Url = fixture.NatsUrl });
        _js = new NatsJSContext(_connection);
        await _js.CreateStreamAsync(new StreamConfig { Name = _stream, Subjects = [$"{_subject}.>"] });
        await _js.CreateOrUpdateConsumerAsync(_stream, new ConsumerConfig("worker")
        {
            AckPolicy = ConsumerConfigAckPolicy.Explicit,
            FilterSubject = $"{_subject}.in"
        });
    }

    public async Task DisposeAsync()
    {
        await _connection.DisposeAsync();
        await _system.Terminate();
    }

    [Fact]
    public async Task Each_message_is_deduplicated_by_its_own_id()
    {
        var results = await Source.From(["a", "b", "a"])
            .Select(id => JsPublishMessage.Create($"{_subject}.in", $"data {id}", id) with { MsgId = id })
            .Via(JsPublishMessageFlow<string, string>(_connection))
            .RunWith(Sink.Seq<JsPublishResult<string>>(), _system.Materializer())
            .WaitAsync(Timeout);

        Assert.Equal(["a", "b", "a"], results.Select(r => r.PassThrough));
        Assert.Equal([false, false, true], results.Select(r => r.Ack.Duplicate));
        Assert.Equal(2, await CountStoredAsync());
    }

    [Fact]
    public void A_message_id_for_the_whole_flow_is_refused()
    {
        var opts = new NatsJSPubOpts { MsgId = "x" };

        Assert.Throws<ArgumentException>(() => JsPublishSink<string>(_connection, _subject, opts: opts));
        Assert.Throws<ArgumentException>(() => JsPublishSinkDynamic<string>(_connection, _ => _subject, opts: opts));
        Assert.Throws<ArgumentException>(() =>
            JsPublish<string, string, int>(_connection, _subject, m => m, (_, _) => 0, opts: opts));
        Assert.Throws<ArgumentException>(() =>
            JsPublishDynamic<string, string, int>(_connection, _ => _subject, m => m, (_, _) => 0, opts: opts));
        Assert.Throws<ArgumentException>(() => JsPublishMessageFlow<string, NotUsed>(_connection, opts: opts));
    }

    [Fact]
    public async Task Headers_are_sent_and_the_callers_instance_is_left_alone()
    {
        var headers = new NatsHeaders { ["tenant"] = "acme" };

        await Source.From(["1", "2"])
            .Select(id => JsPublishMessage.Create($"{_subject}.in", id) with { Headers = headers, MsgId = id })
            .RunWith(JsPublishMessageSink<string, NotUsed>(_connection, parallelism: 2), _system.Materializer())
            .WaitAsync(Timeout);

        Assert.Equal(["tenant"], headers.Keys);
        var received = await Consume<string>(_connection, _stream, "worker")
            .Take(2)
            .RunWith(Sink.Seq<INatsJSMsg<string>>(), _system.Materializer())
            .WaitAsync(Timeout);
        Assert.All(received, m => Assert.Equal("acme", m.Headers!["tenant"].ToString()));
        Assert.Equal(["1", "2"], received.Select(m => m.Headers!["Nats-Msg-Id"].ToString()).Order());
    }

    [Fact]
    public async Task Consumed_messages_are_published_and_then_acknowledged()
    {
        await PublishAsync("1", "2", "3");

        var running = Consume<string>(_connection, _stream, "worker")
            .Select(m => JsPublishMessage.Create($"{_subject}.out", $"copy of {m.Data}", m))
            .Via(JsPublishMessageFlow<string, INatsJSMsg<string>>(_connection, parallelism: 4))
            .Select(r => JsAck.Ack(r.PassThrough))
            .ToMaterialized(JsAckSink(parallelism: 4, confirm: true), DrainingControl.Create)
            .Run(_system.Materializer());
        await WaitForAsync(async () => (await GetInfoAsync()).AckFloor.StreamSeq == 3);

        await running.DrainAsync().WaitAsync(Timeout);

        Assert.True(running.Control.Stopped.IsCompletedSuccessfully);
        Assert.Equal(6, await CountStoredAsync());
        Assert.Equal(0, (await GetInfoAsync()).NumAckPending);
    }

    [Fact]
    public async Task Nak_delivers_again_after_the_delay_and_terminate_does_not()
    {
        await PublishAsync("retry", "poison");
        var delay = TimeSpan.FromSeconds(1);
        var clock = System.Diagnostics.Stopwatch.StartNew();

        var acks = await Consume<string>(_connection, _stream, "worker")
            .Select(m => m.Data == "poison" ? JsAck.Terminate(m, "unusable")
                : m.Metadata!.Value.NumDelivered == 1 ? JsAck.Nak(m, delay)
                : JsAck.Ack(m))
            .Via(JsAckFlow(confirm: true))
            .Take(3)
            .RunWith(Sink.Seq<JsAck>(), _system.Materializer())
            .WaitAsync(Timeout);

        Assert.Equal([JsAckKind.Nak, JsAckKind.Terminate, JsAckKind.Ack], acks.Select(a => a.Kind));
        Assert.True(clock.Elapsed >= delay, $"Redelivered after {clock.Elapsed}.");
        Assert.Equal(0, (await GetInfoAsync()).NumAckPending);
    }

    [Fact]
    public async Task InProgress_restarts_the_ack_wait()
    {
        await _js.CreateOrUpdateConsumerAsync(_stream, new ConsumerConfig("slow")
        {
            AckPolicy = ConsumerConfigAckPolicy.Explicit,
            AckWait = TimeSpan.FromSeconds(2)
        });
        await PublishAsync("slow work");

        var message = await Fetch<string>(_connection, _stream, "slow", maxMsgs: 1)
            .RunWith(Sink.First<INatsJSMsg<string>>(), _system.Materializer())
            .WaitAsync(Timeout);
        for (var i = 0; i < 3; i++)
        {
            await Task.Delay(TimeSpan.FromSeconds(1));
            await Source.Single(JsAck.InProgress(message)).RunWith(JsAckSink(), _system.Materializer());
        }

        var consumer = await _js.GetConsumerAsync(_stream, "slow");
        Assert.Equal(0, consumer.Info.NumRedelivered);
        Assert.Equal(1, consumer.Info.NumAckPending);
    }

    [Fact]
    public async Task An_unreadable_message_fails_the_stream()
    {
        await PublishAsync("not a number");

        await Assert.ThrowsAsync<NatsDeserializeException>(() => Consume<int>(_connection, _stream, "worker")
            .RunWith(Sink.Ignore<INatsJSMsg<int>>(), _system.Materializer())
            .WaitAsync(Timeout));
        await Assert.ThrowsAsync<NatsDeserializeException>(() => ConsumeOrdered<int>(_connection, _stream)
            .RunWith(Sink.Ignore<INatsJSMsg<int>>(), _system.Materializer())
            .WaitAsync(Timeout));
    }

    [Fact]
    public async Task An_unreadable_message_can_be_passed_over_by_the_supervision_strategy()
    {
        await PublishAsync("1", "not a number", "3");

        var received = await Consume<int>(_connection, _stream, "worker")
            .WithAttributes(ActorAttributes.CreateSupervisionStrategy(Deciders.ResumingDecider))
            .Take(2)
            .RunWith(Sink.Seq<INatsJSMsg<int>>(), _system.Materializer())
            .WaitAsync(Timeout);

        Assert.Equal([1, 3], received.Select(m => m.Data));
    }

    [Fact]
    public async Task A_skipped_unreadable_message_is_terminated()
    {
        await PublishAsync("1", "not a number", "3");

        await Consume<int>(_connection, _stream, "worker", unreadable: UnreadablePayload.Skip)
            .Select(JsAck.Ack)
            .Via(JsAckFlow(confirm: true))
            .Take(2)
            .RunWith(Sink.Ignore<JsAck>(), _system.Materializer())
            .WaitAsync(Timeout);

        await WaitForAsync(async () => (await GetInfoAsync()) is { NumAckPending: 0, AckFloor.StreamSeq: 3 });
    }

    [Fact]
    public async Task An_unreadable_message_is_emitted_with_its_error_on_request()
    {
        await PublishAsync("not a number");

        var message = await Consume<int>(_connection, _stream, "worker", unreadable: UnreadablePayload.Emit)
            .RunWith(Sink.First<INatsJSMsg<int>>(), _system.Materializer())
            .WaitAsync(Timeout);

        Assert.IsType<NatsDeserializeException>(message.Error);
    }

    [Fact]
    public async Task Draining_finishes_the_messages_that_are_in_the_stream()
    {
        await PublishAsync("1", "2", "3", "4");
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var running = Consume<string>(_connection, _stream, "worker")
            .SelectAsync(1, async m =>
            {
                started.TrySetResult();
                await gate.Task;
                return m.Data!;
            })
            .ToMaterialized(Sink.Seq<string>(), DrainingControl.Create)
            .Run(_system.Materializer());
        await started.Task.WaitAsync(Timeout);

        var drained = running.DrainAsync();

        // The source stops although the rest of the stream asks for nothing.
        await running.Control.Stopped.WaitAsync(Timeout);
        Assert.False(drained.IsCompleted);
        gate.SetResult();
        Assert.Equal("1", (await drained.WaitAsync(Timeout)).First());
    }

    [Fact]
    public async Task A_stopped_source_can_be_stopped_again()
    {
        var control = Consume<string>(_connection, _stream, "worker")
            .To(Sink.Ignore<INatsJSMsg<string>>())
            .Run(_system.Materializer());

        await control.StopAsync().WaitAsync(Timeout);
        await control.StopAsync().WaitAsync(Timeout);
    }

    [Fact]
    public async Task Draining_a_failed_stream_reports_the_failure()
    {
        await PublishAsync("not a number");
        var running = Consume<int>(_connection, _stream, "worker")
            .ToMaterialized(Sink.Ignore<INatsJSMsg<int>>(), DrainingControl.Create)
            .Run(_system.Materializer());
        await Record.ExceptionAsync(() => running.StreamCompletion.WaitAsync(Timeout));

        await Assert.ThrowsAsync<NatsDeserializeException>(() => running.DrainAsync().WaitAsync(Timeout));
    }

    [Fact]
    public async Task A_missing_consumer_fails_the_stream_even_when_resuming()
    {
        var done = Consume<string>(_connection, _stream, "nobody")
            .WithAttributes(ActorAttributes.CreateSupervisionStrategy(Deciders.ResumingDecider))
            .RunWith(Sink.Ignore<INatsJSMsg<string>>(), _system.Materializer());

        await Assert.ThrowsAsync<NatsJSApiException>(() => done.WaitAsync(Timeout));
    }

    private async Task PublishAsync(params string[] messages)
    {
        foreach (var message in messages)
            (await _js.PublishAsync($"{_subject}.in", message)).EnsureSuccess();
    }

    private async Task<long> CountStoredAsync() => (await _js.GetStreamAsync(_stream)).Info.State.Messages;

    private async Task<ConsumerInfo> GetInfoAsync() => (await _js.GetConsumerAsync(_stream, "worker")).Info;

    private static async Task WaitForAsync(Func<Task<bool>> condition)
    {
        using var timeout = new CancellationTokenSource(Timeout);
        while (!await condition())
        {
            Assert.False(timeout.IsCancellationRequested, "The server did not reach the expected state in time.");
            await Task.Delay(50);
        }
    }
}
