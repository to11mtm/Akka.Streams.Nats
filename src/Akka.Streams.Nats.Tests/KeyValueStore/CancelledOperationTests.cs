using Akka.Actor;
using Akka.Streams.Dsl;
using Akka.Streams.Nats.KeyValueStore;
using Akka.Streams.Nats.Shared;
using Akka.Streams.Supervision;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.KeyValueStore;

namespace Akka.Streams.Nats.Tests.KeyValueStore;

/// <summary>A cancelled operation must reach the stream as a failure. It used to leave the stream waiting forever.</summary>
public class CancelledOperationTests(NatsJetStreamDockerFixture fixture)
    : IClassFixture<NatsJetStreamDockerFixture>, IAsyncLifetime
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(10);

    private readonly ActorSystem _system = ActorSystem.Create("CancelledOperationTests");

    public Task InitializeAsync() => Task.CompletedTask;

    public Task DisposeAsync() => _system.Terminate();

    [Fact]
    public async Task A_cancelled_process_call_fails_the_stream()
    {
        var result = Source.Single(1)
            .Via(FlowWithResourceAsyncDsl.FlowWithResourceAsync<int, int, string>(
                create: () => Task.FromResult("resource"),
                process: (_, _) => CancelledAsync<int>(),
                close: _ => Task.CompletedTask))
            .RunWith(Sink.Seq<int>(), _system.Materializer());

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => result.WaitAsync(Timeout));
    }

    [Fact]
    public async Task A_cancelled_create_call_fails_the_stream()
    {
        var result = Source.Single(1)
            .Via(FlowWithResourceAsyncDsl.FlowWithResourceAsync<int, int, string>(
                create: CancelledAsync<string>,
                process: (_, element) => Task.FromResult(element),
                close: _ => Task.CompletedTask))
            .RunWith(Sink.Seq<int>(), _system.Materializer());

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => result.WaitAsync(Timeout));
    }

    [Fact]
    public async Task A_cancelled_process_call_follows_the_supervision_strategy()
    {
        // The cancelled element is in the middle: resuming after the last element is a separate matter.
        var result = await Source.From([1, 2, 3])
            .Via(FlowWithResourceAsyncDsl.FlowWithResourceAsync<int, int, string>(
                create: () => Task.FromResult("resource"),
                process: (_, element) => element == 2 ? CancelledAsync<int>() : Task.FromResult(element),
                close: _ => Task.CompletedTask))
            .WithAttributes(ActorAttributes.CreateSupervisionStrategy(Deciders.ResumingDecider))
            .RunWith(Sink.Seq<int>(), _system.Materializer())
            .WaitAsync(Timeout);

        Assert.Equal([1, 3], result);
    }

    [Fact]
    public async Task Resuming_after_the_last_element_fails_completes_the_stream()
    {
        var result = await Source.From([1, 2])
            .Via(FlowWithResourceAsyncDsl.FlowWithResourceAsync<int, int, string>(
                create: () => Task.FromResult("resource"),
                process: async (_, element) =>
                {
                    await Task.Delay(50);
                    return element == 2 ? throw new InvalidOperationException() : element;
                },
                close: _ => Task.CompletedTask))
            .WithAttributes(ActorAttributes.CreateSupervisionStrategy(Deciders.ResumingDecider))
            .RunWith(Sink.Seq<int>(), _system.Materializer())
            .WaitAsync(Timeout);

        Assert.Equal([1], result);
    }

    [Fact]
    public async Task KvPut_fails_the_stream_when_its_token_is_cancelled()
    {
        await using var connection = new NatsConnection(new NatsOpts { Url = fixture.NatsUrl });
        var bucket = $"cancel_{Guid.NewGuid():N}";
        await new NatsKVContext(new NatsJSContext(connection)).CreateStoreAsync(bucket);

        using var cts = new CancellationTokenSource();
        var (input, results) = Source.Queue<string>(1, OverflowStrategy.Backpressure)
            .Via(NatsKVDsl.KvPut<string, string, ulong>(
                connection, bucket, "key", value => value, (_, revision) => revision.Value, cancellationToken: cts.Token))
            .ToMaterialized(Sink.Seq<ulong>(), Keep.Both)
            .Run(_system.Materializer());
        await input.OfferAsync("stored");

        // Wait until the store is open, so that the cancellation hits the put.
        var store = await new NatsKVContext(new NatsJSContext(connection)).GetStoreAsync(bucket);
        using var deadline = new CancellationTokenSource(Timeout);
        while (!(await store.TryGetEntryAsync<string>("key")).Success)
            await Task.Delay(50, deadline.Token);

        await cts.CancelAsync();
        await input.OfferAsync("cancelled");

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => results.WaitAsync(Timeout));
    }

    private static async Task<T> CancelledAsync<T>()
    {
        await Task.Yield();
        throw new OperationCanceledException();
    }
}
