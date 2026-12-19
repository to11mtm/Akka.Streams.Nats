using Akka.Streams.Dsl;
using Akka.Streams.Nats.KeyValueStore;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.KeyValueStore;

namespace Akka.Streams.Nats.Examples;

/// <summary>
/// Two streams book seats at the same time. Each update succeeds only if nobody else changed the value in between, so
/// no booking gets lost and the event is never overbooked.
/// </summary>
public static class SharedCounterExample
{
    private const string Bucket = "example-seats";
    private const string Key = "concert";

    private sealed record Seats(int Free);

    private sealed record Booking(string Customer, int Count);

    public static async Task RunAsync(INatsConnection connection, IMaterializer materializer, TextWriter output)
    {
        var kv = new NatsKVContext(new NatsJSContext(connection));
        var store = await kv.CreateStoreAsync(Bucket);

        try
        {
            await store.PutAsync(Key, new Seats(10));

            await Task.WhenAll(
                BookAsync(new Booking("Ada", 4), new Booking("Ben", 3)),
                BookAsync(new Booking("Cem", 2), new Booking("Dee", 5)));

            output.WriteLine($"{(await store.GetEntryAsync<Seats>(Key)).Value!.Free} seats are left");
        }
        finally
        {
            await kv.DeleteStoreAsync(Bucket);
        }

        Task BookAsync(params Booking[] bookings) => Source.From(bookings)
            .KvTryUpdateWithRetry(
                connection,
                Bucket,
                Key,
                // Start with a revision that cannot match, so that the first decision reads the current value.
                mapMsg: _ => new Seats(0),
                revisionSelector: _ => ulong.MaxValue,
                onRetryDecision: DecideAsync,
                mapOutput: (booking, result) =>
                    $"{booking.Customer}: {booking.Count} seats {(result.Success ? "booked" : "refused")}",
                maxRetries: 20)
            .RunForeach(line => { lock (output) output.WriteLine(line); }, materializer);
    }

    private static async Task<KvRetryDecision<Seats>> DecideAsync(KvRetryContext<Booking, Seats> attempt)
    {
        var current = await attempt.Store.GetEntryAsync<Seats>(attempt.Key);
        var free = current.Value!.Free - attempt.OriginalInput.Count;

        return free < 0
            ? new KvRetryDecision<Seats>.Stop(attempt.AttemptResult)
            : new KvRetryDecision<Seats>.Retry(new Seats(free), current.Revision);
    }
}
