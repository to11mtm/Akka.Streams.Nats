using Akka.Streams.Dsl;
using Akka.Streams.Nats.PubSub;
using NATS.Client.Core;

namespace Akka.Streams.Nats.Examples;

/// <summary>Subscribes to the readings of all sensors, and publishes an alert for each hot one.</summary>
public static class PublishSubscribeExample
{
    private sealed record Reading(string Sensor, double Celsius);

    public static async Task RunAsync(INatsConnection connection, IMaterializer materializer, TextWriter output)
    {
        // Wildcards work: "readings.*" matches "readings.kitchen".
        var alerts = NatsDsl.Subscribe<Reading>(connection, "readings.*")
            .Select(message => message.Data!)
            .Where(reading => reading.Celsius > 30)
            .Select(reading => NatsPublishMessage.Create(
                $"alerts.{reading.Sensor}", $"{reading.Sensor} is at {reading.Celsius} degrees", reading) with
            {
                Headers = new NatsHeaders { ["severity"] = reading.Celsius > 60 ? "high" : "low" }
            })
            .Via(NatsDsl.PublishMessageFlow<string, Reading>(connection))
            .Take(2)
            .RunForeach(reading => output.WriteLine($"Sent an alert for {reading.Sensor}"), materializer);

        // Core NATS does not store messages, so give the subscription time to start.
        await Task.Delay(500);

        var count = await Source
            .From([new Reading("kitchen", 21), new Reading("attic", 38.5), new Reading("oven", 180)])
            .RunWith(
                NatsDsl.PublishDynamic<Reading>(connection, reading => $"readings.{reading.Sensor}"), materializer);
        output.WriteLine($"Published {count} readings");

        await alerts;
    }
}
