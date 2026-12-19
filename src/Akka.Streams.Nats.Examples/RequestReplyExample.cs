using Akka.Streams.Dsl;
using Akka.Streams.Nats.PubSub;
using NATS.Client.Core;

namespace Akka.Streams.Nats.Examples;

/// <summary>Runs a service as a stream, and calls it from another stream.</summary>
public static class RequestReplyExample
{
    private sealed record PriceRequest(string Product);

    private sealed record Price(string Product, decimal Amount);

    public static async Task RunAsync(INatsConnection connection, IMaterializer materializer, TextWriter output)
    {
        // The service. Run more of them in the same queue group to share the load.
        var (stop, service) = NatsDsl.Subscribe<PriceRequest>(connection, "prices.get", queueGroup: "price-service")
            .ViaMaterialized(KillSwitches.Single<NatsMsg<PriceRequest>>(), Keep.Right)
            .SelectAsync(4, async request =>
            {
                var product = request.Data!.Product;
                await request.ReplyAsync(new Price(product, product.Length * 1.5m));
                return product;
            })
            .ToMaterialized(Sink.Ignore<string>(), Keep.Both)
            .Run(materializer);

        // A request fails at once when nobody listens, so give the service time to start.
        await Task.Delay(500);

        // Up to 8 requests are under way at once. The replies still arrive in the order of the requests.
        await Source.From(["apple", "banana", "fig"])
            .Select(product => new PriceRequest(product))
            .Via(NatsDsl.Request<PriceRequest, Price>(
                connection, "prices.get", timeout: TimeSpan.FromSeconds(2), parallelism: 8))
            .RunForeach(price => output.WriteLine($"{price.Product} costs {price.Amount:0.00}"), materializer);

        stop.Shutdown();
        await service;
    }
}
