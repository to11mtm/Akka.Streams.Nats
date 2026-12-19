using Akka.Streams.Dsl;
using Akka.Streams.Nats.KeyValueStore;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.KeyValueStore;

namespace Akka.Streams.Nats.Examples;

/// <summary>Watches products in one bucket, looks up their stock, and stores the result in another bucket.</summary>
public static class WatchAndEnrichExample
{
    private sealed record Product(string Name);

    private sealed record Availability(string Name, int InStock);

    public static async Task RunAsync(INatsConnection connection, IMaterializer materializer, TextWriter output)
    {
        var kv = new NatsKVContext(new NatsJSContext(connection));
        var products = await kv.CreateStoreAsync("example-products");
        await kv.CreateStoreAsync("example-availability");

        try
        {
            await products.PutAsync("product.1", new Product("Lamp"));

            var done = NatsKVDsl.WatchPattern<Product>(connection, "example-products", "product.*")
                // Deleted keys are reported too, without a value.
                .Where(entry => entry.Operation == NatsKVOperation.Put)
                .SelectAsync(4, async entry => (entry.Key, Value: await LookUpStockAsync(entry.Value!)))
                .Where(result => result.Value.InStock > 0)
                .KvPutDynamic(
                    connection,
                    "example-availability",
                    keySelector: result => result.Key,
                    mapMsg: result => result.Value,
                    mapOutput: (result, revision) => $"{result.Key}: {result.Value} (revision {revision.Value})")
                .Take(2)
                .RunForeach(output.WriteLine, materializer);

            // The watch delivers what is there already, then what changes.
            await products.DeleteAsync("product.1");
            await products.PutAsync("product.2", new Product("Sold out"));
            await products.PutAsync("product.3", new Product("Chair"));
            await products.PutAsync("product.4", new Product("Table"));
            await done;
        }
        finally
        {
            await kv.DeleteStoreAsync("example-products");
            await kv.DeleteStoreAsync("example-availability");
        }
    }

    /// <summary>Stands for a call to another service.</summary>
    private static async Task<Availability> LookUpStockAsync(Product product)
    {
        await Task.Delay(50);
        return new Availability(product.Name, product.Name == "Sold out" ? 0 : product.Name.Length);
    }
}
