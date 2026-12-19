using Akka.Streams.Dsl;
using Akka.Streams.Nats.JetStream;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;
using JetStreamDsl = Akka.Streams.Nats.JetStream.JetStream;

namespace Akka.Streams.Nats.Examples;

/// <summary>
/// Turns orders into invoices without losing any: an order is acknowledged only after its invoice is stored.
/// Orders that fail are tried again, and orders that can never work are put aside.
/// </summary>
public static class OrderPipelineExample
{
    private sealed record Order(string Id, int Quantity);

    private sealed record Invoice(string OrderId, decimal Total);

    public static async Task RunAsync(INatsConnection connection, IMaterializer materializer, TextWriter output)
    {
        var js = new NatsJSContext(connection);
        await js.CreateOrUpdateStreamAsync(new StreamConfig("EXAMPLE_ORDERS", ["example.orders.*"]));
        await js.CreateOrUpdateStreamAsync(new StreamConfig("EXAMPLE_INVOICES", ["example.invoices.*"]));
        await js.CreateOrUpdateConsumerAsync("EXAMPLE_ORDERS", new ConsumerConfig("invoicing")
        {
            // Must be longer than it takes to process an order.
            AckWait = TimeSpan.FromSeconds(10)
        });

        try
        {
            // The message ID lets the server drop an order that is published twice.
            await Source.From([new Order("A1", 2), new Order("A2", -1), new Order("A3", 5), new Order("A1", 2)])
                .Select(order => JsPublishMessage.Create("example.orders.new", order) with { MsgId = order.Id })
                .RunWith(JetStreamDsl.JsPublishMessageSink<Order, NotUsed>(connection), materializer);

            var pipeline = JetStreamDsl.Consume<Order>(connection, "EXAMPLE_ORDERS", "invoicing")
                .SelectAsync(4, message => ProcessAsync(connection, message, output))
                .ToMaterialized(JetStreamDsl.JsAckSink(parallelism: 4), DrainingControl.Create)
                .Run(materializer);

            await WaitUntilDoneAsync(js);

            // Stops taking orders, and waits until those under way are acknowledged.
            await pipeline.DrainAsync();

            await JetStreamDsl.ConsumeOrdered<Invoice>(connection, "EXAMPLE_INVOICES")
                .Take(2)
                .RunForeach(invoice => output.WriteLine($"Stored: {invoice.Data}"), materializer);
        }
        finally
        {
            await js.DeleteStreamAsync("EXAMPLE_ORDERS");
            await js.DeleteStreamAsync("EXAMPLE_INVOICES");
        }
    }

    private static async Task<JsAck> ProcessAsync(
        INatsConnection connection, INatsJSMsg<Order> message, TextWriter output)
    {
        var order = message.Data!;
        if (order.Quantity <= 0)
        {
            output.WriteLine($"{order.Id}: refused");
            return JsAck.Terminate(message, "invalid quantity");
        }

        try
        {
            await StoreInvoiceAsync(connection, message);
            output.WriteLine($"{order.Id}: invoiced on attempt {message.Metadata!.Value.NumDelivered}");
            return JsAck.Ack(message);
        }
        catch (TimeoutException)
        {
            output.WriteLine($"{order.Id}: failed, trying again");
            return JsAck.Nak(message, delay: TimeSpan.FromMilliseconds(500));
        }
    }

    private static async Task StoreInvoiceAsync(INatsConnection connection, INatsJSMsg<Order> message)
    {
        var order = message.Data!;

        // Pretend that A3 fails the first time.
        if (order.Id == "A3" && message.Metadata!.Value.NumDelivered == 1)
            throw new TimeoutException();

        // An order can arrive twice, for example after a crash before the acknowledgement. The ID keeps the invoice
        // from being stored twice.
        var ack = await new NatsJSContext(connection).PublishAsync(
            "example.invoices.new",
            new Invoice(order.Id, order.Quantity * 9.99m),
            opts: new NatsJSPubOpts { MsgId = $"invoice-{order.Id}" });
        if (ack.Error is { } error)
            throw new NatsJSApiException(error);
    }

    private static async Task WaitUntilDoneAsync(NatsJSContext js)
    {
        ConsumerInfo info;
        do
        {
            await Task.Delay(100);
            info = (await js.GetConsumerAsync("EXAMPLE_ORDERS", "invoicing")).Info;
        } while (info.NumPending > 0 || info.NumAckPending > 0);
    }
}
