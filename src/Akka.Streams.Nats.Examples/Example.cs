using NATS.Client.Core;
using NATS.Client.Serializers.Json;

namespace Akka.Streams.Nats.Examples;

public static class Example
{
    /// <summary>The examples by the name that the command line uses.</summary>
    public static IReadOnlyDictionary<string, Func<INatsConnection, IMaterializer, TextWriter, Task>> All { get; } =
        new SortedDictionary<string, Func<INatsConnection, IMaterializer, TextWriter, Task>>
        {
            ["publish-subscribe"] = PublishSubscribeExample.RunAsync,
            ["request-reply"] = RequestReplyExample.RunAsync,
            ["order-pipeline"] = OrderPipelineExample.RunAsync,
            ["watch-and-enrich"] = WatchAndEnrichExample.RunAsync,
            ["shared-counter"] = SharedCounterExample.RunAsync,
            ["akka-serialization"] = AkkaSerializationExample.RunAsync
        };

    /// <summary>
    /// Connects with JSON as the default serialization. Without it, NATS only knows strings, numbers and bytes.
    /// </summary>
    public static NatsConnection Connect(string url) => new(new NatsOpts
    {
        Url = url,
        SerializerRegistry = NatsJsonSerializerRegistry.Default
    });
}
