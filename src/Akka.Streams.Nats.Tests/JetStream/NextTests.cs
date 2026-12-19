using Akka.Actor;
using Akka.Streams.Dsl;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;
using static Akka.Streams.Nats.JetStream.JetStream;

namespace Akka.Streams.Nats.Tests.JetStream;

public class NextTests(NatsJetStreamDockerFixture fixture) : IClassFixture<NatsJetStreamDockerFixture>
{
    [Fact]
    public async Task Next_completes_when_no_message_arrives_before_it_expires()
    {
        using var system = ActorSystem.Create("NextTests");
        await using var connection = new NatsConnection(new NatsOpts { Url = fixture.NatsUrl });
        var js = new NatsJSContext(connection);
        await js.CreateStreamAsync(new StreamConfig { Name = "EMPTY", Subjects = ["empty"] });
        await js.CreateOrUpdateConsumerAsync("EMPTY", new ConsumerConfig("worker"));

        var received = await Next<string>(
                connection, "EMPTY", "worker", opts: new NatsJSNextOpts { Expires = TimeSpan.FromSeconds(1) })
            .Select(message => message?.Subject ?? "nothing")
            .RunWith(Sink.Seq<string>(), system.Materializer())
            .WaitAsync(TimeSpan.FromSeconds(15));

        Assert.True(received.Count == 0 || received.Single() == "nothing");
    }
}
