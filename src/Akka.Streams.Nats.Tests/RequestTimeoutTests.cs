using Akka.Actor;
using Akka.Streams.Dsl;
using Akka.Streams.Nats.PubSub;
using NATS.Client.Core;

namespace Akka.Streams.Nats.Tests;

public class RequestTimeoutTests(NatsDockerFixture fixture) : IClassFixture<NatsDockerFixture>
{
    [Fact]
    public async Task Request_fails_the_stream_when_no_reply_arrives_in_time()
    {
        using var system = ActorSystem.Create("RequestTimeoutTests");
        await using var connection = new NatsConnection(new NatsOpts { Url = fixture.NatsUrl });

        // A subscriber that never replies. Without one the server answers "no responders" at once.
        await using var silent = await connection.SubscribeCoreAsync<string>("silent");
        await connection.PingAsync();

        var response = Source.Single("hello")
            .Via(NatsDsl.Request<string, string>(connection, "silent", TimeSpan.FromMilliseconds(300)))
            .RunWith(Sink.First<string>(), system.Materializer());

        var exception = await Record.ExceptionAsync(() => response.WaitAsync(TimeSpan.FromSeconds(10)));
        Assert.NotNull(exception);
        Assert.IsNotType<TimeoutException>(exception);
    }
}
