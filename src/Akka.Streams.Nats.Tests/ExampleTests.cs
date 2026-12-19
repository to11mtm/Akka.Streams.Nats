using Akka.Actor;
using Akka.Streams.Nats.Examples;

namespace Akka.Streams.Nats.Tests;

/// <summary>Runs every example, so that they cannot go stale.</summary>
public class ExampleTests(NatsJetStreamDockerFixture fixture) : IClassFixture<NatsJetStreamDockerFixture>
{
    public static TheoryData<string, string[]> Expected => new()
    {
        { "publish-subscribe", ["Published 3 readings", "Sent an alert for attic", "Sent an alert for oven"] },
        { "request-reply", ["apple costs", "banana costs", "fig costs"] },
        {
            "order-pipeline",
            [
                "A1: invoiced on attempt 1", "A2: refused", "A3: failed, trying again", "A3: invoiced on attempt 2",
                "Stored: Invoice { OrderId = A1", "Stored: Invoice { OrderId = A3"
            ]
        },
        { "watch-and-enrich", ["InStock ="] },
        { "shared-counter", ["seats are left"] },
        { "akka-serialization", ["Read Deposited { Amount = 100 }", "Read Deposited { Amount = 50 }", "Read Closed"] }
    };

    [Fact]
    public void Every_example_is_tested()
    {
        Assert.Equal(Example.All.Keys.Order(), Expected.Select(row => (string)row[0]).Order());
    }

    [Theory]
    [MemberData(nameof(Expected))]
    public async Task The_example_works(string name, string[] expected)
    {
        await using var connection = Example.Connect(fixture.NatsUrl);
        using var system = ActorSystem.Create("examples");
        var output = new StringWriter();

        await Example.All[name](connection, system.Materializer(), TextWriter.Synchronized(output))
            .WaitAsync(TimeSpan.FromSeconds(30));

        Assert.All(expected, line => Assert.Contains(line, output.ToString()));
    }
}
