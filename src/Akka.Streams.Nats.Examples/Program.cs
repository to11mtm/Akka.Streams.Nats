using Akka.Actor;
using Akka.Streams;
using Akka.Streams.Nats.Examples;

if (args is not [var name] || !Example.All.TryGetValue(name, out var run))
{
    Console.WriteLine("Usage: dotnet run -- <example>");
    Console.WriteLine();
    foreach (var known in Example.All.Keys)
        Console.WriteLine($"  {known}");
    return 1;
}

await using var connection = Example.Connect(Environment.GetEnvironmentVariable("NATS_URL") ?? "nats://localhost:4222");
using var system = ActorSystem.Create("examples");

await run(connection, system.Materializer(), Console.Out);
return 0;
