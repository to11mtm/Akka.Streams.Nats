using System.Text;
using Akka.Actor;
using Akka.Configuration;
using Akka.Serialization;
using Akka.Streams.Dsl;
using Akka.Streams.Nats.JetStream;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;
using JetStreamDsl = Akka.Streams.Nats.JetStream.JetStream;

namespace Akka.Streams.Nats.Examples;

/// <summary>
/// Sends a mix of message types through one JetStream stream, with the serializers that the actor system uses anyway.
/// </summary>
public static class AkkaSerializationExample
{
    public interface IAccountEvent;

    public sealed record Deposited(int Amount) : IAccountEvent;

    public sealed record Closed : IAccountEvent;

    /// <summary>An ordinary Akka serializer. It knows nothing about NATS.</summary>
    public sealed class AccountEventSerializer(ExtendedActorSystem system) : SerializerWithStringManifest(system)
    {
        public override int Identifier => 1001;

        public override string Manifest(object obj) => obj is Deposited ? "deposited" : "closed";

        public override byte[] ToBinary(object obj) =>
            obj is Deposited deposited ? Encoding.UTF8.GetBytes($"{deposited.Amount}") : [];

        public override object FromBinary(byte[] bytes, string manifest) => manifest switch
        {
            "deposited" => new Deposited(int.Parse(Encoding.UTF8.GetString(bytes))),
            "closed" => new Closed(),
            _ => throw new ArgumentException($"Unknown manifest '{manifest}'.", nameof(manifest))
        };
    }

    private static readonly Config Config = ConfigurationFactory.ParseString($$"""
        akka.actor {
          serializers.account-events = "{{typeof(AccountEventSerializer).AssemblyQualifiedName}}"
          serialization-bindings {
            "{{typeof(IAccountEvent).AssemblyQualifiedName}}" = account-events
          }
        }
        """);

    public static async Task RunAsync(INatsConnection connection, IMaterializer _, TextWriter output)
    {
        using var system = ActorSystem.Create("accounts", Config);
        var materializer = system.Materializer();
        var js = new NatsJSContext(connection);
        await js.CreateOrUpdateStreamAsync(new StreamConfig("EXAMPLE_ACCOUNTS", ["example.accounts.*"]));

        try
        {
            // Used only where it is passed. Everything else on the connection keeps its serializer.
            var serializer = new AkkaNatsSerializer<IAccountEvent>(system);

            await Source.From<IAccountEvent>([new Deposited(100), new Deposited(50), new Closed()])
                .RunWith(JetStreamDsl.JsPublishSink(connection, "example.accounts.7", serializer), materializer);

            await JetStreamDsl.ConsumeOrdered(connection, "EXAMPLE_ACCOUNTS", serializer)
                .Select(message => message.Data!)
                .TakeWhile(accountEvent => accountEvent is not Closed, inclusive: true)
                .RunForeach(accountEvent => output.WriteLine($"Read {accountEvent}"), materializer);
        }
        finally
        {
            await js.DeleteStreamAsync("EXAMPLE_ACCOUNTS");
        }
    }
}
