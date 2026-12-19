using Akka.Actor;
using NATS.Client.Core;

namespace Akka.Streams.Nats;

/// <summary>
/// Makes <see cref="AkkaNatsSerializer{T}"/> the default of a NATS connection. Set it as
/// <c>NatsOpts.SerializerRegistry</c>. A serializer that is passed to a single operation still takes precedence.
/// </summary>
public sealed class AkkaNatsSerializerRegistry : INatsSerializerRegistry
{
    private readonly ActorSystem _system;
    private readonly Func<Type, bool> _useAkka;
    private readonly INatsSerializerRegistry _others;

    /// <summary>Creates a registry that uses the serialization configuration of an actor system.</summary>
    /// <param name="system">The actor system.</param>
    /// <param name="useAkka">Decides which message types Akka serializes. The default is all of them.</param>
    /// <param name="others">Serializes the other message types. Defaults to the registry that NATS uses by default.</param>
    public AkkaNatsSerializerRegistry(
        ActorSystem system,
        Func<Type, bool>? useAkka = null,
        INatsSerializerRegistry? others = null)
    {
        ArgumentNullException.ThrowIfNull(system);
        _system = system;
        _useAkka = useAkka ?? (_ => true);
        _others = others ?? NatsOpts.Default.SerializerRegistry;
    }

    /// <inheritdoc />
    public INatsSerialize<T> GetSerializer<T>() =>
        _useAkka(typeof(T)) ? new AkkaNatsSerializer<T>(_system) : _others.GetSerializer<T>();

    /// <inheritdoc />
    public INatsDeserialize<T> GetDeserializer<T>() =>
        _useAkka(typeof(T)) ? new AkkaNatsSerializer<T>(_system) : _others.GetDeserializer<T>();
}
