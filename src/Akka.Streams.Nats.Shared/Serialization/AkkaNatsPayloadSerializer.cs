using System.Buffers;
using System.Runtime.Serialization;
using Akka.Actor;
using Akka.Serialization;
using NATS.Client.Core;
using AkkaSerialization = Akka.Serialization.Serialization;

namespace Akka.Streams.Nats;

/// <summary>
/// Lets NATS use the Akka serializer that is configured for one message type, without adding anything to the payload.
/// Programs that do not use Akka can read and write such messages if they know the format of the serializer.
/// </summary>
/// <remarks>
/// The payload does not say what it contains, so all messages must have the same type. Use
/// <see cref="AkkaNatsSerializer{T}"/> for a mix of types.
/// </remarks>
/// <typeparam name="T">The message type. It selects the Akka serializer, so it should be a concrete type.</typeparam>
public sealed class AkkaNatsPayloadSerializer<T> : INatsSerializer<T>
{
    private readonly ExtendedActorSystem _system;
    private readonly Serializer _serializer;
    private readonly string? _manifest;

    /// <summary>Creates a serializer that uses the serialization configuration of an actor system.</summary>
    /// <param name="system">The actor system.</param>
    /// <param name="manifest">
    /// The manifest of <typeparamref name="T"/>. Required if its serializer is a
    /// <see cref="SerializerWithStringManifest"/>, which includes all V2 serializers of Akka 1.6. Not allowed otherwise.
    /// </param>
    public AkkaNatsPayloadSerializer(ActorSystem system, string? manifest = null)
    {
        ArgumentNullException.ThrowIfNull(system);
        _system = (ExtendedActorSystem)system;
        _serializer = system.Serialization.FindSerializerForType(typeof(T));
        _manifest = manifest;

        if (_serializer is SerializerWithStringManifest != manifest is not null)
        {
            throw new ArgumentException(
                $"The serializer of {typeof(T)} is {_serializer.GetType()}, which " +
                (manifest is null ? "needs a manifest." : "does not use a manifest."),
                nameof(manifest));
        }
    }

    /// <inheritdoc />
    public void Serialize(IBufferWriter<byte> bufferWriter, T value)
    {
        if (value is null)
            return;

        // Actor references are written with their full address only inside of WithTransport.
        AkkaSerialization.WithTransport(_system, (this, bufferWriter, message: (object)value), static state =>
        {
            var (self, writer, message) = state;
            self.Write(writer, message);
            return NotUsed.Instance;
        });
    }

    /// <inheritdoc />
    public T? Deserialize(in ReadOnlySequence<byte> buffer)
    {
        if (buffer.IsEmpty)
            return default;

        return AkkaSerialization.WithTransport(
            _system, (this, buffer), static state => AkkaPayload.Cast<T>(state.Item1.Read(state.buffer)));
    }

    /// <summary>Not supported: the Akka configuration decides which serializer handles a type.</summary>
    public INatsSerializer<T> CombineWith(INatsSerializer<T> next) => throw new NotSupportedException();

    private void Write(IBufferWriter<byte> writer, object message)
    {
        // Reading relies on the manifest, so a message of another type could be written but not read.
        if (_serializer is SerializerWithStringManifest serializer && serializer.Manifest(message) is var actual
            && actual != _manifest)
        {
            throw new SerializationException(
                $"The manifest of {message.GetType()} is '{actual}', but this serializer is for '{_manifest}'.");
        }

        if (AkkaPayload.Write(_serializer, message, writer) == 0)
        {
            throw new SerializationException(
                $"{_serializer.GetType()} writes {message.GetType()} as an empty payload, which NATS uses for messages " +
                $"without data. Use {nameof(AkkaNatsSerializer<T>)} instead.");
        }
    }

    private object? Read(ReadOnlySequence<byte> payload)
    {
#if AKKA_1_6
        if (_serializer is SerializerV2 v2)
            return v2.Deserialize(payload, _manifest!);
#endif
        return _serializer is SerializerWithStringManifest serializer
            ? serializer.FromBinary(payload.ToArray(), _manifest!)
            : _serializer.FromBinary(payload.ToArray(), typeof(T));
    }
}
