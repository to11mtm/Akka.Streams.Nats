using System.Buffers;
using System.Buffers.Binary;
using System.Runtime.Serialization;
using System.Text;
using Akka.Actor;
using NATS.Client.Core;
using AkkaSerialization = Akka.Serialization.Serialization;
#if AKKA_1_6
using Akka.Serialization;
#endif

namespace Akka.Streams.Nats;

/// <summary>
/// Lets NATS use the serializers that are configured in an <see cref="ActorSystem"/>.
/// The sender and the receiver must both use it, and must configure the same Akka serializers.
/// </summary>
/// <remarks>
/// <para>
/// Every payload starts with the ID and the manifest of the Akka serializer that wrote it, so <typeparamref name="T"/>
/// can be an interface or base class. Use <see cref="AkkaNatsPayloadSerializer{T}"/> to exchange bare payloads with
/// programs that do not use Akka.
/// </para>
/// <para>
/// The sender chooses the serializer and the type to read, as in Akka.Remote. Only read from subjects whose publishers
/// you trust.
/// </para>
/// <para>
/// The layout is: one byte with the format version (1), the serializer ID and the length of the manifest as
/// little-endian 32-bit integers, the manifest in UTF-8, and the payload.
/// </para>
/// </remarks>
/// <typeparam name="T">The message type.</typeparam>
public sealed class AkkaNatsSerializer<T> : INatsSerializer<T>
{
    private const byte FormatVersion = 1;
    private const int FixedHeaderSize = 1 + sizeof(int) + sizeof(int);

    private readonly ExtendedActorSystem _system;

    /// <summary>Creates a serializer that uses the serialization configuration of an actor system.</summary>
    public AkkaNatsSerializer(ActorSystem system)
    {
        ArgumentNullException.ThrowIfNull(system);
        _system = (ExtendedActorSystem)system;
    }

    /// <inheritdoc />
    public void Serialize(IBufferWriter<byte> bufferWriter, T value)
    {
        // NATS sends null as an empty payload as well.
        if (value is null)
            return;

        // Actor references are written with their full address only inside of WithTransport.
        AkkaSerialization.WithTransport(_system, (_system, bufferWriter, message: (object)value), static state =>
        {
            var (system, writer, message) = state;
            var serializer = system.Serialization.FindSerializerFor(message);
            var manifest = AkkaSerialization.ManifestFor(serializer, message);

            WriteHeader(writer, serializer.Identifier, manifest);
            AkkaPayload.Write(serializer, message, writer);
            return NotUsed.Instance;
        });
    }

    /// <inheritdoc />
    public T? Deserialize(in ReadOnlySequence<byte> buffer)
    {
        // Messages without data, such as the marker of a deleted key, have no header either.
        if (buffer.IsEmpty)
            return default;

        var (serializerId, manifest, payload) = ReadHeader(buffer);

#if AKKA_1_6
        var message = _system.Serialization.Deserialize(payload, serializerId, manifest);
#else
        var message = _system.Serialization.Deserialize(
            payload.ToArray(), serializerId, Encoding.UTF8.GetString(manifest));
#endif
        return AkkaPayload.Cast<T>(message);
    }

    /// <summary>Not supported: the Akka configuration decides which serializer handles a type.</summary>
    public INatsSerializer<T> CombineWith(INatsSerializer<T> next) => throw new NotSupportedException();

    private static void WriteHeader(IBufferWriter<byte> writer, int serializerId, string manifest)
    {
        var manifestLength = Encoding.UTF8.GetByteCount(manifest);
        var headerLength = FixedHeaderSize + manifestLength;

        var span = writer.GetSpan(headerLength);
        span[0] = FormatVersion;
        BinaryPrimitives.WriteInt32LittleEndian(span[1..], serializerId);
        BinaryPrimitives.WriteInt32LittleEndian(span[(1 + sizeof(int))..], manifestLength);
        Encoding.UTF8.GetBytes(manifest, span[FixedHeaderSize..]);
        writer.Advance(headerLength);
    }

    private static (int SerializerId, ReadOnlySequence<byte> Manifest, ReadOnlySequence<byte> Payload) ReadHeader(
        in ReadOnlySequence<byte> buffer)
    {
        var reader = new SequenceReader<byte>(buffer);
        if (!reader.TryRead(out var version)
            || version != FormatVersion
            || !reader.TryReadLittleEndian(out int serializerId)
            || !reader.TryReadLittleEndian(out int manifestLength)
            || manifestLength < 0
            || !reader.TryReadExact(manifestLength, out var manifest))
        {
            throw new SerializationException(
                "The payload does not start with a valid Akka header. " +
                $"Was it written without {nameof(AkkaNatsSerializer<T>)}?");
        }

        return (serializerId, manifest, reader.UnreadSequence);
    }
}
