using System.Buffers;
using System.Runtime.Serialization;
using Akka.Serialization;

namespace Akka.Streams.Nats;

/// <summary>Moves payloads between Akka serializers and NATS buffers.</summary>
internal static class AkkaPayload
{
    /// <summary>Writes a message and returns the number of bytes.</summary>
    public static int Write(Serializer serializer, object message, IBufferWriter<byte> writer)
    {
#if AKKA_1_6
        // These write straight into the buffer that NATS sends.
        if (serializer is SerializerV2 v2)
            return v2.Serialize(message, writer);
#endif
        var bytes = serializer.ToBinary(message) ?? [];
        writer.Write(bytes);
        return bytes.Length;
    }

    public static T? Cast<T>(object? message) => message switch
    {
        null => default,
        T expected => expected,
        _ => throw new SerializationException($"Expected a payload of type {typeof(T)}, but it was {message.GetType()}.")
    };
}
