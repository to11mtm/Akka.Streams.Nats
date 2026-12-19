using System.Buffers;
using System.Runtime.Serialization;
using System.Text;
using Akka.Actor;
using Akka.Configuration;
using Akka.Serialization;

namespace Akka.Streams.Nats.Tests.Serialization;

public interface IShape;

public sealed record Circle(int Radius) : IShape;

public sealed record Square(int Side) : IShape;

/// <summary>Bound to a serializer without a string manifest.</summary>
public sealed record Plain(string Text);

public sealed record WithActor(IActorRef Actor);

/// <summary>Writes shapes as text. A circle of radius 0 is an empty payload.</summary>
public sealed class ShapeSerializer(ExtendedActorSystem system) : SerializerWithStringManifest(system)
{
    public override int Identifier => 4711;

    public override string Manifest(object obj) => obj is Circle ? "circle" : "quadrat-ä";

    public override byte[] ToBinary(object obj) => obj switch
    {
        Circle { Radius: 0 } => [],
        Circle circle => Encoding.UTF8.GetBytes(circle.Radius.ToString()),
        Square { Side: < 0 } => throw new InvalidOperationException("negative"),
        Square square => Encoding.UTF8.GetBytes(square.Side.ToString()),
        _ => throw new ArgumentException(obj.GetType().ToString())
    };

    public override object FromBinary(byte[] bytes, string manifest)
    {
        var number = bytes.Length == 0 ? 0 : int.Parse(Encoding.UTF8.GetString(bytes));
        return manifest switch
        {
            "circle" => new Circle(number),
            "quadrat-ä" => new Square(number),
            _ => throw new SerializationException(manifest)
        };
    }
}

public sealed class PlainSerializer(ExtendedActorSystem system) : Serializer(system)
{
    public override int Identifier => 4712;

    public override bool IncludeManifest => true;

    public override byte[] ToBinary(object obj) => Encoding.UTF8.GetBytes(((Plain)obj).Text);

    public override object FromBinary(byte[] bytes, Type type) =>
        type == typeof(Plain) ? new Plain(Encoding.UTF8.GetString(bytes)) : throw new SerializationException(type?.ToString());
}

/// <summary>The serializers alone, without a NATS server.</summary>
public sealed class AkkaNatsSerializerTests : IDisposable
{
    internal static readonly Config SerializationConfig = ConfigurationFactory.ParseString($$"""
        akka.loglevel = WARNING
        akka.actor {
          serializers {
            shapes = "{{typeof(ShapeSerializer).AssemblyQualifiedName}}"
            plain = "{{typeof(PlainSerializer).AssemblyQualifiedName}}"
          }
          serialization-bindings {
            "{{typeof(IShape).AssemblyQualifiedName}}" = shapes
            "{{typeof(Plain).AssemblyQualifiedName}}" = plain
          }
        }
        """);

    private readonly ActorSystem _system = ActorSystem.Create("serialization", SerializationConfig);

    public void Dispose() => _system.Dispose();

    [Fact]
    public void One_serializer_handles_every_type_of_a_protocol()
    {
        var serializer = new AkkaNatsSerializer<IShape>(_system);

        Assert.Equal(new Circle(3), RoundTrip(serializer, new Circle(3)));
        Assert.Equal(new Square(4), RoundTrip(serializer, new Square(4)));
        Assert.Equal(new Circle(0), RoundTrip(serializer, new Circle(0)));
    }

    [Fact]
    public void The_format_does_not_change()
    {
        var serializer = new AkkaNatsSerializer<IShape>(_system);

        // Version 1, ID 4711, manifest length 10, manifest, payload.
        byte[] expected = [1, 0x67, 0x12, 0, 0, 10, 0, 0, 0, .. "quadrat-ä"u8, .. "42"u8];
        Assert.Equal(expected, Write(serializer, new Square(42)));
        Assert.Equal(new Square(42), serializer.Deserialize(new ReadOnlySequence<byte>(expected)));
    }

    [Fact]
    public void A_payload_can_be_split_anywhere()
    {
        var serializer = new AkkaNatsSerializer<IShape>(_system);
        var payload = Write(serializer, new Square(1234));

        for (var size = 1; size <= payload.Length; size++)
            Assert.Equal(new Square(1234), serializer.Deserialize(Split(payload, size)));
    }

    [Fact]
    public void Serializers_without_a_string_manifest_work()
    {
        Assert.Equal(new Plain("text"), RoundTrip(new AkkaNatsSerializer<Plain>(_system), new Plain("text")));
        Assert.Equal(new Plain("text"), RoundTrip(new AkkaNatsSerializer<object>(_system), new Plain("text")));
    }

    [Fact]
    public void Built_in_types_work()
    {
        Assert.Equal("text", RoundTrip(new AkkaNatsSerializer<string>(_system), "text"));
        Assert.Equal(string.Empty, RoundTrip(new AkkaNatsSerializer<string>(_system), string.Empty));
        Assert.Equal(42, RoundTrip(new AkkaNatsSerializer<int>(_system), 42));
        Assert.Equal([1, 2], RoundTrip(new AkkaNatsSerializer<byte[]>(_system), [1, 2])!);
    }

    [Fact]
    public void Actor_references_survive()
    {
        var actor = _system.ActorOf(Props.Empty, "target");

        var result = RoundTrip(new AkkaNatsSerializer<WithActor>(_system), new WithActor(actor));

        Assert.Equal(actor, result!.Actor);
    }

    [Fact]
    public void No_data_is_the_default_value()
    {
        Assert.Null(new AkkaNatsSerializer<IShape>(_system).Deserialize(ReadOnlySequence<byte>.Empty));
        Assert.Empty(Write(new AkkaNatsSerializer<IShape>(_system), null!));
        Assert.Null(new AkkaNatsPayloadSerializer<Circle>(_system, "circle").Deserialize(ReadOnlySequence<byte>.Empty));
    }

    [Theory]
    [InlineData("{\"json\":true}")]
    [InlineData("\u0001")]
    [InlineData("\u0001\0\0\0\0\u0001\0\0\0")]
    public void A_payload_without_a_valid_header_is_refused(string payload)
    {
        var exception = Assert.Throws<SerializationException>(() => new AkkaNatsSerializer<IShape>(_system)
            .Deserialize(new ReadOnlySequence<byte>(Encoding.UTF8.GetBytes(payload))));

        Assert.Contains("Akka header", exception.Message);
    }

    [Fact]
    public void A_message_of_another_type_is_refused()
    {
        var payload = Write(new AkkaNatsSerializer<IShape>(_system), new Square(1));

        var exception = Assert.Throws<SerializationException>(() =>
            new AkkaNatsSerializer<Circle>(_system).Deserialize(new ReadOnlySequence<byte>(payload)));

        Assert.Contains(nameof(Square), exception.Message);
    }

    [Fact]
    public void Payload_only_adds_nothing_to_the_payload()
    {
        var circles = new AkkaNatsPayloadSerializer<Circle>(_system, "circle");
        var plain = new AkkaNatsPayloadSerializer<Plain>(_system);

        Assert.Equal("12"u8.ToArray(), Write(circles, new Circle(12)));
        Assert.Equal(new Circle(12), RoundTrip(circles, new Circle(12)));
        Assert.Equal("text"u8.ToArray(), Write(plain, new Plain("text")));
        Assert.Equal(new Plain("text"), RoundTrip(plain, new Plain("text")));
    }

    [Fact]
    public void Payload_only_refuses_what_it_could_not_read_back()
    {
        Assert.Throws<SerializationException>(() =>
            Write(new AkkaNatsPayloadSerializer<IShape>(_system, "circle"), new Square(1)));
        Assert.Throws<SerializationException>(() =>
            Write(new AkkaNatsPayloadSerializer<Circle>(_system, "circle"), new Circle(0)));
    }

    [Fact]
    public void Payload_only_needs_a_manifest_exactly_when_the_serializer_does()
    {
        Assert.Throws<ArgumentException>(() => new AkkaNatsPayloadSerializer<Circle>(_system));
        Assert.Throws<ArgumentException>(() => new AkkaNatsPayloadSerializer<Plain>(_system, "plain"));
    }

    internal static byte[] Write<T>(NATS.Client.Core.INatsSerialize<T> serializer, T value)
    {
        var writer = new ArrayBufferWriter<byte>();
        serializer.Serialize(writer, value);
        return writer.WrittenSpan.ToArray();
    }

    internal static T? RoundTrip<T>(NATS.Client.Core.INatsSerializer<T> serializer, T value) =>
        serializer.Deserialize(new ReadOnlySequence<byte>(Write(serializer, value)));

    internal static ReadOnlySequence<byte> Split(byte[] bytes, int size)
    {
        var first = new Segment(bytes.AsMemory(0, Math.Min(size, bytes.Length)), 0);
        var last = first;
        for (var i = size; i < bytes.Length; i += size)
            last = last.Append(bytes.AsMemory(i, Math.Min(size, bytes.Length - i)));

        return new ReadOnlySequence<byte>(first, 0, last, last.Memory.Length);
    }

    private sealed class Segment : ReadOnlySequenceSegment<byte>
    {
        public Segment(ReadOnlyMemory<byte> memory, long index)
        {
            Memory = memory;
            RunningIndex = index;
        }

        public Segment Append(ReadOnlyMemory<byte> memory)
        {
            var next = new Segment(memory, RunningIndex + Memory.Length);
            Next = next;
            return next;
        }
    }
}
