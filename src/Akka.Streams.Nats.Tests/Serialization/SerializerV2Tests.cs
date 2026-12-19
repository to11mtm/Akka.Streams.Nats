// Only on the akka-1.6 branch: Akka 1.5 has no SerializerV2.
#if AKKA_1_6
using System.Buffers;
using System.Collections.Immutable;
using System.Text;
using Akka.Actor;
using Akka.Actor.Setup;
using Akka.Serialization;
using Akka.Serialization.V2;
using static Akka.Streams.Nats.Tests.Serialization.AkkaNatsSerializerTests;

namespace Akka.Streams.Nats.Tests.Serialization;

public interface IOrderProtocol;

[AkkaSerializable(Manifest = "submit-order-v1")]
public sealed record SubmitOrder(
    [property: AkkaField(0)] string OrderId,
    [property: AkkaField(1)] decimal Total) : IOrderProtocol;

[AkkaSerializable(Manifest = "cancel-order-v1")]
public sealed record CancelOrder([property: AkkaField(0)] string OrderId) : IOrderProtocol;

[AkkaSerializer<IOrderProtocol>("orders", 120001)]
public sealed partial class OrderSerializer : AkkaSerializer;

public sealed record Note(string Text);

/// <summary>Fails when it is used through byte arrays, so the tests show that no copy is made.</summary>
public sealed class NoteSerializer(ExtendedActorSystem system) : SerializerV2(system)
{
    public override int Identifier => 4713;

    public override string Manifest(object obj) => "note";

    public override int Serialize(object obj, IBufferWriter<byte> writer) =>
        checked((int)Encoding.UTF8.GetBytes(((Note)obj).Text, writer));

    public override object Deserialize(ReadOnlySequence<byte> bytes, string manifest) =>
        manifest == "note" ? new Note(Encoding.UTF8.GetString(bytes)) : throw new ArgumentException(manifest);

    public override byte[] ToBinary(object obj) => throw new NotSupportedException();

    public override object FromBinary(byte[] bytes, string manifest) => throw new NotSupportedException();
}

public sealed class SerializerV2Tests : IDisposable
{
    private readonly ActorSystem _system = ActorSystem.Create("v2", BootstrapSetup.Create().And(
        SerializationSetup.Create(system => ImmutableHashSet.Create(
            OrderSerializer.CreateSerializerDetails(system),
            SerializerDetails.Create("notes", new NoteSerializer(system), ImmutableHashSet.Create(typeof(Note)))))));

    public void Dispose() => _system.Dispose();

    [Fact]
    public void Generated_serializers_work()
    {
        var serializer = new AkkaNatsSerializer<IOrderProtocol>(_system);

        Assert.Equal(new SubmitOrder("A1", 12.5m), RoundTrip(serializer, new SubmitOrder("A1", 12.5m)));
        Assert.Equal(new CancelOrder("A1"), RoundTrip(serializer, new CancelOrder("A1")));
    }

    [Fact]
    public void Generated_serializers_work_without_a_header()
    {
        var serializer = new AkkaNatsPayloadSerializer<CancelOrder>(_system, "cancel-order-v1");

        Assert.Equal(new CancelOrder("A1"), RoundTrip(serializer, new CancelOrder("A1")));
        Assert.Equal(
            _system.Serialization.Serialize(new CancelOrder("A1")), Write(serializer, new CancelOrder("A1")));
    }

    [Fact]
    public void Payloads_are_written_to_and_read_from_the_buffers_directly()
    {
        var withHeader = new AkkaNatsSerializer<Note>(_system);
        var payloadOnly = new AkkaNatsPayloadSerializer<Note>(_system, "note");

        Assert.Equal(new Note("text"), withHeader.Deserialize(Split(Write(withHeader, new Note("text")), 3)));
        Assert.Equal(new Note("text"), payloadOnly.Deserialize(Split(Write(payloadOnly, new Note("text")), 3)));
        Assert.Equal("text"u8.ToArray(), Write(payloadOnly, new Note("text")));
    }
}
#endif
