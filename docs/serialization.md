# Serialization

Payloads are serialized by NATS.Net. You can choose a serializer for a whole connection or for a single operation.

## The default

A plain `NatsConnection` knows strings, numbers and bytes, but not your own types. For those, add the package
`NATS.Client.Serializers.Json` and set a registry:

```csharp
await using var jsonConnection = new NatsConnection(new NatsOpts
{
    Url = "nats://localhost:4222",
    SerializerRegistry = NatsJsonSerializerRegistry.Default
});
```

Every operation also takes a serializer that applies to that operation only. Any `INatsSerializer<T>` works.

## Akka serializers

An actor system often has serializers for its messages already, for Akka.Remote or Akka.Persistence. NATS can use them
too. This is optional, and nothing uses them unless you say so.

| Class | Payload | Use it when |
| --- | --- | --- |
| `AkkaNatsSerializer<T>` | Akka header, then the message | both sides use Akka |
| `AkkaNatsPayloadSerializer<T>` | only the message | the other side does not use Akka |
| `AkkaNatsSerializerRegistry` | Akka header, then the message | a whole connection should use Akka serializers |

They are in the namespace `Akka.Streams.Nats` and come with every package.

### Between Akka applications

```csharp
var serializer = new AkkaNatsSerializer<IOrderEvent>(system);

await Source.From(events)
    .RunWith(JetStream.JsPublishSink(connection, "orders.events", serializer), materializer);

var source = JetStream.ConsumeOrdered(connection, "ORDERS", serializer);
```

Each payload starts with the ID and the manifest of the serializer that wrote it. So one stream can carry all the types
of a protocol, and `T` can be an interface. Actor references work as they do in Akka.Remote.

- Both sides need the same serializers with the same IDs in their configuration.
- The sender chooses the serializer and the type to read, as in Akka.Remote. Only read from subjects whose publishers you
  trust.
- JetStream and the key-value store keep payloads for a long time. Bind your messages to a serializer with a stable
  format, as you would for Akka.Persistence, and not to Akka's default JSON serializer.

The header is one byte with the format version (1), the serializer ID and the length of the manifest as little-endian
32-bit integers, and the manifest in UTF-8.

### With other programs

`AkkaNatsPayloadSerializer<T>` adds nothing to the payload, so any program that knows the format can read it. The payload
does not say what it contains, so it works for one message type only. You have to name the manifest, if the serializer
uses manifests:

```csharp
var serializer = new AkkaNatsPayloadSerializer<OrderPlaced>(system, manifest: "order-placed");
```

Writing a message with another manifest, or one that Akka serializes to nothing, fails.

### For a whole connection

```csharp
await using var akkaConnection = new NatsConnection(new NatsOpts
{
    Url = "nats://localhost:4222",
    SerializerRegistry = new AkkaNatsSerializerRegistry(
        system,
        useAkka: type => typeof(IOrderEvent).IsAssignableFrom(type),
        others: NatsJsonSerializerRegistry.Default)
});
```

Without `useAkka`, Akka serializes everything, including strings and numbers. Other NATS programs can't read those.

### Akka 1.6 and SerializerV2

Akka 1.6 adds `SerializerV2`, which works on buffers instead of byte arrays, as NATS does. On the `akka-1.6` line, these
serializers write straight into the buffer that NATS sends, and read from the one it received. Older serializers still
work, with a copy. The classes above are the same on both lines.

The source generator in `Akka.Serialization.V2` writes such serializers for you:

<!-- akka-1.6 -->
```csharp
public interface IShippingProtocol;

[AkkaSerializable(Manifest = "parcel-sent-v1")]
public sealed record ParcelSent([property: AkkaField(0)] string TrackingNumber) : IShippingProtocol;

[AkkaSerializer<IShippingProtocol>("shipping", 120002)]
public sealed partial class ShippingSerializer : AkkaSerializer;
```

<!-- akka-1.6 -->
```csharp
using var shippingSystem = ActorSystem.Create("shipping", BootstrapSetup.Create().And(
    SerializationSetup.Create(s => ImmutableHashSet.Create(ShippingSerializer.CreateSerializerDetails(s)))));

var serializer = new AkkaNatsSerializer<IShippingProtocol>(shippingSystem);
```

The header is the same on both lines. An application on Akka 1.5 can read what one on 1.6 wrote, if it has a serializer
with the same ID, manifests and format.
