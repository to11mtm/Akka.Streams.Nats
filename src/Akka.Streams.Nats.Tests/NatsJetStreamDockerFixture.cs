namespace Akka.Streams.Nats.Tests;

/// <summary>A NATS server with JetStream enabled, for JetStream and key-value tests.</summary>
public sealed class NatsJetStreamDockerFixture() : NatsContainer("-js");
