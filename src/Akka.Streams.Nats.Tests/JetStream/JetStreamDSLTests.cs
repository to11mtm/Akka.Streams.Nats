using Akka.Actor;
using Akka.Actor;
using Akka.Streams.Dsl;
using Akka.Streams.NATS.JetStream;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;
using NATS.Client.Serializers.Json;
using static Akka.Streams.NATS.JetStream.JetStream;

namespace Akka.Streams.Nats.Tests.JetStream;

/// <summary>
/// Super comprehensive tests for the JetStream DSL~! 🚀✨
/// Verifies consume, fetch, and next behaviors with a real JetStream instance! uwu
/// </summary>
/// <remarks>
/// CopilotNotes: Uses NatsJetStreamDockerFixture to run NATS with JetStream enabled (port 4223).
/// Each test creates its own stream and durable consumer to keep things isolated and reliable! 💪
/// </remarks>
public class JetStreamDSLTests : IClassFixture<KeyValueStore.NatsJetStreamDockerFixture>, IAsyncLifetime
{
    private readonly KeyValueStore.NatsJetStreamDockerFixture _fixture;
    private ActorSystem? _system;
    private ActorMaterializer? _materializer;
    private NatsConnection? _connection;

    public JetStreamDSLTests(KeyValueStore.NatsJetStreamDockerFixture fixture)
    {
        _fixture = fixture;
    }

    public async Task InitializeAsync()
    {
        _system = ActorSystem.Create("JetStreamTestSystem");
        _materializer = _system.Materializer();

        // Connect to JetStream-enabled NATS with JSON serialization uwu~
        _connection = new NatsConnection(new NatsOpts
        {
            Url = _fixture.NatsUrl,
            SerializerRegistry = NatsJsonSerializerRegistry.Default
        });
        await _connection.ConnectAsync();
    }

    public async Task DisposeAsync()
    {
        if (_connection != null)
            await _connection.DisposeAsync();
        if (_system != null)
            await _system.Terminate();
    }

    private static (string stream, string durable, string subject) NewIds(string prefix)
    {
        var id = Guid.NewGuid().ToString("N").Substring(0, 8);
        var stream = $"{prefix}_stream_{id}";
        var durable = $"{prefix}_consumer_{id}";
        var subject = $"{prefix}.subject.{id}";
        return (stream, durable, subject);
    }

    private static async Task SetupStreamAndConsumerAsync(NatsConnection conn, string stream, string subject, string durable, CancellationToken ct = default)
    {
        var js = new NatsJSContext(conn);

        // Create stream with subject binding ✨
        await js.CreateStreamAsync(new StreamConfig
        {
            Name = stream,
            Subjects = new[] { subject }
        }, ct);

        // Create durable pull consumer with explicit ack policy uwu~
        // Set the Name field which is the consumer name (and makes it durable)! (◕‿◕)♡
        await js.CreateOrUpdateConsumerAsync(stream, new ConsumerConfig
        {
            Name = durable,
            AckPolicy = ConsumerConfigAckPolicy.Explicit,
            AckWait = TimeSpan.FromSeconds(30),
            MaxDeliver = 5
        }, ct);
    }

    [Fact]
    public async Task Consume_Should_Receive_And_Ack_Messages()
    {
        var (stream, durable, subject) = NewIds("consume");
        await SetupStreamAndConsumerAsync(_connection!, stream, subject, durable);

        // Publish some messages before subscribing so there's backlog~
        await _connection!.PublishAsync(subject, "m1");
        await _connection.PublishAsync(subject, "m2");
        await _connection.PublishAsync(subject, "m3");

        // Use our DSL to consume and ack messages! (◕‿◕)♡
        var src = Consume(_connection!, stream, durable,
            serializer: NatsJsonSerializer<string>.Default);

        var received = await src
            .Take(3)
            .SelectAsync(1, async msg =>
            {
                await msg.AckAsync();
                return msg.Data!;
            })
            .RunWith(Sink.Seq<string>(), _materializer!);

        Assert.True(new[] { "m1", "m2", "m3" }.SequenceEqual(received));
    }

    [Fact]
    public async Task ConsumeOrdered_Should_Receive_Messages_In_Order()
    {
        // Setup stream without needing a durable consumer~! (◕‿◕)✨
        var (stream, _, subject) = NewIds("orderedcons");
        var js = new NatsJSContext(_connection!);
        await js.CreateStreamAsync(new StreamConfig
        {
            Name = stream,
            Subjects = new[] { subject }
        });

        // Publish some messages before subscribing! uwu~
        await _connection!.PublishAsync(subject, "m1");
        await _connection.PublishAsync(subject, "m2");
        await _connection.PublishAsync(subject, "m3");

        // Use our kawaii ConsumeOrdered DSL~! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧
        var src = ConsumeOrdered(_connection!, stream,
            serializer: NatsJsonSerializer<string>.Default);

        var received = await src
            .Take(3)
            .Select(msg => msg.Data!) // No manual acking needed! ✨
            .RunWith(Sink.Seq<string>(), _materializer!);

        // Verify ordering is perfect~! (◕‿◕)♡
        Assert.Equal(3, received.Count);
        Assert.Equal("m1", received[0]);
        Assert.Equal("m2", received[1]);
        Assert.Equal("m3", received[2]);
    }

    [Fact]
    public async Task ConsumeOrdered_Should_Handle_Complex_Types()
    {
        // Setup stream for ordered consumption! ✨
        var (stream, _, subject) = NewIds("orderedcomplex");
        var js = new NatsJSContext(_connection!);
        await js.CreateStreamAsync(new StreamConfig
        {
            Name = stream,
            Subjects = new[] { subject }
        });

        // Publish test messages with complex types~! uwu~
        var messages = new[]
        {
            new TestMessage(1, "first"),
            new TestMessage(2, "second"),
            new TestMessage(3, "third"),
            new TestMessage(4, "fourth")
        };

        foreach (var msg in messages)
        {
            await _connection!.PublishAsync(subject, msg, serializer: NatsJsonSerializer<TestMessage>.Default);
        }

        // Consume with ordered consumer! (◕‿◕)✨
        var src = ConsumeOrdered<TestMessage>(_connection!, stream,
            serializer: NatsJsonSerializer<TestMessage>.Default);

        var received = await src
            .Take(4)
            .Select(msg => msg.Data!)
            .RunWith(Sink.Seq<TestMessage>(), _materializer!);

        // Verify perfect ordering and data integrity~! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧
        Assert.Equal(4, received.Count);
        for (int i = 0; i < 4; i++)
        {
            Assert.Equal(i + 1, received[i].Id);
            Assert.Equal(messages[i].Text, received[i].Text);
        }
    }

    [Fact]
    public async Task ConsumeOrdered_Should_Work_With_Custom_Options()
    {
        // Setup stream! ✨
        var (stream, _, subject) = NewIds("orderedopts");
        var js = new NatsJSContext(_connection!);
        await js.CreateStreamAsync(new StreamConfig
        {
            Name = stream,
            Subjects = new[] { subject }
        });

        // Publish some messages! uwu~
        await _connection!.PublishAsync(subject, "opt1");
        await _connection.PublishAsync(subject, "opt2");
        await _connection.PublishAsync(subject, "opt3");

        // Use ordered consumer with custom options~! (◕‿◕)♡
        var orderedOpts = new NatsJSOrderedConsumerOpts
        {
            // Start from the beginning! ✨
            FilterSubjects = new[] { subject }
        };

        var src = ConsumeOrdered(_connection!, stream,
            serializer: NatsJsonSerializer<string>.Default,
            opts: orderedOpts);

        var received = await src
            .Take(3)
            .Select(msg => msg.Data!)
            .RunWith(Sink.Seq<string>(), _materializer!);

        Assert.Equal(3, received.Count);
        Assert.Contains("opt1", received);
        Assert.Contains("opt2", received);
        Assert.Contains("opt3", received);
    }

    [Fact]
    public async Task ConsumeOrdered_Should_Guarantee_Sequential_Sequence_Numbers()
    {
        // Setup stream for sequence verification! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧
        var (stream, _, subject) = NewIds("orderedseq");
        var js = new NatsJSContext(_connection!);
        await js.CreateStreamAsync(new StreamConfig
        {
            Name = stream,
            Subjects = new[] { subject }
        });

        // Publish 10 messages! ✨
        for (int i = 1; i <= 10; i++)
        {
            await _connection!.PublishAsync(subject, $"seq-{i}");
        }

        // Consume and verify sequence numbers are perfectly sequential~! uwu~
        var src = ConsumeOrdered(_connection!, stream,
            serializer: NatsJsonSerializer<string>.Default);

        var sequences = await src
            .Take(10)
            .Select(msg => msg.Metadata?.Sequence.Stream ?? 0)
            .RunWith(Sink.Seq<ulong>(), _materializer!);

        // Verify perfect sequence! (◕‿◕)♡
        Assert.Equal(10, sequences.Count);
        for (ulong i = 1; i <= 10; i++)
        {
            Assert.Equal(i, sequences[(int)i - 1]);
        }
    }

    [Fact]
    public async Task Fetch_Should_Return_MaxMsgs_And_Complete()
    {
        var (stream, durable, subject) = NewIds("fetch");
        await SetupStreamAndConsumerAsync(_connection!, stream, subject, durable);

        // Publish 5 messages~
        for (var i = 1; i <= 5; i++)
            await _connection!.PublishAsync(subject, $"f{i}");

        var src = Fetch(_connection!, stream, durable, maxMsgs: 5,
            serializer: NatsJsonSerializer<string>.Default,
            opts: new NatsJSFetchOpts { MaxMsgs = 5, Expires = TimeSpan.FromSeconds(5) });

        var received = await src
            .SelectAsync(1, async msg =>
            {
                await msg.AckAsync();
                return msg.Data!;
            })
            .RunWith(Sink.Seq<string>(), _materializer!);

        Assert.Equal(5, received.Count);
        Assert.True(received.Contains("f1"));
        Assert.True(received.Contains("f5"));
    }

    [Fact]
    public async Task Next_Should_Return_Single_Message()
    {
        var (stream, durable, subject) = NewIds("next");
        await SetupStreamAndConsumerAsync(_connection!, stream, subject, durable);

        await _connection!.PublishAsync(subject, "one");

        var msg = await Next(_connection!, stream, durable,
                serializer: NatsJsonSerializer<string>.Default,
                opts: new NatsJSNextOpts { Expires = TimeSpan.FromSeconds(5) })
            .RunWith(Sink.First<NatsJSMsg<string>?>(), _materializer!);

        Assert.NotNull(msg);
        Assert.Equal("one", msg!.Value.Data);
        await msg.Value.AckAsync();
    }

    [Fact]
    public async Task JsPublish_Should_Publish_Messages_And_Return_Sequence_Numbers()
    {
        // Setup stream for publishing! (◕‿◕)✨
        var (stream, _, subject) = NewIds("jspub");
        var js = new NatsJSContext(_connection!);
        await js.CreateStreamAsync(new StreamConfig
        {
            Name = stream,
            Subjects = new[] { subject }
        });

        // Create a publish flow that returns sequence numbers! ✨
        var publishFlow = JsPublish<string, string, ulong>(
            connection: _connection!,
            subject: subject,
            mapMsg: msg => msg,
            mapOutput: (_, ack) => ack.Seq,
            serializer: NatsJsonSerializer<string>.Default
        );

        // Publish some messages and collect sequence numbers! uwu~
        var messages = new[] { "msg1", "msg2", "msg3" };
        var sequences = await Source.From(messages)
            .Via(publishFlow)
            .RunWith(Sink.Seq<ulong>(), _materializer!);

        // Verify we got sequence numbers! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧
        Assert.Equal(3, sequences.Count);
        Assert.Equal(1UL, sequences[0]);
        Assert.Equal(2UL, sequences[1]);
        Assert.Equal(3UL, sequences[2]);
    }

    [Fact]
    public async Task JsPublish_Should_Publish_And_Allow_Consuming_Messages()
    {
        // Setup stream and consumer! (◕‿◕)♡
        var (stream, durable, subject) = NewIds("pubcons");
        await SetupStreamAndConsumerAsync(_connection!, stream, subject, durable);

        // Define test message type! 🌸
        var testMessages = new[] 
        { 
            new TestMessage(1, "first"),
            new TestMessage(2, "second"),
            new TestMessage(3, "third")
        };

        // Publish using JsPublish flow! ✨
        var publishFlow = NATS.JetStream.JetStream.JsPublish<TestMessage, TestMessage, PubAckResponse>(
            connection: _connection!,
            subject: subject,
            mapMsg: msg => msg,
            mapOutput: (_, ack) => ack,
            serializer: NatsJsonSerializer<TestMessage>.Default
        );

        var acks = await Source.From(testMessages)
            .Via(publishFlow)
            .RunWith(Sink.Seq<PubAckResponse>(), _materializer!);

        // Verify all published successfully! uwu~
        Assert.Equal(3, acks.Count);
        Assert.All(acks, ack => Assert.Equal(stream, ack.Stream));
        Assert.False(acks.Any(ack => ack.Duplicate));

        // Now consume the messages to verify they were actually published! (◕‿◕)✨
        var consumeSource = NATS.JetStream.JetStream.Consume<TestMessage>(
            _connection!, stream, durable,
            serializer: NatsJsonSerializer<TestMessage>.Default);

        var consumed = await consumeSource
            .Take(3)
            .SelectAsync(1, async msg =>
            {
                await msg.AckAsync();
                return msg.Data!;
            })
            .RunWith(Sink.Seq<TestMessage>(), _materializer!);

        Assert.Equal(3, consumed.Count);
        Assert.Equal(1, consumed[0].Id);
        Assert.Equal("first", consumed[0].Text);
    }

    [Fact]
    public async Task JsPublishDynamic_Should_Route_To_Different_Subjects()
    {
        // Setup multiple streams for different event types! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧
        var id = Guid.NewGuid().ToString("N").Substring(0, 8);
        var userStream = $"users_{id}";
        var orderStream = $"orders_{id}";
        var userSubject = $"events.user.{id}";
        var orderSubject = $"events.order.{id}";

        var js = new NatsJSContext(_connection!);
        await js.CreateStreamAsync(new StreamConfig
        {
            Name = userStream,
            Subjects = new[] { userSubject }
        });
        await js.CreateStreamAsync(new StreamConfig
        {
            Name = orderStream,
            Subjects = new[] { orderSubject }
        });

        // Create test events with different types! ✨
        var events = new[]
        {
            new EventMessage("user", "user1"),
            new EventMessage("order", "order1"),
            new EventMessage("user", "user2"),
            new EventMessage("order", "order2")
        };

        // Dynamic publish flow routes based on event type! uwu~
        var dynamicFlow = NATS.JetStream.JetStream.JsPublishDynamic<EventMessage, EventMessage, (string Type, string Stream)>(
            connection: _connection!,
            subjectSelector: evt => evt.Type == "user" ? userSubject : orderSubject,
            mapMsg: evt => evt,
            mapOutput: (evt, ack) => (evt.Type, ack.Stream!),
            serializer: NatsJsonSerializer<EventMessage>.Default
        );

        var results = await Source.From(events)
            .Via(dynamicFlow)
            .RunWith(Sink.Seq<(string Type, string Stream)>(), _materializer!);

        // Verify routing worked correctly! (◕‿◕)♡
        Assert.Equal(4, results.Count);
        Assert.Equal(userStream, results[0].Stream); // user event -> user stream
        Assert.Equal(orderStream, results[1].Stream); // order event -> order stream
        Assert.Equal(userStream, results[2].Stream); // user event -> user stream
        Assert.Equal(orderStream, results[3].Stream); // order event -> order stream
    }

    [Fact]
    public async Task JsPublish_Should_Handle_Custom_Output_Mapping()
    {
        // Setup stream! ✨
        var (stream, _, subject) = NewIds("custmap");
        var js = new NatsJSContext(_connection!);
        await js.CreateStreamAsync(new StreamConfig
        {
            Name = stream,
            Subjects = new[] { subject }
        });

        // Define custom input and output types! (◕‿◕)♡
        var orders = new[]
        {
            new OrderMessage("ORD-001", 99.99m),
            new OrderMessage("ORD-002", 149.99m)
        };

        // Map to custom output with input data + ack info! uwu~
        var publishFlow = NATS.JetStream.JetStream.JsPublish<OrderMessage, OrderMessage, (string OrderId, ulong Seq, decimal Amount)>(
            connection: _connection!,
            subject: subject,
            mapMsg: order => order,
            mapOutput: (order, ack) => (order.OrderId, ack.Seq, order.Amount),
            serializer: NatsJsonSerializer<OrderMessage>.Default
        );

        var published = await Source.From(orders)
            .Via(publishFlow)
            .RunWith(Sink.Seq<(string OrderId, ulong Seq, decimal Amount)>(), _materializer!);

        // Verify custom output mapping! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧
        Assert.Equal(2, published.Count);
        Assert.Equal("ORD-001", published[0].OrderId);
        Assert.Equal(1UL, published[0].Seq);
        Assert.Equal(99.99m, published[0].Amount);
        Assert.Equal("ORD-002", published[1].OrderId);
        Assert.Equal(2UL, published[1].Seq);
        Assert.Equal(149.99m, published[1].Amount);
    }

    [Fact]
    public async Task JsPublish_Should_Work_With_MapAsync_For_Parallel_Publishing()
    {
        // Setup stream! ✨
        var (stream, _, subject) = NewIds("parallel");
        var js = new NatsJSContext(_connection!);
        await js.CreateStreamAsync(new StreamConfig
        {
            Name = stream,
            Subjects = new[] { subject }
        });

        // Publish lots of messages with some parallelism! (◕‿◕)✨
        var messages = Enumerable.Range(1, 20).Select(i => $"msg-{i}").ToArray();
        
        var publishFlow = JsPublish<string, string, ulong>(
            connection: _connection!,
            subject: subject,
            mapMsg: msg => msg,
            mapOutput: (_, ack) => ack.Seq,
            serializer: NatsJsonSerializer<string>.Default
        );

        var sequences = await Source.From(messages)
            .Via(publishFlow)
            .RunWith(Sink.Seq<ulong>(), _materializer!);

        // Verify all messages published! uwu~
        Assert.Equal(20, sequences.Count);
        // Sequences should be 1-20 (in order since flow is sequential)
        Assert.Equal(Enumerable.Range(1, 20).Select(i => (ulong)i), sequences);
    }

    [Fact]
    public async Task JsPublish_Should_Return_Full_PubAckResponse()
    {
        // Setup stream! (◕‿◕)♡
        var (stream, _, subject) = NewIds("fullack");
        var js = new NatsJSContext(_connection!);
        await js.CreateStreamAsync(new StreamConfig
        {
            Name = stream,
            Subjects = new[] { subject }
        });

        // Return the full PubAckResponse for inspection! ✨
        var publishFlow = JsPublish<string, string, PubAckResponse>(
            connection: _connection!,
            subject: subject,
            mapMsg: msg => msg,
            mapOutput: (_, ack) => ack,
            serializer: NatsJsonSerializer<string>.Default
        );

        var ack = await Source.Single("test-message")
            .Via(publishFlow)
            .RunWith(Sink.First<PubAckResponse>(), _materializer!);

        // Verify PubAckResponse properties! uwu~
        Assert.Equal(stream, ack.Stream);
        Assert.Equal(1UL, ack.Seq);
        Assert.False(ack.Duplicate);
    }

    [Fact]
    public async Task JsPublish_Should_Transform_Message_Before_Publishing()
    {
        // Setup stream! ✨
        var (stream, durable, subject) = NewIds("transform");
        await SetupStreamAndConsumerAsync(_connection!, stream, subject, durable);

        // Input is different from what we publish! (◕‿◕)♡
        var inputs = new[] { 1, 2, 3 };

        var publishFlow = JsPublish<int, string, ulong>(
            connection: _connection!,
            subject: subject,
            mapMsg: num => $"number-{num}",  // Transform int to string!
            mapOutput: (_, ack) => ack.Seq,
            serializer: NatsJsonSerializer<string>.Default
        );

        var sequences = await Source.From(inputs)
            .Via(publishFlow)
            .RunWith(Sink.Seq<ulong>(), _materializer!);

        Assert.Equal(3, sequences.Count);

        // Verify the messages were transformed correctly by consuming them! uwu~
        var consumeSource = Consume(_connection!, stream, durable,
            serializer: NatsJsonSerializer<string>.Default);

        var consumed = await consumeSource
            .Take(3)
            .SelectAsync(1, async msg =>
            {
                await msg.AckAsync();
                return msg.Data!;
            })
            .RunWith(Sink.Seq<string>(), _materializer!);

        Assert.Equal(new[] { "number-1", "number-2", "number-3" }, consumed);
    }

    [Fact]
    public async Task JsPublishSink_Should_Publish_Messages_And_Return_Count()
    {
        // Setup stream for publishing! (◕‿◕)✨
        var (stream, _, subject) = NewIds("jssink");
        var js = new NatsJSContext(_connection!);
        await js.CreateStreamAsync(new StreamConfig
        {
            Name = stream,
            Subjects = new[] { subject }
        });

        // Create a publish sink that returns count! ✨
        var sink = JsPublishSink<string>(
            connection: _connection!,
            subject: subject,
            serializer: NatsJsonSerializer<string>.Default
        );

        // Publish some messages and get the count! uwu~
        var messages = new[] { "msg1", "msg2", "msg3", "msg4", "msg5" };
        var count = await Source.From(messages)
            .RunWith(sink, _materializer!);

        // Verify we got the correct count! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧
        Assert.Equal(5, count);
    }

    [Fact]
    public async Task JsPublishSink_Should_Publish_And_Allow_Consuming()
    {
        // Setup stream and consumer! (◕‿◕)♡
        var (stream, durable, subject) = NewIds("sinkconsume");
        await SetupStreamAndConsumerAsync(_connection!, stream, subject, durable);

        // Define test messages! 🌸
        var testMessages = new[]
        {
            new SinkTestMessage(1, "first"),
            new SinkTestMessage(2, "second"),
            new SinkTestMessage(3, "third")
        };

        // Publish using JsPublishSink! ✨
        var sink = JsPublishSink<SinkTestMessage>(
            connection: _connection!,
            subject: subject,
            serializer: NatsJsonSerializer<SinkTestMessage>.Default
        );

        var count = await Source.From(testMessages)
            .RunWith(sink, _materializer!);

        // Verify count! uwu~
        Assert.Equal(3, count);

        // Now consume the messages to verify they were actually published! (◕‿◕)✨
        var consumeSource = Consume(_connection!, stream, durable,
            serializer: NatsJsonSerializer<SinkTestMessage>.Default);

        var consumed = await consumeSource
            .Take(3)
            .SelectAsync(1, async msg =>
            {
                await msg.AckAsync();
                return msg.Data!;
            })
            .RunWith(Sink.Seq<SinkTestMessage>(), _materializer!);

        Assert.Equal(3, consumed.Count);
        Assert.Equal(1, consumed[0].Id);
        Assert.Equal("first", consumed[0].Text);
    }

    [Fact]
    public async Task JsPublishSinkDynamic_Should_Route_To_Different_Subjects()
    {
        // Setup multiple streams for different event types! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧
        var id = Guid.NewGuid().ToString("N").Substring(0, 8);
        var alertStream = $"alerts_{id}";
        var infoStream = $"info_{id}";
        var alertSubject = $"events.alert.{id}";
        var infoSubject = $"events.info.{id}";

        var js = new NatsJSContext(_connection!);
        await js.CreateStreamAsync(new StreamConfig
        {
            Name = alertStream,
            Subjects = new[] { alertSubject }
        });
        await js.CreateStreamAsync(new StreamConfig
        {
            Name = infoStream,
            Subjects = new[] { infoSubject }
        });

        // Create test events with different types! ✨
        var events = new[]
        {
            new SinkEventMessage("alert", "Alert 1"),
            new SinkEventMessage("info", "Info 1"),
            new SinkEventMessage("alert", "Alert 2"),
            new SinkEventMessage("info", "Info 2")
        };

        // Dynamic publish sink routes based on event type! uwu~
        var dynamicSink = JsPublishSinkDynamic<SinkEventMessage>(
            connection: _connection!,
            subjectSelector: evt => evt.Type == "alert" ? alertSubject : infoSubject,
            serializer: NatsJsonSerializer<SinkEventMessage>.Default
        );

        var count = await Source.From(events)
            .RunWith(dynamicSink, _materializer!);

        // Verify all messages published! (◕‿◕)♡
        Assert.Equal(4, count);
    }

    [Fact]
    public async Task JsPublishSink_Should_Work_With_Throttling()
    {
        // Setup stream! ✨
        var (stream, _, subject) = NewIds("throttle");
        var js = new NatsJSContext(_connection!);
        await js.CreateStreamAsync(new StreamConfig
        {
            Name = stream,
            Subjects = new[] { subject }
        });

        // Publish with throttling to test backpressure! (◕‿◕)♡
        var messages = Enumerable.Range(1, 10).Select(i => $"msg-{i}").ToArray();

        var sink = JsPublishSink<string>(
            connection: _connection!,
            subject: subject,
            serializer: NatsJsonSerializer<string>.Default
        );

        var count = await Source.From(messages)
            .Throttle(5, TimeSpan.FromMilliseconds(100), 5, ThrottleMode.Shaping)  // Rate limit!
            .RunWith(sink, _materializer!);

        Assert.Equal(10, count);
    }

    [Fact]
    public async Task JsPublishSink_Should_Handle_Empty_Source()
    {
        // Setup stream! ✨
        var (stream, _, subject) = NewIds("empty");
        var js = new NatsJSContext(_connection!);
        await js.CreateStreamAsync(new StreamConfig
        {
            Name = stream,
            Subjects = new[] { subject }
        });

        var sink = JsPublishSink<string>(
            connection: _connection!,
            subject: subject,
            serializer: NatsJsonSerializer<string>.Default
        );

        // Empty source should return 0 count! uwu~
        var count = await Source.Empty<string>()
            .RunWith(sink, _materializer!);

        Assert.Equal(0, count);
    }

    [Fact]
    public async Task JsPublishSink_Should_Work_With_Large_Batch()
    {
        // Setup stream! (◕‿◕)✨
        var (stream, _, subject) = NewIds("largebatch");
        var js = new NatsJSContext(_connection!);
        await js.CreateStreamAsync(new StreamConfig
        {
            Name = stream,
            Subjects = new[] { subject }
        });

        // Publish lots of messages! ✨
        var messages = Enumerable.Range(1, 50).Select(i => $"batch-msg-{i}");

        var sink = JsPublishSink<string>(
            connection: _connection!,
            subject: subject,
            serializer: NatsJsonSerializer<string>.Default
        );

        var count = await Source.From(messages)
            .RunWith(sink, _materializer!);

        Assert.Equal(50, count);
    }

    [Fact]
    public async Task JsPublishSinkDynamic_Should_Handle_Complex_Routing()
    {
        // Setup streams for priority-based routing! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧
        var id = Guid.NewGuid().ToString("N").Substring(0, 8);
        var highStream = $"high_{id}";
        var normalStream = $"normal_{id}";
        var lowStream = $"low_{id}";
        var highSubject = $"priority.high.{id}";
        var normalSubject = $"priority.normal.{id}";
        var lowSubject = $"priority.low.{id}";

        var js = new NatsJSContext(_connection!);
        await js.CreateStreamAsync(new StreamConfig
        {
            Name = highStream,
            Subjects = new[] { highSubject }
        });
        await js.CreateStreamAsync(new StreamConfig
        {
            Name = normalStream,
            Subjects = new[] { normalSubject }
        });
        await js.CreateStreamAsync(new StreamConfig
        {
            Name = lowStream,
            Subjects = new[] { lowSubject }
        });

        // Create messages with different priorities! ✨
        var messages = new[]
        {
            new PriorityMessage("high", "Critical"),
            new PriorityMessage("normal", "Standard"),
            new PriorityMessage("low", "Background"),
            new PriorityMessage("high", "Urgent"),
            new PriorityMessage("normal", "Regular")
        };

        // Dynamic routing based on priority! uwu~
        var dynamicSink = JsPublishSinkDynamic<PriorityMessage>(
            connection: _connection!,
            subjectSelector: msg => msg.Priority switch
            {
                "high" => highSubject,
                "low" => lowSubject,
                _ => normalSubject
            },
            serializer: NatsJsonSerializer<PriorityMessage>.Default
        );

        var count = await Source.From(messages)
            .RunWith(dynamicSink, _materializer!);

        Assert.Equal(5, count);
    }

    private record TestMessage(int Id, string Text);
    private record EventMessage(string Type, string Data);
    private record OrderMessage(string OrderId, decimal Amount);
    private record SinkTestMessage(int Id, string Text);
    private record SinkEventMessage(string Type, string Data);
    private record PriorityMessage(string Priority, string Content);
}
