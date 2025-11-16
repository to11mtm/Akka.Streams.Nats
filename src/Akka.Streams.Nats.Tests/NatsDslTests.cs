using Akka.Actor;
using Akka.Streams.Dsl;
using Akka.Streams.NATS.PubSub;
using NATS.Client.Core;
using NATS.Client.Serializers.Json;

namespace Akka.Streams.Nats.Tests;

/// <summary>
/// Super comprehensive tests for our kawaii NATS DSL~! ✨
/// These tests verify that all the DSL components work correctly with a real NATS server! uwu
/// </summary>
/// <remarks>
/// CopilotNotes: Uses IClassFixture to share the Docker NATS instance across all tests.
/// Each test gets a fresh ActorSystem and materializer. Tests use simple string messages
/// for easier debugging and validation.
/// </remarks>
public class NatsDslTests : IClassFixture<NatsDockerFixture>, IAsyncLifetime
{
    private readonly NatsDockerFixture _fixture;
    private ActorSystem? _system;
    private ActorMaterializer? _materializer;
    private NatsConnection? _connection;

    public NatsDslTests(NatsDockerFixture fixture)
    {
        _fixture = fixture;
    }

    /// <summary>
    /// Set up our Akka.Streams infrastructure before each test! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧
    /// </summary>
    public async Task InitializeAsync()
    {
        _system = ActorSystem.Create("NatsTestSystem");
        _materializer = _system.Materializer();
        
        // Connect to our dockerized NATS server with JSON serialization~! 📬✨
        _connection = new NatsConnection(new NatsOpts 
        { 
            Url = _fixture.NatsUrl,
            SerializerRegistry = NatsJsonSerializerRegistry.Default
        });
        await _connection.ConnectAsync();
    }

    /// <summary>
    /// Clean up after each test! Keep things tidy~! 🧹✨
    /// </summary>
    public async Task DisposeAsync()
    {
        if (_connection != null)
        {
            await _connection.DisposeAsync();
        }
        
        if (_system != null)
        {
            await _system.Terminate();
        }
    }

    /// <summary>
    /// Test that we can subscribe to messages using the DSL! 📥✨
    /// </summary>
    [Fact]
    public async Task Subscribe_Should_ReceivePublishedMessages()
    {
        // Arrange - Create a source that subscribes to a test subject! uwu~
        const string subject = "test.subscribe";
        var source = NatsDsl.Subscribe<string>(_connection!, subject);

        // Use a queue to collect messages from the stream! 🎀
        var receivedMessages = new List<string>();

        // Act - Start the subscription and publish some messages! (◕‿◕)♡
        var killSwitch = source
            .Take(3) // Only take 3 messages then complete! ✨
            .ToMaterialized(Sink.ForEach<NatsMsg<string>>(msg => 
                receivedMessages.Add(msg.Data!)), Keep.Right)
            .Run(_materializer!);

        // Give the subscription a moment to register! uwu
        await Task.Delay(300);

        // Publish test messages~! 📤
        await _connection!.PublishAsync(subject, "message1");
        await _connection.PublishAsync(subject, "message2");
        await _connection.PublishAsync(subject, "message3");

        // Wait for the stream to complete! (｡•̀ᴗ-)✧
        await killSwitch;

        // Assert - Did we get all the messages? Let's check~! ✨
        Assert.Equal(3, receivedMessages.Count);
        Assert.Contains("message1", receivedMessages);
        Assert.Contains("message2", receivedMessages);
        Assert.Contains("message3", receivedMessages);
    }

    /// <summary>
    /// Test that we can publish messages using the fixed-subject DSL! 📤✨
    /// </summary>
    [Fact]
    public async Task Publish_Should_SendMessagesToNats()
    {
        // Arrange - Create both a sink to publish and a subscription to verify! uwu~
        const string subject = "test.publish";
        var publishSink = NatsDsl.Publish<string>(_connection!, subject);
        
        // Set up a subscriber to catch our published messages! 🌸
        var receivedMessages = new List<string>();
        var tcs = new TaskCompletionSource();
        var subscription = await _connection!.SubscribeCoreAsync<string>(subject);
        
        var receiveTask = Task.Run(async () =>
        {
            await foreach (var msg in subscription.Msgs.ReadAllAsync())
            {
                receivedMessages.Add(msg.Data!);
                if (receivedMessages.Count >= 2)
                {
                    tcs.TrySetResult();
                    break;
                }
            }
        });

        // Give the subscription a moment to be ready! ✨
        await Task.Delay(500);

        // Act - Publish messages through our sink! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧
        var publishCount = await Source.From(new[] { "test1", "test2" })
            .RunWith(publishSink, _materializer!);

        // Wait for all messages to be received! uwu
        await tcs.Task.WaitAsync(TimeSpan.FromSeconds(5));

        // Assert - Check that everything worked perfectly~! ✨
        Assert.Equal(2, publishCount);
        Assert.Equal(2, receivedMessages.Count);
        Assert.Contains("test1", receivedMessages);
        Assert.Contains("test2", receivedMessages);
        
        // Cleanup! 🧹
        await subscription.DisposeAsync();
    }

    /// <summary>
    /// Test the dynamic subject publishing! So flexible~! ヾ(≧▽≦*)o
    /// </summary>
    [Fact]
    public async Task PublishDynamic_Should_RouteToCorrectSubjects()
    {
        // Arrange - Create a dynamic publisher that routes based on content! ✨
        var publishSink = NatsDsl.PublishDynamic<RoutedMessage>(
            _connection!,
            msg => msg.Subject);

        // Set up subscribers for different subjects! 📬
        var subject1Messages = new List<string>();
        var subject2Messages = new List<string>();
        
        var sub1 = await _connection!.SubscribeCoreAsync<RoutedMessage>("dynamic.test.1");
        var sub2 = await _connection.SubscribeCoreAsync<RoutedMessage>("dynamic.test.2");

        var receive1Task = Task.Run(async () =>
        {
            await foreach (var msg in sub1.Msgs.ReadAllAsync())
            {
                subject1Messages.Add(msg.Data!.Data);
                if (subject1Messages.Count >= 1)
                    break;
            }
        });

        var receive2Task = Task.Run(async () =>
        {
            await foreach (var msg in sub2.Msgs.ReadAllAsync())
            {
                subject2Messages.Add(msg.Data!.Data);
                if (subject2Messages.Count >= 1)
                    break;
            }
        });

        await Task.Delay(200);

        // Act - Publish to different subjects dynamically! (◕‿◕)♡
        await Source.From(new[]
            {
                new RoutedMessage { Subject = "dynamic.test.1", Data = "first" },
                new RoutedMessage { Subject = "dynamic.test.2", Data = "second" }
            })
            .RunWith(publishSink, _materializer!);

        // Wait for all messages! uwu~
        await Task.WhenAll(receive1Task, receive2Task).WaitAsync(TimeSpan.FromSeconds(5));

        // Assert - Messages should be routed correctly~! ✨
        Assert.Single(subject1Messages);
        Assert.Single(subject2Messages);
        Assert.Contains("first", subject1Messages);
        Assert.Contains("second", subject2Messages);

        // Cleanup! 🧹
        await sub1.DisposeAsync();
        await sub2.DisposeAsync();
    }

    /// <summary>
    /// Test the request/response flow! So interactive~! 🔄✨
    /// </summary>
    [Fact]
    public async Task Request_Should_ReceiveResponses()
    {
        // Arrange - Set up a responder service first! uwu~
        const string subject = "test.request";
        
        // Create a simple echo responder! 📬
        var tcs = new TaskCompletionSource();
        var responderTask = Task.Run(async () =>
        {
            var sub = await _connection!.SubscribeCoreAsync<string>(subject);
            var count = 0;
            await foreach (var msg in sub.Msgs.ReadAllAsync())
            {
                // Echo back with a prefix! (◕‿◕)♡
                await msg.ReplyAsync($"echo: {msg.Data}");
                count++;
                
                // Only respond to 2 messages then stop! ✨
                if (count >= 2)
                {
                    tcs.TrySetResult();
                    break;
                }
            }
        });

        // Give the responder time to start! uwu
        await Task.Delay(500);

        // Create the request flow! 🔄
        var requestFlow = NatsDsl.Request<string, string>(_connection!, subject, TimeSpan.FromSeconds(5));

        // Act - Send requests and collect responses! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧
        var responses = await Source.From(new[] { "request1", "request2" })
            .Via(requestFlow)
            .RunWith(Sink.Seq<string>(), _materializer!);

        await tcs.Task.WaitAsync(TimeSpan.FromSeconds(5));

        // Assert - Check we got the right responses~! ✨
        Assert.Equal(2, responses.Count);
        Assert.Contains("echo: request1", responses);
        Assert.Contains("echo: request2", responses);
    }

    /// <summary>
    /// Test dynamic request routing! Maximum flexibility~! ヾ(≧▽≦*)o
    /// </summary>
    [Fact]
    public async Task RequestDynamic_Should_RouteToCorrectServices()
    {
        // Arrange - Set up multiple responder services! 🌸
        var tcs1 = new TaskCompletionSource();
        var tcs2 = new TaskCompletionSource();
        
        var responder1Task = Task.Run(async () =>
        {
            var sub = await _connection!.SubscribeCoreAsync<ServiceRequest>("service.1");
            await foreach (var msg in sub.Msgs.ReadAllAsync())
            {
                await msg.ReplyAsync($"service1: {msg.Data!.Data}");
                tcs1.TrySetResult();
                break;
            }
        });

        var responder2Task = Task.Run(async () =>
        {
            var sub = await _connection!.SubscribeCoreAsync<ServiceRequest>("service.2");
            await foreach (var msg in sub.Msgs.ReadAllAsync())
            {
                await msg.ReplyAsync($"service2: {msg.Data!.Data}");
                tcs2.TrySetResult();
                break;
            }
        });

        await Task.Delay(500);

        // Create dynamic request flow! (◕‿◕)♡
        var requestFlow = NatsDsl.RequestDynamic<ServiceRequest, string>(
            _connection!,
            req => req.Service,
            TimeSpan.FromSeconds(5));

        // Act - Send requests to different services! ✨
        var responses = await Source.From(new[]
            {
                new ServiceRequest { Service = "service.1", Data = "request-a" },
                new ServiceRequest { Service = "service.2", Data = "request-b" }
            })
            .Via(requestFlow)
            .RunWith(Sink.Seq<string>(), _materializer!);

        await Task.WhenAll(tcs1.Task, tcs2.Task).WaitAsync(TimeSpan.FromSeconds(5));

        // Assert - Each service should have responded correctly~! uwu
        Assert.Equal(2, responses.Count);
        Assert.Contains("service1: request-a", responses);
        Assert.Contains("service2: request-b", responses);
    }

    /// <summary>
    /// Test a complete pipeline combining subscribe, transform, and publish! 🌟✨
    /// This is the real-world usage pattern~! So exciting! (｡•̀ᴗ-)✧
    /// </summary>
    [Fact]
    public async Task CompleteFlow_Should_SubscribeTransformAndPublish()
    {
        // Arrange - Create a pipeline that subscribes, transforms, and publishes! uwu~
        const string inputSubject = "pipeline.input";
        const string outputSubject = "pipeline.output";

        var source = NatsDsl.Subscribe<string>(_connection!, inputSubject);
        var sink = NatsDsl.Publish<string>(_connection!, outputSubject);

        // Set up a subscriber for the output! 📬
        var outputMessages = new List<string>();
        var tcs = new TaskCompletionSource();
        var outputSub = await _connection!.SubscribeCoreAsync<string>(outputSubject);
        
        var receiveTask = Task.Run(async () =>
        {
            await foreach (var msg in outputSub.Msgs.ReadAllAsync())
            {
                outputMessages.Add(msg.Data!);
                if (outputMessages.Count >= 2)
                {
                    tcs.TrySetResult();
                    break;
                }
            }
        });

        await Task.Delay(500);

        // Act - Start the pipeline with transformation! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧
        var pipelineTask = source
            .Take(2)
            .Select(msg => msg.Data!.ToUpper()) // Transform to uppercase! ✨
            .RunWith(sink, _materializer!);

        // Publish input messages! 📤
        await _connection!.PublishAsync(inputSubject, "hello");
        await _connection.PublishAsync(inputSubject, "world");

        // Wait for all messages to be processed! uwu
        await tcs.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var publishCount = await pipelineTask;

        // Assert - The pipeline should work perfectly~! 🌸
        Assert.Equal(2, publishCount);
        Assert.Equal(2, outputMessages.Count);
        Assert.Contains("HELLO", outputMessages);
        Assert.Contains("WORLD", outputMessages);

        // Cleanup! 🧹
        await outputSub.DisposeAsync();
    }

    /// <summary>
    /// Test PublishFlow with fixed subject - publish events while passing data downstream~! 🌸✨
    /// </summary>
    [Fact]
    public async Task PublishFlow_Should_PublishAndTransformOutput()
    {
        // Arrange - Set up a subscriber to verify NATS messages! uwu~
        const string subject = "test.publishflow";
        var receivedMessages = new List<string>();
        var tcs = new TaskCompletionSource();
        
        var subscription = await _connection!.SubscribeCoreAsync<string>(subject);
        var receiveTask = Task.Run(async () =>
        {
            await foreach (var msg in subscription.Msgs.ReadAllAsync())
            {
                receivedMessages.Add(msg.Data!);
                if (receivedMessages.Count >= 3)
                {
                    tcs.TrySetResult();
                    break;
                }
            }
        });

        await Task.Delay(300);

        // Create a flow that publishes the message but outputs its length! (◕‿◕)♡
        var flow = NatsDsl.PublishFlow<string, string, int>(
            _connection!,
            subject,
            msg => msg,           // Publish the message as-is
            msg => msg.Length);   // Output the message length

        // Act - Run messages through the flow! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧
        var lengths = await Source.From(new[] { "hello", "world", "test" })
            .Via(flow)
            .RunWith(Sink.Seq<int>(), _materializer!);

        // Wait for all messages to be received! uwu
        await tcs.Task.WaitAsync(TimeSpan.FromSeconds(5));

        // Assert - Check both published messages and output! ✨
        Assert.Equal(3, lengths.Count);
        Assert.Equal(5, lengths[0]); // "hello".Length
        Assert.Equal(5, lengths[1]); // "world".Length
        Assert.Equal(4, lengths[2]); // "test".Length

        Assert.Equal(3, receivedMessages.Count);
        Assert.Contains("hello", receivedMessages);
        Assert.Contains("world", receivedMessages);
        Assert.Contains("test", receivedMessages);

        // Cleanup! 🧹
        await subscription.DisposeAsync();
    }

    /// <summary>
    /// Test PublishFlow with transformation - publish events while extracting metadata~! 💖✨
    /// </summary>
    [Fact]
    public async Task PublishFlow_Should_TransformForPublishAndOutput()
    {
        // Arrange - Set up subscriber for transformed events! uwu~
        const string subject = "test.events.user";
        var receivedEvents = new List<UserEvent>();
        var tcs = new TaskCompletionSource();
        
        var subscription = await _connection!.SubscribeCoreAsync<UserEvent>(subject);
        var receiveTask = Task.Run(async () =>
        {
            await foreach (var msg in subscription.Msgs.ReadAllAsync())
            {
                receivedEvents.Add(msg.Data!);
                if (receivedEvents.Count >= 2)
                {
                    tcs.TrySetResult();
                    break;
                }
            }
        });

        await Task.Delay(300);

        // Create a flow that transforms User -> UserEvent for publishing,
        // but outputs just the user ID! (◕‿◕)♡
        var flow = NatsDsl.PublishFlow<UserData, UserEvent, string>(
            _connection!,
            subject,
            user => new UserEvent { Name = user.Name, Email = user.Email },  // Transform for publish
            user => user.Id);  // Extract ID for output

        // Act - Process users through the flow! ✨
        var userIds = await Source.From(new[]
            {
                new UserData { Id = "user-123", Name = "Alice", Email = "alice@test.com" },
                new UserData { Id = "user-456", Name = "Bob", Email = "bob@test.com" }
            })
            .Via(flow)
            .RunWith(Sink.Seq<string>(), _materializer!);

        await tcs.Task.WaitAsync(TimeSpan.FromSeconds(5));

        // Assert - Check both the published events and output IDs! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧
        Assert.Equal(2, userIds.Count);
        Assert.Contains("user-123", userIds);
        Assert.Contains("user-456", userIds);

        Assert.Equal(2, receivedEvents.Count);
        Assert.Contains(receivedEvents, e => e.Name == "Alice" && e.Email == "alice@test.com");
        Assert.Contains(receivedEvents, e => e.Name == "Bob" && e.Email == "bob@test.com");

        // Cleanup! 🧹
        await subscription.DisposeAsync();
    }

    /// <summary>
    /// Test PublishFlowDynamic - route to different subjects based on input~! ヾ(≧▽≦*)o
    /// </summary>
    [Fact]
    public async Task PublishFlowDynamic_Should_RouteToCorrectSubjects()
    {
        // Arrange - Set up subscribers for different subjects! 🌸
        var infoMessages = new List<string>();
        var errorMessages = new List<string>();
        var tcsInfo = new TaskCompletionSource();
        var tcsError = new TaskCompletionSource();
        
        var infoSub = await _connection!.SubscribeCoreAsync<string>("logs.info");
        var errorSub = await _connection!.SubscribeCoreAsync<string>("logs.error");

        var infoTask = Task.Run(async () =>
        {
            await foreach (var msg in infoSub.Msgs.ReadAllAsync())
            {
                infoMessages.Add(msg.Data!);
                tcsInfo.TrySetResult();
                break;
            }
        });

        var errorTask = Task.Run(async () =>
        {
            await foreach (var msg in errorSub.Msgs.ReadAllAsync())
            {
                errorMessages.Add(msg.Data!);
                tcsError.TrySetResult();
                break;
            }
        });

        await Task.Delay(300);

        // Create a flow that routes based on log level and outputs the level! (◕‿◕)♡
        var flow = NatsDsl.PublishFlowDynamic<LogMessage, string, string>(
            _connection!,
            log => $"logs.{log.Level}",  // Route to subject based on level
            log => log.Message,           // Publish just the message
            log => log.Level);            // Output the level

        // Act - Send different log levels! ✨
        var levels = await Source.From(new[]
            {
                new LogMessage { Level = "info", Message = "User logged in" },
                new LogMessage { Level = "error", Message = "Database connection failed" }
            })
            .Via(flow)
            .RunWith(Sink.Seq<string>(), _materializer!);

        await Task.WhenAll(tcsInfo.Task, tcsError.Task).WaitAsync(TimeSpan.FromSeconds(5));

        // Assert - Messages should be routed correctly! uwu~
        Assert.Equal(2, levels.Count);
        Assert.Contains("info", levels);
        Assert.Contains("error", levels);

        Assert.Single(infoMessages);
        Assert.Contains("User logged in", infoMessages);

        Assert.Single(errorMessages);
        Assert.Contains("Database connection failed", errorMessages);

        // Cleanup! 🧹
        await infoSub.DisposeAsync();
        await errorSub.DisposeAsync();
    }

    /// <summary>
    /// Test that PublishFlow completes properly when all messages are processed~! (｡•̀ᴗ-)✧
    /// This verifies the SetKeepGoing fix works correctly! ✨
    /// </summary>
    [Fact]
    public async Task PublishFlow_Should_CompleteAfterAllPublishesFinish()
    {
        // Arrange - Set up subscriber! uwu~
        const string subject = "test.completion";
        var receivedCount = 0;
        var tcs = new TaskCompletionSource();
        
        var subscription = await _connection!.SubscribeCoreAsync<string>(subject);
        var receiveTask = Task.Run(async () =>
        {
            await foreach (var msg in subscription.Msgs.ReadAllAsync())
            {
                receivedCount++;
                if (receivedCount >= 5)
                {
                    tcs.TrySetResult();
                    break;
                }
            }
        });

        await Task.Delay(300);

        var flow = NatsDsl.PublishFlow<int, string, int>(
            _connection!,
            subject,
            num => $"message-{num}",  // Transform to string for publishing
            num => num * 2);           // Double the number for output

        // Act - Process multiple messages and verify completion! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧
        var outputs = await Source.From(new[] { 1, 2, 3, 4, 5 })
            .Via(flow)
            .RunWith(Sink.Seq<int>(), _materializer!);

        await tcs.Task.WaitAsync(TimeSpan.FromSeconds(5));

        // Assert - All messages should be processed and published! ✨
        Assert.Equal(5, outputs.Count);
        Assert.Equal(new[] { 2, 4, 6, 8, 10 }, outputs);
        Assert.Equal(5, receivedCount);

        // Cleanup! 🧹
        await subscription.DisposeAsync();
    }

    /// <summary>
    /// Test PublishFlow in a pipeline with other stream operations~! 🌟
    /// </summary>
    [Fact]
    public async Task PublishFlow_Should_WorkInPipeline()
    {
        // Arrange - Set up subscriber for events! uwu~
        const string eventSubject = "test.pipeline.events";
        var publishedEvents = new List<string>();
        var tcs = new TaskCompletionSource();
        
        var subscription = await _connection!.SubscribeCoreAsync<string>(eventSubject);
        var receiveTask = Task.Run(async () =>
        {
            await foreach (var msg in subscription.Msgs.ReadAllAsync())
            {
                publishedEvents.Add(msg.Data!);
                if (publishedEvents.Count >= 2)
                {
                    tcs.TrySetResult();
                    break;
                }
            }
        });

        await Task.Delay(300);

        var flow = NatsDsl.PublishFlow<int, string, string>(
            _connection!,
            eventSubject,
            num => $"event-{num}",      // Publish event
            num => $"result-{num}");    // Output result

        // Act - Create a pipeline with filtering, publishing, and collection! (◕‿◕)♡
        var results = await Source.From(new[] { 1, 2, 3, 4, 5 })
            .Where(num => num % 2 == 0)  // Only even numbers! ✨
            .Via(flow)
            .RunWith(Sink.Seq<string>(), _materializer!);

        await tcs.Task.WaitAsync(TimeSpan.FromSeconds(5));

        // Assert - Only even numbers should be processed! uwu~
        Assert.Equal(2, results.Count);
        Assert.Contains("result-2", results);
        Assert.Contains("result-4", results);

        Assert.Equal(2, publishedEvents.Count);
        Assert.Contains("event-2", publishedEvents);
        Assert.Contains("event-4", publishedEvents);

        // Cleanup! 🧹
        await subscription.DisposeAsync();
    }
}



