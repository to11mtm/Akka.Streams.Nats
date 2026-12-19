using Akka.Actor;
using Akka.Streams.Dsl;
using Akka.Streams.Nats.PubSub;
using NATS.Client.Core;

namespace Akka.Streams.Nats.Examples.PubSub;

/// <summary>
/// Simple message type for routing examples~! ✨
/// </summary>
public class MessageWithType
{
    public string Type { get; set; } = string.Empty;
    public string Data { get; set; } = string.Empty;
}

/// <summary>
/// Example user entity for PublishFlow demos~! 🌸
/// </summary>
public class User
{
    public string Id { get; set; } = string.Empty;
    public string Name { get; set; } = string.Empty;
    public string Email { get; set; } = string.Empty;
}

/// <summary>
/// Event published to NATS when a user is created~! ✨
/// </summary>
public class UserCreatedEvent
{
    public string Name { get; set; } = string.Empty;
    public string Email { get; set; } = string.Empty;
    public DateTime CreatedAt { get; set; } = DateTime.UtcNow;
}

/// <summary>
/// Kawaii examples showing how to use the NATS DSL with Akka.Streams~! ✨
/// These demonstrate subscribing, publishing, and request/response patterns! (◕‿◕)♡
/// </summary>
public static class NatsExamples
{
    /// <summary>
    /// Example: Subscribe to NATS messages and print them~! 📬
    /// </summary>
    public static async Task SubscribeExample()
    {
        // Set up Akka system and materializer uwu~
        using var system = ActorSystem.Create("NatsExample");
        using var materializer = system.Materializer();
        
        // Connect to NATS! ✨
        await using var nats = new NatsConnection();
        await nats.ConnectAsync();
        
        // Create a source that subscribes to "events.*" subjects~!
        var source = NatsDsl.Subscribe<string>(nats, "events.*");
        
        // Run the stream and print each message! ヾ(≧▽≦*)o
        var completion = source
            .RunForeach(msg =>
            {
                Console.WriteLine($"Received message on {msg.Subject}: {msg.Data}");
            }, materializer);
        
        await completion;
    }

    /// <summary>
    /// Example: Publish messages to a NATS subject~! 📤
    /// </summary>
    public static async Task PublishExample()
    {
        using var system = ActorSystem.Create("NatsExample");
        using var materializer = system.Materializer();
        
        await using var nats = new NatsConnection();
        await nats.ConnectAsync();
        
        // Create a sink that publishes to "events.test" subject~!
        var sink = NatsDsl.Publish<string>(nats, "events.test");
        
        // Publish some kawaii messages! ✨
        var count = await Source
            .From(new[] { "Hello", "World", "From", "Akka.Streams!", "UwU" })
            .RunWith(sink, materializer);
        
        Console.WriteLine($"Published {count} messages~! (｡•̀ᴗ-)✧");
    }

    /// <summary>
    /// Example: Publish messages with dynamic subject routing~! 🌸
    /// </summary>
    public static async Task PublishDynamicExample()
    {
        using var system = ActorSystem.Create("NatsExample");
        using var materializer = system.Materializer();
        
        await using var nats = new NatsConnection();
        await nats.ConnectAsync();
        
        // Define a message type with routing info uwu~
        var messages = new[]
        {
            new MessageWithType { Type = "user.created", Data = "User123" },
            new MessageWithType { Type = "user.updated", Data = "User456" },
            new MessageWithType { Type = "user.deleted", Data = "User789" }
        };
        
        // Publish with dynamic subjects based on message type! So flexible~! ✨
        var sink = NatsDsl.PublishDynamic<MessageWithType>(
            nats,
            msg => $"events.{msg.Type}");
        
        var count = await Source
            .From(messages)
            .RunWith(sink, materializer);
        
        Console.WriteLine($"Published {count} messages to dynamic subjects~! ヾ(≧▽≦*)o");
    }

    /// <summary>
    /// Example: Request/response pattern with NATS~! 🔄
    /// </summary>
    public static async Task RequestResponseExample()
    {
        using var system = ActorSystem.Create("NatsExample");
        using var materializer = system.Materializer();
        
        await using var nats = new NatsConnection();
        await nats.ConnectAsync();
        
        // Create a flow that sends requests and gets responses back! ✨
        var flow = NatsDsl.Request<string, string>(
            nats,
            "service.echo",
            timeout: TimeSpan.FromSeconds(5));
        
        // Send requests and process responses~! (◕‿◕)♡
        await Source
            .From(new[] { "Request1", "Request2", "Request3" })
            .Via(flow)
            .RunForeach(response =>
            {
                Console.WriteLine($"Got response: {response}");
            }, materializer);
    }

    /// <summary>
    /// Example: Combining subscribe + transform + publish! Super kawaii pipeline~! 🌟
    /// </summary>
    public static async Task CompleteStreamExample()
    {
        using var system = ActorSystem.Create("NatsExample");
        using var materializer = system.Materializer();
        
        await using var nats = new NatsConnection();
        await nats.ConnectAsync();
        
        // Subscribe to input events, transform them, and publish to output! ✨
        var completion = NatsDsl.Subscribe<string>(nats, "input.*")
            .Select(msg => msg.Data?.ToUpper() ?? "") // Transform to uppercase uwu~
            .Where(data => !string.IsNullOrEmpty(data)) // Filter out empty messages
            .RunWith(NatsDsl.Publish<string>(nats, "output.processed"), materializer);
        
        var count = await completion;
        Console.WriteLine($"Processed and published {count} messages~! (｡•̀ᴗ-)✧");
    }

    /// <summary>
    /// Example: PublishFlow - Publish events to NATS while passing along metadata~! 🌸✨
    /// This is perfect for "publish an event AND continue processing" scenarios! uwu
    /// </summary>
    public static async Task PublishFlowExample()
    {
        using var system = ActorSystem.Create("NatsExample");
        using var materializer = system.Materializer();
        
        await using var nats = new NatsConnection();
        await nats.ConnectAsync();
        
        var newUsers = new[]
        {
            new User { Id = "user-123", Name = "Alice", Email = "alice@example.com" },
            new User { Id = "user-456", Name = "Bob", Email = "bob@example.com" },
            new User { Id = "user-789", Name = "Charlie", Email = "charlie@example.com" }
        };
        
        // Publish UserCreatedEvent to NATS, but pass along just the user ID downstream! ✨
        var flow = NatsDsl.PublishFlow<User, UserCreatedEvent, string>(
            nats,
            "events.users.created",
            // Transform User -> UserCreatedEvent for publishing
            user => new UserCreatedEvent { Name = user.Name, Email = user.Email },
            // Transform User -> string (ID) for output
            user => user.Id);
        
        // Process the stream and collect the user IDs! (◕‿◕)♡
        var userIds = await Source.From(newUsers)
            .Via(flow)
            .RunWith(Sink.Seq<string>(), materializer);
        
        Console.WriteLine($"Published events for {userIds.Count} users~! ヾ(≧▽≦*)o");
        foreach (var id in userIds)
        {
            Console.WriteLine($"  - Published event for user: {id}");
        }
    }

    /// <summary>
    /// Example: PublishFlowDynamic - Route events to different subjects! Maximum flexibility~! 🌟
    /// </summary>
    public static async Task PublishFlowDynamicExample()
    {
        using var system = ActorSystem.Create("NatsExample");
        using var materializer = system.Materializer();
        
        await using var nats = new NatsConnection();
        await nats.ConnectAsync();
        
        var messages = new[]
        {
            new MessageWithType { Type = "urgent", Data = "System failure!" },
            new MessageWithType { Type = "info", Data = "User logged in" },
            new MessageWithType { Type = "debug", Data = "Cache hit" }
        };
        
        // Publish to different subjects based on message type, output the message type! ✨
        var flow = NatsDsl.PublishFlowDynamic<MessageWithType, string, string>(
            nats,
            // Route to different subjects based on type
            msg => $"logs.{msg.Type}",
            // Publish just the data
            msg => msg.Data,
            // Pass along the message type as output
            msg => msg.Type);
        
        var types = await Source.From(messages)
            .Via(flow)
            .RunWith(Sink.Seq<string>(), materializer);
        
        Console.WriteLine($"Published {types.Count} messages to dynamic subjects~! (｡•̀ᴗ-)✧");
        foreach (var type in types)
        {
            Console.WriteLine($"  - Published to logs.{type}");
        }
    }

    /// <summary>
    /// Example: Advanced pattern with batching and throttling~! So professional~! ✨
    /// </summary>
    public static async Task AdvancedStreamExample()
    {
        using var system = ActorSystem.Create("NatsExample");
        using var materializer = system.Materializer();
        
        await using var nats = new NatsConnection();
        await nats.ConnectAsync();
        
        // Subscribe, batch messages, and publish batches! Super efficient~! ヾ(≧▽≦*)o
        var completion = NatsDsl.Subscribe<string>(nats, "events.*")
            .Select(msg => msg.Data!)
            .Throttle(100, TimeSpan.FromSeconds(1), 10, ThrottleMode.Shaping) // Rate limiting uwu~
            .Grouped(10) // Batch into groups of 10
            .Select(batch => string.Join(", ", batch)) // Combine batch into single message
            .RunWith(NatsDsl.Publish<string>(nats, "events.batched"), materializer);
        
        var count = await completion;
        Console.WriteLine($"Published {count} batched messages~! (◕‿◕)♡");
    }
}

