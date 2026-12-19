using Akka.Actor;
using Akka.Streams.Dsl;
using Akka.Streams.Nats.KeyValueStore;
using NATS.Client.Core;
using NATS.Client.KeyValueStore;

namespace Akka.Streams.Nats.Examples.KeyValueStore;

/// <summary>
/// Example data types for KV store demos~! 🌸
/// </summary>
public class UserSettings
{
    public string Theme { get; set; } = "light";
    public bool NotificationsEnabled { get; set; } = true;
    public string Language { get; set; } = "en";
}

public class ConfigValue
{
    public string Key { get; set; } = string.Empty;
    public string Value { get; set; } = string.Empty;
    public DateTime UpdatedAt { get; set; } = DateTime.UtcNow;
}

/// <summary>
/// Super kawaii examples showing how to use the NATS KeyValue Store DSL~! 🗝️✨
/// These demonstrate watching keys and reacting to changes in real-time! (◕‿◕)♡
/// </summary>
public static class NatsKVExamples
{
    /// <summary>
    /// Example: Watch a single key and react to changes~! 🔑
    /// </summary>
    public static async Task WatchSingleKeyExample()
    {
        using var system = ActorSystem.Create("NatsKVExample");
        using var materializer = system.Materializer();
        
        await using var nats = new NatsConnection();
        await nats.ConnectAsync();
        
        // Watch a user's settings and update the UI when they change! ✨
        var source = NatsKVDsl.WatchKey<UserSettings>(
            nats, 
            "user-settings", 
            "user:12345");
        
        await source
            .RunForeach(entry =>
            {
                Console.WriteLine($"Settings changed for user:12345!");
                Console.WriteLine($"  Theme: {entry.Value?.Theme}");
                Console.WriteLine($"  Notifications: {entry.Value?.NotificationsEnabled}");
                Console.WriteLine($"  Operation: {entry.Operation}");
            }, materializer);
    }

    /// <summary>
    /// Example: Watch multiple related keys~! 🔑🔑🔑
    /// </summary>
    public static async Task WatchMultipleKeysExample()
    {
        using var system = ActorSystem.Create("NatsKVExample");
        using var materializer = system.Materializer();
        
        await using var nats = new NatsConnection();
        await nats.ConnectAsync();
        
        // Watch critical configuration keys! uwu~
        var configKeys = new[] 
        { 
            "config:database:connection", 
            "config:cache:enabled", 
            "config:api:timeout" 
        };
        
        var source = NatsKVDsl.WatchKeys<string>(
            nats,
            "app-config",
            configKeys);
        
        await source
            .RunForeach(entry =>
            {
                Console.WriteLine($"Configuration changed!");
                Console.WriteLine($"  Key: {entry.Key}");
                Console.WriteLine($"  New Value: {entry.Value}");
                Console.WriteLine($"  Revision: {entry.Revision}");
                
                // Reload the configuration! ✨
                ReloadConfig(entry.Key, entry.Value);
            }, materializer);
    }

    /// <summary>
    /// Example: Watch all keys matching a pattern~! 🌟
    /// </summary>
    public static async Task WatchPatternExample()
    {
        using var system = ActorSystem.Create("NatsKVExample");
        using var materializer = system.Materializer();
        
        await using var nats = new NatsConnection();
        await nats.ConnectAsync();
        
        // Watch all user settings using wildcard! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧
        var source = NatsKVDsl.WatchPattern<UserSettings>(
            nats,
            "user-settings",
            "user:*");  // Matches user:123, user:456, etc!
        
        await source
            .RunForeach(entry =>
            {
                var userId = entry.Key; // e.g., "user:12345"
                Console.WriteLine($"{userId} updated their settings!");
                
                // Update cache, send notification, etc! ✨
            }, materializer);
    }

    /// <summary>
    /// Example: Advanced pattern - aggregate changes and batch process~! 💖
    /// </summary>
    public static async Task AdvancedWatchExample()
    {
        using var system = ActorSystem.Create("NatsKVExample");
        using var materializer = system.Materializer();
        
        await using var nats = new NatsConnection();
        await nats.ConnectAsync();
        
        // Watch all config under production namespace! ✨
        var source = NatsKVDsl.WatchPattern<ConfigValue>(
            nats,
            "config",
            "app.prod.>");  // Matches app.prod.db, app.prod.cache.ttl, etc!
        
        await source
            .Where(entry => entry.Operation != NatsKVOperation.Del) // Ignore deletes! uwu
            .GroupedWithin(10, TimeSpan.FromSeconds(5)) // Batch changes! 🌸
            .RunForeach((IEnumerable<NatsKVEntry<ConfigValue>> batch) =>
            {
                var batchList = batch.ToList(); // Materialize to avoid multiple enumeration! uwu
                Console.WriteLine("Received " + batchList.Count + " config updates:");
                foreach (var entry in batchList)
                {
                    var key = entry.Key;
                    var val = entry.Value?.Value;
                    Console.WriteLine($"  - {key} = {val}");
                }
                
                // Apply all config changes at once! (◕‿◕)♡
                ApplyConfigBatch(batchList);
            }, materializer);
    }

    /// <summary>
    /// Example: Use watch history to get initial state~! 📜✨
    /// </summary>
    public static async Task WatchWithHistoryExample()
    {
        using var system = ActorSystem.Create("NatsKVExample");
        using var materializer = system.Materializer();
        
        await using var nats = new NatsConnection();
        await nats.ConnectAsync();
        
        // Watch with history to get current value first! uwu~
        var watchOpts = new NatsKVWatchOpts
        {
            IncludeHistory = true  // Get all historical entries first! ✨
        };
        
        var source = NatsKVDsl.WatchKey<UserSettings>(
            nats,
            "user-settings",
            "user:12345",
            watchOpts: watchOpts);
        
        await source
            .Take(1) // Just get the current value! 
            .RunForeach(entry =>
            {
                Console.WriteLine($"Current settings: {entry.Value?.Theme}");
            }, materializer);
    }

    /// <summary>
    /// Example: React to specific operations (PUT, DELETE)~! 🎯
    /// </summary>
    public static async Task FilterOperationsExample()
    {
        using var system = ActorSystem.Create("NatsKVExample");
        using var materializer = system.Materializer();
        
        await using var nats = new NatsConnection();
        await nats.ConnectAsync();
        
        var source = NatsKVDsl.WatchPattern<string>(
            nats,
            "cache",
            "session:*");
        
        // Split the stream based on operation type! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧
        await source
            .RunForeach(entry =>
            {
                switch (entry.Operation)
                {
                    case NatsKVOperation.Put:
                        Console.WriteLine($"Session created/updated: {entry.Key}");
                        break;
                    case NatsKVOperation.Del:
                        Console.WriteLine($"Session deleted: {entry.Key}");
                        InvalidateSession(entry.Key);
                        break;
                    case NatsKVOperation.Purge:
                        Console.WriteLine($"Session purged: {entry.Key}");
                        break;
                }
            }, materializer);
    }

    /// <summary>
    /// Example: Combine KV watch with NATS publish for event propagation~! 🌟✨
    /// </summary>
    public static async Task WatchAndPublishExample()
    {
        using var system = ActorSystem.Create("NatsKVExample");
        using var materializer = system.Materializer();
        
        await using var nats = new NatsConnection();
        await nats.ConnectAsync();
        
        // Watch KV changes and publish events to a NATS subject! (◕‿◕)♡
        // Note: You'd need to add a reference to Akka.Streams.Nats.PubSub for the Publish sink!
        var source = NatsKVDsl.WatchKey<ConfigValue>(
            nats,
            "config",
            "feature-flags");
        
        await source
            .Select(entry => new
            {
                EventType = "config.changed",
                entry.Key,
                entry.Value,
                Timestamp = DateTime.UtcNow
            })
            .RunForeach(evt =>
            {
                Console.WriteLine($"Config event: {evt.EventType}");
                // In real app, you'd publish this to NATS! ✨
                // .RunWith(DSL.Publish(nats, "events.config"), materializer)
            }, materializer);
    }

    // Helper methods (stubs for examples) uwu~
    private static void ReloadConfig(string key, string? value) 
    { 
        _ = value; // Suppress warning - this is just an example stub! uwu
        Console.WriteLine($"Reloading config: {key}");
    }
    
    private static void ApplyConfigBatch(IEnumerable<NatsKVEntry<ConfigValue>> batch) 
    { 
        _ = batch; // Suppress warning - this is just an example stub! uwu
        Console.WriteLine($"Applying config batch...");
    }
    
    private static void InvalidateSession(string key) 
    { 
        Console.WriteLine($"Invalidating session: {key}");
    }
}

