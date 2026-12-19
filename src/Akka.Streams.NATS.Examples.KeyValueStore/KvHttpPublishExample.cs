using Akka.Actor;
using Akka.Streams.Dsl;
using Akka.Streams.NATS.KeyValueStore;
using NATS.Client.Core;
using NATS.Client.KeyValueStore;

namespace Akka.Streams.NATS.Examples.KeyValueStore;

/// <summary>
/// Super kawaii example showing a complete reactive pipeline! 💖✨
/// Watches KV store → Makes HTTP calls → Conditionally publishes updates! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧
/// </summary>
/// <remarks>
/// CopilotNotes: This demonstrates the full power of Akka.Streams with NATS KV!
/// - UnfoldResourceAsync for watching keys with proper lifecycle management
/// - MapAsync for non-blocking HTTP calls (simulated here)
/// - FlowWithResourceAsync for conditional KV updates
/// Perfect example of backpressure-aware reactive streams! uwu~
/// </remarks>
public static class KvHttpPublishExample
{
    /// <summary>
    /// Mock HTTP API client that validates product updates! 🌐✨
    /// In a real app, this would call an actual REST API! (◕‿◕)♡
    /// </summary>
    /// <remarks>
    /// CopilotNotes: Simulates an async HTTP call with some business logic.
    /// In production, you'd use HttpClient here! Keep it simple for the example! uwu~
    /// </remarks>
    private static async Task<ValidationResponse> ValidateProductUpdateAsync(ProductStatus product)
    {
        // Simulate API latency! ⏱️
        await Task.Delay(100);
        
        // Simple validation rules (imagine these come from an API)! 💫
        var approved = product.Quantity >= 0 && 
                       !string.IsNullOrEmpty(product.Status) &&
                       product.Status is "available" or "reserved" or "sold";
        
        if (!approved)
        {
            return new ValidationResponse
            {
                Approved = false,
                Reason = "Invalid product status or negative quantity! ❌",
                SuggestedValue = new ProductStatus
                {
                    ProductId = product.ProductId,
                    Quantity = Math.Max(0, product.Quantity),
                    Status = "available",
                    UpdatedAt = DateTime.UtcNow
                }
            };
        }
        
        // Extra validation: Prevent overselling! 📊
        if (product.Status == "sold" && product.Quantity > 100)
        {
            return new ValidationResponse
            {
                Approved = false,
                Reason = "Cannot sell more than 100 units at once! 🚫",
                SuggestedValue = new ProductStatus
                {
                    ProductId = product.ProductId,
                    Quantity = 100,
                    Status = "sold",
                    UpdatedAt = DateTime.UtcNow
                }
            };
        }
        
        return new ValidationResponse
        {
            Approved = true,
            Reason = "Product update looks good! ✨"
        };
    }
    
    /// <summary>
    /// The main example pipeline! Super kawaii reactive goodness~! 💖✨
    /// </summary>
    /// <remarks>
    /// CopilotNotes: This is the complete end-to-end example showing:
    /// 1. Watch a KV pattern for product updates
    /// 2. Validate each update via simulated HTTP API
    /// 3. If validation fails but suggests a correction, publish that correction back to KV!
    /// Beautiful backpressure handling throughout! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧
    /// </remarks>
    public static async Task RunExample()
    {
        Console.WriteLine("🌸 Starting KeyValue Store HTTP Pipeline Example! UwU ✨");
        
        // Set up Akka.NET! 🎭
        using var system = ActorSystem.Create("KvHttpExample");
        using var materializer = system.Materializer();
        
        // Connect to NATS! 🚀
        await using var nats = new NatsConnection();
        await nats.ConnectAsync();
        
        Console.WriteLine("📡 Connected to NATS! Starting pipeline... uwu~");
        
        // Create the reactive pipeline! (◕‿◕)♡
        var cancellationSource = new CancellationTokenSource();
        
        var pipeline = NatsKVDsl
            // Step 1: Watch all product status updates! 🔑✨
            .WatchPattern<ProductStatus>(
                nats,
                "product-inventory",
                "product.*", // Watches product.123, product.456, etc!
                cancellationToken: cancellationSource.Token)
            
            // Filter out deletions, we only care about updates! 💫
            .Where(entry => entry.Operation != NatsKVOperation.Del)
            
            // Step 2: Make async HTTP call to validate each update! 🌐
            // SelectAsync with parallelism=4 allows up to 4 concurrent API calls!
            .SelectAsync(4, async entry =>
            {
                Console.WriteLine($"📥 Received update for {entry.Key}: " +
                                  $"Quantity={entry.Value?.Quantity}, Status={entry.Value?.Status}");
                
                if (entry.Value == null)
                {
                    // Handle null gracefully! uwu
                    return new ProcessedUpdate
                    {
                        OriginalEntry = entry,
                        ValidationResult = new ValidationResponse 
                        { 
                            Approved = false, 
                            Reason = "Null value received! ⚠️" 
                        },
                        ShouldPublish = false
                    };
                }
                
                Console.WriteLine($"🌐 Validating {entry.Key} via API...");
                var validationResult = await ValidateProductUpdateAsync(entry.Value);
                
                Console.WriteLine($"✅ Validation result for {entry.Key}: " +
                                  $"Approved={validationResult.Approved}, Reason={validationResult.Reason}");
                
                return new ProcessedUpdate
                {
                    OriginalEntry = entry,
                    ValidationResult = validationResult,
                    // Publish correction only if rejected but has a suggested value! 🔧
                    ShouldPublish = !validationResult.Approved && 
                                    validationResult.SuggestedValue != null
                };
            })
            
            // Step 3: Filter to only items that need correction! 🎯
            .Where(processed => processed.ShouldPublish)
            
            // Step 4: Publish corrections back to the KV store! 📝✨
            // Using the fluent extension method for cleaner syntax! uwu~
            .KvPutDynamic(
                nats,
                "product-inventory",
                keySelector: processed => processed.OriginalEntry.Key,
                mapMsg: processed => processed.ValidationResult.SuggestedValue!,
                mapOutput: (processed, revision) => new
                {
                    Key = processed.OriginalEntry.Key,
                    Revision = revision,
                    CorrectedValue = processed.ValidationResult.SuggestedValue
                },
                cancellationToken: cancellationSource.Token)
            
            // Step 5: Log the results! 📊
            .RunForeach(result =>
            {
                Console.WriteLine($"💾 Published correction for {result.Key} at revision {result.Revision}");
                Console.WriteLine($"   New Quantity: {result.CorrectedValue?.Quantity}");
                Console.WriteLine($"   New Status: {result.CorrectedValue?.Status}");
            }, materializer);
        
        Console.WriteLine("✨ Pipeline is running! Press any key to stop... uwu~");
        Console.ReadKey();
        
        Console.WriteLine("🛑 Stopping pipeline...");
        cancellationSource.Cancel();
        
        try
        {
            await pipeline;
        }
        catch (OperationCanceledException)
        {
            Console.WriteLine("✅ Pipeline stopped gracefully! (◕‿◕)♡");
        }
        
        Console.WriteLine("🌸 Example complete! Bye bye~! ✨");
    }
    
    /// <summary>
    /// Alternative example using explicit Flow composition! 🔧✨
    /// Shows the same pipeline but broken into explicit stages for educational purposes! uwu~
    /// </summary>
    /// <remarks>
    /// CopilotNotes: This version makes the pipeline structure more explicit by separating
    /// the validation and publishing flows. Useful for understanding the stages! (◕‿◕)♡
    /// </remarks>
    public static async Task RunExampleWithExplicitFlows()
    {
        Console.WriteLine("🌸 Starting KeyValue Store HTTP Pipeline (Explicit Flows)! UwU ✨");
        
        using var system = ActorSystem.Create("KvHttpExample");
        using var materializer = system.Materializer();
        
        await using var nats = new NatsConnection();
        await nats.ConnectAsync();
        
        var cancellationSource = new CancellationTokenSource();
        
        // Define the validation flow explicitly! 🌐
        var validationFlow = Flow.Create<NatsKVEntry<ProductStatus>>()
            .Where(entry => entry.Operation != NatsKVOperation.Del)
            .SelectAsync(4, async entry =>
            {
                Console.WriteLine($"📥 Processing {entry.Key}...");
                
                if (entry.Value == null)
                {
                    return new ProcessedUpdate
                    {
                        OriginalEntry = entry,
                        ValidationResult = new ValidationResponse 
                        { 
                            Approved = false, 
                            Reason = "Null value! ⚠️" 
                        },
                        ShouldPublish = false
                    };
                }
                
                var result = await ValidateProductUpdateAsync(entry.Value);
                return new ProcessedUpdate
                {
                    OriginalEntry = entry,
                    ValidationResult = result,
                    ShouldPublish = !result.Approved && result.SuggestedValue != null
                };
            });
        
        // Define the publishing flow explicitly! 📝
        var publishingFlow = NatsKVDsl.KvPutDynamic(
            nats,
            "product-inventory",
            keySelector: (ProcessedUpdate p) => p.OriginalEntry.Key,
            mapMsg: p => p.ValidationResult.SuggestedValue!,
            mapOutput: (p, rev) => $"✅ Corrected {p.OriginalEntry.Key} @ revision {rev}",
            cancellationToken: cancellationSource.Token);
        
        // Compose the complete pipeline! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧
        var pipeline = NatsKVDsl
            .WatchPattern<ProductStatus>(
                nats,
                "product-inventory",
                "product.*",
                cancellationToken: cancellationSource.Token)
            .Via(validationFlow)
            .Where(p => p.ShouldPublish)
            .Via(publishingFlow)
            .RunForeach(msg => Console.WriteLine($"💖 {msg}"), materializer);
        
        Console.WriteLine("✨ Pipeline running! Press any key to stop...");
        Console.ReadKey();
        
        cancellationSource.Cancel();
        try
        {
            await pipeline;
        }
        catch (OperationCanceledException)
        {
            Console.WriteLine("✅ Stopped gracefully! uwu~");
        }
    }
}