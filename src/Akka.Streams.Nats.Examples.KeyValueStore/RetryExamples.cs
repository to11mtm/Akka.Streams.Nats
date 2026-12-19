using Akka.Actor;
using Akka.Streams.Dsl;
using Akka.Streams.Nats.KeyValueStore;
using NATS.Client.Core;
using NATS.Client.KeyValueStore;

namespace Akka.Streams.Nats.Examples.KeyValueStore;

/// <summary>
/// Super kawaii examples showing how to use KvTryUpdateWithRetry! 🔄✨
/// Perfect for optimistic locking patterns and read-modify-write operations! uwu~
/// </summary>
/// <remarks>
/// CopilotNotes: These examples demonstrate the full power of the retry mechanism.
/// Users can inspect current state, decide whether to retry, and provide new values! (◕‿◕)♡
/// </remarks>
public static class KvRetryExamples
{
    /// <summary>
    /// Simple counter that we'll increment atomically! 🔢✨
    /// </summary>
    public class Counter
    {
        public int Value { get; set; }
    }

    /// <summary>
    /// Input for incrementing a counter! ➕
    /// </summary>
    public class IncrementRequest
    {
        public required string CounterId { get; set; }
        public int Amount { get; set; }
        public ulong ExpectedRevision { get; set; }
    }

    /// <summary>
    /// Result of an increment operation! 📊
    /// </summary>
    public class IncrementResult
    {
        public required string CounterId { get; set; }
        public bool Success { get; set; }
        public int FinalValue { get; set; }
        public ulong FinalRevision { get; set; }
        public int AttemptsNeeded { get; set; }
    }

    /// <summary>
    /// Example 1: Simple counter with automatic retry! 🔄✨
    /// This shows the classic read-modify-write pattern with optimistic locking! uwu~
    /// </summary>
    /// <remarks>
    /// CopilotNotes: On conflict, we read the current value, add our increment, and retry.
    /// This ensures we never lose increments even under concurrent updates! (◕‿◕)♡
    /// </remarks>
    public static async Task SimpleCounterWithRetry()
    {
        Console.WriteLine("🌸 Starting Simple Counter Retry Example! UwU ✨");
        
        using var system = ActorSystem.Create("RetryExample");
        using var materializer = system.Materializer();
        
        await using var nats = new NatsConnection();
        await nats.ConnectAsync();
        
        // Create some increment requests! ➕
        var requests = new[]
        {
            new IncrementRequest 
            { 
                CounterId = "user:123:likes", 
                Amount = 1, 
                ExpectedRevision = 0 
            },
            new IncrementRequest 
            { 
                CounterId = "user:123:likes", 
                Amount = 5, 
                ExpectedRevision = 0 
            },
            new IncrementRequest 
            { 
                CounterId = "user:123:likes", 
                Amount = 3, 
                ExpectedRevision = 0 
            }
        };
        
        var results = await Source.From(requests)
            .KvTryUpdateWithRetryDynamic(
                nats,
                "counters",
                keySelector: req => req.CounterId,
                mapMsg: req => new Counter { Value = req.Amount },
                revisionSelector: req => req.ExpectedRevision,
                onRetryDecision: async ctx =>
                {
                    Console.WriteLine($"⚠️ Conflict detected on attempt {ctx.AttemptNumber}! Retrying...");
                    
                    // Read the current value from the store! 📖
                    var current = await ctx.Store.GetEntryAsync<Counter>(ctx.Key);
                    
                    if (current.Value == null)
                    {
                        Console.WriteLine("❌ Key doesn't exist! Stopping...");
                        return new KvRetryDecision<Counter>.Stop(ctx.AttemptResult);
                    }
                    
                    // Add our increment to the current value! ➕
                    var newValue = new Counter 
                    { 
                        Value = current.Value.Value + ctx.OriginalInput.Amount 
                    };
                    
                    Console.WriteLine($"🔄 Retrying with current={current.Value.Value} + increment={ctx.OriginalInput.Amount} = {newValue.Value}");
                    
                    return new KvRetryDecision<Counter>.Retry(newValue, current.Revision);
                },
                mapOutput: (req, result) => new IncrementResult
                {
                    CounterId = req.CounterId,
                    Success = result.Success,
                    FinalValue = result.Success ? (int)result.Value : 0,
                    FinalRevision = result.Success ? result.Value : 0,
                    AttemptsNeeded = result.Success ? 1 : 0
                },
                maxRetries: 10)
            .RunWith(Sink.Seq<IncrementResult>(), materializer);
        
        Console.WriteLine("\n✨ Results:");
        foreach (var result in results)
        {
            Console.WriteLine($"  Counter: {result.CounterId}");
            Console.WriteLine($"  Success: {result.Success}");
            Console.WriteLine($"  Final Value: {result.FinalValue}");
            Console.WriteLine($"  Final Revision: {result.FinalRevision}");
            Console.WriteLine();
        }
        
        Console.WriteLine("🌸 Example complete! uwu~");
    }

    /// <summary>
    /// Account for banking operations! 💰✨
    /// </summary>
    public class Account
    {
        public decimal Balance { get; set; }
        public DateTime LastModified { get; set; }
    }

    /// <summary>
    /// A transaction request! 💳
    /// </summary>
    public class Transaction
    {
        public required string AccountId { get; set; }
        public decimal Amount { get; set; }
        public ulong ExpectedRevision { get; set; }
    }

    /// <summary>
    /// Transaction result! 📊
    /// </summary>
    public class TransactionResult
    {
        public required string AccountId { get; set; }
        public bool Success { get; set; }
        public string? FailureReason { get; set; }
        public decimal NewBalance { get; set; }
    }

    /// <summary>
    /// Example 2: Banking transactions with validation! 💰✨
    /// Shows how to implement business logic in the retry decision! uwu~
    /// </summary>
    /// <remarks>
    /// CopilotNotes: This demonstrates conditional retries - we only retry if the
    /// account has sufficient balance after checking the current state! (◕‿◕)♡
    /// </remarks>
    public static async Task BankingWithValidation()
    {
        Console.WriteLine("🌸 Starting Banking Transaction Example! UwU ✨");
        
        using var system = ActorSystem.Create("BankingExample");
        using var materializer = system.Materializer();
        
        await using var nats = new NatsConnection();
        await nats.ConnectAsync();
        
        // Try to withdraw money (might fail if insufficient balance)! 💸
        var transaction = new Transaction
        {
            AccountId = "account:456",
            Amount = -50.00m, // Negative = withdrawal!
            ExpectedRevision = 0
        };
        
        var result = await Source.Single(transaction)
            .KvTryUpdateWithRetryDynamic(
                nats,
                "accounts",
                keySelector: tx => tx.AccountId,
                mapMsg: tx => new Account 
                { 
                    Balance = tx.Amount, 
                    LastModified = DateTime.UtcNow 
                },
                revisionSelector: tx => tx.ExpectedRevision,
                onRetryDecision: async ctx =>
                {
                    Console.WriteLine($"⚠️ Update conflict! Reading current account state...");
                    
                    // Read current account! 📖
                    var current = await ctx.Store.GetEntryAsync<Account>(ctx.Key);
                    
                    if (current.Value == null)
                    {
                        Console.WriteLine("❌ Account doesn't exist!");
                        // Return a failed result by continuing to emit the current failed result
                        return new KvRetryDecision<Account>.Stop(ctx.AttemptResult);
                    }
                    
                    // Calculate new balance! 💰
                    var newBalance = current.Value.Balance + ctx.OriginalInput.Amount;
                    
                    // Validate sufficient funds for withdrawals! 🛡️
                    if (newBalance < 0)
                    {
                        Console.WriteLine($"❌ Insufficient funds! Current: {current.Value.Balance}, Attempted: {ctx.OriginalInput.Amount}");
                        // Stop with the failed result - it already contains the error
                        return new KvRetryDecision<Account>.Stop(ctx.AttemptResult);
                    }
                    
                    Console.WriteLine($"✅ Sufficient funds! Retrying transaction...");
                    Console.WriteLine($"   Current: {current.Value.Balance}, Change: {ctx.OriginalInput.Amount}, New: {newBalance}");
                    
                    var newAccount = new Account
                    {
                        Balance = newBalance,
                        LastModified = DateTime.UtcNow
                    };
                    
                    return new KvRetryDecision<Account>.Retry(newAccount, current.Revision);
                },
                mapOutput: (tx, result) => new TransactionResult
                {
                    AccountId = tx.AccountId,
                    Success = result.Success,
                    FailureReason = result.Success ? null : result.Error?.Message,
                    NewBalance = result.Success ? (decimal)result.Value : 0
                },
                maxRetries: 5)
            .RunWith(Sink.First<TransactionResult>(), materializer);
        
        Console.WriteLine("\n✨ Transaction Result:");
        Console.WriteLine($"  Account: {result.AccountId}");
        Console.WriteLine($"  Success: {result.Success}");
        Console.WriteLine($"  New Balance: ${result.NewBalance}");
        if (result.FailureReason != null)
            Console.WriteLine($"  Failure Reason: {result.FailureReason}");
        
        Console.WriteLine("\n🌸 Example complete! uwu~");
    }

    /// <summary>
    /// Example 3: Smart retry with exponential backoff tracking! ⏱️✨
    /// Shows how to use attempt number for advanced retry strategies! uwu~
    /// </summary>
    /// <remarks>
    /// CopilotNotes: You can use ctx.AttemptNumber to implement different strategies
    /// based on how many retries have happened. So flexible! (◕‿◕)♡
    /// </remarks>
    public static async Task SmartRetryStrategy()
    {
        Console.WriteLine("🌸 Starting Smart Retry Strategy Example! UwU ✨");
        
        using var system = ActorSystem.Create("SmartRetry");
        using var materializer = system.Materializer();
        
        await using var nats = new NatsConnection();
        await nats.ConnectAsync();
        
        var request = new IncrementRequest
        {
            CounterId = "hot-key",
            Amount = 1,
            ExpectedRevision = 0
        };
        
        var result = await Source.Single(request)
            .KvTryUpdateWithRetry(
                nats,
                "hot-counters",
                key: "hot-key",
                mapMsg: req => new Counter { Value = req.Amount },
                revisionSelector: req => req.ExpectedRevision,
                onRetryDecision: async ctx =>
                {
                    // Different strategies based on attempt count! 🎯
                    if (ctx.AttemptNumber < 3)
                    {
                        // Early attempts: aggressive retry! 🔄
                        Console.WriteLine($"🔄 Attempt {ctx.AttemptNumber}: Fast retry!");
                        var current = await ctx.Store.GetEntryAsync<Counter>(ctx.Key);
                        if (current.Value == null)
                            return new KvRetryDecision<Counter>.Stop(ctx.AttemptResult);
                        
                        var newValue = new Counter { Value = current.Value.Value + ctx.OriginalInput.Amount };
                        return new KvRetryDecision<Counter>.Retry(newValue, current.Revision);
                    }
                    else if (ctx.AttemptNumber < 7)
                    {
                        // Middle attempts: add small delay! ⏱️
                        Console.WriteLine($"⏱️ Attempt {ctx.AttemptNumber}: Backing off slightly...");
                        await Task.Delay(50); // Small delay
                        
                        var current = await ctx.Store.GetEntryAsync<Counter>(ctx.Key);
                        if (current.Value == null)
                            return new KvRetryDecision<Counter>.Stop(ctx.AttemptResult);
                        
                        var newValue = new Counter { Value = current.Value.Value + ctx.OriginalInput.Amount };
                        return new KvRetryDecision<Counter>.Retry(newValue, current.Revision);
                    }
                    else
                    {
                        // Late attempts: give up to prevent spinning! 🛑
                        Console.WriteLine($"🛑 Attempt {ctx.AttemptNumber}: Too many conflicts, giving up!");
                        return new KvRetryDecision<Counter>.Stop(ctx.AttemptResult);
                    }
                },
                mapOutput: (req, result) => new IncrementResult
                {
                    CounterId = req.CounterId,
                    Success = result.Success,
                    FinalValue = result.Success ? (int)result.Value : 0,
                    FinalRevision = result.Success ? result.Value : 0,
                    AttemptsNeeded = result.Success ? 1 : 0
                },
                maxRetries: 10)
            .RunWith(Sink.First<IncrementResult>(), materializer);
        
        Console.WriteLine("\n✨ Result:");
        Console.WriteLine($"  Success: {result.Success}");
        Console.WriteLine($"  Final Value: {result.FinalValue}");
        
        Console.WriteLine("\n🌸 Example complete! uwu~");
    }

    /// <summary>
    /// Example 4: Conditional update with business rules! 📋✨
    /// Shows how to implement complex business logic in retry decisions! uwu~
    /// </summary>
    public class StockItem
    {
        public int Quantity { get; set; }
        public decimal Price { get; set; }
        public bool Available { get; set; }
    }

    public class StockUpdate
    {
        public required string ItemId { get; set; }
        public int QuantityChange { get; set; }
        public ulong ExpectedRevision { get; set; }
    }

    public class StockUpdateResult
    {
        public required string ItemId { get; set; }
        public bool Success { get; set; }
        public int NewQuantity { get; set; }
        public string? Message { get; set; }
    }

    /// <remarks>
    /// CopilotNotes: This shows how to implement complex business rules like
    /// "don't allow quantity to go negative" and "mark as unavailable when out of stock"! (◕‿◕)♡
    /// </remarks>
    public static async Task ConditionalBusinessRules()
    {
        Console.WriteLine("🌸 Starting Conditional Business Rules Example! UwU ✨");
        
        using var system = ActorSystem.Create("BusinessRules");
        using var materializer = system.Materializer();
        
        await using var nats = new NatsConnection();
        await nats.ConnectAsync();
        
        // Try to decrease stock! 📦
        var update = new StockUpdate
        {
            ItemId = "product:789",
            QuantityChange = -5,
            ExpectedRevision = 0
        };
        
        var result = await Source.Single(update)
            .KvTryUpdateWithRetryDynamic(
                nats,
                "inventory",
                keySelector: u => u.ItemId,
                mapMsg: u => new StockItem 
                { 
                    Quantity = u.QuantityChange,
                    Price = 0,
                    Available = true
                },
                revisionSelector: u => u.ExpectedRevision,
                onRetryDecision: async ctx =>
                {
                    Console.WriteLine($"🔄 Reading current stock for {ctx.Key}...");
                    
                    var current = await ctx.Store.GetEntryAsync<StockItem>(ctx.Key);
                    
                    if (current.Value == null)
                    {
                        Console.WriteLine("❌ Item not found!");
                        return new KvRetryDecision<StockItem>.Stop(ctx.AttemptResult);
                    }
                    
                    var newQuantity = current.Value.Quantity + ctx.OriginalInput.QuantityChange;
                    
                    // Business rule: Don't allow negative quantity! 🛡️
                    if (newQuantity < 0)
                    {
                        Console.WriteLine($"❌ Insufficient stock! Current: {current.Value.Quantity}, Requested: {Math.Abs(ctx.OriginalInput.QuantityChange)}");
                        return new KvRetryDecision<StockItem>.Stop(ctx.AttemptResult);
                    }
                    
                    // Business rule: Mark as unavailable if quantity is 0! 📋
                    var newItem = new StockItem
                    {
                        Quantity = newQuantity,
                        Price = current.Value.Price,
                        Available = newQuantity > 0
                    };
                    
                    Console.WriteLine($"✅ Updating stock: {current.Value.Quantity} → {newQuantity}, Available: {newItem.Available}");
                    
                    return new KvRetryDecision<StockItem>.Retry(newItem, current.Revision);
                },
                mapOutput: (u, result) => new StockUpdateResult
                {
                    ItemId = u.ItemId,
                    Success = result.Success,
                    NewQuantity = result.Success ? (int)result.Value : 0,
                    Message = result.Success 
                        ? "Stock updated successfully!" 
                        : result.Error?.Message ?? "Unknown error"
                },
                maxRetries: 5)
            .RunWith(Sink.First<StockUpdateResult>(), materializer);
        
        Console.WriteLine("\n✨ Result:");
        Console.WriteLine($"  Item: {result.ItemId}");
        Console.WriteLine($"  Success: {result.Success}");
        Console.WriteLine($"  New Quantity: {result.NewQuantity}");
        Console.WriteLine($"  Message: {result.Message}");
        
        Console.WriteLine("\n🌸 Example complete! uwu~");
    }
}

