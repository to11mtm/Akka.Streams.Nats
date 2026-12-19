# KvTryUpdateWithRetry - Advanced Retry Logic 🔄✨

Super kawaii documentation for the retry-enabled KV update operations! Perfect for optimistic locking patterns~! UwU 💖

## Overview 🌸

`KvTryUpdateWithRetry` and `KvTryUpdateWithRetryDynamic` are powerful methods that allow you to implement **custom retry logic** for NATS KeyValue updates with optimistic locking!

When an update fails (usually due to a revision mismatch), instead of just giving up, you can:
- 📖 **Read the current state** from the KV store
- 🤔 **Decide whether to retry** based on business logic
- 🔄 **Provide new values** for the retry attempt
- 🛑 **Stop retrying** if certain conditions are met

## Why This Pattern? 💡

### The Problem: Optimistic Locking Conflicts

When using optimistic locking with `TryUpdate`, you specify an expected revision number. If someone else updated the key between when you read it and when you tried to update it, the revision won't match and your update fails! ❌

### The Solution: Smart Retries

Instead of failing immediately, you can:
1. Read the current state
2. Merge your changes with the current state
3. Retry with the new revision

This is the classic **read-modify-write** pattern! ✨

## API Surface 🎯

### Methods

```csharp
// Fixed key version
Flow<TIn, TOut, NotUsed> KvTryUpdateWithRetry<TIn, TMsg, TOut>(
    INatsConnection connection,
    string storeName,
    string key,
    Func<TIn, TMsg> mapMsg,
    Func<TIn, ulong> revisionSelector,
    Func<KvRetryContext<TIn, TMsg>, Task<KvRetryDecision<TMsg>>> onRetryDecision,
    Func<TIn, NatsResult<ulong>, TOut> mapOutput,
    int maxRetries = 3,
    // ... other params
)

// Dynamic key version
Flow<TIn, TOut, NotUsed> KvTryUpdateWithRetryDynamic<TIn, TMsg, TOut>(
    // ... key selector instead of fixed key
    Func<TIn, string> keySelector,
    // ... rest same as above
)
```

### Extension Methods

Available on both `Source<TIn, TMat>` and `Flow<TIn, TIn, TMat>`:
- `.KvTryUpdateWithRetry(...)`
- `.KvTryUpdateWithRetryDynamic(...)`

## Key Types 📦

### KvRetryContext<TIn, TMsg>

The context passed to your retry decision function! Contains everything you need:

```csharp
public sealed record KvRetryContext<TIn, TMsg>
{
    TIn OriginalInput;          // The original input element
    string Key;                 // The key being updated
    int AttemptNumber;          // Current attempt (0-based)
    TMsg AttemptedValue;        // Value that was just attempted
    ulong ExpectedRevision;     // Revision that was expected
    NatsResult<ulong> AttemptResult;  // Result of the attempt
    INatsKVStore Store;         // Store reference for reading current state!
}
```

The `Store` property is super important! You can use it to read the current state:

```csharp
var current = await ctx.Store.GetEntryAsync<MyType>(ctx.Key);
```

### KvRetryDecision<TMsg>

Your decision about what to do next! It's a discriminated union:

```csharp
// Stop retrying, emit this result
new KvRetryDecision<TMsg>.Stop(NatsResult<ulong> finalResult)

// Retry with new parameters
new KvRetryDecision<TMsg>.Retry(TMsg newValue, ulong newRevision)
```

## Common Patterns 🎨

### Pattern 1: Simple Read-Modify-Write

The most common pattern - read current value, apply your change, retry! ✨

```csharp
.KvTryUpdateWithRetry(
    nats,
    "counters",
    "my-counter",
    mapMsg: input => new Counter { Value = input.Increment },
    revisionSelector: input => input.ExpectedRevision,
    onRetryDecision: async ctx =>
    {
        // Read current state
        var current = await ctx.Store.GetEntryAsync<Counter>(ctx.Key);
        if (current.Value == null)
            return new KvRetryDecision<Counter>.Stop(ctx.AttemptResult);
        
        // Apply increment to current value
        var newValue = new Counter 
        { 
            Value = current.Value.Value + ctx.OriginalInput.Increment 
        };
        
        // Retry with current revision
        return new KvRetryDecision<Counter>.Retry(newValue, current.Revision);
    },
    mapOutput: (input, result) => new Output { Success = result.Success }
)
```

### Pattern 2: Conditional Retry with Validation

Only retry if business rules are satisfied! 🛡️

```csharp
.KvTryUpdateWithRetryDynamic(
    nats,
    "accounts",
    keySelector: tx => $"account:{tx.AccountId}",
    mapMsg: tx => new Account { Balance = tx.Amount },
    revisionSelector: tx => tx.ExpectedRevision,
    onRetryDecision: async ctx =>
    {
        var current = await ctx.Store.GetEntryAsync<Account>(ctx.Key);
        if (current.Value == null)
            return new KvRetryDecision<Account>.Stop(ctx.AttemptResult);
        
        var newBalance = current.Value.Balance + ctx.OriginalInput.Amount;
        
        // Business rule: No negative balances!
        if (newBalance < 0)
        {
            Console.WriteLine("Insufficient funds!");
            return new KvRetryDecision<Account>.Stop(ctx.AttemptResult);
        }
        
        var newAccount = new Account { Balance = newBalance };
        return new KvRetryDecision<Account>.Retry(newAccount, current.Revision);
    },
    mapOutput: (tx, result) => new Result { Success = result.Success }
)
```

### Pattern 3: Adaptive Retry Strategy

Change behavior based on attempt number! 🎯

```csharp
onRetryDecision: async ctx =>
{
    if (ctx.AttemptNumber < 3)
    {
        // Early attempts: aggressive retry
        var current = await ctx.Store.GetEntryAsync<Counter>(ctx.Key);
        if (current.Value == null)
            return new KvRetryDecision<Counter>.Stop(ctx.AttemptResult);
        
        var newValue = new Counter { Value = current.Value.Value + 1 };
        return new KvRetryDecision<Counter>.Retry(newValue, current.Revision);
    }
    else if (ctx.AttemptNumber < 7)
    {
        // Mid attempts: add backoff
        await Task.Delay(50);
        // ... retry logic
    }
    else
    {
        // Late attempts: give up to avoid spinning
        return new KvRetryDecision<Counter>.Stop(ctx.AttemptResult);
    }
}
```

### Pattern 4: Complex Business Logic

Implement sophisticated merge logic! 💫

```csharp
onRetryDecision: async ctx =>
{
    var current = await ctx.Store.GetEntryAsync<StockItem>(ctx.Key);
    if (current.Value == null)
        return new KvRetryDecision<StockItem>.Stop(ctx.AttemptResult);
    
    var newQuantity = current.Value.Quantity + ctx.OriginalInput.QuantityChange;
    
    // Business rules
    if (newQuantity < 0)
    {
        Console.WriteLine("Insufficient stock!");
        return new KvRetryDecision<StockItem>.Stop(ctx.AttemptResult);
    }
    
    // Complex state update
    var newItem = new StockItem
    {
        Quantity = newQuantity,
        Price = current.Value.Price,
        Available = newQuantity > 0,  // Auto-mark unavailable when out of stock
        LastRestocked = newQuantity > current.Value.Quantity 
            ? DateTime.UtcNow 
            : current.Value.LastRestocked
    };
    
    return new KvRetryDecision<StockItem>.Retry(newItem, current.Revision);
}
```

## Best Practices 💖

### ✅ DO

1. **Always check if current value exists** before retrying
   ```csharp
   if (current.Value == null)
       return new KvRetryDecision<T>.Stop(ctx.AttemptResult);
   ```

2. **Use `ctx.OriginalInput`** to access the original request data
   - Don't rely on closures, they might have stale data!

3. **Set reasonable `maxRetries`** limits
   - Default is 3, increase for hot keys
   - Consider the business impact of giving up

4. **Use attempt number** for adaptive strategies
   - Early: aggressive retry
   - Late: backoff or give up

5. **Log retry attempts** for debugging
   ```csharp
   Console.WriteLine($"Retry attempt {ctx.AttemptNumber} for key {ctx.Key}");
   ```

### ❌ DON'T

1. **Don't do expensive operations** in retry logic
   - The retry function is called synchronously in the stream
   - Keep it fast!

2. **Don't forget to check `maxRetries`**
   - It's a safety net, but your logic should also decide when to stop

3. **Don't ignore the revision**
   - Always use `current.Revision` when retrying
   - Using the wrong revision will fail again!

4. **Don't retry forever**
   - Always have a stop condition based on business logic
   - Use `Stop(ctx.AttemptResult)` when appropriate

## Performance Considerations 🚀

### Backpressure

The retry loop is **synchronous** - the stream element is held until all retries complete or stop. This provides natural backpressure! If you have many conflicts, the stream will naturally slow down. ✨

### Parallelism

Use `.SelectAsync(parallelism, ...)` before the retry flow to control how many concurrent updates are attempted:

```csharp
Source.From(requests)
    .SelectAsync(4, async req => 
    {
        // Prepare data
        return preparedRequest;
    })
    .KvTryUpdateWithRetry(...)  // Each of the 4 parallel items can retry independently
```

### Hot Keys

For frequently updated keys, consider:
- Higher `maxRetries` (e.g., 10+)
- Adaptive backoff based on `ctx.AttemptNumber`
- Exponential delay: `await Task.Delay(Math.Pow(2, ctx.AttemptNumber) * 10)`

## Complete Example 🌸

See `RetryExamples.cs` for complete runnable examples:

1. **SimpleCounterWithRetry** - Basic increment pattern
2. **BankingWithValidation** - Conditional retry with business rules
3. **SmartRetryStrategy** - Adaptive retry based on attempt count
4. **ConditionalBusinessRules** - Complex multi-rule validation

## Comparison with Regular TryUpdate ⚖️

| Feature | KvTryUpdate | KvTryUpdateWithRetry |
|---------|-------------|---------------------|
| Handles conflicts | ❌ Fails immediately | ✅ Custom retry logic |
| Business validation | ❌ Must handle externally | ✅ Built-in via decision function |
| Read current state | ❌ Not available | ✅ Via `ctx.Store` |
| Adaptive strategies | ❌ Not possible | ✅ Via `ctx.AttemptNumber` |
| Complexity | Simple | More powerful |

## When to Use Each 🤔

**Use `KvTryUpdate`** when:
- You know the exact revision beforehand
- Conflicts are rare
- Failure is acceptable

**Use `KvTryUpdateWithRetry`** when:
- You need read-modify-write pattern
- Conflicts are common (hot keys)
- You need business logic validation
- You want automatic conflict resolution

---

Created with 💖 by Ami-chan! Remember: retry with wisdom, not forever~! UwU ✨

