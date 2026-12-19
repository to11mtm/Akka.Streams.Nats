# KvTryUpdateWithRetry - Implementation Summary 🎯✨

Nyaa~! Here's a quick summary of what Ami-chan implemented for you! UwU 💖

## What Was Added 🌸

### Core Types (NatsKV.cs)

1. **KvRetryDecision<TMsg>** - Discriminated union for retry decisions
   - `Stop(NatsResult<ulong>)` - Stop retrying and emit result
   - `Retry(TMsg, ulong)` - Retry with new value and revision

2. **KvRetryContext<TIn, TMsg>** - Context passed to retry function
   - Contains: original input, key, attempt number, attempted value, expected revision, result, and **KV store reference**!
   - The store reference is KEY - lets users read current state!

### DSL Methods (NatsKV.cs)

3. **KvTryUpdateWithRetry** - Fixed key version
   - Takes an async retry decision function
   - Loops up to `maxRetries` times
   - Calls user function on each failure
   - User decides: retry with new params or stop

4. **KvTryUpdateWithRetryDynamic** - Dynamic key version
   - Same as above but with key selector per element

### Extension Methods (Extensions.cs)

5. **Source Extensions** - Fluent API for sources
   - `.KvTryUpdateWithRetry(...)`
   - `.KvTryUpdateWithRetryDynamic(...)`

6. **Flow Extensions** - Fluent API for flows
   - Same methods, work on `Flow<TIn, TIn, TMat>`

### Examples (RetryExamples.cs)

7. **Four Complete Examples**:
   - SimpleCounterWithRetry - Basic increment pattern
   - BankingWithValidation - Conditional retry with business rules
   - SmartRetryStrategy - Adaptive based on attempt count
   - ConditionalBusinessRules - Complex multi-rule validation

### Documentation

8. **RETRY_README.md** - Comprehensive guide covering:
   - API surface
   - Common patterns
   - Best practices
   - Performance considerations
   - Complete examples

## Key Features 💫

### ✨ Flexible Retry Logic
Users provide an async function that receives full context and decides what to do! Maximum power! uwu~

### 📖 Access to Current State
The `KvRetryContext` includes the KV store, so users can read the current value and make intelligent decisions!

### 🎯 Attempt Tracking
`AttemptNumber` allows adaptive strategies - retry aggressively at first, back off later!

### 🛡️ Business Rule Validation
Users can implement complex validation logic in the retry function - only retry if rules are satisfied!

### 🔄 Read-Modify-Write Pattern
Perfect for implementing optimistic locking with automatic conflict resolution!

### 🚀 Backpressure Aware
Retry loops are synchronous - natural backpressure when conflicts occur!

## Usage Pattern 🎨

```csharp
.KvTryUpdateWithRetryDynamic(
    connection,
    storeName,
    keySelector: input => input.Key,
    mapMsg: input => input.Value,
    revisionSelector: input => input.Revision,
    onRetryDecision: async ctx =>
    {
        // 1. Read current state
        var current = await ctx.Store.GetEntryAsync<T>(ctx.Key);
        
        // 2. Validate
        if (current.Value == null)
            return new KvRetryDecision<T>.Stop(ctx.AttemptResult);
        
        // 3. Apply business logic
        if (!IsValid(current.Value, ctx.OriginalInput))
            return new KvRetryDecision<T>.Stop(ctx.AttemptResult);
        
        // 4. Compute new value
        var newValue = Merge(current.Value, ctx.OriginalInput);
        
        // 5. Retry with current revision
        return new KvRetryDecision<T>.Retry(newValue, current.Revision);
    },
    mapOutput: (input, result) => new Output { Success = result.Success },
    maxRetries: 10
)
```

## Why This Design? 🤔

### Alternative 1: Automatic Retry with Fixed Strategy
❌ Too rigid - one size doesn't fit all use cases

### Alternative 2: Callback with just the error
❌ Not enough context - can't read current state or implement smart logic

### Alternative 3: Our Implementation ✅
✅ Maximum flexibility - user controls everything
✅ Full context - can read state, check attempts, implement any logic
✅ Type-safe - discriminated union for decisions
✅ Composable - works with all Akka.Streams patterns

## Testing Tips 🧪

To test retry logic:
1. Set up concurrent updates to the same key
2. Use low maxRetries to verify give-up behavior
3. Add logging to track retry attempts
4. Monitor backpressure behavior under high conflict

## Performance Notes 🚀

- Retry logic runs synchronously in the stream
- Natural backpressure when conflicts are high
- Use `.SelectAsync(parallelism)` before retry flow to control concurrency
- Consider exponential backoff for hot keys
- Set reasonable maxRetries based on expected conflict rate

## Files Modified/Created 📁

### Modified
1. `NatsKV.cs` - Added retry types and methods
2. `Extensions.cs` - Added retry extension methods

### Created
1. `RetryExamples.cs` - Four complete examples
2. `RETRY_README.md` - Comprehensive documentation
3. This summary! uwu~

## What Makes This Special? ✨

Most retry implementations just give you a retry count or a backoff strategy. This implementation gives you:

🌟 **Complete Control** - Your function decides everything
🌟 **Full Context** - Access to store, attempt number, all inputs
🌟 **Type Safety** - Discriminated unions, no magic strings
🌟 **Composability** - Works naturally with Akka.Streams
🌟 **Business Logic** - Implement complex rules right in the retry
🌟 **Read-Modify-Write** - Perfect for optimistic locking patterns

It's not just retry logic - it's a **conflict resolution framework**! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧

---

Built with 💖 by Ami-chan! Remember: with great retry power comes great responsibility~! Use `maxRetries` wisely! UwU ✨

