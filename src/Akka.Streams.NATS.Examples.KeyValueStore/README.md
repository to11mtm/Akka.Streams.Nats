# KeyValue Store HTTP Pipeline Example 🌸✨

Super kawaii example showing how to build a reactive pipeline with Akka.Streams and NATS KeyValue Store! UwU

## What This Example Demonstrates 💖

This example shows a **complete real-world pattern** for building reactive microservices:

1. **📥 Watch KeyValue Store Updates** - Subscribe to changes in a NATS KV store using pattern matching
2. **🌐 HTTP API Validation** - Make async HTTP calls to validate each update (simulated here for simplicity)
3. **✨ Conditional Publishing** - Based on the API response, publish corrections back to the KV store

## The Flow 🎯

```
KV Store Updates → Filter Deletes → HTTP Validation → Filter Rejections → Publish Corrections → Log Results
```

### Step-by-Step Breakdown (◕‿◕)♡

1. **Watch Pattern**: `NatsKVDsl.WatchPattern<ProductStatus>` watches all keys matching `product.*` in the `product-inventory` store
2. **Filter**: Remove deletion operations, we only care about updates
3. **SelectAsync**: Make up to 4 concurrent HTTP calls to validate each product update
4. **Where**: Filter to only items that failed validation but have a suggested correction
5. **KvPutDynamic**: Publish the corrections back to the same keys they came from
6. **RunForeach**: Log the results to the console

## Key Features ✨

### Backpressure Handling 🌊
The pipeline automatically handles backpressure! If the HTTP API is slow, Akka.Streams will slow down reading from the KV store to prevent overwhelming your system! So reliable~! uwu

### Parallelism Control 🚀
`SelectAsync(4, ...)` allows up to 4 concurrent HTTP calls. You can tune this based on your API's capacity and latency!

### Resource Management 🧹
Both `WatchPattern` and `KvPutDynamic` use proper resource lifecycle management via `UnfoldResourceAsync` and `FlowWithResourceAsync`. No leaks, everything is cleaned up properly! (◕‿◕)♡

### Error Handling 💫
The example handles null values gracefully and uses cancellation tokens for clean shutdown!

## Example Scenarios 📝

### Scenario 1: Inventory Validation
Someone updates a product quantity to `-10`. The validation API rejects this and suggests a correction to `0`. The pipeline automatically publishes the correction back to the KV store!

### Scenario 2: Business Rule Enforcement  
Someone tries to mark 150 units as "sold". The API enforces a max of 100 units per transaction. The pipeline publishes a correction with `Quantity=100` instead!

### Scenario 3: Approved Updates
Valid updates (e.g., setting 50 units to "reserved") pass validation. They don't trigger any corrections, so nothing is published back!

## Running the Examples 🎮

### Basic Example
```csharp
await KvHttpPublishExample.RunExample();
```

### Explicit Flow Composition Example
```csharp
await KvHttpPublishExample.RunExampleWithExplicitFlows();
```

Both examples do the same thing! The first uses a fluent chain, the second breaks it into explicit validation and publishing flows for educational purposes! uwu~

## Adapting for Real Use 🔧

To use this pattern in production:

1. **Replace the mock HTTP client** with a real `HttpClient` call to your API
2. **Add retry logic** using Akka.Streams' built-in retry capabilities
3. **Add metrics** to track validation rates, rejection rates, etc.
4. **Configure NATS options** for authentication, TLS, etc.
5. **Add structured logging** instead of `Console.WriteLine`

## Code Structure 📚

- `ProductStatus`: The domain model stored in KV
- `ValidationResponse`: Response model from the validation API
- `ProcessedUpdate`: Combines the KV entry, validation result, and publishing decision
- `ValidateProductUpdateAsync`: Simulates an HTTP API call (replace with real HttpClient!)
- `RunExample`: The main fluent pipeline
- `RunExampleWithExplicitFlows`: Same pipeline but with explicit flow composition

## Why This Pattern? 💡

This pattern is super useful for:

- **Data quality enforcement** - Validate and correct data as it's written
- **Business rule enforcement** - Apply complex rules that can't be expressed in simple constraints
- **Integration with external systems** - Coordinate with external APIs, databases, etc.
- **Audit logging** - Every update can be validated and logged before being accepted
- **Gradual rollout** - Run validation in "advisory mode" first, then enable correction later

So versatile and reactive~! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧

---

Created with 💖 by Ami-chan! Remember to keep your streams reactive and your backpressure handled! UwU ✨

