# Quick Start Guide 🚀✨

Super quick guide to running the KeyValue HTTP Pipeline example! UwU

## Prerequisites 💫

1. **NATS Server** running locally on default port (4222)
2. **.NET 8.0 SDK** installed
3. **JetStream enabled** on your NATS server

## Run NATS with Docker 🐳

```bash
docker run -p 4222:4222 -p 8222:8222 nats:latest -js
```

The `-js` flag enables JetStream which is required for KeyValue stores! uwu~

## Build and Run 🎮

```bash
cd Akka.Streams.Nats.Examples.KeyValueStore
dotnet build
```

## Use the Examples in Your Code ✨

```csharp
using Akka.Streams.Nats.Examples.KeyValueStore;

// Run the basic example
await KvHttpPublishExample.RunExample();

// Or run the explicit flows version
await KvHttpPublishExample.RunExampleWithExplicitFlows();
```

## Testing It Out 🧪

While the example is running, you can use the NATS CLI to publish updates and watch the pipeline react:

```bash
# Install NATS CLI if you don't have it
# https://github.com/nats-io/natscli

# Create the KV bucket
nats kv add product-inventory

# Publish a valid update
nats kv put product-inventory product.123 '{"ProductId":"123","Quantity":50,"Status":"available"}'

# Publish an invalid update (negative quantity)
nats kv put product-inventory product.456 '{"ProductId":"456","Quantity":-10,"Status":"available"}'

# Watch the pipeline automatically publish a correction! ✨
```

## What You'll See 👀

When you publish the invalid update, the pipeline will:

1. **Receive** the update from the KV store
2. **Validate** it via the simulated API
3. **Detect** the invalid negative quantity
4. **Publish** a corrected version with `Quantity=0`
5. **Log** the correction to the console

Super reactive~! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧

## Stopping the Example 🛑

Press any key in the console to gracefully stop the pipeline! The cancellation token will be triggered and all resources will be cleaned up properly! uwu~

---

Need more details? Check out the full [README.md](README.md)! 💖

