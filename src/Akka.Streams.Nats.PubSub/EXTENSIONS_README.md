# PubSub Extension Methods! ✨(ﾉ◕ヮ◕)ﾉ*:・ﾟ✧

Super convenient extension methods for chaining NATS PubSub operations directly on Sources and Flows~! uwu

## Overview 🌸

The extension methods make your code more fluent and readable by allowing you to chain NATS operations:

```csharp
// Traditional DSL style
var requestFlow = NatsDsl.Request<GetUser, User>(connection, "users.get");
var result = await Source.From(requests).Via(requestFlow).RunWith(...);

// Extension method style - more fluent! ✨
var result = await Source.From(requests)
    .Request<GetUser, User>(connection, "users.get")
    .RunWith(...);
```

## Available Extensions 📋

### Source Extensions

- `Request<TRequest, TResponse>` - Perform request/response to a fixed subject
- `RequestDynamic<TRequest, TResponse>` - Perform request/response with dynamic subject selection
- `PublishFlow<TIn, TPublish, TOut>` - Publish as side effect with fixed subject
- `PublishFlowDynamic<TIn, TPublish, TOut>` - Publish as side effect with dynamic subject

### Flow Extensions

- `Request<TRequest, TResponse>` - Perform request/response to a fixed subject
- `RequestDynamic<TRequest, TResponse>` - Perform request/response with dynamic subject selection
- `PublishFlow<TIn, TPublish, TOut>` - Publish as side effect with fixed subject
- `PublishFlowDynamic<TIn, TPublish, TOut>` - Publish as side effect with dynamic subject

## Request Extensions! 🔄✨

### Fixed Subject Request

Perform request/response for each element to a fixed subject:

```csharp
using Akka.Streams.Nats.PubSub;  // Import for extension methods! ✨

public record GetUserRequest(int UserId);
public record UserResponse(int Id, string Name, string Email);

await Source.From(userIds)
    .Select(id => new GetUserRequest(id))
    .Request<GetUserRequest, UserResponse>(
        connection: natsConnection,
        subject: "users.get",
        timeout: TimeSpan.FromSeconds(3))
    .RunForeach(user => 
    {
        Console.WriteLine($"Got user: {user.Name}");
    }, materializer);
```

### Dynamic Subject Request

Route requests to different services based on content~!

```csharp
public record ServiceRequest(string ServiceName, string Data);
public record ServiceResponse(string Result);

await Source.From(requests)
    .RequestDynamic<ServiceRequest, ServiceResponse>(
        connection: natsConnection,
        subjectMapper: req => $"services.{req.ServiceName}.request",
        timeout: TimeSpan.FromSeconds(5))
    .RunForeach(response => 
    {
        Console.WriteLine($"Service response: {response.Result}");
    }, materializer);
```

## PublishFlow Extensions! 🌸✨

Publish as a side effect while transforming elements through your stream!

### Fixed Subject PublishFlow

```csharp
public record Order(string Id, decimal Amount);
public record OrderCreatedEvent(string OrderId, decimal Amount);

await Source.From(orders)
    .PublishFlow(
        connection: natsConnection,
        subject: "events.orders.created",
        publishMapper: order => new OrderCreatedEvent(order.Id, order.Amount),
        outputMapper: order => order.Id)  // Pass along just the ID! ✨
    .RunForeach(orderId => 
    {
        Console.WriteLine($"Order {orderId} created and event published!");
    }, materializer);
```

### Dynamic Subject PublishFlow

Route events to different subjects based on event type~!

```csharp
public record Event(string Type, string Data, Guid Id);
public record EventData(string Data);

await Source.From(events)
    .PublishFlowDynamic(
        connection: natsConnection,
        subjectMapper: evt => $"events.{evt.Type}",  // Dynamic routing! 🗺️
        publishMapper: evt => new EventData(evt.Data),
        outputMapper: evt => evt.Id)
    .RunForeach(eventId => 
    {
        Console.WriteLine($"Event {eventId} published!");
    }, materializer);
```

## Complex Chaining! 🚀

Chain multiple operations together for powerful pipelines~!

```csharp
public record RawRequest(string ServiceName, string Payload);
public record ValidatedRequest(string ServiceName, string Payload);
public record ServiceResponse(string Result);
public record AuditLog(string Service, string Result);

await Source.From(rawRequests)
    .MapAsync(4, async req => 
    {
        // Async validation
        await ValidateAsync(req);
        return new ValidatedRequest(req.ServiceName, req.Payload);
    })
    .RequestDynamic<ValidatedRequest, ServiceResponse>(
        connection: natsConnection,
        subjectMapper: req => $"services.{req.ServiceName}")
    .PublishFlow(  // Publish audit log! ✨
        connection: natsConnection,
        subject: "audit.service.calls",
        publishMapper: response => new AuditLog(response.Service, response.Result),
        outputMapper: response => response.Result)
    .RunForeach(result => 
    {
        Console.WriteLine($"Processed: {result}");
    }, materializer);
```

## Request-Response Pattern! 🔄

Perfect for microservices communication~!

```csharp
public record UserQuery(string Username);
public record UserProfile(string Username, string Email, DateTime CreatedAt);

// Query multiple users in parallel! ✨
var usernames = new[] { "alice", "bob", "charlie" };

var profiles = await Source.From(usernames)
    .Select(name => new UserQuery(name))
    .Request<UserQuery, UserProfile>(
        connection: natsConnection,
        subject: "users.profile.get",
        timeout: TimeSpan.FromSeconds(2))
    .RunWith(Sink.Seq<UserProfile>(), materializer);

foreach (var profile in profiles)
{
    Console.WriteLine($"{profile.Username}: {profile.Email}");
}
```

## Event Publishing with Transformation! 📤

Publish events while passing transformed data downstream:

```csharp
public record UserRegistration(string Email, string Name);
public record UserCreatedEvent(string Email, DateTime CreatedAt);

await Source.From(registrations)
    .PublishFlow(
        connection: natsConnection,
        subject: "events.users.created",
        publishMapper: reg => new UserCreatedEvent(reg.Email, DateTime.UtcNow),
        outputMapper: reg => reg.Email)
    .Grouped(10)  // Batch emails
    .RunForeach(emails => 
    {
        Console.WriteLine($"Published events for {emails.Count} users");
    }, materializer);
```

## Multi-Service Fan-Out! 🌟

Request from multiple services based on message type~!

```csharp
public record MultiServiceRequest(string Type, string Data);
public record MultiServiceResponse(string Service, string Result);

await Source.From(requests)
    .RequestDynamic<MultiServiceRequest, MultiServiceResponse>(
        connection: natsConnection,
        subjectMapper: req => req.Type switch
        {
            "user" => "services.users.query",
            "order" => "services.orders.query",
            "payment" => "services.payments.query",
            _ => "services.default.query"
        },
        timeout: TimeSpan.FromSeconds(3))
    .RunForeach(response => 
    {
        Console.WriteLine($"{response.Service}: {response.Result}");
    }, materializer);
```

## Flow Extensions Example! 🎯

Use extension methods on existing Flows:

```csharp
var validationFlow = Flow.Create<Order>()
    .Where(order => order.Amount > 0)
    .Select(order => order);

await Source.From(orders)
    .Via(validationFlow)
    .PublishFlow(  // Chain directly! ✨
        connection: natsConnection,
        subject: "orders.validated",
        publishMapper: order => order,
        outputMapper: order => order.Id)
    .Request<string, OrderStatus>(  // Then request status!
        connection: natsConnection,
        subject: "orders.status.get")
    .RunForeach(status => 
    {
        Console.WriteLine($"Order status: {status}");
    }, materializer);
```

## Error Handling! (ง •̀_•́)ง

Chain error handling naturally with extension methods:

```csharp
using Akka.Streams.Supervision;

var decider = (Exception ex) => ex switch
{
    TimeoutException => Directive.Resume,  // Skip timeouts
    _ => Directive.Stop
};

await Source.From(requests)
    .Request<UserRequest, UserResponse>(
        connection: natsConnection,
        subject: "users.get",
        timeout: TimeSpan.FromSeconds(1))
    .WithAttributes(ActorAttributes.CreateSupervisionStrategy(decider))
    .RunForeach(user => Process(user), materializer);
```

## When to Use DSL vs Extensions? 🤔

### Use Extension Methods when:
- ✅ Building fluent pipelines with multiple operations
- ✅ You want more readable, chainable code
- ✅ Working with Sources/Flows directly

### Use DSL Static Methods when:
- ✅ Using Sinks (terminal operations) like `Publish` or `PublishDynamic`
- ✅ You need to reuse the same Flow in multiple places
- ✅ Building Flow components to compose later

## Terminal Operations (Use DSL Directly)! 📌

For Sinks, use the DSL methods directly:

```csharp
// Publishing - use DSL.Publish directly ✨
var publishSink = NatsDsl.Publish<Event>(connection, "events");
var count = await Source.From(events)
    .RunWith(publishSink, materializer);

// Dynamic publishing - use DSL.PublishDynamic ✨
var dynamicSink = NatsDsl.PublishDynamic<Event>(
    connection, 
    evt => $"events.{evt.Type}");
var count = await Source.From(events)
    .RunWith(dynamicSink, materializer);
```

## Queue Groups! 🎯✨

Don't forget - the Subscribe method now supports queue groups for load balancing!

```csharp
// Regular subscription - all instances get all messages
var source1 = NatsDsl.Subscribe<WorkItem>(connection, "work.queue");

// Queue group subscription - load balanced across instances! ✨
var source2 = NatsDsl.Subscribe<WorkItem>(
    connection, 
    "work.queue",
    queueGroup: "workers");  // Messages distributed across "workers" group!

// Multiple workers in the same queue group will share the workload! (◕‿◕)♡
```

---

Happy streaming with extension methods, senpai~! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧

