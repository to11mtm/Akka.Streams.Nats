using Akka.Streams.Dsl;
using Akka.Streams.NATS.Shared;
using Akka.Util;
using NATS.Client.Core;

namespace Akka.Streams.NATS.PubSub;

/// <summary>
/// Super kawaii DSL helpers for creating NATS sources, sinks, and flows~! ✨
/// Use these static methods to easily integrate NATS with your Akka.Streams pipelines! (◕‿◕)♡
/// </summary>
/// <remarks>
/// CopilotNotes: This is the main entry point for users. Provides a fluent API similar to
/// Akka.Streams.Dsl pattern. All methods return standard Akka.Streams Source/Sink/Flow types.
/// </remarks>
public static class NatsDsl
{
    /// <summary>
    /// Creates a Source that subscribes to NATS messages~! 📬✨
    /// Messages will flow from NATS into your stream! So cool~! uwu
    /// </summary>
    /// <typeparam name="T">The type to deserialize NATS messages into! 🌸</typeparam>
    /// <param name="connection">The NATS connection to use (must be connected!) ✨</param>
    /// <param name="subject">The subject pattern to subscribe to (supports wildcards!) uwu</param>
    /// <param name="queueGroup">Optional queue group for load balancing! Multiple subscribers with the same queue group share messages! 🎯</param>
    /// <param name="opts">Optional subscription options for extra control~! 🎀</param>
    /// <returns>A Source that emits NATS messages! ヾ(≧▽≦*)o</returns>
    /// <example>
    /// // Regular subscription
    /// var source = NatsDsl.Subscribe&lt;MyMessage&gt;(connection, "my.subject.*");
    /// 
    /// // Queue group subscription for load balancing! ✨
    /// var source = NatsDsl.Subscribe&lt;MyMessage&gt;(connection, "work.queue", queueGroup: "workers");
    /// source.RunForeach(msg => Console.WriteLine(msg.Data), materializer);
    /// </example>
    /// <remarks>
    /// CopilotNotes: Uses UnfoldResourceAsync for proper resource lifecycle management.
    /// The subscription is created, messages are pulled, and cleanup happens automatically! ✨
    /// Queue groups enable load balancing - NATS will distribute messages across all subscribers in the group! (◕‿◕)♡
    /// </remarks>
    public static Source<NatsMsg<T>, NotUsed> Subscribe<T>(
        INatsConnection connection,
        string subject,
        string? queueGroup = null,
        NatsSubOpts? opts = null)
    {
        return Source.UnfoldResourceAsync<NatsMsg<T>, INatsSub<T>>(
            // Create: Establish the NATS subscription~! ✨
            create: async () =>
            {
                var subscription = await connection.SubscribeCoreAsync<T>(
                    subject,
                    queueGroup: queueGroup,
                    opts: opts);
                
                return subscription;
            },
            // Read: Pull the next message directly from the channel! (◕‿◕)♡
            read: async subscription =>
            {
                // Try to read from the channel - returns true if a message is available! uwu~
                if (subscription.Msgs.TryRead(out var msg))
                {
                    return Option<NatsMsg<T>>.Create(msg);
                }
                
                // Wait for a message to be available, then read it! ✨
                if (await subscription.Msgs.WaitToReadAsync())
                {
                    if (subscription.Msgs.TryRead(out msg))
                    {
                        return Option<NatsMsg<T>>.Create(msg);
                    }
                }
                
                // Channel is completed, no more messages! (｡•̀ᴗ-)
                return Option<NatsMsg<T>>.None;
            },
            // Close: Clean up the subscription when we're done! 🧹✨
            close: async subscription =>
            {
                await subscription.DisposeAsync();
                return Done.Instance;
            });
    }

    /// <summary>
    /// Creates a Sink that publishes messages to a fixed NATS subject~! 📤✨
    /// Elements flowing into this sink will be published to NATS! uwu
    /// </summary>
    /// <typeparam name="T">The type of messages to publish (will be serialized)! 🌸</typeparam>
    /// <param name="connection">The NATS connection to use for publishing ✨</param>
    /// <param name="subject">The subject to publish all messages to! 📬</param>
    /// <param name="opts">Optional publish options for headers and configuration~! 🎀</param>
    /// <param name="parallelism">How many publishes may be in flight at once. Results keep the input order. With more than one, messages can reach the server out of order.</param>
    /// <returns>A Sink that publishes to NATS and materializes to a count of published messages! (｡•̀ᴗ-)✧</returns>
    /// <example>
    /// var sink = Nats.Publish&lt;MyMessage&gt;(connection, "my.subject");
    /// var count = await Source.Single(new MyMessage()).RunWith(sink, materializer);
    /// Console.WriteLine($"Published {count} messages~!");
    /// </example>
    public static Sink<T, Task<long>> Publish<T>(
        INatsConnection connection,
        string subject,
        NatsPubOpts? opts = null,
        int parallelism = 1)
    {
        return CreatePublishSink(connection, FixedSubject<T>(subject), opts, parallelism);
    }

    /// <summary>
    /// Creates a Sink that publishes messages to dynamic NATS subjects~! 📤✨
    /// The subject for each message is determined by your mapper function! So flexible~! ヾ(≧▽≦*)o
    /// </summary>
    /// <typeparam name="T">The type of messages to publish (will be serialized)! 🌸</typeparam>
    /// <param name="connection">The NATS connection to use for publishing ✨</param>
    /// <param name="subjectMapper">A function that determines the subject for each message! Super useful~! uwu</param>
    /// <param name="opts">Optional publish options for headers and configuration~! 🎀</param>
    /// <param name="parallelism">How many publishes may be in flight at once. Results keep the input order. With more than one, messages can reach the server out of order.</param>
    /// <returns>A Sink that publishes to NATS and materializes to a count of published messages! (｡•̀ᴗ-)✧</returns>
    /// <example>
    /// var sink = Nats.PublishDynamic&lt;MyMessage&gt;(connection, msg => $"events.{msg.Type}");
    /// await Source.Single(new MyMessage { Type = "user.created" }).RunWith(sink, materializer);
    /// </example>
    public static Sink<T, Task<long>> PublishDynamic<T>(
        INatsConnection connection,
        Func<T, string> subjectMapper,
        NatsPubOpts? opts = null,
        int parallelism = 1)
    {
        return CreatePublishSink(connection, subjectMapper, opts, parallelism);
    }

    /// <summary>
    /// Creates a Flow that performs NATS request/response for each element~! 🔄✨
    /// Send requests and get responses back in your stream! Like magic~! (◕‿◕)♡
    /// </summary>
    /// <typeparam name="TRequest">The type of request to send! 📤</typeparam>
    /// <typeparam name="TResponse">The type of response to receive! 📥</typeparam>
    /// <param name="connection">The NATS connection to use ✨</param>
    /// <param name="subject">The subject to send requests to! 📬</param>
    /// <param name="timeout">Optional timeout for each request (defaults to 5 seconds) uwu~</param>
    /// <param name="requestOpts">Optional request options for extra control! 🌸</param>
    /// <param name="parallelism">How many requests may be in flight at once. Results keep the input order. With more than one, requests can reach the responders out of order.</param>
    /// <returns>A Flow that transforms requests into responses via NATS! ヾ(≧▽≦*)o</returns>
    /// <example>
    /// var flow = Nats.Request&lt;GetUserRequest, UserResponse&gt;(connection, "users.get", TimeSpan.FromSeconds(3));
    /// await Source.Single(new GetUserRequest { Id = 123 })
    ///     .Via(flow)
    ///     .RunForeach(response => Console.WriteLine(response.Name), materializer);
    /// </example>
    public static Flow<TRequest, TResponse, NotUsed> Request<TRequest, TResponse>(
        INatsConnection connection,
        string subject,
        TimeSpan? timeout = null,
        NatsSubOpts? requestOpts = null,
        int parallelism = 1)
    {
        return CreateRequestFlow<TRequest, TResponse>(connection, FixedSubject<TRequest>(subject), timeout, requestOpts, parallelism);
    }

    /// <summary>
    /// Creates a Flow that performs NATS request/response with dynamic subject routing~! 🔄✨
    /// The subject for each request is determined by your mapper function! Sugoi~! ヾ(≧▽≦*)o
    /// </summary>
    /// <typeparam name="TRequest">The type of request to send! 📤</typeparam>
    /// <typeparam name="TResponse">The type of response to receive! 📥</typeparam>
    /// <param name="connection">The NATS connection to use ✨</param>
    /// <param name="subjectMapper">A function that determines the subject for each request! 🌸</param>
    /// <param name="timeout">Optional timeout for each request (defaults to 5 seconds) uwu~</param>
    /// <param name="requestOpts">Optional request options for extra control! 🌸</param>
    /// <param name="parallelism">How many requests may be in flight at once. Results keep the input order. With more than one, requests can reach the responders out of order.</param>
    /// <returns>A Flow that transforms requests into responses via NATS! (｡•̀ᴗ-)✧</returns>
    /// <example>
    /// var flow = Nats.RequestDynamic&lt;DynamicRequest, Response&gt;(
    ///     connection, 
    ///     req => $"services.{req.ServiceName}.request");
    /// </example>
    public static Flow<TRequest, TResponse, NotUsed> RequestDynamic<TRequest, TResponse>(
        INatsConnection connection,
        Func<TRequest, string> subjectMapper,
        TimeSpan? timeout = null,
        NatsSubOpts? requestOpts = null,
        int parallelism = 1)
    {
        return CreateRequestFlow<TRequest, TResponse>(connection, subjectMapper, timeout, requestOpts, parallelism);
    }

    /// <summary>
    /// Creates a Flow that publishes to NATS as a side effect while transforming input to output~! 🌸✨
    /// This is perfect for "publish an event AND pass along some result" scenarios! So versatile~! uwu
    /// </summary>
    /// <typeparam name="TIn">The type of input elements! 📥</typeparam>
    /// <typeparam name="TPublish">The type to publish to NATS! 📤</typeparam>
    /// <typeparam name="TOut">The type to emit downstream! 📬</typeparam>
    /// <param name="connection">The NATS connection to use for publishing ✨</param>
    /// <param name="subject">The subject to publish messages to! 📬</param>
    /// <param name="publishMapper">Function to transform input to the message to publish! 🌸</param>
    /// <param name="outputMapper">Function to transform input to the output value! ✨</param>
    /// <param name="opts">Optional publish options for headers and configuration~! 🎀</param>
    /// <param name="parallelism">How many publishes may be in flight at once. Results keep the input order. With more than one, messages can reach the server out of order.</param>
    /// <returns>A Flow that publishes to NATS and outputs transformed data! (｡•̀ᴗ-)✧</returns>
    /// <example>
    /// // Publish user creation event and pass along the user ID
    /// var flow = DSL.PublishFlow&lt;User, UserCreatedEvent, string&gt;(
    ///     connection, 
    ///     "events.users.created",
    ///     user => new UserCreatedEvent { Name = user.Name, Email = user.Email },
    ///     user => user.Id);
    /// 
    /// await Source.Single(newUser)
    ///     .Via(flow)
    ///     .RunForeach(userId => Console.WriteLine($"Published! ID: {userId}"), materializer);
    /// </example>
    public static Flow<TIn, TOut, NotUsed> PublishFlow<TIn, TPublish, TOut>(
        INatsConnection connection,
        string subject,
        Func<TIn, TPublish> publishMapper,
        Func<TIn, TOut> outputMapper,
        NatsPubOpts? opts = null,
        int parallelism = 1)
    {
        return CreatePublishFlow(connection, FixedSubject<TIn>(subject), publishMapper, outputMapper, opts, parallelism);
    }

    /// <summary>
    /// Creates a Flow that publishes to dynamic NATS subjects as a side effect while transforming input to output~! 🌸✨
    /// The subject for each message is determined by your mapper function! Maximum flexibility~! ヾ(≧▽≦*)o
    /// </summary>
    /// <typeparam name="TIn">The type of input elements! 📥</typeparam>
    /// <typeparam name="TPublish">The type to publish to NATS! 📤</typeparam>
    /// <typeparam name="TOut">The type to emit downstream! 📬</typeparam>
    /// <param name="connection">The NATS connection to use for publishing ✨</param>
    /// <param name="subjectMapper">Function to determine the subject for each message! Super useful~! uwu</param>
    /// <param name="publishMapper">Function to transform input to the message to publish! 🌸</param>
    /// <param name="outputMapper">Function to transform input to the output value! ✨</param>
    /// <param name="opts">Optional publish options for headers and configuration~! 🎀</param>
    /// <param name="parallelism">How many requests may be in flight at once. Results keep the input order. With more than one, requests can reach the responders out of order.</param>
    /// <returns>A Flow that publishes to NATS and outputs transformed data! (｡•̀ᴗ-)✧</returns>
    /// <example>
    /// // Publish different event types to different subjects, pass along event IDs
    /// var flow = DSL.PublishFlowDynamic&lt;Event, EventData, Guid&gt;(
    ///     connection,
    ///     evt => $"events.{evt.Type}",
    ///     evt => evt.Data,
    ///     evt => evt.Id);
    /// </example>
    public static Flow<TIn, TOut, NotUsed> PublishFlowDynamic<TIn, TPublish, TOut>(
        INatsConnection connection,
        Func<TIn, string> subjectMapper,
        Func<TIn, TPublish> publishMapper,
        Func<TIn, TOut> outputMapper,
        NatsPubOpts? opts = null,
        int parallelism = 1)
    {
        return CreatePublishFlow(connection, subjectMapper, publishMapper, outputMapper, opts, parallelism);
    }

    private static Func<T, string> FixedSubject<T>(string subject)
    {
        ArgumentNullException.ThrowIfNull(subject);
        return _ => subject;
    }

    private static Flow<TIn, TOut, NotUsed> CreatePublishFlow<TIn, TPublish, TOut>(
        INatsConnection connection,
        Func<TIn, string> subjectMapper,
        Func<TIn, TPublish> publishMapper,
        Func<TIn, TOut> outputMapper,
        NatsPubOpts? opts,
        int parallelism)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(subjectMapper);
        ArgumentNullException.ThrowIfNull(publishMapper);
        ArgumentNullException.ThrowIfNull(outputMapper);

        return AsyncFlow.Create<TIn, TOut>(parallelism, async element =>
        {
            await connection.PublishAsync(subjectMapper(element), publishMapper(element), opts: opts);
            return outputMapper(element);
        });
    }

    private static Sink<T, Task<long>> CreatePublishSink<T>(
        INatsConnection connection,
        Func<T, string> subjectMapper,
        NatsPubOpts? opts,
        int parallelism)
    {
        return CreatePublishFlow(connection, subjectMapper, element => element, _ => NotUsed.Instance, opts, parallelism)
            .ToMaterialized(Sink.Aggregate<NotUsed, long>(0L, (count, _) => count + 1), Keep.Right);
    }

    private static Flow<TRequest, TResponse, NotUsed> CreateRequestFlow<TRequest, TResponse>(
        INatsConnection connection,
        Func<TRequest, string> subjectMapper,
        TimeSpan? timeout,
        NatsSubOpts? requestOpts,
        int parallelism)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(subjectMapper);

        return AsyncFlow.Create<TRequest, TResponse>(parallelism, async request =>
        {
            using var timeoutSource = timeout.HasValue ? new CancellationTokenSource(timeout.Value) : null;
            var response = await connection.RequestAsync<TRequest, TResponse>(
                subjectMapper(request),
                request,
                replyOpts: requestOpts,
                cancellationToken: timeoutSource?.Token ?? CancellationToken.None);
            return response.Data!;
        });
    }
}
