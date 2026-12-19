using Akka.Streams.Dsl;
using NATS.Client.Core;

namespace Akka.Streams.Nats.PubSub;

/// <summary>
/// Super kawaii extension methods for fluent NATS PubSub operations~! 📬✨
/// These make it easy to chain NATS operations directly on Sources and Flows! So convenient~! uwu
/// </summary>
/// <remarks>
/// CopilotNotes: These extensions wrap the static NatsDsl methods to provide a more fluent API.
/// Users can now chain like: source.Request(...).PublishFlow(...) instead of nested DSL calls.
/// All parameters match the static DSL methods for consistency! (◕‿◕)♡
/// Note: Publish/PublishDynamic are Sinks (terminal operations) so they're best used via DSL directly.
/// </remarks>
public static class SourceExtensions
{
    #region Request Extensions

    /// <summary>
    /// Performs NATS request/response for each element to a fixed subject~! 🔄✨
    /// </summary>
    /// <typeparam name="TRequest">The type of request to send</typeparam>
    /// <typeparam name="TResponse">The type of response to receive</typeparam>
    /// <typeparam name="TMat">The materialized value type from the source</typeparam>
    /// <param name="source">The source to extend</param>
    /// <param name="connection">NATS connection</param>
    /// <param name="subject">Subject to send requests to (fixed)</param>
    /// <param name="timeout">Optional timeout for each request</param>
    /// <param name="requestOpts">Optional request options</param>
    /// <param name="parallelism">How many requests may be in flight at once. Results keep the input order. With more than one, requests can reach the responders out of order.</param>
    /// <returns>A source that emits responses! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧</returns>
    /// <example>
    /// await Source.From(userIds)
    ///     .Request&lt;int, User&gt;(connection, "users.get", TimeSpan.FromSeconds(3))
    ///     .RunForeach(user => Console.WriteLine(user.Name), materializer);
    /// </example>
    public static Source<TResponse, TMat> Request<TRequest, TResponse, TMat>(
        this Source<TRequest, TMat> source,
        INatsConnection connection,
        string subject,
        TimeSpan? timeout = null,
        NatsSubOpts? requestOpts = null,
        int parallelism = 1)
    {
        return source.Via(NatsDsl.Request<TRequest, TResponse>(
            connection,
            subject,
            timeout,
            requestOpts,
            parallelism));
    }

    /// <summary>
    /// Performs NATS request/response for each element with dynamic subject selection~! 🔄✨
    /// </summary>
    /// <typeparam name="TRequest">The type of request to send</typeparam>
    /// <typeparam name="TResponse">The type of response to receive</typeparam>
    /// <typeparam name="TMat">The materialized value type from the source</typeparam>
    /// <param name="source">The source to extend</param>
    /// <param name="connection">NATS connection</param>
    /// <param name="subjectMapper">Function to select subject per request</param>
    /// <param name="timeout">Optional timeout for each request</param>
    /// <param name="requestOpts">Optional request options</param>
    /// <param name="parallelism">How many requests may be in flight at once. Results keep the input order. With more than one, requests can reach the responders out of order.</param>
    /// <returns>A source that emits responses with dynamic routing! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧</returns>
    /// <example>
    /// await Source.From(requests)
    ///     .RequestDynamic&lt;ServiceRequest, ServiceResponse&gt;(
    ///         connection, 
    ///         req => $"services.{req.ServiceName}")
    ///     .RunForeach(response => Process(response), materializer);
    /// </example>
    public static Source<TResponse, TMat> RequestDynamic<TRequest, TResponse, TMat>(
        this Source<TRequest, TMat> source,
        INatsConnection connection,
        Func<TRequest, string> subjectMapper,
        TimeSpan? timeout = null,
        NatsSubOpts? requestOpts = null,
        int parallelism = 1)
    {
        return source.Via(NatsDsl.RequestDynamic<TRequest, TResponse>(
            connection,
            subjectMapper,
            timeout,
            requestOpts,
            parallelism));
    }

    #endregion

    #region PublishFlow Extensions

    /// <summary>
    /// Publishes to NATS as a side effect while transforming elements to a fixed subject~! 🌸✨
    /// </summary>
    /// <typeparam name="TIn">The type of input elements</typeparam>
    /// <typeparam name="TPublish">The type to publish to NATS</typeparam>
    /// <typeparam name="TOut">The type to emit downstream</typeparam>
    /// <typeparam name="TMat">The materialized value type from the source</typeparam>
    /// <param name="source">The source to extend</param>
    /// <param name="connection">NATS connection</param>
    /// <param name="subject">Subject to publish to (fixed)</param>
    /// <param name="publishMapper">Function to transform input to message</param>
    /// <param name="outputMapper">Function to transform input to output</param>
    /// <param name="opts">Optional publish options</param>
    /// <param name="parallelism">How many publishes may be in flight at once. Results keep the input order. With more than one, messages can reach the server out of order.</param>
    /// <returns>A source that publishes and emits transformed data! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧</returns>
    /// <example>
    /// await Source.From(users)
    ///     .PublishFlow(
    ///         connection,
    ///         "events.user.created",
    ///         user => new UserCreatedEvent(user.Name),
    ///         user => user.Id)
    ///     .RunForeach(id => Console.WriteLine($"Created {id}"), materializer);
    /// </example>
    public static Source<TOut, TMat> PublishFlow<TIn, TPublish, TOut, TMat>(
        this Source<TIn, TMat> source,
        INatsConnection connection,
        string subject,
        Func<TIn, TPublish> publishMapper,
        Func<TIn, TOut> outputMapper,
        NatsPubOpts? opts = null,
        int parallelism = 1)
    {
        return source.Via(NatsDsl.PublishFlow<TIn, TPublish, TOut>(
            connection,
            subject,
            publishMapper,
            outputMapper,
            opts,
            parallelism));
    }

    /// <summary>
    /// Publishes to NATS as a side effect while transforming elements with dynamic subject selection~! 🌸✨
    /// </summary>
    /// <typeparam name="TIn">The type of input elements</typeparam>
    /// <typeparam name="TPublish">The type to publish to NATS</typeparam>
    /// <typeparam name="TOut">The type to emit downstream</typeparam>
    /// <typeparam name="TMat">The materialized value type from the source</typeparam>
    /// <param name="source">The source to extend</param>
    /// <param name="connection">NATS connection</param>
    /// <param name="subjectMapper">Function to select subject per element</param>
    /// <param name="publishMapper">Function to transform input to message</param>
    /// <param name="outputMapper">Function to transform input to output</param>
    /// <param name="opts">Optional publish options</param>
    /// <param name="parallelism">How many publishes may be in flight at once. Results keep the input order. With more than one, messages can reach the server out of order.</param>
    /// <returns>A source that publishes and emits transformed data! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧</returns>
    /// <example>
    /// await Source.From(events)
    ///     .PublishFlowDynamic(
    ///         connection,
    ///         evt => $"events.{evt.Type}",
    ///         evt => evt.Data,
    ///         evt => evt.Id)
    ///     .RunForeach(id => Console.WriteLine($"Published {id}"), materializer);
    /// </example>
    public static Source<TOut, TMat> PublishFlowDynamic<TIn, TPublish, TOut, TMat>(
        this Source<TIn, TMat> source,
        INatsConnection connection,
        Func<TIn, string> subjectMapper,
        Func<TIn, TPublish> publishMapper,
        Func<TIn, TOut> outputMapper,
        NatsPubOpts? opts = null,
        int parallelism = 1)
    {
        return source.Via(NatsDsl.PublishFlowDynamic<TIn, TPublish, TOut>(
            connection,
            subjectMapper,
            publishMapper,
            outputMapper,
            opts,
            parallelism));
    }

    #endregion
}

/// <summary>
/// Super kawaii extension methods for fluent NATS PubSub operations on Flows~! 📬✨
/// </summary>
public static class FlowExtensions
{
    #region Request Extensions

    /// <summary>
    /// Performs NATS request/response for each element to a fixed subject~! 🔄✨
    /// </summary>
    /// <typeparam name="TRequest">The type of request to send</typeparam>
    /// <typeparam name="TResponse">The type of response to receive</typeparam>
    /// <typeparam name="TMat">The materialized value type from the flow</typeparam>
    /// <param name="flow">The flow to extend</param>
    /// <param name="connection">NATS connection</param>
    /// <param name="subject">Subject to send requests to (fixed)</param>
    /// <param name="timeout">Optional timeout for each request</param>
    /// <param name="requestOpts">Optional request options</param>
    /// <param name="parallelism">How many requests may be in flight at once. Results keep the input order. With more than one, requests can reach the responders out of order.</param>
    /// <returns>A flow that transforms requests into responses! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧</returns>
    public static Flow<TRequest, TResponse, TMat> Request<TRequest, TResponse, TMat>(
        this Flow<TRequest, TRequest, TMat> flow,
        INatsConnection connection,
        string subject,
        TimeSpan? timeout = null,
        NatsSubOpts? requestOpts = null,
        int parallelism = 1)
    {
        return flow.ViaMaterialized(NatsDsl.Request<TRequest, TResponse>(
            connection,
            subject,
            timeout,
            requestOpts,
            parallelism), Keep.Left);
    }

    /// <summary>
    /// Performs NATS request/response for each element with dynamic subject selection~! 🔄✨
    /// </summary>
    /// <typeparam name="TRequest">The type of request to send</typeparam>
    /// <typeparam name="TResponse">The type of response to receive</typeparam>
    /// <typeparam name="TMat">The materialized value type from the flow</typeparam>
    /// <param name="flow">The flow to extend</param>
    /// <param name="connection">NATS connection</param>
    /// <param name="subjectMapper">Function to select subject per request</param>
    /// <param name="timeout">Optional timeout for each request</param>
    /// <param name="requestOpts">Optional request options</param>
    /// <param name="parallelism">How many requests may be in flight at once. Results keep the input order. With more than one, requests can reach the responders out of order.</param>
    /// <returns>A flow that transforms requests into responses with dynamic routing! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧</returns>
    public static Flow<TRequest, TResponse, TMat> RequestDynamic<TRequest, TResponse, TMat>(
        this Flow<TRequest, TRequest, TMat> flow,
        INatsConnection connection,
        Func<TRequest, string> subjectMapper,
        TimeSpan? timeout = null,
        NatsSubOpts? requestOpts = null,
        int parallelism = 1)
    {
        return flow.ViaMaterialized(NatsDsl.RequestDynamic<TRequest, TResponse>(
            connection,
            subjectMapper,
            timeout,
            requestOpts,
            parallelism), Keep.Left);
    }

    #endregion

    #region PublishFlow Extensions

    /// <summary>
    /// Publishes to NATS as a side effect while transforming elements to a fixed subject~! 🌸✨
    /// </summary>
    /// <typeparam name="TIn">The type of input elements</typeparam>
    /// <typeparam name="TPublish">The type to publish to NATS</typeparam>
    /// <typeparam name="TOut">The type to emit downstream</typeparam>
    /// <typeparam name="TMat">The materialized value type from the flow</typeparam>
    /// <param name="flow">The flow to extend</param>
    /// <param name="connection">NATS connection</param>
    /// <param name="subject">Subject to publish to (fixed)</param>
    /// <param name="publishMapper">Function to transform input to message</param>
    /// <param name="outputMapper">Function to transform input to output</param>
    /// <param name="opts">Optional publish options</param>
    /// <param name="parallelism">How many publishes may be in flight at once. Results keep the input order. With more than one, messages can reach the server out of order.</param>
    /// <returns>A flow that publishes and emits transformed data! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧</returns>
    public static Flow<TIn, TOut, TMat> PublishFlow<TIn, TOut, TMat, TPublish>(
        this Flow<TIn, TIn, TMat> flow,
        INatsConnection connection,
        string subject,
        Func<TIn, TPublish> publishMapper,
        Func<TIn, TOut> outputMapper,
        NatsPubOpts? opts = null,
        int parallelism = 1)
    {
        return flow.ViaMaterialized(NatsDsl.PublishFlow<TIn, TPublish, TOut>(
            connection,
            subject,
            publishMapper,
            outputMapper,
            opts,
            parallelism), Keep.Left);
    }

    /// <summary>
    /// Publishes to NATS as a side effect while transforming elements with dynamic subject selection~! 🌸✨
    /// </summary>
    /// <typeparam name="TIn">The type of input elements</typeparam>
    /// <typeparam name="TPublish">The type to publish to NATS</typeparam>
    /// <typeparam name="TOut">The type to emit downstream</typeparam>
    /// <typeparam name="TMat">The materialized value type from the flow</typeparam>
    /// <param name="flow">The flow to extend</param>
    /// <param name="connection">NATS connection</param>
    /// <param name="subjectMapper">Function to select subject per element</param>
    /// <param name="publishMapper">Function to transform input to message</param>
    /// <param name="outputMapper">Function to transform input to output</param>
    /// <param name="opts">Optional publish options</param>
    /// <param name="parallelism">How many publishes may be in flight at once. Results keep the input order. With more than one, messages can reach the server out of order.</param>
    /// <returns>A flow that publishes and emits transformed data! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧</returns>
    public static Flow<TIn, TOut, TMat> PublishFlowDynamic<TIn, TOut, TMat, TPublish>(
        this Flow<TIn, TIn, TMat> flow,
        INatsConnection connection,
        Func<TIn, string> subjectMapper,
        Func<TIn, TPublish> publishMapper,
        Func<TIn, TOut> outputMapper,
        NatsPubOpts? opts = null,
        int parallelism = 1)
    {
        return flow.ViaMaterialized(NatsDsl.PublishFlowDynamic<TIn, TPublish, TOut>(
            connection,
            subjectMapper,
            publishMapper,
            outputMapper,
            opts,
            parallelism), Keep.Left);
    }

    #endregion
}

