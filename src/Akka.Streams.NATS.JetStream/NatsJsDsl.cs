using Akka.Streams.Dsl;
using Akka.Streams.NATS.Shared;
using Akka.Util;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;

namespace Akka.Streams.NATS.JetStream;

/// <summary>
/// Super kawaii DSL for NATS JetStream operations with Akka.Streams~! 🚀✨
/// Subscribe to streams and consume messages with full control over acknowledgments! uwu
/// </summary>
/// <remarks>
/// CopilotNotes: This provides Source factories for JetStream subscriptions.
/// Uses UnfoldResourceAsync for proper lifecycle management of consumers.
/// Emits NatsJSMsg by default so consumers can handle acks, metadata, and headers! (◕‿◕)♡
/// </remarks>
public static class JetStream
{
    /// <summary>
    /// Creates a Source that consumes messages from a JetStream consumer~! 🚀✨
    /// Emits NatsJSMsg so you have full control over acknowledgments and metadata! uwu~
    /// </summary>
    /// <typeparam name="T">The type to deserialize message data into! 🌸</typeparam>
    /// <param name="connection">The NATS connection to use (must be connected!) ✨</param>
    /// <param name="stream">The name of the JetStream stream! 📦</param>
    /// <param name="consumer">The name of the consumer! 👤</param>
    /// <param name="serializer">Optional serializer for custom types~! uwu</param>
    /// <param name="opts">Optional consumer consume options! 🎀</param>
    /// <param name="jsOpts">Optional JetStream options! 🌸</param>
    /// <param name="cancellationToken">Optional cancellation token to stop consuming! (◕‿◕)♡</param>
    /// <returns>A Source that emits JetStream messages with full metadata! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧</returns>
    /// <example>
    /// var source = DSL.Consume&lt;OrderEvent&gt;(connection, "ORDERS", "order-processor");
    /// source
    ///   .RunForeach(async msg => {
    ///     ProcessOrder(msg.Data);
    ///     await msg.AckAsync(); // Explicitly acknowledge!
    ///   }, materializer);
    /// </example>
    /// <remarks>
    /// CopilotNotes: Uses UnfoldResourceAsync to manage the consumer lifecycle.
    /// The consumer is created, messages are pulled from the async enumerable, and cleanup happens automatically! ✨
    /// You MUST acknowledge messages yourself using msg.AckAsync() or other ack methods!
    /// </remarks>
    public static Source<NatsJSMsg<T>, NotUsed> Consume<T>(
        INatsConnection connection,
        string stream,
        string consumer,
        INatsDeserialize<T>? serializer = null,
        NatsJSConsumeOpts? opts = null,
        NatsJSOpts? jsOpts = null,
        CancellationToken cancellationToken = default)
    {
        return Source.UnfoldResourceAsync<NatsJSMsg<T>, (INatsJSConsumer, IAsyncEnumerator<NatsJSMsg<T>>)>(
            // Create: Set up the JetStream context and start consuming~! ✨
            create: async () =>
            {
                var js = jsOpts == null 
                    ? new NatsJSOpts(connection.Opts) 
                    : jsOpts;
                
                var jsContext = new NatsJSContext(connection, js);
                
                // Get the consumer instance~! (◕‿◕)♡
                var consumerInstance = await jsContext.GetConsumerAsync(stream, consumer, cancellationToken);
                
                // Start consuming from the consumer~! ✨
                var messages = consumerInstance.ConsumeAsync(serializer, opts, cancellationToken);
                var enumerator = messages.GetAsyncEnumerator(cancellationToken);
                
                return (consumerInstance, enumerator);
            },
            // Read: Pull the next message from the consumer! uwu~
            read: async state =>
            {
                var (_, enumerator) = state;
                
                if (await enumerator.MoveNextAsync())
                {
                    return Option<NatsJSMsg<T>>.Create(enumerator.Current);
                }
                
                return Option<NatsJSMsg<T>>.None;
            },
            // Close: Clean up the consumer! 🧹✨
            close: async state =>
            {
                var (_, enumerator) = state;
                
                await enumerator.DisposeAsync();
                // Consumer doesn't need disposal in NATS.Net v2
                return Done.Instance;
            });
    }

    /// <summary>
    /// Creates a Source that consumes messages from a JetStream stream using an ORDERED consumer~! 🎯✨
    /// Ordered consumers guarantee exactly-once, in-order delivery with automatic ack management! uwu~
    /// </summary>
    /// <typeparam name="T">The type to deserialize message data into! 🌸</typeparam>
    /// <param name="connection">The NATS connection to use (must be connected!) ✨</param>
    /// <param name="stream">The name of the JetStream stream! 📦</param>
    /// <param name="serializer">Optional serializer for custom types~! uwu</param>
    /// <param name="opts">Optional ordered consumer configuration! 🎀</param>
    /// <param name="consumeOpts">Optional consumer consume options! 🎀</param>
    /// <param name="jsOpts">Optional JetStream options! 🌸</param>
    /// <param name="cancellationToken">Optional cancellation token to stop consuming! (◕‿◕)♡</param>
    /// <returns>A Source that emits JetStream messages in order with automatic acks! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧</returns>
    /// <example>
    /// var source = DSL.ConsumeOrdered&lt;OrderEvent&gt;(connection, "ORDERS");
    /// source
    ///   .RunForeach(msg => {
    ///     ProcessOrder(msg.Data);
    ///     // No need to manually ack - ordered consumers handle it automatically! ✨
    ///   }, materializer);
    /// </example>
    /// <remarks>
    /// CopilotNotes: Uses CreateOrderedConsumerAsync which creates an ephemeral consumer with ordering guarantees!
    /// Ordered consumers automatically handle acknowledgments, redelivery on failures, and sequence gaps! (◕‿◕)♡
    /// Perfect for when you NEED messages in exact order and don't want to manage acks yourself! uwu~
    /// The consumer is auto-deleted when the stream completes or errors! 🧹✨
    /// </remarks>
    public static Source<NatsJSMsg<T>, NotUsed> ConsumeOrdered<T>(
        INatsConnection connection,
        string stream,
        INatsDeserialize<T>? serializer = null,
        NatsJSOrderedConsumerOpts? opts = null,
        NatsJSConsumeOpts? consumeOpts = null,
        NatsJSOpts? jsOpts = null,
        CancellationToken cancellationToken = default)
    {
        return Source.UnfoldResourceAsync<NatsJSMsg<T>, (INatsJSConsumer, IAsyncEnumerator<NatsJSMsg<T>>)>(
            // Create: Set up the JetStream context and create an ordered consumer~! ✨
            create: async () =>
            {
                var js = jsOpts == null 
                    ? new NatsJSOpts(connection.Opts) 
                    : jsOpts;
                
                var jsContext = new NatsJSContext(connection, js);
                
                // Create an ordered consumer instance~! (◕‿◕)♡
                var consumerInstance = await jsContext.CreateOrderedConsumerAsync(stream, opts, cancellationToken);
                
                // Start consuming from the ordered consumer~! ✨
                var messages = consumerInstance.ConsumeAsync(serializer, consumeOpts, cancellationToken);
                var enumerator = messages.GetAsyncEnumerator(cancellationToken);
                
                return (consumerInstance, enumerator);
            },
            // Read: Pull the next message from the ordered consumer! uwu~
            read: async state =>
            {
                var (_, enumerator) = state;
                
                if (await enumerator.MoveNextAsync())
                {
                    return Option<NatsJSMsg<T>>.Create(enumerator.Current);
                }
                
                return Option<NatsJSMsg<T>>.None;
            },
            // Close: Clean up the consumer! 🧹✨
            close: async state =>
            {
                var (_, enumerator) = state;
                
                await enumerator.DisposeAsync();
                // Ordered consumer is ephemeral and auto-cleaned by NATS! uwu~
                return Done.Instance;
            });
    }

    /// <summary>
    /// Creates a Source that fetches a specific number of messages from a JetStream consumer~! 📨✨
    /// Perfect for batch processing! Completes when all messages are fetched! uwu~
    /// </summary>
    /// <typeparam name="T">The type to deserialize message data into! 🌸</typeparam>
    /// <param name="connection">The NATS connection to use (must be connected!) ✨</param>
    /// <param name="stream">The name of the JetStream stream! 📦</param>
    /// <param name="consumer">The name of the consumer! 👤</param>
    /// <param name="maxMsgs">Maximum number of messages to fetch! 📊</param>
    /// <param name="serializer">Optional serializer for custom types~! uwu</param>
    /// <param name="opts">Optional fetch options! 🎀</param>
    /// <param name="jsOpts">Optional JetStream options! 🌸</param>
    /// <param name="cancellationToken">Optional cancellation token! (◕‿◕)♡</param>
    /// <returns>A Source that emits up to maxMsgs messages then completes! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧</returns>
    /// <example>
    /// // Fetch and process 100 messages at a time
    /// var source = DSL.Fetch&lt;LogEntry&gt;(connection, "LOGS", "log-processor", 100);
    /// source
    ///   .MapAsync(4, async msg => {
    ///     await ProcessLog(msg.Data);
    ///     await msg.AckAsync();
    ///     return msg;
    ///   })
    ///   .RunWith(Sink.Ignore&lt;NatsJSMsg&lt;LogEntry&gt;&gt;(), materializer);
    /// </example>
    /// <remarks>
    /// CopilotNotes: Uses Fetch instead of Consume for bounded message retrieval.
    /// Great for batch processing patterns where you want to process a specific number of messages! ✨
    /// </remarks>
    public static Source<NatsJSMsg<T>, NotUsed> Fetch<T>(
        INatsConnection connection,
        string stream,
        string consumer,
        int maxMsgs,
        INatsDeserialize<T>? serializer = null,
        NatsJSFetchOpts? opts = null,
        NatsJSOpts? jsOpts = null,
        CancellationToken cancellationToken = default)
    {
        return Source.UnfoldResourceAsync<NatsJSMsg<T>, (INatsJSConsumer, IAsyncEnumerator<NatsJSMsg<T>>)>(
            // Create: Set up the JetStream context and fetch messages~! ✨
            create: async () =>
            {
                var js = jsOpts == null 
                    ? new NatsJSOpts(connection.Opts) 
                    : jsOpts;
                
                var jsContext = new NatsJSContext(connection, js);
                
                // Get the consumer instance~! (◕‿◕)♡
                var consumerInstance = await jsContext.GetConsumerAsync(stream, consumer, cancellationToken);
                
                // Fetch messages from the consumer~! ✨
                var fetchOpts = opts ?? new NatsJSFetchOpts { MaxMsgs = maxMsgs };
                if (fetchOpts.MaxMsgs == 0)
                    fetchOpts = fetchOpts with { MaxMsgs = maxMsgs };
                
                var messages = consumerInstance.FetchAsync(fetchOpts,serializer, cancellationToken);
                var enumerator = messages.GetAsyncEnumerator(cancellationToken);
                
                return (consumerInstance, enumerator);
            },
            // Read: Pull the next message from the fetch! uwu~
            read: async state =>
            {
                var (_, enumerator) = state;
                
                if (await enumerator.MoveNextAsync())
                {
                    return Option<NatsJSMsg<T>>.Create(enumerator.Current);
                }
                
                return Option<NatsJSMsg<T>>.None;
            },
            // Close: Clean up the enumerator! 🧹✨
            close: async state =>
            {
                var (_, enumerator) = state;
                
                await enumerator.DisposeAsync();
                return Done.Instance;
            });
    }

    /// <summary>
    /// Creates a Source that fetches the next available message from a JetStream consumer~! 📬✨
    /// Completes after emitting one message! Perfect for single-message processing! uwu~
    /// </summary>
    /// <typeparam name="T">The type to deserialize message data into! 🌸</typeparam>
    /// <param name="connection">The NATS connection to use (must be connected!) ✨</param>
    /// <param name="stream">The name of the JetStream stream! 📦</param>
    /// <param name="consumer">The name of the consumer! 👤</param>
    /// <param name="serializer">Optional serializer for custom types~! uwu</param>
    /// <param name="opts">Optional next options! 🎀</param>
    /// <param name="jsOpts">Optional JetStream options! 🌸</param>
    /// <param name="cancellationToken">Optional cancellation token! (◕‿◕)♡</param>
    /// <returns>A Source that emits one message then completes! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧</returns>
    /// <example>
    /// // Process messages one at a time with a repeat source
    /// var singleMessageSource = DSL.Next&lt;Command&gt;(connection, "COMMANDS", "cmd-processor");
    /// Source
    ///   .Repeat(singleMessageSource)
    ///   .RunForeach(async msg => {
    ///     await ExecuteCommand(msg.Data);
    ///     await msg.AckAsync();
    ///   }, materializer);
    /// </example>
    /// <remarks>
    /// CopilotNotes: Uses NextAsync for single message retrieval.
    /// Can be combined with Source.Repeat for controlled polling patterns! ✨
    /// </remarks>
    public static Source<NatsJSMsg<T>?, NotUsed> Next<T>(
        INatsConnection connection,
        string stream,
        string consumer,
        INatsDeserialize<T>? serializer = null,
        NatsJSNextOpts? opts = null,
        NatsJSOpts? jsOpts = null,
        CancellationToken cancellationToken = default)
    {
        // Use Task.Run to properly execute the async operation! (◕‿◕)♡
        return Source.FromTask(Task.Run(async () =>
        {
            var js = jsOpts == null 
                ? new NatsJSOpts(connection.Opts) 
                : jsOpts;
            
            var jsContext = new NatsJSContext(connection, js);
            
            // Get the consumer instance~! (◕‿◕)♡
            var consumerInstance = await jsContext.GetConsumerAsync(stream, consumer, cancellationToken);
            
            // Get the next message from the consumer~! ✨
            var msg = await consumerInstance.NextAsync(serializer, opts, cancellationToken);
            return msg;
        }, cancellationToken));
    }

    /// <summary>
    /// Creates a Flow that publishes each input element to a fixed JetStream subject~! 📤✨
    /// Emits a mapped output value after each successful publish! uwu~
    /// </summary>
    /// <typeparam name="TIn">Input element type</typeparam>
    /// <typeparam name="TMsg">Message type to publish to JetStream</typeparam>
    /// <typeparam name="TOut">Output element type</typeparam>
    /// <param name="connection">The NATS connection to use (must be connected!) ✨</param>
    /// <param name="subject">The subject to publish messages to! 📨</param>
    /// <param name="mapMsg">Function to map input elements to messages! 🗺️</param>
    /// <param name="mapOutput">Function to map (input, PubAckResponse) to output! (◕‿◕)♡</param>
    /// <param name="serializer">Optional serializer for custom types~! uwu</param>
    /// <param name="opts">Optional JetStream publish options! 🎀</param>
    /// <param name="jsOpts">Optional JetStream context options! 🌸</param>
    /// <param name="cancellationToken">Optional cancellation token! (◕‿◕)♡</param>
    /// <returns>A Flow that publishes to JetStream and emits mapped outputs! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧</returns>
    /// <example>
    /// var flow = DSL.JsPublish&lt;OrderEvent, OrderEvent, OrderPublished&gt;(
    ///     connection,
    ///     "orders.created",
    ///     mapMsg: order => order,
    ///     mapOutput: (order, ack) => new OrderPublished(order.Id, ack.Seq));
    /// 
    /// Source.From(orders)
    ///   .Via(flow)
    ///   .RunWith(Sink.Ignore&lt;OrderPublished&gt;(), materializer);
    /// </example>
    /// <remarks>
    /// CopilotNotes: Uses FlowWithResourceAsync to manage the JetStream context lifecycle.
    /// The context is created once on stream start, reused for all publishes, and no explicit cleanup needed! ✨
    /// PubAckResponse contains sequence number, stream name, and duplicate detection info! uwu~
    /// </remarks>
    public static Flow<TIn, TOut, NotUsed> JsPublish<TIn, TMsg, TOut>(
        INatsConnection connection,
        string subject,
        Func<TIn, TMsg> mapMsg,
        Func<TIn, PubAckResponse, TOut> mapOutput,
        INatsSerialize<TMsg>? serializer = null,
        NatsJSPubOpts? opts = null,
        NatsJSOpts? jsOpts = null,
        CancellationToken cancellationToken = default)
    {
        return FlowWithResourceAsyncDsl.FlowWithResourceAsync<TIn, TOut, INatsJSContext>(
            // Create: Initialize the JetStream context once when the stream starts! (◕‿◕)✨
            create: async () =>
            {
                var js = jsOpts == null ? new NatsJSOpts(connection.Opts) : jsOpts;
                var jsContext = new NatsJSContext(connection, js);
                await Task.CompletedTask; // JetStream context doesn't need async initialization uwu
                return jsContext;
            },
            // Process: Use the context to publish each element! uwu~
            process: async (jsContext, input) =>
            {
                var message = mapMsg(input);
                var ack = await jsContext.PublishAsync(subject, message, serializer, opts, headers: null, cancellationToken);
                return mapOutput(input, ack);
            },
            // Close: No explicit cleanup needed for INatsJSContext! 🧹
            close: _ => Task.CompletedTask);
    }

    /// <summary>
    /// Creates a Flow that publishes each input element to a dynamically selected JetStream subject~! 📤✨
    /// Subject is determined per element using the subjectSelector function! Maximum flexibility~! uwu~
    /// </summary>
    /// <typeparam name="TIn">Input element type</typeparam>
    /// <typeparam name="TMsg">Message type to publish to JetStream</typeparam>
    /// <typeparam name="TOut">Output element type</typeparam>
    /// <param name="connection">The NATS connection to use (must be connected!) ✨</param>
    /// <param name="subjectSelector">Function to select subject per input element! 🗺️</param>
    /// <param name="mapMsg">Function to map input elements to messages! 🗺️</param>
    /// <param name="mapOutput">Function to map (input, PubAckResponse) to output! (◕‿◕)♡</param>
    /// <param name="serializer">Optional serializer for custom types~! uwu</param>
    /// <param name="opts">Optional JetStream publish options! 🎀</param>
    /// <param name="jsOpts">Optional JetStream context options! 🌸</param>
    /// <param name="cancellationToken">Optional cancellation token! (◕‿◕)♡</param>
    /// <returns>A Flow that publishes to JetStream with dynamic subjects! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧</returns>
    /// <example>
    /// var flow = DSL.JsPublishDynamic&lt;Event, Event, EventPublished&gt;(
    ///     connection,
    ///     subjectSelector: evt => $"events.{evt.Type}",
    ///     mapMsg: evt => evt,
    ///     mapOutput: (evt, ack) => new EventPublished(evt.Id, ack.Seq));
    /// 
    /// Source.From(events)
    ///   .Via(flow)
    ///   .RunWith(Sink.Ignore&lt;EventPublished&gt;(), materializer);
    /// </example>
    /// <remarks>
    /// CopilotNotes: Uses FlowWithResourceAsync to manage the JetStream context lifecycle.
    /// Perfect for routing messages to different subjects based on content! (◕‿◕)♡
    /// </remarks>
    public static Flow<TIn, TOut, NotUsed> JsPublishDynamic<TIn, TMsg, TOut>(
        INatsConnection connection,
        Func<TIn, string> subjectSelector,
        Func<TIn, TMsg> mapMsg,
        Func<TIn, PubAckResponse, TOut> mapOutput,
        INatsSerialize<TMsg>? serializer = null,
        NatsJSPubOpts? opts = null,
        NatsJSOpts? jsOpts = null,
        CancellationToken cancellationToken = default)
    {
        return FlowWithResourceAsyncDsl.FlowWithResourceAsync<TIn, TOut, INatsJSContext>(
            // Create: Initialize the JetStream context once when the stream starts! (◕‿◕)✨
            create: async () =>
            {
                var js = jsOpts == null ? new NatsJSOpts(connection.Opts) : jsOpts;
                var jsContext = new NatsJSContext(connection, js);
                await Task.CompletedTask; // JetStream context doesn't need async initialization uwu
                return jsContext;
            },
            // Process: Use the context to publish each element with dynamic subject! uwu~
            process: async (jsContext, input) =>
            {
                var subject = subjectSelector(input);
                var message = mapMsg(input);
                var ack = await jsContext.PublishAsync(subject, message, serializer, opts, headers: null, cancellationToken);
                return mapOutput(input, ack);
            },
            // Close: No explicit cleanup needed for INatsJSContext! 🧹
            close: _ => Task.CompletedTask);
    }

    /// <summary>
    /// Creates a Sink that publishes each element to a fixed JetStream subject~! 📤✨
    /// Materializes to a Task&lt;long&gt; representing the number of messages published! uwu~
    /// </summary>
    /// <typeparam name="T">The type of elements to publish</typeparam>
    /// <param name="connection">The NATS connection to use (must be connected!) ✨</param>
    /// <param name="subject">The subject to publish messages to! 📨</param>
    /// <param name="serializer">Optional serializer for custom types~! uwu</param>
    /// <param name="opts">Optional JetStream publish options! 🎀</param>
    /// <param name="jsOpts">Optional JetStream context options! 🌸</param>
    /// <param name="cancellationToken">Optional cancellation token! (◕‿◕)♡</param>
    /// <returns>A Sink that publishes to JetStream and materializes to publish count! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧</returns>
    /// <example>
    /// var sink = DSL.JsPublishSink&lt;OrderEvent&gt;(
    ///     connection,
    ///     "orders.created",
    ///     serializer: NatsJsonSerializer&lt;OrderEvent&gt;.Default);
    /// 
    /// var count = await Source.From(orders)
    ///   .RunWith(sink, materializer);
    /// Console.WriteLine($"Published {count} orders!");
    /// </example>
    /// <remarks>
    /// CopilotNotes: Creates a JetStream context once and reuses it for all publishes.
    /// Materializes to the count of successfully published messages! ✨
    /// </remarks>
    public static Sink<T, Task<long>> JsPublishSink<T>(
        INatsConnection connection,
        string subject,
        INatsSerialize<T>? serializer = null,
        NatsJSPubOpts? opts = null,
        NatsJSOpts? jsOpts = null,
        CancellationToken cancellationToken = default)
    {
        // Use the Flow with a Sink.Aggregate to count published messages! (◕‿◕)✨
        return JsPublish<T, T, PubAckResponse>(
            connection,
            subject,
            mapMsg: msg => msg,
            mapOutput: (_, ack) => ack,
            serializer,
            opts,
            jsOpts,
            cancellationToken
        ).ToMaterialized(Sink.Aggregate<PubAckResponse, long>(0L, (count, _) => count + 1), Keep.Right);
    }

    /// <summary>
    /// Creates a Sink that publishes each element to a dynamically selected JetStream subject~! 📤✨
    /// Subject is determined per element using the subjectSelector function! uwu~
    /// </summary>
    /// <typeparam name="T">The type of elements to publish</typeparam>
    /// <param name="connection">The NATS connection to use (must be connected!) ✨</param>
    /// <param name="subjectSelector">Function to select subject per element! 🗺️</param>
    /// <param name="serializer">Optional serializer for custom types~! uwu</param>
    /// <param name="opts">Optional JetStream publish options! 🎀</param>
    /// <param name="jsOpts">Optional JetStream context options! 🌸</param>
    /// <param name="cancellationToken">Optional cancellation token! (◕‿◕)♡</param>
    /// <returns>A Sink that publishes to dynamic JetStream subjects! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧</returns>
    /// <example>
    /// var sink = DSL.JsPublishSinkDynamic&lt;Event&gt;(
    ///     connection,
    ///     subjectSelector: evt => $"events.{evt.Type}",
    ///     serializer: NatsJsonSerializer&lt;Event&gt;.Default);
    /// 
    /// var count = await Source.From(events)
    ///   .RunWith(sink, materializer);
    /// Console.WriteLine($"Published {count} events!");
    /// </example>
    /// <remarks>
    /// CopilotNotes: Perfect for routing messages to different subjects based on content!
    /// Uses the dynamic flow internally and counts successful publishes! (◕‿◕)♡
    /// </remarks>
    public static Sink<T, Task<long>> JsPublishSinkDynamic<T>(
        INatsConnection connection,
        Func<T, string> subjectSelector,
        INatsSerialize<T>? serializer = null,
        NatsJSPubOpts? opts = null,
        NatsJSOpts? jsOpts = null,
        CancellationToken cancellationToken = default)
    {
        // Use the dynamic Flow with a Sink.Aggregate to count published messages! (◕‿◕)✨
        return JsPublishDynamic<T, T, PubAckResponse>(
            connection,
            subjectSelector,
            mapMsg: msg => msg,
            mapOutput: (_, ack) => ack,
            serializer,
            opts,
            jsOpts,
            cancellationToken
        ).ToMaterialized(Sink.Aggregate<PubAckResponse, long>(0L, (count, _) => count + 1), Keep.Right);
    }
}