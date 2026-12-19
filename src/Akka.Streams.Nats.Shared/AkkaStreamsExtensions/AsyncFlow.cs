using System.Runtime.ExceptionServices;
using Akka.Streams.Dsl;
using Akka.Util;

namespace Akka.Streams.NATS.Shared;

/// <summary>
/// Creates flows that run an async operation for each element and emit the results in order.
/// </summary>
public static class AsyncFlow
{
    /// <remarks>
    /// Plain <c>SelectAsync</c> reports a task that has already faulted as an <see cref="AggregateException"/>, and one
    /// that faults later as the original exception. Here the stream and its supervision decider always get the original.
    /// </remarks>
    /// <param name="parallelism">How many operations may run at the same time.</param>
    /// <param name="process">The operation.</param>
    public static Flow<TIn, TOut, NotUsed> Create<TIn, TOut>(int parallelism, Func<TIn, Task<TOut>> process)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(parallelism);

        return Flow.Create<TIn>()
            .SelectAsync(parallelism, async element =>
            {
                try
                {
                    return new Try<TOut>(await process(element).ConfigureAwait(false));
                }
                catch (Exception ex)
                {
                    return new Try<TOut>(ex);
                }
            })
            .Select(result =>
            {
                if (!result.IsSuccess)
                    ExceptionDispatchInfo.Throw(result.Failure.Value);

                return result.Success.Value;
            });
    }
}
