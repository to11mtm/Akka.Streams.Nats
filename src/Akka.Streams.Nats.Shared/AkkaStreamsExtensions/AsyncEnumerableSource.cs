using Akka.Streams.Dsl;

namespace Akka.Streams.Nats.Shared;

/// <summary>
/// Creates sources from async enumerables that hold a server-side resource, such as a pull request or a watch.
/// </summary>
public static class AsyncEnumerableSource
{
    /// <summary>
    /// Creates a source that enumerates the result of <paramref name="open"/> once per materialization.
    /// </summary>
    /// <remarks>
    /// When the stream stops during a read, the read is cancelled and awaited before the enumerator is disposed.
    /// Disposing during a read is not allowed for compiler-generated enumerators: it throws and leaves the read running.
    /// </remarks>
    /// <param name="open">Opens the enumerable. The token is cancelled when the stream stops.</param>
    /// <param name="cancellationToken">Completes the stream when cancelled.</param>
    public static Source<T, ISourceControl> Create<T>(
        Func<CancellationToken, Task<IAsyncEnumerable<T>>> open,
        CancellationToken cancellationToken = default)
    {
        return Source.FromGraph(new AsyncEnumerableStage<T>(open, cancellationToken));
    }
}
