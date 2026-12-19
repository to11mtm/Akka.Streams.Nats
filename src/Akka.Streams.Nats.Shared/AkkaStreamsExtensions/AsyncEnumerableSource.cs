using Akka.Streams.Dsl;
using Akka.Util;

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
    public static Source<T, NotUsed> Create<T>(
        Func<CancellationToken, Task<IAsyncEnumerable<T>>> open,
        CancellationToken cancellationToken = default)
    {
        return Source.UnfoldResourceAsync<T, Reader<T>>(
            create: () => Reader<T>.OpenAsync(open, cancellationToken),
            read: reader => reader.ReadAsync(),
            close: reader => reader.CloseAsync());
    }

    private sealed class Reader<T>
    {
        private readonly IAsyncEnumerator<T> _enumerator;
        private readonly CancellationTokenSource _stop;
        private readonly CancellationToken _userToken;
        private Task _lastRead = Task.CompletedTask;

        private Reader(IAsyncEnumerator<T> enumerator, CancellationTokenSource stop, CancellationToken userToken)
        {
            _enumerator = enumerator;
            _stop = stop;
            _userToken = userToken;
        }

        public static async Task<Reader<T>> OpenAsync(
            Func<CancellationToken, Task<IAsyncEnumerable<T>>> open,
            CancellationToken userToken)
        {
            var stop = CancellationTokenSource.CreateLinkedTokenSource(userToken);
            try
            {
                var items = await open(stop.Token).ConfigureAwait(false);
                return new Reader<T>(items.GetAsyncEnumerator(stop.Token), stop, userToken);
            }
            catch
            {
                stop.Dispose();
                throw;
            }
        }

        public async Task<Option<T>> ReadAsync()
        {
            var read = _enumerator.MoveNextAsync().AsTask();
            _lastRead = read;
            try
            {
                return await read.ConfigureAwait(false)
                    ? Option<T>.Create(_enumerator.Current)
                    : Option<T>.None;
            }
            catch (OperationCanceledException) when (_userToken.IsCancellationRequested)
            {
                return Option<T>.None;
            }
        }

        public async Task<Done> CloseAsync()
        {
            try
            {
                await _stop.CancelAsync().ConfigureAwait(false);

                // The outcome of the last read was already reported, or nobody is left to report it to.
                await _lastRead.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
                await _enumerator.DisposeAsync().ConfigureAwait(false);
            }
            finally
            {
                _stop.Dispose();
            }

            return Done.Instance;
        }
    }
}
