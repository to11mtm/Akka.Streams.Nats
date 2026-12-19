using Akka.Streams.Stage;
using Akka.Streams.Supervision;

namespace Akka.Streams.Nats.Shared;

internal sealed class AsyncEnumerableStage<T> : GraphStageWithMaterializedValue<SourceShape<T>, ISourceControl>
{
    private readonly Func<CancellationToken, Task<IAsyncEnumerable<T>>> _open;
    private readonly CancellationToken _cancellationToken;
    private readonly Outlet<T> _out = new("AsyncEnumerable.out");

    public AsyncEnumerableStage(
        Func<CancellationToken, Task<IAsyncEnumerable<T>>> open,
        CancellationToken cancellationToken)
    {
        _open = open;
        _cancellationToken = cancellationToken;
        Shape = new SourceShape<T>(_out);
    }

    public override SourceShape<T> Shape { get; }

    public override ILogicAndMaterializedValue<ISourceControl> CreateLogicAndMaterializedValue(
        Attributes inheritedAttributes)
    {
        var control = new SourceControl(_cancellationToken);
        return new LogicAndMaterializedValue<ISourceControl>(new Logic(this, control, inheritedAttributes), control);
    }

    private static async Task DisposeEnumeratorAsync(Task<IAsyncEnumerator<T>> opening)
    {
        await ((Task)opening).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        if (opening.IsCompletedSuccessfully)
            await opening.Result.DisposeAsync().ConfigureAwait(false);
    }

    private sealed class SourceControl : ISourceControl
    {
        private readonly CancellationTokenSource _stop;
        private readonly TaskCompletionSource _stopped = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public SourceControl(CancellationToken cancellationToken)
        {
            _stop = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            Token = _stop.Token;
        }

        // Read once, because the property of a disposed token source throws.
        public CancellationToken Token { get; }

        public Task Stopped => _stopped.Task;

        public async Task StopAsync()
        {
            try
            {
                await _stop.CancelAsync().ConfigureAwait(false);
            }
            catch (ObjectDisposedException)
            {
                // Already stopped.
            }

            await Stopped.ConfigureAwait(false);
        }

        public async Task<TResult> DrainAsync<TResult>(Task<TResult> streamCompletion)
        {
            var stopping = StopAsync();
            var result = await streamCompletion.ConfigureAwait(false);
            await stopping.ConfigureAwait(false);
            return result;
        }

        public async Task CloseAsync(Task lastRead, Task<IAsyncEnumerator<T>> opening)
        {
            try
            {
                await _stop.CancelAsync().ConfigureAwait(false);

                // An enumerator must not be disposed while it is reading.
                await lastRead.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
                await DisposeEnumeratorAsync(opening).ConfigureAwait(false);
                _stop.Dispose();
                _stopped.TrySetResult();
            }
            catch (Exception ex)
            {
                _stopped.TrySetException(ex);
            }
        }
    }

    private sealed class Logic : GraphStageLogic
    {
        private enum Outcome { Element, End, OpenFailed, ReadFailed }

        private readonly record struct ReadResult(Outcome Outcome, T Element, Exception? Error);

        private readonly AsyncEnumerableStage<T> _stage;
        private readonly SourceControl _control;
        private readonly Decider _decider;
        private readonly Action<ReadResult> _onRead;
        private Task<IAsyncEnumerator<T>> _opening = null!;
        private Task _lastRead = Task.CompletedTask;
        private bool _reading;

        public Logic(AsyncEnumerableStage<T> stage, SourceControl control, Attributes inheritedAttributes)
            : base(stage.Shape)
        {
            _stage = stage;
            _control = control;
            _decider = inheritedAttributes.GetAttribute<ActorAttributes.SupervisionStrategy>(null)?.Decider
                       ?? Deciders.StoppingDecider;
            _onRead = GetAsyncCallback<ReadResult>(OnRead);

            SetHandler(stage._out, onPull: Read);
        }

        public override void PreStart()
        {
            _opening = OpenAsync();

            // Without demand there is no read that would notice the stop.
            var onStop = GetAsyncCallback(() =>
            {
                if (!_reading)
                    CompleteStage();
            });
            _control.Token.Register(onStop);
        }

        public override void PostStop() => _ = _control.CloseAsync(_lastRead, _opening);

        private async Task<IAsyncEnumerator<T>> OpenAsync()
        {
            var elements = await _stage._open(_control.Token).ConfigureAwait(false);
            return elements.GetAsyncEnumerator(_control.Token);
        }

        private async Task<IAsyncEnumerator<T>> ReopenAsync(Task<IAsyncEnumerator<T>> previous)
        {
            await DisposeEnumeratorAsync(previous).ConfigureAwait(false);
            return await OpenAsync().ConfigureAwait(false);
        }

        private void Read()
        {
            _reading = true;
            _lastRead = ReadAsync(_opening);
        }

        private async Task ReadAsync(Task<IAsyncEnumerator<T>> opening)
        {
            ReadResult result;
            try
            {
                var enumerator = await opening.ConfigureAwait(false);
                result = await enumerator.MoveNextAsync().ConfigureAwait(false)
                    ? new ReadResult(Outcome.Element, enumerator.Current, null)
                    : new ReadResult(Outcome.End, default!, null);
            }
            catch (Exception ex)
            {
                var outcome = opening.IsCompletedSuccessfully ? Outcome.ReadFailed : Outcome.OpenFailed;
                result = new ReadResult(outcome, default!, ex);
            }

            _onRead(result);
        }

        private void OnRead(ReadResult result)
        {
            _reading = false;
            switch (result.Outcome)
            {
                case Outcome.Element:
                    Push(_stage._out, result.Element);
                    if (_control.Token.IsCancellationRequested)
                        CompleteStage();
                    break;

                case Outcome.End:
                case var _ when result.Error is OperationCanceledException && _control.Token.IsCancellationRequested:
                    CompleteStage();
                    break;

                // A failed enumerator cannot continue, so resuming needs a new one, just like restarting.
                case Outcome.ReadFailed when _decider(result.Error!) != Directive.Stop:
                    _opening = ReopenAsync(_opening);
                    Read();
                    break;

                // Includes every failure to open: trying again at once would most likely fail the same way, forever.
                default:
                    FailStage(result.Error!);
                    break;
            }
        }
    }
}
