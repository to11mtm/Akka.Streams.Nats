using Akka.Annotations;
using Akka.Streams.Dsl;
using Akka.Streams.Implementation.Stages;
using Akka.Streams.Stage;
using Akka.Streams.Supervision;
using Akka.Util;
using Akka.Util.Internal;

namespace Akka.Streams.Nats.Shared;

/// <summary>Creates flows that own a resource, such as a connection.</summary>
public class FlowWithResourceAsyncDsl
{
    /// <summary>
    /// Creates a flow that processes its elements one at a time with a resource that lives as long as the stream.
    /// </summary>
    /// <remarks>
    /// When processing fails, the supervision strategy can stop the stream, skip the element, or restart the
    /// resource.
    /// </remarks>
    /// <param name="create">Creates the resource when the stream starts.</param>
    /// <param name="process">Processes an element with the resource.</param>
    /// <param name="close">Closes the resource when the stream stops.</param>
    public static Flow<TIn, TOut, NotUsed> FlowWithResourceAsync<TIn, TOut, TResource>(
        Func<Task<TResource>> create,
        Func<TResource, TIn, Task<TOut>> process,
        Func<TResource, Task> close)
    {
        return Flow.FromGraph(new FlowWithResourceAsyncStage<TIn, TOut, TResource>(create, process, close));
    }
}

/// <summary>The stage behind <see cref="FlowWithResourceAsyncDsl"/>.</summary>
[InternalApi]
public sealed class FlowWithResourceAsyncStage<TIn, TOut, TResource> : GraphStage<FlowShape<TIn, TOut>>
{
    #region Logic

    private sealed class Logic : GraphStageLogic
    {
        private readonly FlowWithResourceAsyncStage<TIn, TOut, TResource> _stage;
        private readonly Lazy<Decider> _decider;
        private readonly Lazy<IAsyncCallback<Try<TResource>>> _createdCallback;
        private Option<TResource> _resource = Option<TResource>.None;
        private int _inFlightProcessing; // Track pending async processing operations.
        private bool _upstreamFinished;

        public Logic(FlowWithResourceAsyncStage<TIn, TOut, TResource> stage, Attributes inheritedAttributes)
            : base(stage.Shape)
        {
            _stage = stage;
            _inFlightProcessing = 0;
            _upstreamFinished = false;

            // Initialize supervision decider lazily
            _decider = new Lazy<Decider>(() =>
            {
                var strategy = inheritedAttributes.GetAttribute<ActorAttributes.SupervisionStrategy>(null);
                return strategy != null ? strategy.Decider : Deciders.StoppingDecider;
            });

            // Callback for when resource creation completes
            _createdCallback = new Lazy<IAsyncCallback<Try<TResource>>>(() =>
                GetTypedAsyncCallback<Try<TResource>>(result =>
                {
                    if (result.IsSuccess)
                    {
                        _resource = result.Success.Value;
                        // If we have demand and input is available, pull from upstream
                        if (!HasBeenPulled(_stage.In) && IsAvailable(_stage.Out))
                        {
                            Pull(_stage.In);
                        }
                    }
                    else
                    {
                        FailStage(result.Failure.Value);
                    }
                }));

            SetHandler(_stage.In,
                onPush: () =>
                {
                    // Got an element from upstream.
                    if (_resource.HasValue)
                    {
                        var input = Grab(_stage.In);
                        ProcessElement(input);
                    }
                    else
                    {
                        // Resource not ready yet - this shouldn't happen because we only pull when ready
                        // But handle it gracefully by failing the stage
                        FailStage(new InvalidOperationException("Received element before resource was created"));
                    }
                },
                onUpstreamFinish: () =>
                {
                    // Upstream completed. Mark it and complete only if no pending operations
                    _upstreamFinished = true;

                    // Only complete if all async processing has finished.
                    if (_inFlightProcessing == 0)
                    {
                        CompleteStage();
                    }
                    // Otherwise, the last processing callback will complete us.
                },
                onUpstreamFailure: ex =>
                {
                    // Upstream failed. Propagate it
                    FailStage(ex);
                });

            SetHandler(_stage.Out,
                onPull: () =>
                {
                    // Downstream wants data. Pull from upstream if resource is ready
                    if (_resource.HasValue && !HasBeenPulled(_stage.In))
                    {
                        Pull(_stage.In);
                    }
                    // If resource isn't ready yet, we'll pull once it's created
                });
        }

        private IAsyncCallback<Try<TResource>> CreatedCallback => _createdCallback.Value;

        private void ProcessElement(TIn input)
        {
            if (!_resource.HasValue)
            {
                FailStage(new InvalidOperationException("Cannot process element without resource"));
                return;
            }

            var resource = _resource.Value;

            // Track that we have processing in flight.
            _inFlightProcessing++;

            try
            {
                // Process the element with the resource asynchronously.
                _stage._process(resource, input).OnComplete(GetAsyncCallback<Try<TOut>>(result =>
                {
                    // Decrement in-flight counter.
                    _inFlightProcessing--;

                    if (result.IsSuccess)
                    {
                        // Push the processed result downstream.
                        Push(_stage.Out, result.Success.Value);

                        // Check if we should complete now.
                        if (_upstreamFinished && _inFlightProcessing == 0)
                        {
                            CompleteStage();
                        }
                    }
                    else
                    {
                        // Error during processing. Handle according to supervision strategy
                        HandleError(result.Failure.Value);
                    }
                }));
            }
            catch (Exception ex)
            {
                // Synchronous error during process invocation - decrement counter.
                _inFlightProcessing--;
                HandleError(ex);
            }
        }

        private void HandleError(Exception ex)
        {
            var directive = _decider.Value(ex);

            // Nothing is left to resume or restart for, and pulling the closed inlet would throw.
            if (directive != Directive.Stop && _upstreamFinished && _inFlightProcessing == 0)
            {
                CompleteStage();
                return;
            }

            switch (directive)
            {
                case Directive.Stop:
                    // Stop the stream on error
                    FailStage(ex);
                    break;

                case Directive.Restart:
                    // Restart the resource.
                    try
                    {
                        RestartResource();
                    }
                    catch (Exception restartEx)
                    {
                        FailStage(restartEx);
                    }
                    break;

                case Directive.Resume:
                    // Skip this element and continue.
                    if (!HasBeenPulled(_stage.In) && IsAvailable(_stage.Out))
                    {
                        Pull(_stage.In);
                    }
                    break;

                default:
                    throw new ArgumentOutOfRangeException(nameof(ex), "Unknown supervision directive");
            }
        }

        private void CreateResource()
        {
            _stage._create().OnComplete(GetAsyncCallback<Try<TResource>>(resource =>
            {
                async Task InvokeCallback()
                {
                    try
                    {
                        await CreatedCallback.InvokeWithFeedback(resource);
                    }
                    catch (StreamDetachedException)
                    {
                        // Stream stopped before resource callback - cleanup if needed
                        if (resource.IsSuccess)
                        {
#pragma warning disable CS4014 // Fire-and-forget cleanup is intentional
                            _stage._close(resource.Success.Value);
#pragma warning restore CS4014
                        }
                    }
                }

                _ = InvokeCallback();
            }));
        }

        private void RestartResource()
        {
            if (_resource.HasValue)
            {
                var oldResource = _resource.Value;
                _resource = Option<TResource>.None;

                // Close the old resource before creating a new one
                _stage._close(oldResource).OnComplete(GetAsyncCallback<Try<Done>>(done =>
                {
                    if (done.IsSuccess) CreateResource();
                    else FailStage(done.Failure.Value);
                }));
            }
            else
            {
                CreateResource();
            }
        }

        public override void PreStart()
        {
            // Keep the stage alive even after upstream finishes until we explicitly complete.
            // This prevents PostStop from being called while async processing is in flight.
            SetKeepGoing(true);

            // Create the resource when the stage starts.
            CreateResource();
        }

        public override void PostStop()
        {
            // Clean up the resource when the stage stops.
            if (_resource.HasValue)
            {
#pragma warning disable CS4014 // Fire-and-forget cleanup is intentional for PostStop
                _stage._close(_resource.Value);
#pragma warning restore CS4014
            }
        }
    }

    #endregion

    private readonly Func<Task<TResource>> _create;
    private readonly Func<TResource, TIn, Task<TOut>> _process;
    private readonly Func<TResource, Task> _close;

    /// <summary>The stage behind <see cref="FlowWithResourceAsyncDsl"/>.</summary>
    /// <param name="create">Creates the resource when the stream starts.</param>
    /// <param name="process">Processes an element with the resource.</param>
    /// <param name="close">Closes the resource when the stream stops.</param>
    public FlowWithResourceAsyncStage(
        Func<Task<TResource>> create,
        Func<TResource, TIn, Task<TOut>> process,
        Func<TResource, Task> close)
    {
        _create = create ?? throw new ArgumentNullException(nameof(create));
        _process = process ?? throw new ArgumentNullException(nameof(process));
        _close = close ?? throw new ArgumentNullException(nameof(close));

        In = new Inlet<TIn>("FlowWithResourceAsync.in");
        Out = new Outlet<TOut>("FlowWithResourceAsync.out");
        Shape = new FlowShape<TIn, TOut>(In, Out);
    }

    public Inlet<TIn> In { get; }

    public Outlet<TOut> Out { get; }

    public override FlowShape<TIn, TOut> Shape { get; }

    protected override Attributes InitialAttributes => DefaultAttributes.UnfoldResourceSourceAsync;

    protected override GraphStageLogic CreateLogic(Attributes inheritedAttributes)
        => new Logic(this, inheritedAttributes);

    public override string ToString() => "FlowWithResourceAsync";
}

