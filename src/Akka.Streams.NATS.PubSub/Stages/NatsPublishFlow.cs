using Akka.Streams.Stage;
using NATS.Client.Core;

namespace Akka.Streams.NATS.PubSub;

/// <summary>
/// A super kawaii Flow that publishes to NATS as a side effect while transforming input to output~! 🌸✨
/// This lets you publish messages to NATS AND pass transformed data downstream! So versatile~! uwu
/// </summary>
/// <typeparam name="TIn">The type of input elements! 📥</typeparam>
/// <typeparam name="TPublish">The type to publish to NATS! 📤</typeparam>
/// <typeparam name="TOut">The type to emit downstream! 📬</typeparam>
/// <remarks>
/// CopilotNotes: This is a GraphStage that takes input, transforms it to publish to NATS,
/// and also transforms it to output downstream. Both transformations happen on the same input element.
/// The publish happens asynchronously as a side effect while the output flows through.
/// </remarks>
public sealed class NatsPublishFlow<TIn, TPublish, TOut> : GraphStage<FlowShape<TIn, TOut>>
{
    private readonly INatsConnection _connection;
    private readonly string _subject;
    private readonly Func<TIn, TPublish> _publishMapper;
    private readonly Func<TIn, TOut> _outputMapper;
    private readonly NatsPubOpts? _opts;
    private readonly Func<TIn, string>? _subjectMapper;

    /// <summary>
    /// Creates a new NATS publish flow with fixed subject~! (◕‿◕)♡
    /// </summary>
    /// <param name="connection">The NATS connection to use for publishing ✨</param>
    /// <param name="subject">The subject to publish messages to! 📬</param>
    /// <param name="publishMapper">Function to transform input to the message to publish! 🌸</param>
    /// <param name="outputMapper">Function to transform input to the output value! ✨</param>
    /// <param name="opts">Optional publish options for headers and stuff~ uwu</param>
    public NatsPublishFlow(
        INatsConnection connection,
        string subject,
        Func<TIn, TPublish> publishMapper,
        Func<TIn, TOut> outputMapper,
        NatsPubOpts? opts = null)
    {
        _connection = connection ?? throw new ArgumentNullException(nameof(connection));
        _subject = subject ?? throw new ArgumentNullException(nameof(subject));
        _publishMapper = publishMapper ?? throw new ArgumentNullException(nameof(publishMapper));
        _outputMapper = outputMapper ?? throw new ArgumentNullException(nameof(outputMapper));
        _opts = opts;
        _subjectMapper = null;

        In = new Inlet<TIn>("nats.publishflow.in");
        Out = new Outlet<TOut>("nats.publishflow.out");
        Shape = new FlowShape<TIn, TOut>(In, Out);
    }

    /// <summary>
    /// Creates a new NATS publish flow with dynamic subject routing~! ヾ(≧▽≦*)o
    /// </summary>
    /// <param name="connection">The NATS connection to use for publishing ✨</param>
    /// <param name="subjectMapper">Function to determine the subject for each message! Super flexible~ 🌸</param>
    /// <param name="publishMapper">Function to transform input to the message to publish! 🌸</param>
    /// <param name="outputMapper">Function to transform input to the output value! ✨</param>
    /// <param name="opts">Optional publish options for headers and stuff~ uwu</param>
    public NatsPublishFlow(
        INatsConnection connection,
        Func<TIn, string> subjectMapper,
        Func<TIn, TPublish> publishMapper,
        Func<TIn, TOut> outputMapper,
        NatsPubOpts? opts = null)
    {
        _connection = connection ?? throw new ArgumentNullException(nameof(connection));
        _subjectMapper = subjectMapper ?? throw new ArgumentNullException(nameof(subjectMapper));
        _publishMapper = publishMapper ?? throw new ArgumentNullException(nameof(publishMapper));
        _outputMapper = outputMapper ?? throw new ArgumentNullException(nameof(outputMapper));
        _subject = string.Empty;
        _opts = opts;

        In = new Inlet<TIn>("nats.publishflow.in");
        Out = new Outlet<TOut>("nats.publishflow.out");
        Shape = new FlowShape<TIn, TOut>(In, Out);
    }

    public Inlet<TIn> In { get; }
    public Outlet<TOut> Out { get; }
    public override FlowShape<TIn, TOut> Shape { get; }

    protected override GraphStageLogic CreateLogic(Attributes inheritedAttributes) => new Logic(this);

    /// <summary>
    /// The internal logic for our publish-and-transform flow~! So much magic happening! (｡•̀ᴗ-)✧
    /// </summary>
    private sealed class Logic : GraphStageLogic
    {
        private readonly NatsPublishFlow<TIn, TPublish, TOut> _flow;
        private int _inFlightPublishes; // Track pending publish operations! ✨
        private bool _upstreamFinished;

        public Logic(NatsPublishFlow<TIn, TPublish, TOut> flow) : base(flow.Shape)
        {
            _flow = flow;
            _inFlightPublishes = 0;
            _upstreamFinished = false;

            SetHandler(_flow.In,
                onPush: OnPush,
                onUpstreamFinish: OnUpstreamFinish,
                onUpstreamFailure: OnUpstreamFailure);
            SetHandler(_flow.Out, onPull: OnPull);
        }

        public override void PreStart()
        {
            base.PreStart();
            // Keep the stage alive even after upstream finishes until we explicitly complete! (◕‿◕)♡
            // This prevents PostStop from being called while async publishes are in flight~! ✨
            SetKeepGoing(true);
        }

        private void OnPull()
        {
            // Downstream is ready for more! Let's pull from upstream~! ✨
            Pull(_flow.In);
        }

        private void OnPush()
        {
            var element = Grab(_flow.In);

            // Transform for both publish and output~! uwu
            var publishMessage = _flow._publishMapper(element);
            var output = _flow._outputMapper(element);

            // Figure out which subject to use! uwu
            var subject = _flow._subjectMapper != null
                ? _flow._subjectMapper(element)
                : _flow._subject;

            // Track that we have a publish in flight! ✨
            _inFlightPublishes++;

            // CopilotNotes: Use async callback - only push output AFTER publish succeeds! (◕‿◕)♡
            var callback = GetAsyncCallback<TOut>(outputValue =>
            {
                // Decrement in-flight counter! (◕‿◕)♡
                _inFlightPublishes--;

                // Push the output downstream now that publish succeeded! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧
                Push(_flow.Out, outputValue);

                // Check if we should complete now! uwu
                if (_upstreamFinished && _inFlightPublishes == 0)
                {
                    CompleteStage();
                }
            });

            var errorCallback = GetAsyncCallback<Exception>(ex =>
            {
                // Decrement in-flight counter even on error! uwu
                _inFlightPublishes--;
                FailStage(ex);
            });

            // Publish asynchronously, then push output on success~! 📤✨
            _ = Task.Run(async () =>
            {
                try
                {
                    await _flow._connection.PublishAsync(subject, publishMessage, opts: _flow._opts);
                    // Publish succeeded! Now we can emit the output~! (◕‿◕)♡
                    callback.Invoke(output);
                }
                catch (Exception ex)
                {
                    errorCallback.Invoke(ex);
                }
            });
        }

        private void OnUpstreamFinish()
        {
            _upstreamFinished = true;

            // Only complete if all publishes have finished! uwu~
            if (_inFlightPublishes == 0)
            {
                CompleteStage();
            }
            // Otherwise, the last publish callback will complete us! (◕‿◕)♡
        }

        private void OnUpstreamFailure(Exception ex)
        {
            FailStage(ex);
        }
    }
}

