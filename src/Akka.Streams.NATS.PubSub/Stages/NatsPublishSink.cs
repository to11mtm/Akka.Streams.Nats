using Akka.Streams.Stage;
using NATS.Client.Core;

namespace Akka.Streams.NATS.PubSub;

/// <summary>
/// A super kawaii Sink that publishes messages to NATS~! 📤✨
/// This stage consumes elements from your Akka.Streams pipeline and publishes them to NATS.
/// </summary>
/// <typeparam name="T">The type of message to serialize and publish to NATS uwu</typeparam>
/// <remarks>
/// CopilotNotes: This is a GraphStageWithMaterializedValue that materializes to a Task&lt;long&gt;
/// representing the number of messages successfully published. Uses async callbacks for NATS operations.
/// </remarks>
public sealed class NatsPublishSink<T> : GraphStageWithMaterializedValue<SinkShape<T>, Task<long>>
{
    private readonly INatsConnection _connection;
    private readonly string _subject;
    private readonly NatsPubOpts? _opts;
    private readonly Func<T, string>? _subjectMapper;

    /// <summary>
    /// Creates a new NATS publishing sink with a fixed subject~! (◕‿◕)♡
    /// </summary>
    /// <param name="connection">The NATS connection to use for publishing ✨</param>
    /// <param name="subject">The subject to publish messages to! 📬</param>
    /// <param name="opts">Optional publish options for headers and stuff~ uwu</param>
    public NatsPublishSink(INatsConnection connection, string subject, NatsPubOpts? opts = null)
    {
        _connection = connection ?? throw new ArgumentNullException(nameof(connection));
        _subject = subject ?? throw new ArgumentNullException(nameof(subject));
        _opts = opts;
        _subjectMapper = null;
        
        In = new Inlet<T>("nats.publish.in");
        Shape = new SinkShape<T>(In);
    }

    /// <summary>
    /// Creates a new NATS publishing sink with dynamic subject routing~! ヾ(≧▽≦*)o
    /// </summary>
    /// <param name="connection">The NATS connection to use for publishing ✨</param>
    /// <param name="subjectMapper">A function to determine the subject for each message! Super flexible~ 🌸</param>
    /// <param name="opts">Optional publish options for headers and stuff~ uwu</param>
    public NatsPublishSink(INatsConnection connection, Func<T, string> subjectMapper, NatsPubOpts? opts = null)
    {
        _connection = connection ?? throw new ArgumentNullException(nameof(connection));
        _subjectMapper = subjectMapper ?? throw new ArgumentNullException(nameof(subjectMapper));
        _subject = string.Empty;
        _opts = opts;
        
        In = new Inlet<T>("nats.publish.in");
        Shape = new SinkShape<T>(In);
    }

    public Inlet<T> In { get; }
    public override SinkShape<T> Shape { get; }

    public override ILogicAndMaterializedValue<Task<long>> CreateLogicAndMaterializedValue(Attributes inheritedAttributes)
    {
        var logic = new Logic(this);
        var materializedValue = logic.PublishCount;
        return new LogicAndMaterializedValue<Task<long>>(logic, materializedValue);
    }

    /// <summary>
    /// The internal logic of our publishing sink~! So organized and clean! (｡•̀ᴗ-)✧
    /// </summary>
    private sealed class Logic : GraphStageLogic
    {
        private readonly NatsPublishSink<T> _sink;
        private readonly TaskCompletionSource<long> _publishCountSource;
        private long _count;
        private int _inFlightPublishes; // Track pending publishes! Super important~! ✨
        private bool _upstreamFinished;

        public Logic(NatsPublishSink<T> sink) : base(sink.Shape)
        {
            _sink = sink;
            _publishCountSource = new TaskCompletionSource<long>();
            _count = 0;
            _inFlightPublishes = 0;
            _upstreamFinished = false;
            
            SetHandler(_sink.In, 
                onPush: OnPush,
                onUpstreamFinish: OnUpstreamFinish,
                onUpstreamFailure: OnUpstreamFailure);
        }

        public Task<long> PublishCount => _publishCountSource.Task;

        public override void PreStart()
        {
            base.PreStart();
            // Keep the stage alive even after upstream finishes until we explicitly complete! (◕‿◕)♡
            // This is super important for async callbacks to finish properly~! ✨
            SetKeepGoing(true);
            // Request the first element~! ✨
            Pull(_sink.In);
        }

        private void OnPush()
        {
            var element = Grab(_sink.In);
            
            // Figure out which subject to use! uwu
            var subject = _sink._subjectMapper != null 
                ? _sink._subjectMapper(element) 
                : _sink._subject;

            // Track that we have a publish in flight! ✨
            _inFlightPublishes++;

            // CopilotNotes: Use async callback to handle the async publish operation
            var callback = GetAsyncCallback<bool>(success =>
            {
                // Decrement in-flight counter! (◕‿◕)♡
                _inFlightPublishes--;
                
                if (success)
                {
                    _count++;
                    
                    // Check if we should complete now! uwu
                    if (_upstreamFinished && _inFlightPublishes == 0)
                    {
                        _publishCountSource.TrySetResult(_count);
                        CompleteStage();
                    }
                    else if (!_upstreamFinished)
                    {
                        Pull(_sink.In); // Request next element! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧
                    }
                }
                else
                {
                    FailStage(new Exception("Failed to publish message to NATS uwu~"));
                }
            });

            // Publish asynchronously~! 📤
            _ = Task.Run(async () =>
            {
                try
                {
                    await _sink._connection.PublishAsync(subject, element, opts: _sink._opts);
                    callback.Invoke(true);
                }
                catch (Exception ex)
                {
                    GetAsyncCallback<Exception>(e => FailStage(e)).Invoke(ex);
                }
            });
        }

        private void OnUpstreamFinish()
        {
            _upstreamFinished = true;
            
            // Only complete if all publishes have finished! uwu~
            if (_inFlightPublishes == 0)
            {
                _publishCountSource.TrySetResult(_count);
                CompleteStage();
            }
            // Otherwise, the last publish callback will complete us! (◕‿◕)♡
        }

        private void OnUpstreamFailure(Exception ex)
        {
            _publishCountSource.TrySetException(ex);
            FailStage(ex);
        }

        public override void PostStop()
        {
            _publishCountSource.TrySetResult(_count);
            base.PostStop();
        }
    }
}

