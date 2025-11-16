using Akka.Streams.Stage;
using NATS.Client.Core;

namespace Akka.Streams.NATS.PubSub;

/// <summary>
/// A magical Flow stage that handles NATS request/response patterns~! 🌟
/// Send a request and get the response back, all within your stream! So kawaii~! ✨
/// </summary>
/// <typeparam name="TRequest">The type of request to send uwu</typeparam>
/// <typeparam name="TResponse">The type of response to expect back! 📬</typeparam>
/// <remarks>
/// CopilotNotes: This is a GraphStage that transforms requests into responses using NATS
/// request/reply pattern. Each incoming element triggers a request and emits the response.
/// Failures are propagated downstream as stage failures.
/// </remarks>
public sealed class NatsRequestFlow<TRequest, TResponse> : GraphStage<FlowShape<TRequest, TResponse>>
{
    private readonly INatsConnection _connection;
    private readonly string _subject;
    private readonly NatsSubOpts? _requestOpts;
    private readonly TimeSpan? _timeout;
    private readonly Func<TRequest, string>? _subjectMapper;

    /// <summary>
    /// Creates a new NATS request/response flow with a fixed subject~! (◕‿◕)♡
    /// </summary>
    /// <param name="connection">The NATS connection to use ✨</param>
    /// <param name="subject">The subject to send requests to! 📤</param>
    /// <param name="timeout">Optional timeout for requests (default is 5 seconds) uwu~</param>
    /// <param name="requestOpts">Optional request options for extra control! 🌸</param>
    public NatsRequestFlow(
        INatsConnection connection, 
        string subject, 
        TimeSpan? timeout = null,
        NatsSubOpts? requestOpts = null)
    {
        _connection = connection ?? throw new ArgumentNullException(nameof(connection));
        _subject = subject ?? throw new ArgumentNullException(nameof(subject));
        _timeout = timeout;
        _requestOpts = requestOpts;
        _subjectMapper = null;
        
        In = new Inlet<TRequest>("nats.request.in");
        Out = new Outlet<TResponse>("nats.request.out");
        Shape = new FlowShape<TRequest, TResponse>(In, Out);
    }

    /// <summary>
    /// Creates a new NATS request/response flow with dynamic subject routing~! ヾ(≧▽≦*)o
    /// </summary>
    /// <param name="connection">The NATS connection to use ✨</param>
    /// <param name="subjectMapper">A function to determine the subject for each request! Flexible~! 🌸</param>
    /// <param name="timeout">Optional timeout for requests (default is 5 seconds) uwu~</param>
    /// <param name="requestOpts">Optional request options for extra control! 🌸</param>
    public NatsRequestFlow(
        INatsConnection connection,
        Func<TRequest, string> subjectMapper,
        TimeSpan? timeout = null,
        NatsSubOpts? requestOpts = null)
    {
        _connection = connection ?? throw new ArgumentNullException(nameof(connection));
        _subjectMapper = subjectMapper ?? throw new ArgumentNullException(nameof(subjectMapper));
        _subject = string.Empty;
        _timeout = timeout;
        _requestOpts = requestOpts;
        
        In = new Inlet<TRequest>("nats.request.in");
        Out = new Outlet<TResponse>("nats.request.out");
        Shape = new FlowShape<TRequest, TResponse>(In, Out);
    }

    public Inlet<TRequest> In { get; }
    public Outlet<TResponse> Out { get; }
    public override FlowShape<TRequest, TResponse> Shape { get; }

    protected override GraphStageLogic CreateLogic(Attributes inheritedAttributes) => new Logic(this);

    /// <summary>
    /// The internal logic for our request/response flow! So much async magic~! (｡•̀ᴗ-)✧
    /// </summary>
    private sealed class Logic : GraphStageLogic
    {
        private readonly NatsRequestFlow<TRequest, TResponse> _flow;
        private int _inFlightRequests; // Track pending request/response operations! ✨
        private bool _upstreamFinished;

        public Logic(NatsRequestFlow<TRequest, TResponse> flow) : base(flow.Shape)
        {
            _flow = flow;
            _inFlightRequests = 0;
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
            // This prevents PostStop from being called while async requests are in flight~! ✨
            SetKeepGoing(true);
        }

        private void OnPull()
        {
            // Downstream is ready for more! Let's pull from upstream~! ✨
            Pull(_flow.In);
        }

        private void OnPush()
        {
            var request = Grab(_flow.In);
            
            // Figure out which subject to use! uwu
            var subject = _flow._subjectMapper != null 
                ? _flow._subjectMapper(request) 
                : _flow._subject;

            // Track that we have a request in flight! ✨
            _inFlightRequests++;

            // CopilotNotes: Use async callback to handle the async request/response
            var callback = GetAsyncCallback<NatsMsg<TResponse>>(response =>
            {
                // Decrement in-flight counter! (◕‿◕)♡
                _inFlightRequests--;
                
                // Got the response! Push it downstream~! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧
                Push(_flow.Out, response.Data!);
                
                // Check if we should complete now! uwu
                if (_upstreamFinished && _inFlightRequests == 0)
                {
                    CompleteStage();
                }
            });

            var errorCallback = GetAsyncCallback<Exception>(ex =>
            {
                // Decrement in-flight counter even on error! (◕‿◕)
                _inFlightRequests--;
                FailStage(ex);
            });

            // Send the request asynchronously~! 📤📥
            _ = Task.Run(async () =>
            {
                try
                {
                    var response = await _flow._connection.RequestAsync<TRequest, TResponse>(
                        subject,
                        request,
                        replyOpts: _flow._requestOpts,
                        cancellationToken: _flow._timeout.HasValue 
                            ? new CancellationTokenSource(_flow._timeout.Value).Token 
                            : default);
                    
                    callback.Invoke(response);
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
            
            // Only complete if all requests have finished! uwu~
            if (_inFlightRequests == 0)
            {
                CompleteStage();
            }
            // Otherwise, the last request callback will complete us! (◕‿◕)♡
        }

        private void OnUpstreamFailure(Exception ex)
        {
            FailStage(ex);
        }
    }
}

