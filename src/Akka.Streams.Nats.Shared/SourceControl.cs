namespace Akka.Streams.Nats;

/// <summary>Stops a running source from outside the stream.</summary>
public interface ISourceControl
{
    /// <summary>Completes when the source has stopped and released its server-side resources.</summary>
    Task Stopped { get; }

    /// <summary>
    /// Stops taking messages from the server and completes the source. Messages that are already in the stream are
    /// processed to the end.
    /// </summary>
    /// <returns>A task that completes together with <see cref="Stopped"/>.</returns>
    Task StopAsync();

    /// <summary>Stops the source, waits until the rest of the stream has finished, and returns its result.</summary>
    /// <param name="streamCompletion">The materialized value of the sink.</param>
    Task<T> DrainAsync<T>(Task<T> streamCompletion);
}

/// <summary>
/// Combines the control of a source with the completion of the stream.
/// Pass <see cref="DrainingControl.Create{T}"/> to <c>ToMaterialized</c> to get one.
/// </summary>
public sealed class DrainingControl<T>(ISourceControl control, Task<T> streamCompletion)
{
    /// <summary>The control of the source.</summary>
    public ISourceControl Control { get; } = control;

    /// <summary>The materialized value of the sink.</summary>
    public Task<T> StreamCompletion { get; } = streamCompletion;

    /// <summary>Stops the source, waits until the rest of the stream has finished, and returns its result.</summary>
    public Task<T> DrainAsync() => Control.DrainAsync(StreamCompletion);
}

/// <summary>Creates <see cref="DrainingControl{T}"/> instances.</summary>
public static class DrainingControl
{
    /// <summary>Combines the two materialized values.</summary>
    public static DrainingControl<T> Create<T>(ISourceControl control, Task<T> streamCompletion) =>
        new(control, streamCompletion);
}
