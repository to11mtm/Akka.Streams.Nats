using System.Runtime.ExceptionServices;
using Akka.Streams.Dsl;

namespace Akka.Streams.Nats
{
    /// <summary>What a source does with a message whose payload cannot be deserialized.</summary>
    public enum UnreadablePayload
    {
        /// <summary>
        /// Fail the stream with the deserialization error, unless the supervision strategy says otherwise.
        /// An unreadable JetStream message is not acknowledged, so the server delivers it again.
        /// </summary>
        Fail,

        /// <summary>
        /// Leave the message out. JetStream consumers also terminate it, so that the server does not deliver it again.
        /// </summary>
        Skip,

        /// <summary>
        /// Emit the message. Its payload is the default value, so check its <c>Error</c> before using it.
        /// </summary>
        Emit
    }
}

namespace Akka.Streams.Nats.Shared
{
    /// <summary>Applies <see cref="UnreadablePayload"/> to a source.</summary>
    public static class UnreadablePayloadExtensions
    {
        /// <summary>Fails on, or leaves out, the elements for which <paramref name="getError"/> returns an error.</summary>
        public static Source<T, TMat> HandleUnreadable<T, TMat>(
            this Source<T, TMat> source,
            UnreadablePayload handling,
            Func<T, Exception?> getError)
        {
            return handling switch
            {
                UnreadablePayload.Fail => source.Select(element =>
                {
                    if (getError(element) is { } error)
                        ExceptionDispatchInfo.Throw(error);

                    return element;
                }),
                UnreadablePayload.Skip => source.Where(element => getError(element) is null),
                UnreadablePayload.Emit => source,
                _ => throw new ArgumentOutOfRangeException(nameof(handling), handling, null)
            };
        }
    }
}
