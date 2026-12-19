using NATS.Client.KeyValueStore;

namespace Akka.Streams.NATS.Examples.KeyValueStore;

/// <summary>
/// The result of processing a KV update through our pipeline! 🌸
/// </summary>
/// <remarks>
/// CopilotNotes: This bundles the original entry, validation response, and decision together.
/// Makes it easy to track what happened at each stage! uwu~
/// </remarks>
public class ProcessedUpdate
{
    /// <summary>
    /// Original KV entry that triggered the pipeline! 📝
    /// </summary>
    public required NatsKVEntry<ProductStatus> OriginalEntry { get; set; }
    
    /// <summary>
    /// Response from our validation API! 🌐
    /// </summary>
    public required ValidationResponse ValidationResult { get; set; }
    
    /// <summary>
    /// Whether we decided to publish an update! 🎯
    /// </summary>
    public bool ShouldPublish { get; set; }
}