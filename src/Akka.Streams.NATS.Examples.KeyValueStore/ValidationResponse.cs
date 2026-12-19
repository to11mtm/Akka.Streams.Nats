namespace Akka.Streams.NATS.Examples.KeyValueStore;

/// <summary>
/// Mock response from our fake validation API! 🌐✨
/// </summary>
/// <remarks>
/// CopilotNotes: In a real scenario, this would come from an actual HTTP API.
/// For this example, we're keeping it simple! (◕‿◕)♡
/// </remarks>
public class ValidationResponse
{
    /// <summary>
    /// Whether the update should be approved! ✅❌
    /// </summary>
    public bool Approved { get; set; }
    
    /// <summary>
    /// Reason for approval/rejection! 💭
    /// </summary>
    public string Reason { get; set; } = string.Empty;
    
    /// <summary>
    /// Suggested correction if rejected! 🔧
    /// </summary>
    public ProductStatus? SuggestedValue { get; set; }
}