using Akka.Util;

namespace Akka.Streams.Nats.Examples.KeyValueStore;

/// <summary>
/// Super kawaii data model for product status! 🎁✨
/// </summary>
/// <remarks>
/// CopilotNotes: This represents product inventory status that's stored in the KV store.
/// When updated, we'll check with an external API if we should approve the change! uwu~
/// </remarks>
public class ProductStatus
{
    /// <summary>
    /// Product identifier! 🏷️
    /// </summary>
    public required string ProductId { get; set; }
    
    /// <summary>
    /// Current inventory quantity! 📦
    /// </summary>
    public int Quantity { get; set; }
    
    /// <summary>
    /// Product status (available/reserved/sold)! ✨
    /// </summary>
    public required string Status { get; set; }
    
    /// <summary>
    /// Last updated timestamp! ⏰
    /// </summary>
    public DateTime UpdatedAt { get; set; } = DateTime.UtcNow;
}