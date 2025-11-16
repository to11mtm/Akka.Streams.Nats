namespace Akka.Streams.Nats.Tests;

/// <summary>
/// Kawaii test helper classes for our NATS tests~! ✨
/// These make testing easier and avoid serialization issues with tuples uwu~
/// </summary>

/// <summary>
/// A message with dynamic routing information! 🌸
/// </summary>
public class RoutedMessage
{
    public string Subject { get; set; } = string.Empty;
    public string Data { get; set; } = string.Empty;
}

/// <summary>
/// A request with dynamic service routing! ✨
/// </summary>
public class ServiceRequest
{
    public string Service { get; set; } = string.Empty;
    public string Data { get; set; } = string.Empty;
}

/// <summary>
/// User data for PublishFlow tests~! 🌸
/// </summary>
public class UserData
{
    public string Id { get; set; } = string.Empty;
    public string Name { get; set; } = string.Empty;
    public string Email { get; set; } = string.Empty;
}

/// <summary>
/// User event published to NATS~! ✨
/// </summary>
public class UserEvent
{
    public string Name { get; set; } = string.Empty;
    public string Email { get; set; } = string.Empty;
}

/// <summary>
/// Log message with level for routing tests~! 📝
/// </summary>
public class LogMessage
{
    public string Level { get; set; } = string.Empty;
    public string Message { get; set; } = string.Empty;
}


