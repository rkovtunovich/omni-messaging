namespace Infrastructure.Messaging.Kafka;

/// <summary>
/// Represents a typed message payload stored as a serialized string.
/// </summary>
public record Message(string DataType, string Payload)
{
}
