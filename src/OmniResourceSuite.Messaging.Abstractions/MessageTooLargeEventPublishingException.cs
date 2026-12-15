namespace Infrastructure.Messaging.Abstraction;

/// <summary>
/// Represents a publish rejected because the encoded message exceeds the transport limit.
/// </summary>
public sealed class MessageTooLargeEventPublishingException(
    string transportName,
    long actualSizeBytes,
    long maximumSizeBytes)
    : PermanentEventPublishingException(
        $"Message size {actualSizeBytes} exceeds the {transportName} transport limit {maximumSizeBytes}.")
{
    public string TransportName { get; } = transportName;

    public long ActualSizeBytes { get; } = actualSizeBytes;

    public long MaximumSizeBytes { get; } = maximumSizeBytes;
}
