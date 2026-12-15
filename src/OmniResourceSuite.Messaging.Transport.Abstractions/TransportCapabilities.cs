namespace Infrastructure.Messaging.Transport.Abstractions;

public sealed record TransportCapabilities(
    TransportCapability Supported,
    long MaximumMessageSizeBytes,
    TimeSpan? ReplayWindow = null,
    TimeSpan? Retention = null)
{
    public bool Supports(TransportCapability required) => (Supported & required) == required;
}
