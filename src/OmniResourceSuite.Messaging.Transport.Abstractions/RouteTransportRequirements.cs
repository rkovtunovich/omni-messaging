namespace Infrastructure.Messaging.Transport.Abstractions;

public sealed record RouteTransportRequirements(
    TransportCapability Required,
    long MaximumMessageSizeBytes,
    TimeSpan? MinimumReplayWindow = null,
    TimeSpan? MinimumRetention = null)
{
    public static RouteTransportRequirements None { get; } = new(
        TransportCapability.None,
        long.MaxValue);

    public static RouteTransportRequirements Standard { get; } = new(
        TransportCapability.AtLeastOnceDelivery
        | TransportCapability.RestartStableDeliveryIdentity,
        1_000_000);
}
