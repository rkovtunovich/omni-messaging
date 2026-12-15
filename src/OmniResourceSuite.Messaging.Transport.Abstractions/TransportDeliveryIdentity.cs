namespace Infrastructure.Messaging.Transport.Abstractions;

public sealed record TransportDeliveryIdentity(
    string TransportName,
    string SubscriptionKey,
    string DestinationKey,
    string StableDeliveryKey)
{
    public static TransportDeliveryIdentity Create(
        string transportName,
        string subscriptionKey,
        string destinationKey,
        string stableDeliveryKey)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(transportName);
        ArgumentException.ThrowIfNullOrWhiteSpace(subscriptionKey);
        ArgumentException.ThrowIfNullOrWhiteSpace(destinationKey);
        ArgumentException.ThrowIfNullOrWhiteSpace(stableDeliveryKey);

        return new TransportDeliveryIdentity(
            transportName.Trim(),
            subscriptionKey.Trim(),
            destinationKey.Trim(),
            stableDeliveryKey.Trim());
    }
}
