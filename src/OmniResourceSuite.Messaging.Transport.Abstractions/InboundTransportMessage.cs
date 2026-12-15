using System.Collections.ObjectModel;

namespace Infrastructure.Messaging.Transport.Abstractions;

public sealed record InboundTransportMessage(
    string LogicalRoute,
    string SubscriptionKey,
    string DestinationKey,
    TransportDeliveryIdentity DeliveryIdentity,
    IReadOnlyDictionary<string, string?> Headers,
    ReadOnlyMemory<byte> Payload)
{
    public static InboundTransportMessage Create(
        string logicalRoute,
        string subscriptionKey,
        string destinationKey,
        TransportDeliveryIdentity deliveryIdentity,
        IReadOnlyDictionary<string, string?> headers,
        ReadOnlyMemory<byte> payload)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(logicalRoute);
        ArgumentException.ThrowIfNullOrWhiteSpace(subscriptionKey);
        ArgumentException.ThrowIfNullOrWhiteSpace(destinationKey);
        ArgumentNullException.ThrowIfNull(deliveryIdentity);
        ArgumentNullException.ThrowIfNull(headers);

        return new InboundTransportMessage(
            logicalRoute.Trim(),
            subscriptionKey.Trim(),
            destinationKey.Trim(),
            deliveryIdentity,
            new ReadOnlyDictionary<string, string?>(
                new Dictionary<string, string?>(headers, StringComparer.OrdinalIgnoreCase)),
            payload);
    }
}
