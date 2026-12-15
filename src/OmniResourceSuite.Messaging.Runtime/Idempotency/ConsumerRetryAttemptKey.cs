namespace Infrastructure.Messaging.Idempotency.Abstractions;

/// <summary>
/// Identifies one transport delivery whose retry budget must survive process restarts and redelivery.
/// </summary>
public sealed record ConsumerRetryAttemptKey(
    string TransportName,
    string SubscriptionKey,
    string DestinationKey,
    string StableDeliveryKey);
