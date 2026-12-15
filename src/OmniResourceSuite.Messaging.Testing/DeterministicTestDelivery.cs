namespace Infrastructure.Messaging.Testing;

public sealed record DeterministicTestDelivery(
    OutboundTransportMessage Message,
    string StableDeliveryKey,
    int DeliveryAttempt);
