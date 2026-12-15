namespace Infrastructure.Messaging.Transport.Abstractions;

[Flags]
public enum TransportCapability
{
    None = 0,
    AtLeastOnceDelivery = 1 << 0,
    CompetingConsumers = 1 << 1,
    FanOut = 1 << 2,
    PerKeyOrdering = 1 << 3,
    DeadLetter = 1 << 4,
    DelayedRedelivery = 1 << 5,
    RestartStableDeliveryIdentity = 1 << 6,
    TransactionalPublish = 1 << 7,
    Retention = 1 << 8,
    Compaction = 1 << 9
}
