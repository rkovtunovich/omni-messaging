namespace Infrastructure.Messaging.Outbox;

public enum OutboxMessageState
{
    Pending = 0,
    Dispatched = 1,
    Failed = 2,
    InProgress = 3
}
