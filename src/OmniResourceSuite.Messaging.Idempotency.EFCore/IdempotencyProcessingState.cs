namespace Infrastructure.Messaging.Idempotency;

public enum IdempotencyProcessingState
{
    InProgress = 0,
    Completed = 1,
    Failed = 2
}
