namespace Infrastructure.Messaging.Kafka;

public readonly record struct ConsumerFailure(ConsumerFailureCategory Category, bool IsTransient);
