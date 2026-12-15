namespace Infrastructure.Messaging.Kafka;

public enum ConsumerFailureAction
{
    Retry,
    DeadLetter,
    Halt
}
