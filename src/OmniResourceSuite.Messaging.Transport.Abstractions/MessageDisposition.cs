namespace Infrastructure.Messaging.Transport.Abstractions;

public enum MessageDisposition
{
    Complete,
    Retry,
    DeadLetter,
    Halt
}
