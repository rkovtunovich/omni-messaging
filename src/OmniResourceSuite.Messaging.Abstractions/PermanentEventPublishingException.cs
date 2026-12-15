namespace Infrastructure.Messaging.Abstraction;

/// <summary>
/// Represents a publishing failure that should not be retried for the same outbound event.
/// </summary>
public class PermanentEventPublishingException : Exception
{
    public PermanentEventPublishingException(string message)
        : base(message)
    {
    }

    public PermanentEventPublishingException(string message, Exception innerException)
        : base(message, innerException)
    {
    }
}
