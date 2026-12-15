namespace Infrastructure.Messaging.Abstraction;

/// <summary>
/// Represents a publishing failure that is expected to recover without changing the outbound event.
/// </summary>
public sealed class TransientEventPublishingException : Exception
{
    public TransientEventPublishingException(string message)
        : base(message)
    {
    }

    public TransientEventPublishingException(string message, Exception innerException)
        : base(message, innerException)
    {
    }
}
