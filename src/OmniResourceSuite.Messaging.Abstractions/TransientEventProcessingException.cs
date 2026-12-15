namespace Infrastructure.Messaging.Abstraction;

/// <summary>
/// Represents a transient event-processing failure that should be retried by the consumer pipeline.
/// </summary>
public class TransientEventProcessingException : Exception
{
    /// <summary>
    /// Initializes a new instance of the <see cref="TransientEventProcessingException"/> class.
    /// </summary>
    /// <param name="message">The error message describing the transient failure.</param>
    public TransientEventProcessingException(string message)
        : base(message)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="TransientEventProcessingException"/> class.
    /// </summary>
    /// <param name="message">The error message describing the transient failure.</param>
    /// <param name="innerException">The underlying exception that caused the transient failure.</param>
    public TransientEventProcessingException(string message, Exception? innerException)
        : base(message, innerException)
    {
    }
}
