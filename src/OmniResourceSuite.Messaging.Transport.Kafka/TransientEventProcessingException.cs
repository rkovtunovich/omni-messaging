namespace Infrastructure.Messaging.Kafka;

/// <summary>
/// Compatibility facade for the transport-independent transient event-processing exception.
/// </summary>
[Obsolete("Use Infrastructure.Messaging.Abstraction.TransientEventProcessingException instead.")]
public sealed class TransientEventProcessingException :
    Infrastructure.Messaging.Abstraction.TransientEventProcessingException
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
