namespace Infrastructure.Messaging.Serialization;

/// <summary>
/// Categorizes the reason an event was routed to the dead-letter queue.
/// </summary>
public enum DeadLetterReasonCategory
{
    /// <summary>
    /// The event schema could not be resolved or is not recognized by the service.
    /// </summary>
    UnknownSchema = 0,

    /// <summary>
    /// The event payload could not be decoded or deserialized using the expected format.
    /// </summary>
    DecodeFailed = 1,

    /// <summary>
    /// The event failed validation against business or contract rules after decoding.
    /// </summary>
    ValidationFailed = 2,

    /// <summary>
    /// The downstream event handler threw or signaled failure after successful validation.
    /// </summary>
    HandlerFailed = 3,

    /// <summary>
    /// Infrastructure transient failures (e.g., broker/network) that were not recoverable within retry limits.
    /// </summary>
    TransientInfrastructure = 4,

    /// <summary>
    /// The resolved codec/content-type combination is not supported for the topic or schema.
    /// </summary>
    CodecMismatch = 5
}
