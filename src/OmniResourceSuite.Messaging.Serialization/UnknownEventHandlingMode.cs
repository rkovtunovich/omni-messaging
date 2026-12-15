namespace Infrastructure.Messaging.Serialization;

/// <summary>
/// Specifies how unknown events should be handled when they cannot be deserialized
/// using the expected schema.
/// </summary>
public enum UnknownEventHandlingMode
{
    /// <summary>
    /// Sends the event to a dead-letter destination so it can be inspected or replayed
    /// later without losing data.
    /// </summary>
    DeadLetter,

    /// <summary>
    /// Emits a warning and skips further processing, useful when consumers can tolerate
    /// unknown messages without interrupting the pipeline.
    /// </summary>
    LogAndSkip
}
