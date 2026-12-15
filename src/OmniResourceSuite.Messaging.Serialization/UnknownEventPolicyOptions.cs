namespace Infrastructure.Messaging.Serialization;

/// <summary>
/// Options that control how unknown schema events are handled.
/// </summary>
/// <remarks>
/// Use <see cref="UnknownEventHandlingMode.DeadLetter"/> to forward unknown events to a DLQ for later
/// inspection. Use <see cref="UnknownEventHandlingMode.LogAndSkip"/> only when downstream consumers can
/// safely ignore unknown schemas and operational teams monitor the warning logs.
/// </remarks>
public sealed record UnknownEventPolicyOptions
{
    /// <summary>
    /// Handling mode to apply when the schema identifier or version is not recognized.
    /// </summary>
    public UnknownEventHandlingMode Mode { get; init; } = UnknownEventHandlingMode.DeadLetter;

    /// <summary>
    /// Whether to include the raw payload bytes on the dead-letter record.
    /// </summary>
    /// <remarks>
    /// Enabling this preserves full diagnostics but increases DLQ size and traffic, especially for large payloads.
    /// Disable when payloads exceed DLQ size limits or when a blob pointer is supplied instead.
    /// </remarks>
    public bool IncludeRawBytes { get; init; } = true;
}
