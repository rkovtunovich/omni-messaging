namespace Infrastructure.Messaging.Kafka;

/// <summary>
/// Captures context about a failed consume attempt for policy decisions.
/// </summary>
/// <param name="ConsumerName">The logical consumer name.</param>
/// <param name="Topic">The topic being consumed.</param>
/// <param name="Partition">The partition identifier.</param>
/// <param name="Offset">The offset identifier.</param>
/// <param name="Failure">The classified failure details.</param>
/// <param name="Exception">The exception that triggered the failure.</param>
/// <param name="Headers">Message headers associated with the payload.</param>
/// <param name="Payload">The raw payload bytes.</param>
/// <param name="Attempt">The current processing attempt.</param>
/// <param name="MaxProcessingAttempts">The maximum attempts allowed.</param>
public sealed record ConsumerFailureContext(
    string ConsumerName,
    string Topic,
    int? Partition,
    long? Offset,
    ConsumerFailure Failure,
    Exception Exception,
    IReadOnlyDictionary<string, string?> Headers,
    ReadOnlyMemory<byte> Payload,
    int Attempt,
    int MaxProcessingAttempts);
