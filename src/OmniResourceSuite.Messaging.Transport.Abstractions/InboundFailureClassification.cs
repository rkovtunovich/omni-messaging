namespace Infrastructure.Messaging.Transport.Abstractions;

public sealed record InboundFailureClassification(
    string Category,
    bool IsRetryable,
    bool MustHalt = false)
{
    public static InboundFailureClassification Retryable(string category) => new(category, true);

    public static InboundFailureClassification DeadLetter(string category) => new(category, false);

    public static InboundFailureClassification Halt(string category) => new(category, false, true);
}
