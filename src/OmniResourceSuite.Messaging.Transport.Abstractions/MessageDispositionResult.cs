namespace Infrastructure.Messaging.Transport.Abstractions;

public sealed record MessageDispositionResult(
    MessageDisposition Disposition,
    string Outcome,
    TimeSpan? RetryAfter = null,
    Exception? Exception = null,
    string? FailureCategory = null)
{
    public static MessageDispositionResult Complete(string outcome = "completed") =>
        new(MessageDisposition.Complete, outcome);

    public static MessageDispositionResult Retry(
        string outcome,
        TimeSpan retryAfter,
        Exception? exception = null,
        string? failureCategory = null) =>
        new(MessageDisposition.Retry, outcome, retryAfter, exception, failureCategory);

    public static MessageDispositionResult DeadLetter(
        string outcome,
        Exception? exception = null,
        string? failureCategory = null) =>
        new(MessageDisposition.DeadLetter, outcome, Exception: exception, FailureCategory: failureCategory);

    public static MessageDispositionResult Halt(
        string outcome,
        Exception exception,
        string? failureCategory = null) =>
        new(MessageDisposition.Halt, outcome, Exception: exception, FailureCategory: failureCategory);
}
