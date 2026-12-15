namespace Infrastructure.Messaging.Transport.Abstractions;

public sealed record InboundProcessingPolicy(
    int MaximumAttempts,
    TimeSpan RetryDelay)
{
    public static InboundProcessingPolicy Default { get; } = new(5, TimeSpan.FromSeconds(1));

    public Func<int, TimeSpan>? RetryDelayFactory { get; init; }

    public TimeSpan ResolveRetryDelay(int attempt)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(attempt, 1);

        return RetryDelayFactory?.Invoke(attempt) ?? RetryDelay;
    }
}
