namespace Infrastructure.Messaging.Kafka;

internal static class KafkaRetryDelay
{
    private const double MaximumSeconds = 30;

    public static TimeSpan Calculate(int attempt)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(attempt, 1);

        var exponential = Math.Min(MaximumSeconds, Math.Pow(2, attempt - 1));
        var jitterFactor = 0.5 + Random.Shared.NextDouble();
        var delaySeconds = Math.Min(MaximumSeconds, exponential * jitterFactor);

        return TimeSpan.FromSeconds(delaySeconds);
    }
}
