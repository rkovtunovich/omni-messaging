namespace Infrastructure.Messaging.Outbox;

/// <summary>
/// Configuration options for the outbox persistence and dispatch loop.
/// </summary>
public sealed record OutboxOptions
{
    public bool Enabled { get; init; } = true;

    public bool DispatchEnabled { get; init; } = true;

    public TimeSpan PollInterval { get; init; } = TimeSpan.FromSeconds(5);

    public int BatchSize { get; init; } = 50;

    public int? MaxAttempts { get; init; } = 5;

    public int? MaxTransientAttempts { get; init; }

    public TimeSpan InitialRetryDelay { get; init; } = TimeSpan.FromSeconds(30);

    public TimeSpan MaxRetryDelay { get; init; } = TimeSpan.FromMinutes(5);

    public double RetryBackoffMultiplier { get; init; } = 2;

    public TimeSpan RetryJitter { get; init; } = TimeSpan.FromSeconds(5);

    public TimeSpan InProgressResetAfter { get; init; } = TimeSpan.FromMinutes(5);

    public bool CleanupEnabled { get; init; }

    public TimeSpan DispatchedRetention { get; init; } = TimeSpan.FromDays(90);

    public TimeSpan CleanupInterval { get; init; } = TimeSpan.FromMinutes(10);

    public int CleanupBatchSize { get; init; } = 250;

    public TimeSpan CleanupTimeout { get; init; } = TimeSpan.FromSeconds(30);
}
