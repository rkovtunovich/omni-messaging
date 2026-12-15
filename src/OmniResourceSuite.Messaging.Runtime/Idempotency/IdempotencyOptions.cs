namespace Infrastructure.Messaging.Idempotency.Abstractions;

/// <summary>
/// Configuration options for consumer idempotency.
/// </summary>
public sealed record IdempotencyOptions
{
    /// <summary>
    /// Gets a value indicating whether idempotency storage is enabled.
    /// </summary>
    public bool Enabled { get; init; }

    /// <summary>
    /// Gets the scope mode used to derive idempotency tokens.
    /// </summary>
    public IdempotencyScopeMode ScopeMode { get; init; } = IdempotencyScopeMode.Consumer;

    /// <summary>
    /// Gets the duration after which in-progress claims can be taken over.
    /// </summary>
    public TimeSpan InProgressResetAfter { get; init; } = TimeSpan.FromMinutes(5);

    /// <summary>
    /// Gets the retention window for completed or failed idempotency records.
    /// </summary>
    public TimeSpan Retention { get; init; } = TimeSpan.FromDays(30);

    /// <summary>
    /// Gets a value indicating whether cleanup of expired idempotency records is enabled.
    /// </summary>
    public bool CleanupEnabled { get; init; } = true;

    /// <summary>
    /// Gets the batch size used when deleting expired idempotency records.
    /// </summary>
    public int CleanupBatchSize { get; init; } = 250;

    /// <summary>
    /// Gets the delay between cleanup cycles for expired idempotency records.
    /// </summary>
    public TimeSpan CleanupInterval { get; init; } = TimeSpan.FromMinutes(10);
}
