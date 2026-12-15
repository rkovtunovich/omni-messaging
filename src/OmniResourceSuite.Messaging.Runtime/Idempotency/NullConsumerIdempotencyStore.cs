namespace Infrastructure.Messaging.Idempotency.Abstractions;

/// <summary>
/// No-op idempotency store used when idempotency is disabled.
/// </summary>
public sealed class NullConsumerIdempotencyStore : IConsumerIdempotencyStore
{
    /// <inheritdoc />
    public Task<IdempotencyClaim> TryClaimAsync(
        IdempotencyToken token,
        string ownerId,
        IdempotencyOptions options,
        CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(token);
        ArgumentException.ThrowIfNullOrWhiteSpace(ownerId);
        ArgumentNullException.ThrowIfNull(options);

        return Task.FromResult(new IdempotencyClaim(IdempotencyClaimStatus.Proceed, null, 0));
    }

    /// <inheritdoc />
    public Task MarkCompletedAsync(Guid _, string __, CancellationToken ___) => Task.CompletedTask;

    /// <inheritdoc />
    public Task MarkFailedAsync(Guid _, string __, string ___, CancellationToken ____) => Task.CompletedTask;
}
