using System.Collections.Concurrent;

namespace Infrastructure.Messaging.Idempotency.Abstractions;

/// <summary>
/// Process-local retry-attempt store for tests and explicit local-only scenarios.
/// </summary>
public sealed class InMemoryConsumerRetryAttemptStore(TimeProvider? timeProvider = null) : IConsumerRetryAttemptStore
{
    private readonly ConcurrentDictionary<ConsumerRetryAttemptKey, ConsumerRetryAttempt> _attempts = new();
    private readonly TimeProvider _timeProvider = timeProvider ?? TimeProvider.System;

    /// <inheritdoc />
    public Task<ConsumerRetryAttempt> IncrementAsync(
        ConsumerRetryAttemptKey key,
        ConsumerRetryAttemptMetadata metadata,
        CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(key);
        ArgumentNullException.ThrowIfNull(metadata);
        ValidateKey(key);
        ArgumentException.ThrowIfNullOrWhiteSpace(metadata.ConsumerName);

        ct.ThrowIfCancellationRequested();

        var now = _timeProvider.GetUtcNow();
        var attempt = _attempts.AddOrUpdate(
            key,
            _ => new ConsumerRetryAttempt(1, now, now),
            (_, existing) => existing with
            {
                Attempt = existing.Attempt + 1,
                LastSeenAtUtc = now
            });

        return Task.FromResult(attempt);
    }

    /// <inheritdoc />
    public Task<bool> ClearAsync(ConsumerRetryAttemptKey key, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(key);
        ValidateKey(key);

        ct.ThrowIfCancellationRequested();
        var removed = _attempts.TryRemove(key, out _);

        return Task.FromResult(removed);
    }

    private static void ValidateKey(ConsumerRetryAttemptKey key)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(key.TransportName);
        ArgumentException.ThrowIfNullOrWhiteSpace(key.SubscriptionKey);
        ArgumentException.ThrowIfNullOrWhiteSpace(key.DestinationKey);
        ArgumentException.ThrowIfNullOrWhiteSpace(key.StableDeliveryKey);
    }
}
