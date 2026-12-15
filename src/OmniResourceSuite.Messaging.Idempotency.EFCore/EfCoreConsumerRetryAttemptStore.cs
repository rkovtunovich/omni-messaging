using System.Security.Cryptography;
using System.Text;
using Infrastructure.Messaging.Idempotency.Abstractions;
using Microsoft.EntityFrameworkCore;

namespace Infrastructure.Messaging.Idempotency;

/// <summary>
/// EF Core-backed implementation of the consumer retry-attempt store.
/// </summary>
public sealed class EfCoreConsumerRetryAttemptStore<TDbContext>(
    TDbContext dbContext,
    TimeProvider timeProvider,
    IGuidGenerator guidGenerator)
    : IConsumerRetryAttemptStore
    where TDbContext : DbContext, IConsumerIdempotencyDbContext
{
    private const int MaxCreateRetries = 3;
    private const int OwnerIdMaxLength = 64;
    private const int LogicalRouteMaxLength = 256;
    private const int ContractIdMaxLength = 256;

    /// <inheritdoc />
    public async Task<ConsumerRetryAttempt> IncrementAsync(
        ConsumerRetryAttemptKey key,
        ConsumerRetryAttemptMetadata metadata,
        CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(key);
        ArgumentNullException.ThrowIfNull(metadata);
        ValidateKey(key);
        ArgumentException.ThrowIfNullOrWhiteSpace(metadata.ConsumerName);

        var storageKey = CreateStorageKey(key);

        for (var retry = 0; retry < MaxCreateRetries; retry++)
        {
            var existing = await dbContext.ProcessedMessages
                .AsNoTracking()
                .SingleOrDefaultAsync(
                    message => message.Scope == ConsumerRetryAttemptStorage.Scope && message.Key == storageKey,
                    ct);

            if (existing is not null)
                return await IncrementExistingAsync(existing, storageKey, key, metadata, ct);

            var now = timeProvider.GetUtcNow();
            var created = new ProcessedMessageEntity
            {
                Id = guidGenerator.Create(),
                Scope = ConsumerRetryAttemptStorage.Scope,
                Key = storageKey,
                State = IdempotencyProcessingState.InProgress,
                OwnerId = NormalizeRequired(metadata.ConsumerName, OwnerIdMaxLength),
                Attempt = 1,
                FirstSeenAtUtc = now,
                LastSeenAtUtc = now,
                LogicalRoute = NormalizeOptional(metadata.LogicalRoute, LogicalRouteMaxLength),
                ContractId = NormalizeOptional(metadata.SchemaId, ContractIdMaxLength),
                ContractVersion = metadata.SchemaVersion is >= 0 ? metadata.SchemaVersion : null
            };

            dbContext.ProcessedMessages.Add(created);

            try
            {
                await dbContext.SaveChangesAsync(ct);
                return new ConsumerRetryAttempt(created.Attempt, created.FirstSeenAtUtc, created.LastSeenAtUtc);
            }
            catch (DbUpdateException) when (retry < MaxCreateRetries - 1)
            {
                dbContext.ChangeTracker.Clear();
                await Task.Delay(TimeSpan.FromMilliseconds(50 * (retry + 1)), ct);
            }
        }

        throw new InvalidOperationException("Failed to persist consumer retry-attempt state.");
    }

    /// <inheritdoc />
    public async Task<bool> ClearAsync(ConsumerRetryAttemptKey key, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(key);
        ValidateKey(key);

        var storageKey = CreateStorageKey(key);
        var deleted = await dbContext.ProcessedMessages
            .Where(message => message.Scope == ConsumerRetryAttemptStorage.Scope && message.Key == storageKey)
            .ExecuteDeleteAsync(ct);

        return deleted > 0;
    }

    private async Task<ConsumerRetryAttempt> IncrementExistingAsync(
        ProcessedMessageEntity existing,
        string storageKey,
        ConsumerRetryAttemptKey key,
        ConsumerRetryAttemptMetadata metadata,
        CancellationToken ct)
    {
        var now = timeProvider.GetUtcNow();
        var ownerId = NormalizeRequired(metadata.ConsumerName, OwnerIdMaxLength);
        var logicalRoute = NormalizeOptional(metadata.LogicalRoute, LogicalRouteMaxLength);
        var contractId = NormalizeOptional(metadata.SchemaId, ContractIdMaxLength);
        var contractVersion = metadata.SchemaVersion is >= 0 ? metadata.SchemaVersion : null;

        var updated = await dbContext.ProcessedMessages
            .Where(message => message.Id == existing.Id && message.Scope == ConsumerRetryAttemptStorage.Scope && message.Key == storageKey)
            .ExecuteUpdateAsync(
                setters => setters
                    .SetProperty(message => message.OwnerId, ownerId)
                    .SetProperty(message => message.Attempt, message => message.Attempt + 1)
                    .SetProperty(message => message.LastSeenAtUtc, now)
                    .SetProperty(message => message.LogicalRoute, logicalRoute)
                    .SetProperty(message => message.ContractId, contractId)
                    .SetProperty(message => message.ContractVersion, contractVersion),
                ct);

        if (updated <= 0)
            throw new InvalidOperationException("Failed to update consumer retry-attempt state.");

        var refreshed = await dbContext.ProcessedMessages
            .AsNoTracking()
            .SingleAsync(message => message.Scope == ConsumerRetryAttemptStorage.Scope && message.Key == storageKey, ct);

        return new ConsumerRetryAttempt(refreshed.Attempt, refreshed.FirstSeenAtUtc, refreshed.LastSeenAtUtc);
    }

    private static string CreateStorageKey(ConsumerRetryAttemptKey key)
    {
        var rawKey =
            $"{key.TransportName}\n{key.SubscriptionKey}\n{key.DestinationKey}\n{key.StableDeliveryKey}";
        return Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(rawKey)));
    }

    private static void ValidateKey(ConsumerRetryAttemptKey key)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(key.TransportName);
        ArgumentException.ThrowIfNullOrWhiteSpace(key.SubscriptionKey);
        ArgumentException.ThrowIfNullOrWhiteSpace(key.DestinationKey);
        ArgumentException.ThrowIfNullOrWhiteSpace(key.StableDeliveryKey);
    }

    private static string NormalizeRequired(string value, int maxLength)
    {
        var normalized = value.Trim();
        return normalized.Length <= maxLength ? normalized : normalized[..maxLength];
    }

    private static string? NormalizeOptional(string? value, int maxLength)
    {
        if (string.IsNullOrWhiteSpace(value))
            return null;

        var normalized = value.Trim();
        return normalized.Length <= maxLength ? normalized : normalized[..maxLength];
    }
}
