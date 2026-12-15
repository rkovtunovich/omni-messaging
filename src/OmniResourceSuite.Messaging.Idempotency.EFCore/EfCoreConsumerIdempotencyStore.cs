using Infrastructure.Messaging.Idempotency.Abstractions;
using Microsoft.EntityFrameworkCore;
namespace Infrastructure.Messaging.Idempotency;

/// <summary>
/// EF Core-backed implementation of the consumer idempotency store.
/// </summary>
public sealed class EfCoreConsumerIdempotencyStore<TDbContext>(
    TDbContext dbContext,
    TimeProvider timeProvider,
    IGuidGenerator guidGenerator)
    : IConsumerIdempotencyStore
    where TDbContext : DbContext, IConsumerIdempotencyDbContext
{
    private const int LogicalRouteMaxLength = 256;
    private const int ContractIdMaxLength = 256;

    public async Task<IdempotencyClaim> TryClaimAsync(
        IdempotencyToken token,
        string ownerId,
        IdempotencyOptions options,
        CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(token);
        ArgumentException.ThrowIfNullOrWhiteSpace(token.Scope);
        ArgumentException.ThrowIfNullOrWhiteSpace(token.Key);
        ArgumentException.ThrowIfNullOrWhiteSpace(ownerId);
        ArgumentNullException.ThrowIfNull(options);

        var now = timeProvider.GetUtcNow();

        var existing = await dbContext.ProcessedMessages
            .AsNoTracking()
            .SingleOrDefaultAsync(
                message => message.Scope == token.Scope && message.Key == token.Key,
                ct);

        if (existing is null)
        {
            var (logicalRoute, contractId, contractVersion) = NormalizeTokenMetadata(token);
            var created = new ProcessedMessageEntity
            {
                Id = guidGenerator.Create(),
                Scope = token.Scope,
                Key = token.Key,
                State = IdempotencyProcessingState.InProgress,
                OwnerId = ownerId,
                Attempt = 1,
                FirstSeenAtUtc = now,
                LastSeenAtUtc = now,
                LogicalRoute = logicalRoute,
                ContractId = contractId,
                ContractVersion = contractVersion
            };

            dbContext.ProcessedMessages.Add(created);

            try
            {
                await dbContext.SaveChangesAsync(ct);
            }
            catch (DbUpdateException ex)
            {
                for (var attempt = 0; attempt < 3; attempt++)
                {
                    if (attempt > 0)
                        await Task.Delay(TimeSpan.FromMilliseconds(50 * attempt), ct);

                    existing = await dbContext.ProcessedMessages
                        .AsNoTracking()
                        .SingleOrDefaultAsync(
                            message => message.Scope == token.Scope && message.Key == token.Key,
                            ct);

                    if (existing is not null)
                        break;
                }

                if (existing is null)
                    throw new InvalidOperationException("Failed to persist idempotency claim.", ex);
            }

            if (existing is null)
                return new IdempotencyClaim(IdempotencyClaimStatus.Proceed, created.Id, created.Attempt);
        }

        return await HandleExistingAsync(existing, token, ownerId, options, now, ct);
    }

    public async Task MarkCompletedAsync(Guid recordId, string ownerId, CancellationToken ct)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(ownerId);

        var now = timeProvider.GetUtcNow();
        var updated = await dbContext.ProcessedMessages
            .Where(message =>
                message.Id == recordId &&
                message.OwnerId == ownerId &&
                message.State == IdempotencyProcessingState.InProgress)
            .ExecuteUpdateAsync(setters => setters
                .SetProperty(message => message.State, IdempotencyProcessingState.Completed)
                .SetProperty(message => message.CompletedAtUtc, now)
                .SetProperty(message => message.LastSeenAtUtc, now)
                .SetProperty(message => message.LastError, (string?)null),
                ct);

        if (updated > 0)
            return;

        var record = await dbContext.ProcessedMessages
            .AsNoTracking()
            .SingleOrDefaultAsync(message => message.Id == recordId, ct) ?? throw new InvalidOperationException($"Idempotency record {recordId} was not found.");
        
        throw new InvalidOperationException(
            $"Idempotency record {recordId} is owned by a different instance or not in progress.");
    }

    public async Task MarkFailedAsync(Guid recordId, string ownerId, string reason, CancellationToken ct)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(ownerId);
        ArgumentException.ThrowIfNullOrWhiteSpace(reason);

        var now = timeProvider.GetUtcNow();
        var updated = await dbContext.ProcessedMessages
            .Where(message =>
                message.Id == recordId &&
                message.OwnerId == ownerId &&
                message.State == IdempotencyProcessingState.InProgress)
            .ExecuteUpdateAsync(setters => setters
                .SetProperty(message => message.State, IdempotencyProcessingState.Failed)
                .SetProperty(message => message.FailedAtUtc, now)
                .SetProperty(message => message.LastSeenAtUtc, now)
                .SetProperty(message => message.LastError, reason),
                ct);

        if (updated > 0)
            return;

        var record = await dbContext.ProcessedMessages
            .AsNoTracking()
            .SingleOrDefaultAsync(message => message.Id == recordId, ct) ?? throw new InvalidOperationException($"Idempotency record {recordId} was not found.");
        throw new InvalidOperationException(
            $"Idempotency record {recordId} is owned by a different instance or not in progress.");
    }

    private async Task<IdempotencyClaim> HandleExistingAsync(
        ProcessedMessageEntity record,
        IdempotencyToken token,
        string ownerId,
        IdempotencyOptions options,
        DateTimeOffset now,
        CancellationToken ct)
    {
        return record.State switch
        {
            IdempotencyProcessingState.Completed => new IdempotencyClaim(IdempotencyClaimStatus.AlreadyProcessed, record.Id, record.Attempt),
            IdempotencyProcessingState.Failed => new IdempotencyClaim(IdempotencyClaimStatus.PreviouslyFailed, record.Id, record.Attempt),
            IdempotencyProcessingState.InProgress => await HandleInProgressAsync(record, token, ownerId, options, now, ct),
            _ => throw new InvalidOperationException($"Unknown idempotency state {record.State}."),
        };
    }

    private async Task<IdempotencyClaim> HandleInProgressAsync(
        ProcessedMessageEntity record,
        IdempotencyToken token,
        string ownerId,
        IdempotencyOptions options,
        DateTimeOffset now,
        CancellationToken ct)
    {
        if (string.Equals(record.OwnerId, ownerId, StringComparison.Ordinal))
        {
            var (logicalRoute, contractId, contractVersion) = NormalizeTokenMetadata(token);
            var updated = await dbContext.ProcessedMessages
                .Where(message =>
                    message.Id == record.Id &&
                    message.OwnerId == ownerId &&
                    message.State == IdempotencyProcessingState.InProgress)
                .ExecuteUpdateAsync(
                    setters => setters
                        .SetProperty(message => message.LastSeenAtUtc, now)
                        .SetProperty(message => message.LogicalRoute, message => logicalRoute ?? message.LogicalRoute)
                        .SetProperty(message => message.ContractId, message => contractId ?? message.ContractId)
                        .SetProperty(message => message.ContractVersion, message => contractVersion ?? message.ContractVersion),
                    ct);

            if (updated > 0)
                return new IdempotencyClaim(IdempotencyClaimStatus.Proceed, record.Id, record.Attempt);

            return await ResolveConcurrentUpdateAsync(record.Id, ownerId, options, now, ct);
        }

        var resetAfter = options.InProgressResetAfter;
        if (resetAfter > TimeSpan.Zero && now - record.LastSeenAtUtc > resetAfter)
        {
            var (logicalRoute, contractId, contractVersion) = NormalizeTokenMetadata(token);
            var updated = await dbContext.ProcessedMessages
                .Where(message =>
                    message.Id == record.Id &&
                    message.OwnerId == record.OwnerId &&
                    message.State == IdempotencyProcessingState.InProgress &&
                    message.LastSeenAtUtc == record.LastSeenAtUtc)
                .ExecuteUpdateAsync(
                    setters => setters
                        .SetProperty(message => message.OwnerId, ownerId)
                        .SetProperty(message => message.Attempt, message => message.Attempt + 1)
                        .SetProperty(message => message.LastSeenAtUtc, now)
                        .SetProperty(message => message.LogicalRoute, message => logicalRoute ?? message.LogicalRoute)
                        .SetProperty(message => message.ContractId, message => contractId ?? message.ContractId)
                        .SetProperty(message => message.ContractVersion, message => contractVersion ?? message.ContractVersion),
                    ct);

            if (updated > 0)
                return new IdempotencyClaim(IdempotencyClaimStatus.Proceed, record.Id, record.Attempt + 1);

            return await ResolveConcurrentUpdateAsync(record.Id, ownerId, options, now, ct);
        }

        var lockedUntil = resetAfter > TimeSpan.Zero
            ? record.LastSeenAtUtc + resetAfter
            : (DateTimeOffset?)null;

        return new IdempotencyClaim(IdempotencyClaimStatus.InProgressOther, record.Id, record.Attempt, lockedUntil);
    }

    private async Task<IdempotencyClaim> ResolveConcurrentUpdateAsync(
        Guid recordId,
        string ownerId,
        IdempotencyOptions options,
        DateTimeOffset now,
        CancellationToken ct)
    {
        var refreshed = await dbContext.ProcessedMessages
            .AsNoTracking()
            .SingleOrDefaultAsync(message => message.Id == recordId, ct) 
            ?? throw new InvalidOperationException($"Idempotency record {recordId} was not found.");
       
        return refreshed.State switch
        {
            IdempotencyProcessingState.Completed
                => new IdempotencyClaim(IdempotencyClaimStatus.AlreadyProcessed, refreshed.Id, refreshed.Attempt),
            IdempotencyProcessingState.Failed
                => new IdempotencyClaim(IdempotencyClaimStatus.PreviouslyFailed, refreshed.Id, refreshed.Attempt),
            IdempotencyProcessingState.InProgress
                => ResolveInProgressClaim(refreshed, ownerId, options, now),
            _ => throw new InvalidOperationException($"Unknown idempotency state {refreshed.State}.")
        };
    }

    private IdempotencyClaim ResolveInProgressClaim(
        ProcessedMessageEntity record,
        string ownerId,
        IdempotencyOptions options,
        DateTimeOffset now)
    {
        if (string.Equals(record.OwnerId, ownerId, StringComparison.Ordinal))
            return new IdempotencyClaim(IdempotencyClaimStatus.Proceed, record.Id, record.Attempt);

        var resetAfter = options.InProgressResetAfter;
        var lockedUntil = resetAfter > TimeSpan.Zero
            ? record.LastSeenAtUtc + resetAfter
            : (DateTimeOffset?)null;

        return new IdempotencyClaim(IdempotencyClaimStatus.InProgressOther, record.Id, record.Attempt, lockedUntil);
    }

    private static (string? LogicalRoute, string? ContractId, int? ContractVersion) NormalizeTokenMetadata(
        IdempotencyToken token)
    {
        var logicalRoute = NormalizeString(token.LogicalRoute, LogicalRouteMaxLength);
        var contractId = NormalizeString(token.ContractId, ContractIdMaxLength);
        var contractVersion = token.ContractVersion is >= 0 ? token.ContractVersion : null;

        return (logicalRoute, contractId, contractVersion);
    }

    private static string? NormalizeString(string? value, int maxLength)
    {
        if (string.IsNullOrWhiteSpace(value))
            return null;

        return value.Length <= maxLength ? value : value[..maxLength];
    }
}
