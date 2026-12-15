using Infrastructure.Messaging.Idempotency.Abstractions;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Infrastructure.Messaging.Idempotency;

/// <summary>
/// Background service that cleans up expired consumer idempotency records.
/// </summary>
public sealed class ConsumerIdempotencyCleanupService<TDbContext>(
    IServiceScopeFactory scopeFactory,
    IOptions<IdempotencyOptions> options,
    TimeProvider timeProvider,
    ILogger<ConsumerIdempotencyCleanupService<TDbContext>> logger)
    : BackgroundService
    where TDbContext : DbContext, IConsumerIdempotencyDbContext
{
    private const int MaxBatchSize = 1_000;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        if (!options.Value.CleanupEnabled)
        {
            logger.LogInformation("Consumer idempotency cleanup is disabled.");
            return;
        }

        if (options.Value.Retention <= TimeSpan.Zero)
        {
            logger.LogWarning(
                "Consumer idempotency cleanup is disabled because Retention is {Retention}.",
                options.Value.Retention);
            return;
        }

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await CleanupExpiredAsync(stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception exception)
            {
                IdempotencyTelemetry.CleanupFailures.Add(1);
                logger.LogError(exception, "Consumer idempotency cleanup cycle failed.");
            }

            try
            {
                var delay = options.Value.CleanupInterval;
                if (delay <= TimeSpan.Zero)
                    delay = TimeSpan.FromMinutes(10);

                await Task.Delay(delay, stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
        }
    }

    private async Task CleanupExpiredAsync(CancellationToken ct)
    {
        var config = options.Value;
        if (!config.CleanupEnabled)
            return;

        if (config.Retention <= TimeSpan.Zero)
        {
            logger.LogWarning(
                "Skipping consumer idempotency cleanup because Retention is {Retention}.",
                config.Retention);
            return;
        }

        var batchSize = config.CleanupBatchSize <= 0 ? 250 : config.CleanupBatchSize;
        if (batchSize > MaxBatchSize)
        {
            logger.LogWarning(
                "Consumer idempotency cleanup batch size {BatchSize} exceeds the maximum of {MaxBatchSize}; clamping.",
                batchSize,
                MaxBatchSize);
            batchSize = MaxBatchSize;
        }
        var cutoff = timeProvider.GetUtcNow().Subtract(config.Retention);
        var totalDeleted = 0;
        var batches = 0;

        await using var scope = scopeFactory.CreateAsyncScope();
        var dbContext = scope.ServiceProvider.GetRequiredService<TDbContext>();

        while (true)
        {
            var batchIds = await dbContext.ProcessedMessages
                .AsNoTracking()
                .Where(message =>
                    (message.Scope == ConsumerRetryAttemptStorage.Scope && message.LastSeenAtUtc <= cutoff) ||
                    (message.Scope != ConsumerRetryAttemptStorage.Scope &&
                        message.State != IdempotencyProcessingState.InProgress &&
                        ((message.CompletedAtUtc != null && message.CompletedAtUtc <= cutoff) ||
                            (message.FailedAtUtc != null && message.FailedAtUtc <= cutoff))))
                .OrderBy(message => message.LastSeenAtUtc)
                .Select(message => message.Id)
                .Take(batchSize)
                .ToListAsync(ct);

            if (batchIds.Count is 0)
                break;

            var deleted = await dbContext.ProcessedMessages
                .Where(message => batchIds.Contains(message.Id))
                .ExecuteDeleteAsync(ct);

            if (deleted <= 0)
                break;

            totalDeleted += deleted;
            batches += 1;

            IdempotencyTelemetry.CleanupDeleted.Add(deleted);

            if (deleted != batchIds.Count)
            {
                logger.LogDebug(
                    "Consumer idempotency cleanup deleted {DeletedCount} of {SelectedCount} candidates in the batch.",
                    deleted,
                    batchIds.Count);
            }

            if (deleted < batchSize)
                break;
        }

        if (totalDeleted > 0)
        {
            logger.LogInformation(
                "Deleted {DeletedCount} consumer idempotency records in {BatchCount} batches (Retention {Retention}).",
                totalDeleted,
                batches,
                config.Retention);
        }
    }
}
