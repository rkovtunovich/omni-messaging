using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Infrastructure.Messaging.Outbox;

/// <summary>
/// Removes at most one authorized batch per cycle. Missing recovery authority blocks
/// only cleanup; dispatch and producer readiness do not depend on this worker.
/// </summary>
public sealed class OutboxCleanupService<TDbContext>(
    IServiceScopeFactory scopeFactory,
    IOptions<OutboxOptions> options,
    TimeProvider timeProvider,
    ILogger<OutboxCleanupService<TDbContext>> logger) : BackgroundService
    where TDbContext : DbContext, IOutboxDbContext
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        if (!options.Value.Enabled || !options.Value.CleanupEnabled)
            return;

        while (!stoppingToken.IsCancellationRequested)
        {
            await RunCycleAsync(stoppingToken);
            try
            {
                await Task.Delay(options.Value.CleanupInterval, timeProvider, stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
        }
    }

    internal async Task<OutboxCleanupResult> RunCycleAsync(CancellationToken cancellationToken)
    {
        var config = options.Value;
        if (!config.Enabled || !config.CleanupEnabled)
            return new(OutboxCleanupOutcome.Disabled);

        var validation = new OutboxCleanupOptionsValidator().Validate(null, config);
        if (validation.Failed)
            return Record(new(OutboxCleanupOutcome.InvalidOptions));

        using var deadline = new CancellationTokenSource(config.CleanupTimeout, timeProvider);
        using var cycle = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, deadline.Token);
        try
        {
            return Record(await CleanupAsync(config, cycle.Token));
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            return new(OutboxCleanupOutcome.Cancelled);
        }
        catch (OperationCanceledException) when (deadline.IsCancellationRequested)
        {
            return Record(new(OutboxCleanupOutcome.TimedOut));
        }
        catch (Exception)
        {
            // Provider exceptions can contain SQL, identifiers or payload fragments.
            // Emit only the bounded outcome; a later cycle reevaluates eligibility.
            return Record(new(OutboxCleanupOutcome.Failed));
        }
    }

    private async Task<OutboxCleanupResult> CleanupAsync(OutboxOptions config, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        await using var scope = scopeFactory.CreateAsyncScope();
        var policies = scope.ServiceProvider.GetServices<IOutboxCleanupPolicy<TDbContext>>().Take(2).ToArray();
        if (policies.Length is not 1)
            return new(OutboxCleanupOutcome.MissingPolicy);

        var observedAt = timeProvider.GetUtcNow();
        var authorization = await policies[0].EvaluateAsync(observedAt, ct);
        if (authorization is null || !authorization.IsValidAt(observedAt, config.DispatchedRetention))
            return new(OutboxCleanupOutcome.RecoveryBlocked);

        var context = scope.ServiceProvider.GetRequiredService<TDbContext>();
        var membership = OutboxCleanupQuery.Matches(authorization);
        var unknownBindings = context.OutboxMessages.AsNoTracking().Where(OutboxCleanupQuery.Negate(membership));
        if (await unknownBindings.AnyAsync(ct))
            return new(OutboxCleanupOutcome.UnknownBinding);

        var cutoff = observedAt.Subtract(config.DispatchedRetention);
        var eligible = context.OutboxMessages
            .Where(membership)
            .Where(message => message.State == OutboxMessageState.Dispatched && message.StateUpdatedAtUtc < cutoff);
        var candidateIds = await eligible.AsNoTracking()
            .OrderBy(message => message.StateUpdatedAtUtc)
            .ThenBy(message => message.OutboxId)
            .Select(message => message.OutboxId)
            .Take(config.CleanupBatchSize)
            .ToListAsync(ct);

        if (!authorization.IsValidAt(timeProvider.GetUtcNow(), config.DispatchedRetention))
            return new(OutboxCleanupOutcome.RecoveryBlocked);
        if (candidateIds.Count is 0)
            return new(OutboxCleanupOutcome.Completed);

        // Reapply both row eligibility and the owner-wide gate in the same DELETE.
        // A blocker committed after selection must preserve the entire batch.
        var deleted = await eligible
            .Where(message => candidateIds.Contains(message.OutboxId))
            .Where(_ => !unknownBindings.Any())
            .ExecuteDeleteAsync(ct);
        return new(OutboxCleanupOutcome.Completed, deleted);
    }

    private OutboxCleanupResult Record(OutboxCleanupResult result)
    {
        OutboxCleanupTelemetry.Record(result);
        if (result.Outcome is not OutboxCleanupOutcome.Completed)
            logger.LogWarning("Outbox cleanup cycle ended with {Outcome}; producer and dispatcher remain independent.", result.Outcome);
        return result;
    }
}

internal enum OutboxCleanupOutcome
{
    Disabled,
    Cancelled,
    Completed,
    InvalidOptions,
    MissingPolicy,
    RecoveryBlocked,
    UnknownBinding,
    TimedOut,
    Failed
}

internal sealed record OutboxCleanupResult(OutboxCleanupOutcome Outcome, int Deleted = 0);
