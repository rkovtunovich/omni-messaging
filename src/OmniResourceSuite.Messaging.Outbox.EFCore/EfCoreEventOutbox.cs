using Contracts.Events;
using Infrastructure.Messaging.Abstraction;
using Infrastructure.Messaging.Runtime.Catalogs;
using Infrastructure.Messaging.Runtime.Envelopes;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Logging;

namespace Infrastructure.Messaging.Outbox;

/// <summary>
/// Stages typed events and their resolved binding snapshots in the caller's EF Core transaction.
/// </summary>
public sealed class EfCoreEventOutbox<TDbContext>(
    TDbContext dbContext,
    IGuidGenerator guidGenerator,
    IEventMessageFactory messageFactory,
    IEventConsumerPolicyCatalog consumerPolicyCatalog,
    EventEnvelopeProfile envelopeProfile,
    ILogger<EfCoreEventOutbox<TDbContext>> logger)
    : IEventOutbox
    where TDbContext : DbContext, IOutboxDbContext
{
    public Task EnqueueAsync<TEvent>(TEvent @event, CancellationToken ct = default)
        where TEvent : IEvent
    {
        ArgumentNullException.ThrowIfNull(@event);

        var outbound = messageFactory.Create(@event);
        if (consumerPolicyCatalog.TryGet(outbound.Binding.LogicalRoute, out var consumerPolicy)
            && !string.IsNullOrWhiteSpace(consumerPolicy.OrderingKeyPath)
            && outbound.OrderingKey is null)
            throw new InvalidOperationException(
                $"Outbound event for ordered route '{outbound.Binding.LogicalRoute}' must carry a resolved ordering key before it enters the outbox.");

        var message = OutboxMessage.FromTransportMessage(
            outbound,
            guidGenerator,
            envelopeProfile.Headers);

        using var activity = OutboxTelemetry.StartEnqueueActivity(
            message,
            outbound,
            envelopeProfile.Headers);
        dbContext.OutboxMessages.Add(message);
        OutboxTelemetry.RecordTransition(message, OutboxTransition.Enqueue);
        OutboxTelemetry.CompleteActivity(activity, "queued");
        logger.LogDebug(
            "Queued outbound event {ContractId} v{Version} for route {LogicalRoute} through {TransportName} in outbox.",
            outbound.ContractId,
            outbound.ContractVersion,
            outbound.Binding.LogicalRoute,
            outbound.Binding.TransportName);

        return Task.CompletedTask;
    }
}
