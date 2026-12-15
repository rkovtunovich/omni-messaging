using Microsoft.EntityFrameworkCore;

namespace Infrastructure.Messaging.Outbox;

public sealed class EfCoreOutboxBindingRetirementGate<TDbContext>(
    TDbContext dbContext,
    ITransportBindingCatalog bindingCatalog,
    ITransportAdapterRegistry adapterRegistry,
    TransportAdapterCapabilityValidator capabilityValidator) : IOutboxBindingRetirementGate
    where TDbContext : DbContext, IOutboxDbContext
{
    private const int MaximumDiagnostics = 20;

    public async Task<IReadOnlyCollection<OutboxBindingReference>> GetPendingReferencesAsync(
        CancellationToken ct = default)
    {
        var references = await dbContext.OutboxMessages
            .AsNoTracking()
            .Where(message => message.State != OutboxMessageState.Dispatched)
            .GroupBy(message => new
            {
                message.LogicalRoute,
                message.TransportName,
                message.BindingVersion,
                message.Destination
            })
            .Select(group => new
            {
                group.Key.LogicalRoute,
                group.Key.TransportName,
                group.Key.BindingVersion,
                group.Key.Destination,
                Count = group.LongCount()
            })
            .ToListAsync(ct);

        return references
            .Select(reference => new OutboxBindingReference(
                TransportBindingSnapshot.Create(
                    reference.LogicalRoute,
                    reference.TransportName,
                    reference.BindingVersion,
                    reference.Destination),
                reference.Count))
            .ToArray();
    }

    public async Task EnsureCanRetireAsync(
        TransportBindingSnapshot binding,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(binding);

        var referencingCount = await dbContext.OutboxMessages
            .AsNoTracking()
            .LongCountAsync(message =>
                message.State != OutboxMessageState.Dispatched
                && message.LogicalRoute == binding.LogicalRoute
                && message.TransportName == binding.TransportName
                && message.BindingVersion == binding.BindingVersion
                && message.Destination == binding.Destination,
                ct);

        if (referencingCount > 0)
            throw new InvalidOperationException(
                $"Transport binding '{binding.TransportName}/{binding.BindingVersion}' for route '{binding.LogicalRoute}' cannot retire while {referencingCount} outbox message(s) still reference it.");
    }

    public async Task ValidatePendingBindingsAsync(CancellationToken ct = default)
    {
        var diagnostics = new List<string>();

        foreach (var reference in await GetPendingReferencesAsync(ct))
        {
            if (!bindingCatalog.TryGet(reference.Binding, out var binding))
            {
                AddDiagnostic(
                    diagnostics,
                    $"{reference.ReferencingMessageCount} message(s) reference missing binding '{reference.Binding.TransportName}/{reference.Binding.BindingVersion}' for route '{reference.Binding.LogicalRoute}'.");
                continue;
            }

            if (!adapterRegistry.TryGet(binding.TransportName, out var adapter))
            {
                AddDiagnostic(
                    diagnostics,
                    $"{reference.ReferencingMessageCount} message(s) reference unavailable adapter '{binding.TransportName}' for route '{binding.LogicalRoute}'.");
                continue;
            }

            try
            {
                capabilityValidator.ValidateBinding(binding, adapter);
            }
            catch (Exception exception)
            {
                AddDiagnostic(
                    diagnostics,
                    $"{reference.ReferencingMessageCount} message(s) reference incompatible adapter '{binding.TransportName}' for route '{binding.LogicalRoute}': {exception.Message}");
            }
        }

        if (diagnostics.Count > 0)
            throw new OutboxBindingAvailabilityException(diagnostics.AsReadOnly());
    }

    private static void AddDiagnostic(ICollection<string> diagnostics, string diagnostic)
    {
        if (diagnostics.Count < MaximumDiagnostics)
            diagnostics.Add(diagnostic);
    }
}
