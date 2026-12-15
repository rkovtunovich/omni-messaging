namespace Infrastructure.Messaging.Runtime.Transport;

public sealed class TransportCompositionValidationHostedService(
    ITransportBindingCatalog bindingCatalog,
    ITransportAdapterRegistry adapterRegistry,
    TransportAdapterCapabilityValidator capabilityValidator,
    IEnumerable<TransportPublishingSelection> publishingSelections) : IHostedService
{
    private const int MaximumDiagnostics = 20;

    public Task StartAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var diagnostics = new List<string>();
        var selectedTransports = publishingSelections
            .Select(selection => selection.TransportName)
            .ToHashSet(StringComparer.OrdinalIgnoreCase);

        if (selectedTransports is { Count: 0 })
            return Task.CompletedTask;

        var selectedAdapters = new Dictionary<string, ITransportAdapter>(StringComparer.OrdinalIgnoreCase);
        foreach (var transportName in selectedTransports.OrderBy(name => name, StringComparer.Ordinal))
        {
            if (!adapterRegistry.TryGet(transportName, out var adapter))
            {
                AddDiagnostic(
                    diagnostics,
                    $"Publishing transport '{transportName}' has no registered adapter.");
                continue;
            }

            selectedAdapters.Add(transportName, adapter);
        }

        foreach (var binding in bindingCatalog.All
                     .Where(binding => binding.IsActive)
                     .OrderBy(binding => binding.LogicalRoute, StringComparer.Ordinal))
        {
            if (!selectedTransports.Contains(binding.TransportName))
            {
                AddDiagnostic(
                    diagnostics,
                    $"Active transport binding '{binding.TransportName}/{binding.BindingVersion}' for route '{binding.LogicalRoute}' has no publishing selection.");
                continue;
            }

            if (!selectedAdapters.TryGetValue(binding.TransportName, out var adapter))
                continue;

            try
            {
                capabilityValidator.ValidateBinding(binding, adapter);
            }
            catch (Exception exception)
            {
                AddDiagnostic(diagnostics, exception.Message);
            }
        }

        if (diagnostics is { Count: > 0 })
            throw new TransportBindingCatalogException(diagnostics.AsReadOnly());

        return Task.CompletedTask;
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    private static void AddDiagnostic(ICollection<string> diagnostics, string diagnostic)
    {
        if (diagnostics.Count < MaximumDiagnostics)
            diagnostics.Add(diagnostic);
    }
}
