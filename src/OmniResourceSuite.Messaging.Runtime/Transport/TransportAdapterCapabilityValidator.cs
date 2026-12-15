namespace Infrastructure.Messaging.Runtime.Transport;

public sealed class TransportAdapterCapabilityValidator
{
    public void ValidateBinding(
        TransportBindingDescriptor binding,
        ITransportAdapter adapter)
    {
        ArgumentNullException.ThrowIfNull(binding);
        ArgumentNullException.ThrowIfNull(adapter);

        _ = GetValidatedCapabilities(binding, adapter);
    }

    public void ValidateMessage(
        OutboundTransportMessage message,
        TransportBindingDescriptor binding,
        ITransportAdapter adapter)
    {
        ArgumentNullException.ThrowIfNull(message);
        ArgumentNullException.ThrowIfNull(binding);
        ArgumentNullException.ThrowIfNull(adapter);

        var capabilities = GetValidatedCapabilities(binding, adapter);
        var maximumMessageSizeBytes = Math.Min(
            binding.Capabilities.MaximumMessageSizeBytes,
            capabilities.MaximumMessageSizeBytes);
        if (message.Payload.Length > maximumMessageSizeBytes)
            throw new InvalidOperationException(
                $"Message for route '{binding.LogicalRoute}' is {message.Payload.Length} bytes, exceeding transport '{adapter.Name}' binding limit {maximumMessageSizeBytes}.");
    }

    private static TransportCapabilities GetValidatedCapabilities(
        TransportBindingDescriptor binding,
        ITransportAdapter adapter)
    {
        if (!string.Equals(binding.TransportName, adapter.Name, StringComparison.OrdinalIgnoreCase))
            throw new InvalidOperationException(
                $"Transport adapter '{adapter.Name}' cannot satisfy binding for transport '{binding.TransportName}'.");

        var capabilities = adapter.GetCapabilities(binding.Snapshot());
        var missing = binding.Capabilities.Supported & ~capabilities.Supported;
        if (missing is not TransportCapability.None)
            throw new InvalidOperationException(
                $"Transport adapter '{adapter.Name}' does not provide binding capabilities '{missing}' for route '{binding.LogicalRoute}'.");

        if (capabilities.MaximumMessageSizeBytes < binding.Capabilities.MaximumMessageSizeBytes)
            throw new InvalidOperationException(
                $"Transport adapter '{adapter.Name}' supports {capabilities.MaximumMessageSizeBytes} bytes for route '{binding.LogicalRoute}', below the binding requirement of {binding.Capabilities.MaximumMessageSizeBytes} bytes.");

        if (binding.Capabilities.ReplayWindow is { } replayWindow
            && (capabilities.ReplayWindow is null || capabilities.ReplayWindow < replayWindow))
            throw new InvalidOperationException(
                $"Transport adapter '{adapter.Name}' does not satisfy replay window '{replayWindow}' for route '{binding.LogicalRoute}'.");

        if (binding.Capabilities.Retention is { } retention
            && (capabilities.Retention is null || capabilities.Retention < retention))
            throw new InvalidOperationException(
                $"Transport adapter '{adapter.Name}' does not satisfy retention '{retention}' for route '{binding.LogicalRoute}'.");

        return capabilities;
    }
}
