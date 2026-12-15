namespace Infrastructure.Messaging.Runtime.Transport;

public sealed class TransportBindingCatalogException(IReadOnlyList<string> diagnostics)
    : InvalidOperationException(
        $"Transport binding composition failed: {string.Join("; ", diagnostics)}")
{
    public IReadOnlyList<string> Diagnostics { get; } = diagnostics;
}
