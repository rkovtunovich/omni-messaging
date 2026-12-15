namespace Infrastructure.Messaging.Runtime.Catalogs;

/// <summary>
/// Raised when registered contract modules cannot be composed safely.
/// </summary>
public sealed class EventContractCatalogException(IReadOnlyList<string> diagnostics)
    : InvalidOperationException($"Event contract catalog composition failed: {string.Join("; ", diagnostics)}")
{
    public IReadOnlyList<string> Diagnostics { get; } = diagnostics;
}
