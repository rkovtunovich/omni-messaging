namespace Infrastructure.Messaging.Outbox;

public sealed class OutboxBindingAvailabilityException(
    IReadOnlyCollection<string> diagnostics) : InvalidOperationException(
        $"Outbox binding availability validation failed: {string.Join("; ", diagnostics)}")
{
    public IReadOnlyCollection<string> Diagnostics { get; } = diagnostics;
}
