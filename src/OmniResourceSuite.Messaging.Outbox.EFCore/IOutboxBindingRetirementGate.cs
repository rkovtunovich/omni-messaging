namespace Infrastructure.Messaging.Outbox;

public interface IOutboxBindingRetirementGate
{
    Task<IReadOnlyCollection<OutboxBindingReference>> GetPendingReferencesAsync(
        CancellationToken ct = default);

    Task EnsureCanRetireAsync(
        TransportBindingSnapshot binding,
        CancellationToken ct = default);

    Task ValidatePendingBindingsAsync(CancellationToken ct = default);
}
