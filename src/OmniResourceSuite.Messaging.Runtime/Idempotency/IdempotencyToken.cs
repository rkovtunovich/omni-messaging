namespace Infrastructure.Messaging.Idempotency.Abstractions;

/// <summary>
/// Defines an idempotency scope and event or business key independently of broker delivery identity.
/// </summary>
public sealed record IdempotencyToken(
    string Scope,
    string Key,
    string? LogicalRoute = null,
    string? ContractId = null,
    int? ContractVersion = null);
