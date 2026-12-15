namespace Infrastructure.Messaging.Idempotency.Abstractions;

/// <summary>
/// Determines how idempotency scopes are derived.
/// </summary>
public enum IdempotencyScopeMode
{
    Consumer = 0,
    Handler = 1
}
