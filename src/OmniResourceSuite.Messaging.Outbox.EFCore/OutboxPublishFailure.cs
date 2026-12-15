namespace Infrastructure.Messaging.Outbox;

/// <summary>
/// Describes how the outbox dispatcher should handle a publisher failure.
/// </summary>
public readonly record struct OutboxPublishFailure(bool IsTransient, string Category)
{
    public static OutboxPublishFailure Transient(string category) => new(true, category);

    public static OutboxPublishFailure Permanent(string category) => new(false, category);
}
