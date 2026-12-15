namespace Infrastructure.Messaging.Outbox;

/// <summary>
/// Identifies an exact retained contract and transport binding eligible for cleanup.
/// A retired binding excludes records at or after its retirement watermark.
/// </summary>
public sealed record OutboxCleanupBinding(
    string LogicalRoute,
    string ContractId,
    int ContractVersion,
    string ContentType,
    string TransportName,
    string BindingVersion,
    string Destination,
    DateTimeOffset? RetiredAtUtc = null);

/// <summary>
/// Immutable output of the owner recovery gate. This is not an operator-supplied allowlist.
/// The cleanup engine independently validates its bounds, expiry and stored-row membership.
/// </summary>
public sealed class OutboxCleanupAuthorization
{
    public const int MaximumBindings = 256;

    public OutboxCleanupAuthorization(
        TimeSpan minimumRetention,
        DateTimeOffset validFromUtc,
        DateTimeOffset validUntilUtc,
        IEnumerable<OutboxCleanupBinding> bindings)
    {
        ArgumentNullException.ThrowIfNull(bindings);
        MinimumRetention = minimumRetention;
        ValidFromUtc = validFromUtc;
        ValidUntilUtc = validUntilUtc;
        Bindings = Array.AsReadOnly(bindings.Take(MaximumBindings + 1).ToArray());
    }

    public TimeSpan MinimumRetention { get; }

    public DateTimeOffset ValidFromUtc { get; }

    public DateTimeOffset ValidUntilUtc { get; }

    public IReadOnlyList<OutboxCleanupBinding> Bindings { get; }

    internal bool IsValidAt(DateTimeOffset now, TimeSpan retention)
    {
        return MinimumRetention > TimeSpan.Zero
            && retention >= MinimumRetention
            && ValidFromUtc.Offset == TimeSpan.Zero
            && ValidUntilUtc.Offset == TimeSpan.Zero
            && ValidFromUtc <= now && now < ValidUntilUtc
            && Bindings.Count is > 0 and <= MaximumBindings
            && Bindings.All(binding => binding is not null
                && IsBounded(binding.LogicalRoute, 256)
                && IsBounded(binding.ContractId, 256)
                && binding.ContractVersion > 0
                && IsBounded(binding.ContentType, 128)
                && IsBounded(binding.TransportName, 64)
                && IsBounded(binding.BindingVersion, 64)
                && IsBounded(binding.Destination, 512)
                && (binding.RetiredAtUtc is null
                    || (binding.RetiredAtUtc.Value.Offset == TimeSpan.Zero
                        && binding.RetiredAtUtc.Value <= ValidFromUtc)))
            && Bindings.Select(binding => binding with { RetiredAtUtc = null }).Distinct().Count() == Bindings.Count;
    }

    private static bool IsBounded(string? value, int maximumLength) =>
        !string.IsNullOrWhiteSpace(value) && value.Length <= maximumLength;
}
