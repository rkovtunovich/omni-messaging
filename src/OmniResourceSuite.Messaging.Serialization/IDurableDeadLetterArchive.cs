namespace Infrastructure.Messaging.Serialization;

/// <summary>
/// Owns the durability boundary for D0 dead-letter records.
/// </summary>
/// <remarks>
/// Implementations must persist encrypted consumer-database escrow before returning
/// an admission that permits the source delivery to complete. External archive and
/// Adapter-owned dead-letter reconciliation occurs independently after that database commit.
/// </remarks>
public interface IDurableDeadLetterArchive
{
    /// <summary>
    /// Admits one immutable logical dead-letter envelope into durable escrow.
    /// </summary>
    /// <param name="record">Canonical source and failure input for the first reservation.</param>
    /// <param name="ct">Cancellation token.</param>
    /// <returns>The durable reservation receipt.</returns>
    Task<DurableDeadLetterAdmission> AdmitAsync(DeadLetterRecord record, CancellationToken ct);
}

public sealed record DurableDeadLetterAdmission(
    string ArchiveIdentity,
    DurableDeadLetterState State)
{
    public bool SourceDeliveryMayComplete =>
        State is DurableDeadLetterState.Pending
            or DurableDeadLetterState.Archived
            or DurableDeadLetterState.DlqDispatched;
}

public enum DurableDeadLetterState
{
    Pending = 0,
    Archived = 1,
    DlqDispatched = 2,
    Quarantined = 3
}

public static class DurableDeadLetterHeaders
{
    public const string ArchiveIdentity = "omni.d0.archiveIdentity";
    public const string CanonicalHash = "omni.d0.canonicalHash";
    public const string ObjectKey = "omni.d0.objectKey";
    public const string ObjectVersionId = "omni.d0.objectVersionId";
    public const string VersionSetDigest = "omni.d0.versionSetDigest";
}

/// <summary>
/// Fails closed when a D0 route is consumed without its consumer-owned archive.
/// </summary>
public sealed class UnavailableDurableDeadLetterArchive : IDurableDeadLetterArchive
{
    public Task<DurableDeadLetterAdmission> AdmitAsync(DeadLetterRecord record, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(record);

        throw new InvalidOperationException(
            $"D0 dead-letter archive is not configured for source destination '{record.Metadata.DeliveryIdentity.DestinationKey}'.");
    }
}
