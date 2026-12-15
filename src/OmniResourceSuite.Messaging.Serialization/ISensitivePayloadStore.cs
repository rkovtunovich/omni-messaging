using Microsoft.Extensions.Logging;

namespace Infrastructure.Messaging.Serialization;

/// <summary>
/// Persists and retrieves sensitive payload bytes outside of the primary transport.
/// </summary>
/// <remarks>
/// Implementations should be thread-safe and honor cancellation for storage operations.
/// </remarks>
public interface ISensitivePayloadStore
{
    /// <summary>
    /// Stores payload bytes and returns a pointer used to retrieve them later.
    /// </summary>
    /// <param name="destinationKey">The transport destination from which the payload was received.</param>
    /// <param name="payload">The payload bytes to store.</param>
    /// <param name="ct">Cancellation token used to abort the store operation.</param>
    /// <returns>A pointer to the stored payload, or <see langword="null"/> if storage is skipped.</returns>
    Task<string?> StoreAsync(string destinationKey, ReadOnlyMemory<byte> payload, CancellationToken ct);

    /// <summary>
    /// Retrieves previously stored payload bytes using the provided pointer.
    /// </summary>
    /// <param name="blobPointer">The pointer returned from <see cref="StoreAsync"/>.</param>
    /// <param name="ct">Cancellation token used to abort the retrieval.</param>
    /// <returns>The retrieved payload bytes, or <see langword="null"/> when unavailable.</returns>
    Task<ReadOnlyMemory<byte>?> RetrieveAsync(string blobPointer, CancellationToken ct);
}

/// <summary>
/// No-op sensitive payload store that logs warnings and drops payload data.
/// </summary>
public sealed class NullSensitivePayloadStore(ILogger<NullSensitivePayloadStore> logger) : ISensitivePayloadStore
{
    public Task<string?> StoreAsync(string destinationKey, ReadOnlyMemory<byte> payload, CancellationToken ct)
    {
        logger.LogWarning(
            "Sensitive payload requested for destination {DestinationKey} but no secure store is configured; payload bytes will be dropped",
            destinationKey);

        return Task.FromResult<string?>(null);
    }

    public Task<ReadOnlyMemory<byte>?> RetrieveAsync(string blobPointer, CancellationToken ct)
    {
        logger.LogWarning(
            "Payload retrieval requested for blob pointer {BlobPointer} but no secure store is configured; payload cannot be recovered.",
            blobPointer);

        return Task.FromResult<ReadOnlyMemory<byte>?>(null);
    }
}
