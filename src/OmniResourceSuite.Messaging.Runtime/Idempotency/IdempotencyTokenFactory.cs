using System.Security.Cryptography;
using System.Text;

namespace Infrastructure.Messaging.Idempotency.Abstractions;

/// <summary>
/// Factory helpers for common idempotency token creation.
/// </summary>
public static class IdempotencyTokenFactory
{
    private const int MaxStoredKeyLength = 128;
    private const string HashKeyPrefix = "sha256:";
    private const string ReplayKeySegment = "replay";

    /// <summary>
    /// Creates an idempotency token using the consumer name and event identifier.
    /// </summary>
    /// <param name="consumerName">The consumer name or scope.</param>
    /// <param name="eventId">The event identifier.</param>
    /// <param name="logicalRoute">The logical route when available.</param>
    /// <param name="contractId">The event contract identifier when available.</param>
    /// <param name="contractVersion">The event contract version when available.</param>
    /// <returns>The idempotency token.</returns>
    public static IdempotencyToken ForConsumer(
        string consumerName,
        Guid eventId,
        string? logicalRoute = null,
        string? contractId = null,
        int? contractVersion = null)
        => new(consumerName, eventId.ToString("D"), logicalRoute, contractId, contractVersion);

    /// <summary>
    /// Creates an idempotency token using a deterministic event or business key.
    /// </summary>
    /// <param name="consumerName">The consumer name or scope.</param>
    /// <param name="idempotencyKey">The deterministic idempotency key.</param>
    /// <param name="logicalRoute">The logical route when available.</param>
    /// <param name="contractId">The event contract identifier when available.</param>
    /// <param name="contractVersion">The event contract version when available.</param>
    /// <returns>The idempotency token.</returns>
    public static IdempotencyToken ForConsumerKey(
        string consumerName,
        string idempotencyKey,
        string? logicalRoute = null,
        string? contractId = null,
        int? contractVersion = null)
    {
        var normalizedKey = NormalizeRequired(idempotencyKey, nameof(idempotencyKey));
        var key = CreateHashedKey(CreateBusinessKeyMaterial(normalizedKey, logicalRoute));

        return new IdempotencyToken(consumerName, key, logicalRoute, contractId, contractVersion);
    }

    /// <summary>
    /// Creates an idempotency token for an operator-approved replay of an event.
    /// </summary>
    /// <param name="consumerName">The consumer name or scope.</param>
    /// <param name="eventId">The original event identifier.</param>
    /// <param name="replayId">A stable replay identifier for the DLQ source record.</param>
    /// <param name="logicalRoute">The logical route when available.</param>
    /// <param name="contractId">The event contract identifier when available.</param>
    /// <param name="contractVersion">The event contract version when available.</param>
    /// <returns>The replay-specific idempotency token.</returns>
    public static IdempotencyToken ForConsumerReplay(
        string consumerName,
        Guid eventId,
        string replayId,
        string? logicalRoute = null,
        string? contractId = null,
        int? contractVersion = null)
    {
        var normalizedReplayId = NormalizeRequired(replayId, nameof(replayId));
        var replayHash = ComputeSha256Hex(normalizedReplayId);
        var key = EnsureStoredKeyLength($"{eventId:D}:{ReplayKeySegment}:{replayHash}");

        return new IdempotencyToken(consumerName, key, logicalRoute, contractId, contractVersion);
    }

    /// <summary>
    /// Creates an idempotency token for an operator-approved replay of a deterministic event or business key.
    /// </summary>
    /// <param name="consumerName">The consumer name or scope.</param>
    /// <param name="idempotencyKey">The original idempotency key.</param>
    /// <param name="replayId">A stable replay identifier for the DLQ source record.</param>
    /// <param name="logicalRoute">The logical route when available.</param>
    /// <param name="contractId">The event contract identifier when available.</param>
    /// <param name="contractVersion">The event contract version when available.</param>
    /// <returns>The replay-specific idempotency token.</returns>
    public static IdempotencyToken ForConsumerReplayKey(
        string consumerName,
        string idempotencyKey,
        string replayId,
        string? logicalRoute = null,
        string? contractId = null,
        int? contractVersion = null)
    {
        var normalizedKey = NormalizeRequired(idempotencyKey, nameof(idempotencyKey));
        var normalizedReplayId = NormalizeRequired(replayId, nameof(replayId));
        var replayKeyMaterial = $"{CreateBusinessKeyMaterial(normalizedKey, logicalRoute)}\n{ReplayKeySegment}\n{normalizedReplayId}";
        var hashedReplayKey = CreateHashedKey(replayKeyMaterial);

        return new IdempotencyToken(
            consumerName,
            hashedReplayKey,
            logicalRoute,
            contractId,
            contractVersion);
    }

    private static string NormalizeRequired(string value, string parameterName)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(value, parameterName);

        return value.Trim();
    }

    private static string CreateBusinessKeyMaterial(string normalizedKey, string? logicalRoute)
        => string.IsNullOrWhiteSpace(logicalRoute)
            ? normalizedKey
            : $"{logicalRoute.Trim()}\n{normalizedKey}";

    private static string CreateHashedKey(string value)
        => EnsureStoredKeyLength($"{HashKeyPrefix}{ComputeSha256Hex(value)}");

    private static string ComputeSha256Hex(string value)
        => Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(value)));

    private static string EnsureStoredKeyLength(string key)
    {
        if (key.Length > MaxStoredKeyLength)
            throw new InvalidOperationException("Idempotency key normalization exceeded the processed message key limit.");

        return key;
    }
}
