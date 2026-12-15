namespace Infrastructure.Messaging.Serialization;

/// <summary>
/// Exception thrown when schema metadata cannot be resolved or the schema is not available in the registry.
/// </summary>
/// <remarks>
/// Treat this as a deterministic failure for the current payload and route to the unknown-schema policy
/// (dead-letter or log-and-skip) instead of retrying blindly. <see cref="SchemaId"/> and
/// <see cref="SchemaVersion"/> are populated when known to aid diagnostics.
/// </remarks>
/// <remarks>
/// Initializes a new instance of the <see cref="UnknownSchemaException"/> class.
/// </remarks>
/// <param name="schemaId">Identifier of the missing schema, if provided by the metadata.</param>
/// <param name="schemaVersion">Version of the missing schema, if provided by the metadata.</param>
/// <param name="message">Optional override of the default exception message.</param>
/// <param name="innerException">Underlying exception that triggered the failure, if any.</param>
public sealed class UnknownSchemaException(string? schemaId, int? schemaVersion, string? message = null, Exception? innerException = null) : Exception(message ?? $"Schema '{schemaId ?? "(not provided)"}' with version '{schemaVersion?.ToString() ?? "(not provided)"}' is not registered.", innerException)
{

    /// <summary>
    /// Schema identifier requested by the incoming payload metadata.
    /// </summary>
    public string? SchemaId { get; } = schemaId;

    /// <summary>
    /// Schema version requested by the incoming payload metadata.
    /// </summary>
    public int? SchemaVersion { get; } = schemaVersion;
}
