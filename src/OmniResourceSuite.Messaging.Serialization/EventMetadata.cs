namespace Infrastructure.Messaging.Serialization;

/// <summary>
/// Describes resolved schema metadata for an event payload.
/// </summary>
public sealed record EventMetadata(string SchemaId, int SchemaVersion, string ContentType);
