namespace Infrastructure.Messaging.Runtime.Envelopes;

/// <summary>
/// Selects the governed transport-header names used to read and write event envelopes.
/// </summary>
public sealed class EventEnvelopeProfile
{
    public EventEnvelopeProfile(string name, EventEnvelopeHeaderNames headers)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentNullException.ThrowIfNull(headers);

        var normalizedHeaders = new EventEnvelopeHeaderNames(
            Normalize(headers.ContentType, nameof(headers.ContentType)),
            Normalize(headers.SchemaId, nameof(headers.SchemaId)),
            Normalize(headers.SchemaVersion, nameof(headers.SchemaVersion)),
            Normalize(headers.EventId, nameof(headers.EventId)),
            Normalize(headers.CorrelationId, nameof(headers.CorrelationId)),
            Normalize(headers.TraceParent, nameof(headers.TraceParent)));
        string[] duplicates = [.. normalizedHeaders.All
            .GroupBy(header => header, StringComparer.OrdinalIgnoreCase)
            .Where(group => group.Skip(1).Any())
            .Select(group => group.Key)
            .Order(StringComparer.OrdinalIgnoreCase)];

        if (duplicates is not [])
            throw new ArgumentException(
                $"Envelope profile '{name}' assigns more than one semantic field to: {string.Join(", ", duplicates)}.",
                nameof(headers));

        Name = name.Trim();
        Headers = normalizedHeaders;
    }

    public string Name { get; }

    public EventEnvelopeHeaderNames Headers { get; }

    private static string Normalize(string value, string propertyName)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(value, propertyName);
        return value.Trim();
    }
}

/// <summary>
/// Defines the transport-header names needed by the generic serialization runtime.
/// </summary>
public sealed record EventEnvelopeHeaderNames(
    string ContentType,
    string SchemaId,
    string SchemaVersion,
    string EventId,
    string CorrelationId,
    string TraceParent)
{
    internal IReadOnlyCollection<string> All =>
        [ContentType, SchemaId, SchemaVersion, EventId, CorrelationId, TraceParent];
}
