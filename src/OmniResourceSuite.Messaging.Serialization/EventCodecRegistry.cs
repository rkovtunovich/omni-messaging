namespace Infrastructure.Messaging.Serialization;

/// <summary>
/// Resolves event codecs by normalized content type.
/// </summary>
public sealed class EventCodecRegistry : IEventCodecRegistry
{
    private readonly IReadOnlyDictionary<string, IEventCodec> _codecs;

    public EventCodecRegistry(IEnumerable<IEventCodec> codecs)
    {
        ArgumentNullException.ThrowIfNull(codecs);

        _codecs = codecs.ToDictionary(codec => NormalizeContentType(codec.ContentType), codec => codec, StringComparer.OrdinalIgnoreCase);
    }

    public bool TryResolve(string contentType, out IEventCodec? codec)
    {
        ArgumentNullException.ThrowIfNull(contentType);

        var normalized = NormalizeContentType(contentType);

        return _codecs.TryGetValue(normalized, out codec);
    }

    /// <summary>
    /// Normalizes a content type by trimming parameters such as charset.
    /// </summary>
    /// <param name="contentType">The content type to normalize.</param>
    /// <returns>The normalized media type string.</returns>
    public static string NormalizeContentType(string contentType)
    {
        var separatorIndex = contentType.IndexOf(';');
        var type = separatorIndex < 0 ? contentType : contentType[..separatorIndex];

        return type.Trim();
    }
}
