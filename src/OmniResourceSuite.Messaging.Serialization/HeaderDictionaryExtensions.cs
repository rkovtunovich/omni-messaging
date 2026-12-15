namespace Infrastructure.Messaging.Serialization;

internal static class HeaderDictionaryExtensions
{
    public static string? GetHeaderValue(this IReadOnlyDictionary<string, string?> headers, string headerName)
    {
        ArgumentNullException.ThrowIfNull(headers);
        ArgumentException.ThrowIfNullOrEmpty(headerName);

        if (headers.TryGetValue(headerName, out var value))
            return value;

        foreach (var pair in headers)
            if (string.Equals(pair.Key, headerName, StringComparison.OrdinalIgnoreCase))
                return pair.Value;

        return null;
    }

    public static int? ToSchemaVersion(this string? value)
    {
        if (string.IsNullOrWhiteSpace(value))
            return null;

        return int.TryParse(value, out var parsed) ? parsed : null;
    }
}
