using System.Text;
using Confluent.Kafka;

namespace Infrastructure.Messaging.Kafka;

internal static class KafkaHeaderExtensions
{
    public static IReadOnlyDictionary<string, string?> ToDictionary(this Headers headers)
    {
        var dictionary = new Dictionary<string, string?>(StringComparer.OrdinalIgnoreCase);

        foreach (var header in headers)
        {
            var value = header.GetValueBytes() is { Length: > 0 } bytes
                ? Encoding.UTF8.GetString(bytes)
                : null;

            dictionary.TryAdd(header.Key, value);
        }

        return dictionary;
    }

    public static string? GetValue(this IReadOnlyDictionary<string, string?> headers, string headerName)
    {
        ArgumentNullException.ThrowIfNull(headers);
        ArgumentException.ThrowIfNullOrEmpty(headerName);

        if (headers.TryGetValue(headerName, out var value))
            return value;

        return null;
    }
}
