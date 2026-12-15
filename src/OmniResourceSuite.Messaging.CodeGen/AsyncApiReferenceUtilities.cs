using System.Text.Json.Nodes;

namespace OmniResourceSuite.Messaging.CodeGen;

internal static class AsyncApiReferenceUtilities
{
    public static string? ExtractDefinitionName(string? reference)
    {
        if (string.IsNullOrWhiteSpace(reference)) return null;

        const string definitionsPrefix = "#/definitions/";
        const string componentsPrefix = "#/components/schemas/";

        if (reference.StartsWith(definitionsPrefix, StringComparison.Ordinal))
        {
            return reference[definitionsPrefix.Length..];
        }

        if (reference.StartsWith(componentsPrefix, StringComparison.Ordinal))
        {
            return reference[componentsPrefix.Length..];
        }

        var parts = reference.Split('/', StringSplitOptions.RemoveEmptyEntries);
        return parts.LastOrDefault();
    }

    public static string? ReadString(JsonNode? node, string propertyName)
    {
        if (node is not JsonObject obj) return null;
        return obj[propertyName] is JsonValue value ? value.GetValue<string>() : null;
    }

    public static string? RewriteReference(string reference)
    {
        const string componentsPrefix = "#/components/schemas/";
        if (reference.StartsWith(componentsPrefix, StringComparison.Ordinal))
        {
            return $"#/definitions/{reference[componentsPrefix.Length..]}";
        }

        return reference.StartsWith("#/definitions/", StringComparison.Ordinal) ? reference : null;
    }
}
