using NJsonSchema;
using NJsonSchema.CodeGeneration;

namespace OmniResourceSuite.Messaging.CodeGen;

internal sealed class TypeNamePreserver : ITypeNameGenerator
{
    private static readonly DefaultTypeNameGenerator Fallback = new();

    public string Generate(JsonSchema schema, string? typeNameHint, IEnumerable<string> reservedTypeNames)
    {
        var preferred = !string.IsNullOrWhiteSpace(schema.Title) ? schema.Title! : typeNameHint;

        if (!string.IsNullOrWhiteSpace(preferred) && !reservedTypeNames.Contains(preferred))
        {
            return preferred;
        }

        return Fallback.Generate(schema, typeNameHint, reservedTypeNames);
    }
}
