namespace OmniResourceSuite.Messaging.CodeGen;

public sealed record GeneratorOptions
{
    public string SpecPath { get; init; } = "asyncapi.yaml";

    public string OutputDirectory { get; init; } = "generated";

    public string RootNamespace { get; init; } = "Generated.Contracts";

    /// <summary>
    /// Overrides the root of generated validator namespaces. Defaults to the model root
    /// and has no effect unless validator emission is enabled.
    /// </summary>
    public string? ValidatorRootNamespace { get; init; }

    public string PackageName { get; init; } = "Generated.Contracts";

    public string CatalogModuleName { get; init; } = "Generated.Contracts";

    public string CatalogRegistrationMethodName { get; init; } = "AddGeneratedEventContractCatalogs";

    public string DefaultContext { get; init; } = "Shared";

    public bool EmitValidators { get; init; }

    public string FieldIdManifestPath { get; init; } = "field-ids.json";

    public IReadOnlySet<string> Profiles { get; init; } = new HashSet<string>([GenerationProfileNames.Neutral], StringComparer.OrdinalIgnoreCase);

    public IReadOnlyDictionary<string, string> ContextMappings { get; init; } =
        new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);

    public bool IncludesProfile(string name) => Profiles.Any(profile =>
        string.Equals(profile, name, StringComparison.OrdinalIgnoreCase));

    public static GeneratorOptions FromArgs(string[] args)
    {
        ArgumentNullException.ThrowIfNull(args);

        var options = new GeneratorOptions();
        var contextMappings = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);

        for (var index = 0; index < args.Length; index++)
        {
            var (name, inlineValue) = SplitArgument(args[index]);
            var value = inlineValue;

            switch (name)
            {
                case "--spec":
                    options = options with { SpecPath = ReadRequiredValue(args, ref index, name, value) };
                    break;
                case "--output":
                    options = options with { OutputDirectory = ReadRequiredValue(args, ref index, name, value) };
                    break;
                case "--root-namespace":
                    options = options with { RootNamespace = ReadRequiredValue(args, ref index, name, value) };
                    break;
                case "--validator-root-namespace":
                    options = options with { ValidatorRootNamespace = ReadRequiredValue(args, ref index, name, value) };
                    break;
                case "--package-name":
                    options = options with { PackageName = ReadRequiredValue(args, ref index, name, value) };
                    break;
                case "--catalog-module":
                    options = options with { CatalogModuleName = ReadRequiredValue(args, ref index, name, value) };
                    break;
                case "--registration-method":
                    options = options with { CatalogRegistrationMethodName = ReadRequiredValue(args, ref index, name, value) };
                    break;
                case "--default-context":
                    options = options with { DefaultContext = ReadRequiredValue(args, ref index, name, value) };
                    break;
                case "--field-ids":
                    options = options with { FieldIdManifestPath = ReadRequiredValue(args, ref index, name, value) };
                    break;
                case "--profiles":
                    options = options with { Profiles = ParseProfiles(ReadRequiredValue(args, ref index, name, value)) };
                    break;
                case "--context-map":
                    AddContextMapping(contextMappings, ReadRequiredValue(args, ref index, name, value));
                    break;
                case "--emit-validators":
                    options = options with { EmitValidators = ParseOptionalBoolean(value, name) };
                    break;
                default:
                    throw new ArgumentException($"Unknown generator option '{name}'.", nameof(args));
            }
        }

        return options with { ContextMappings = contextMappings };
    }

    public string ResolveContextFromChannel(string? channelName)
    {
        if (string.IsNullOrWhiteSpace(channelName))
            return DefaultContext;

        var prefix = channelName.Split(['.', '_'], StringSplitOptions.RemoveEmptyEntries).FirstOrDefault();
        if (string.IsNullOrWhiteSpace(prefix))
            return DefaultContext;

        return ContextMappings.TryGetValue(prefix, out var mapped)
            ? mapped
            : NameFormatter.ToPascalCase(prefix);
    }

    private static (string Name, string? Value) SplitArgument(string argument)
    {
        if (!argument.StartsWith("--", StringComparison.Ordinal))
            throw new ArgumentException($"Unexpected positional argument '{argument}'.", nameof(argument));

        var separator = argument.IndexOf('=');
        return separator < 0
            ? (argument.ToLowerInvariant(), null)
            : (argument[..separator].ToLowerInvariant(), argument[(separator + 1)..]);
    }

    private static string ReadRequiredValue(string[] args, ref int index, string name, string? inlineValue)
    {
        if (!string.IsNullOrWhiteSpace(inlineValue))
            return inlineValue;

        if (index + 1 >= args.Length || args[index + 1].StartsWith("--", StringComparison.Ordinal))
            throw new ArgumentException($"Generator option '{name}' requires a value.", nameof(args));

        index++;
        return args[index];
    }

    private static IReadOnlySet<string> ParseProfiles(string value)
    {
        var profiles = value
            .Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
            .ToHashSet(StringComparer.OrdinalIgnoreCase);

        if (profiles.Count is 0)
            throw new ArgumentException("At least one generation profile must be selected.", nameof(value));

        return profiles;
    }

    private static void AddContextMapping(IDictionary<string, string> mappings, string value)
    {
        var separator = value.IndexOf(':');
        if (separator <= 0 || separator == value.Length - 1)
            throw new ArgumentException(
                $"Context mapping '{value}' must use the '<source>:<target>' form.",
                nameof(value));

        var source = value[..separator].Trim();
        var target = value[(separator + 1)..].Trim();
        if (!mappings.TryAdd(source, target))
            throw new ArgumentException($"Context mapping source '{source}' is configured more than once.", nameof(value));
    }

    private static bool ParseOptionalBoolean(string? value, string name)
    {
        if (string.IsNullOrWhiteSpace(value))
            return true;

        return bool.TryParse(value, out var parsed)
            ? parsed
            : throw new ArgumentException($"Generator option '{name}' requires a boolean value.", nameof(value));
    }
}

public static class GenerationProfileNames
{
    public const string Neutral = "neutral";
    public const string OmniV1 = "omni-v1";
    public const string Kafka = "kafka";
}
