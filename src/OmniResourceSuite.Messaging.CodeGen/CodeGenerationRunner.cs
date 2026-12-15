namespace OmniResourceSuite.Messaging.CodeGen;

public sealed class CodeGenerationRunner(IEnumerable<ICodeGenerationProfile>? additionalProfiles = null)
{
    private readonly IReadOnlyDictionary<string, ICodeGenerationProfile> profiles = BuildProfiles(additionalProfiles);

    public async Task RunAsync(GeneratorOptions options, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(options);

        var selectedProfiles = ResolveProfiles(options.Profiles);
        var fieldIdManifest = await FieldIdManifest.LoadAsync(options.FieldIdManifestPath, cancellationToken);
        var transformationOptions = new SchemaTransformationOptions
        {
            RequireKafkaContract = options.IncludesProfile(GenerationProfileNames.Kafka)
        };
        var document = await new SchemaTransformer(fieldIdManifest, transformationOptions)
            .LoadAsync(options.SpecPath, cancellationToken);
        var plan = new OutputPlanner(options).Build(document);

        foreach (var context in plan.Contexts)
            Console.WriteLine($"Planning context {context.ContextName}: {context.Schemas.Count} schemas, {context.ChannelContentTypes.Count} logical routes.");

        var generationCompleted = false;
        try
        {
            CleanOutput(options.OutputDirectory, selectedProfiles, plan, options);
            foreach (var profile in selectedProfiles)
                await profile.EmitAsync(plan, options, cancellationToken);

            generationCompleted = true;
        }
        finally
        {
            if (generationCompleted)
                await fieldIdManifest.PersistAsync(options.FieldIdManifestPath, cancellationToken);
        }
    }

    private IReadOnlyCollection<ICodeGenerationProfile> ResolveProfiles(IEnumerable<string> selectedNames)
    {
        var selected = new List<ICodeGenerationProfile>();
        foreach (var name in selectedNames.Distinct(StringComparer.OrdinalIgnoreCase))
        {
            if (!profiles.TryGetValue(name, out var profile))
                throw new InvalidOperationException(
                    $"Generation profile '{name}' is not registered. Available profiles: " +
                    string.Join(", ", profiles.Keys.Order(StringComparer.OrdinalIgnoreCase)));

            selected.Add(profile);
        }

        if (selected is [])
            throw new InvalidOperationException("At least one generation profile must be selected.");

        var includesKafka = selected.Any(profile =>
            string.Equals(profile.Name, GenerationProfileNames.Kafka, StringComparison.OrdinalIgnoreCase));
        var includesNeutral = selected.Any(profile =>
            string.Equals(profile.Name, GenerationProfileNames.Neutral, StringComparison.OrdinalIgnoreCase));

        if (includesKafka && !includesNeutral)
            throw new InvalidOperationException(
                $"Generation profile '{GenerationProfileNames.Kafka}' requires the '{GenerationProfileNames.Neutral}' profile because Kafka artifacts reference generated contract types.");

        return [.. selected.OrderBy(profile => profile.Order).ThenBy(profile => profile.Name, StringComparer.Ordinal)];
    }

    private static IReadOnlyDictionary<string, ICodeGenerationProfile> BuildProfiles(
        IEnumerable<ICodeGenerationProfile>? additionalProfiles)
    {
        IEnumerable<ICodeGenerationProfile> builtInProfiles =
        [
            new NeutralContractGenerationProfile(),
            new OmniV1GenerationProfile(),
            new KafkaGenerationProfile()
        ];
        var all = builtInProfiles.Concat(additionalProfiles ?? []);

        return all.ToDictionary(profile => profile.Name, StringComparer.OrdinalIgnoreCase);
    }

    private static void CleanOutput(
        string outputDirectory,
        IEnumerable<ICodeGenerationProfile> selectedProfiles,
        GenerationPlan plan,
        GeneratorOptions options)
    {
        if (!Directory.Exists(outputDirectory))
            return;

        var expected = selectedProfiles
            .SelectMany(profile => profile.GetExpectedFiles(plan, options))
            .ToHashSet(StringComparer.Ordinal);

        foreach (var file in Directory.EnumerateFiles(outputDirectory, "*.g.*", SearchOption.TopDirectoryOnly))
            if (!expected.Contains(Path.GetFileName(file)))
                File.Delete(file);
    }
}
