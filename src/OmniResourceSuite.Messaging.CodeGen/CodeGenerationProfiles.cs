namespace OmniResourceSuite.Messaging.CodeGen;

/// <summary>
/// Contributes a governed, deterministic artifact set without changing the normalized contract model.
/// </summary>
public interface ICodeGenerationProfile
{
    string Name { get; }

    int Order { get; }

    IReadOnlyCollection<string> GetExpectedFiles(GenerationPlan plan, GeneratorOptions options);

    Task EmitAsync(
        GenerationPlan plan,
        GeneratorOptions options,
        CancellationToken cancellationToken = default);
}

internal sealed class NeutralContractGenerationProfile : ICodeGenerationProfile
{
    public string Name => GenerationProfileNames.Neutral;

    public int Order => 0;

    public IReadOnlyCollection<string> GetExpectedFiles(GenerationPlan plan, GeneratorOptions options)
    {
        var expected = new HashSet<string>(StringComparer.Ordinal)
        {
            "SchemaDescriptor.g.cs",
            "EventContractCatalogModule.g.cs"
        };

        foreach (var context in plan.Contexts)
        {
            expected.Add($"{context.ContextName}.Events.g.cs");
            if (options.EmitValidators)
                expected.Add($"{context.ContextName}.Validators.g.cs");

            if (context.Messages.Count > 0)
                expected.Add($"{context.ContextName}.SchemaRegistry.g.cs");
        }

        return expected;
    }

    public async Task EmitAsync(
        GenerationPlan plan,
        GeneratorOptions options,
        CancellationToken cancellationToken = default)
    {
        await new CSharpEmitter(options.EmitValidators).EmitAsync(plan, options.OutputDirectory, cancellationToken);
        await new SchemaDescriptorGenerator().EmitAsync(plan, options.OutputDirectory, cancellationToken);
        await new SchemaRegistryGenerator().EmitAsync(plan, options.OutputDirectory, cancellationToken);
        await new EventContractCatalogModuleGenerator().EmitAsync(plan, options.OutputDirectory, cancellationToken);
    }
}

internal sealed class OmniV1GenerationProfile : ICodeGenerationProfile
{
    public string Name => GenerationProfileNames.OmniV1;

    public int Order => 100;

    public IReadOnlyCollection<string> GetExpectedFiles(GenerationPlan plan, GeneratorOptions options) =>
        ["OmniHeaders.g.cs"];

    public Task EmitAsync(
        GenerationPlan plan,
        GeneratorOptions options,
        CancellationToken cancellationToken = default) =>
        new OmniHeadersGenerator().EmitAsync(plan, options.OutputDirectory, cancellationToken);
}

internal sealed class KafkaGenerationProfile : ICodeGenerationProfile
{
    public string Name => GenerationProfileNames.Kafka;

    public int Order => 200;

    public IReadOnlyCollection<string> GetExpectedFiles(GenerationPlan plan, GeneratorOptions options)
    {
        var expected = new HashSet<string>(StringComparer.Ordinal)
        {
            "TopicCatalog.g.cs",
            "SchemaToTopicMap.g.cs",
            "KafkaProvisioningManifest.g.json"
        };

        foreach (var context in plan.Contexts.Where(context => context.Topics.Count > 0))
        {
            expected.Add($"{context.ContextName}.Topics.g.cs");
            var availableTypes = context.Schemas.Select(schema => schema.Name).ToHashSet(StringComparer.Ordinal);
            foreach (var topic in TopicSchemaCollector.Collect(context, availableTypes).Keys)
                expected.Add($"{context.ContextName}.{NameFormatter.ToMemberName(topic)}TopicRegistry.g.cs");
        }

        return expected;
    }

    public async Task EmitAsync(
        GenerationPlan plan,
        GeneratorOptions options,
        CancellationToken cancellationToken = default)
    {
        await new TopicConstantsGenerator().EmitAsync(plan, options.OutputDirectory, cancellationToken);
        await new TopicRegistryGenerator().EmitAsync(plan, options.OutputDirectory, cancellationToken);
        await new TopicCatalogGenerator().EmitAsync(plan, options.OutputDirectory, cancellationToken);
        await new SchemaToTopicMapGenerator().EmitAsync(plan, options.OutputDirectory, cancellationToken);
        await new KafkaProvisioningManifestGenerator().EmitAsync(plan, options.OutputDirectory, cancellationToken);
    }
}
