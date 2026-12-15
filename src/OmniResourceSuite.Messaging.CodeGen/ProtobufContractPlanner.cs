namespace OmniResourceSuite.Messaging.CodeGen;

internal static class ProtobufContractPlanner
{
    internal static IReadOnlyCollection<ProtobufContractMetadataPlan> Build(
        AsyncApiDocumentModel document,
        IReadOnlyCollection<ContextPlan> contexts)
    {
        var typeCandidates = contexts
            .SelectMany(context => context.Schemas
                .Where(schema => !schema.IsExternal)
                .Select(schema => new GeneratedTypeCandidate(
                    schema.Name,
                    $"{context.Namespace}.{schema.Name}",
                    context.Namespace,
                    schema.IsPrimary)))
            .GroupBy(item => item.Name, StringComparer.Ordinal)
            .ToDictionary(
                group => group.Key,
                group => (IReadOnlyCollection<GeneratedTypeCandidate>)[.. group
                    .DistinctBy(item => item.TypeName, StringComparer.Ordinal)
                    .OrderByDescending(item => item.IsPrimary)
                    .ThenBy(item => item.TypeName, StringComparer.Ordinal)],
                StringComparer.Ordinal);
        var builders = new Dictionary<string, ProtobufContractMetadataBuilder>(StringComparer.Ordinal);

        foreach (var schema in document.Schemas.Values.OrderBy(schema => schema.Name, StringComparer.Ordinal))
        {
            if (schema.ProtobufMetadata is not { } metadata
                || !typeCandidates.TryGetValue(schema.Name, out var contractCandidates))
                continue;

            foreach (var contractCandidate in contractCandidates)
            {
                var contractTypeName = contractCandidate.TypeName;
                var contractNamespace = contractCandidate.Namespace;

                if (metadata.BaseSchemaName is { } baseSchemaName
                    && metadata.SubtypeFieldNumber is { } subtypeFieldNumber
                    && ResolveGeneratedTypeName(
                        typeCandidates,
                        baseSchemaName,
                        contractNamespace) is { } baseTypeName)
                {
                    var baseBuilder = GetBuilder(builders, baseTypeName);
                    baseBuilder.Subtypes.Add(new ProtobufSubtypeMetadataPlan(subtypeFieldNumber, contractTypeName));
                }

                if (metadata.EnumDefaults.Count is 0)
                    continue;

                var builder = GetBuilder(builders, contractTypeName);
                foreach (var memberDefault in metadata.EnumDefaults)
                {
                    var enumTypeName = memberDefault.IsInline
                        ? $"{contractNamespace}.{memberDefault.EnumSchemaName}"
                        : ResolveGeneratedTypeName(
                            typeCandidates,
                            memberDefault.EnumSchemaName,
                            contractNamespace);
                    if (enumTypeName is null)
                        throw new InvalidOperationException(
                            $"Enum schema '{memberDefault.EnumSchemaName}' used by '{schema.Name}' has no generated CLR type.");

                    builder.MemberDefaults.Add(new ProtobufMemberDefaultMetadataPlan(
                        memberDefault.FieldNumber,
                        enumTypeName,
                        memberDefault.Value));
                }
            }
        }

        return [.. builders
            .OrderBy(pair => pair.Key, StringComparer.Ordinal)
            .Select(pair => new ProtobufContractMetadataPlan(
                pair.Key,
                [.. pair.Value.Subtypes.OrderBy(subtype => subtype.FieldNumber)],
                [.. pair.Value.MemberDefaults.OrderBy(member => member.FieldNumber)]))];
    }

    private static string? ResolveGeneratedTypeName(
        IReadOnlyDictionary<string, IReadOnlyCollection<GeneratedTypeCandidate>> typeCandidates,
        string schemaName,
        string? preferredNamespace = null)
    {
        if (!typeCandidates.TryGetValue(schemaName, out var candidates))
            return null;

        if (!string.IsNullOrWhiteSpace(preferredNamespace))
        {
            var sameNamespace = candidates.FirstOrDefault(candidate =>
                string.Equals(candidate.Namespace, preferredNamespace, StringComparison.Ordinal));
            if (sameNamespace is not null)
                return sameNamespace.TypeName;
        }

        return candidates.First().TypeName;
    }

    private static ProtobufContractMetadataBuilder GetBuilder(
        IDictionary<string, ProtobufContractMetadataBuilder> builders,
        string contractTypeName)
    {
        if (builders.TryGetValue(contractTypeName, out var builder))
            return builder;

        builder = new ProtobufContractMetadataBuilder();
        builders[contractTypeName] = builder;
        return builder;
    }

    private sealed class ProtobufContractMetadataBuilder
    {
        public List<ProtobufSubtypeMetadataPlan> Subtypes { get; } = [];

        public List<ProtobufMemberDefaultMetadataPlan> MemberDefaults { get; } = [];
    }

    private sealed record GeneratedTypeCandidate(
        string Name,
        string TypeName,
        string Namespace,
        bool IsPrimary);
}
