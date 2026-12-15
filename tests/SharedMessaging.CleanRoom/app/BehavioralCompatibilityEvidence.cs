using System.Text.Json;
using Infrastructure.Messaging.Runtime.Catalogs;
using Infrastructure.Messaging.Runtime.Envelopes;

internal sealed class BehavioralCompatibilityEvidence(
    IReadOnlyDictionary<string, BehavioralCompatibilityEvidence.CombinationEvidence> combinationsByTransport)
{
    internal static BehavioralCompatibilityEvidence Load()
    {
        var path = Path.Combine(AppContext.BaseDirectory, "shared-messaging.compatibility.json");
        using var document = JsonDocument.Parse(File.ReadAllText(path));
        var combinations = new Dictionary<string, CombinationEvidence>(StringComparer.Ordinal);

        foreach (var element in document.RootElement.GetProperty("supportedCombinations").EnumerateArray())
        {
            var combinationId = RequiredString(element.GetProperty("id"), "combination id");
            var transportName = RequiredString(
                element.GetProperty("adapter").GetProperty("id"),
                $"adapter id for {combinationId}");
            var envelopeProfile = element.GetProperty("envelopeProfile");
            var envelopeHeaders = envelopeProfile.GetProperty("headers");
            var wireSchema = element.GetProperty("wireSchema");
            HashSet<string> required =
            [
                .. element.GetProperty("behavioralContractIds")
                    .EnumerateArray()
                    .Select(item => RequiredString(item, $"behavioral contract for {combinationId}"))
            ];
            if (!combinations.TryAdd(
                    transportName,
                    new CombinationEvidence(
                        combinationId,
                        new EnvelopeProfileEvidence(
                            RequiredString(envelopeProfile.GetProperty("id"), $"envelope profile id for {combinationId}"),
                            RequiredPositiveInt(
                                envelopeProfile.GetProperty("version"),
                                $"envelope profile version for {combinationId}"),
                            new EnvelopeHeaderEvidence(
                                RequiredString(envelopeHeaders.GetProperty("contentType"), $"content-type header for {combinationId}"),
                                RequiredString(envelopeHeaders.GetProperty("schemaId"), $"schema-id header for {combinationId}"),
                                RequiredString(envelopeHeaders.GetProperty("schemaVersion"), $"schema-version header for {combinationId}"),
                                RequiredString(envelopeHeaders.GetProperty("eventId"), $"event-id header for {combinationId}"),
                                RequiredString(envelopeHeaders.GetProperty("correlationId"), $"correlation-id header for {combinationId}"),
                                RequiredString(envelopeHeaders.GetProperty("traceParent"), $"trace-parent header for {combinationId}"))),
                        new WireSchemaEvidence(
                            RequiredString(wireSchema.GetProperty("id"), $"wire-schema id for {combinationId}"),
                            RequiredPositiveInt(
                                wireSchema.GetProperty("version"),
                                $"wire-schema version for {combinationId}"),
                            RequiredString(wireSchema.GetProperty("format"), $"wire-schema format for {combinationId}")),
                        required,
                        [])))
                throw new InvalidOperationException(
                    $"Compatibility matrix contains duplicate transport '{transportName}'.");
        }

        return new BehavioralCompatibilityEvidence(combinations);
    }

    internal void Cover(string transportName, params string[] behavioralContractIds)
    {
        var combination = GetCombination(transportName);

        foreach (var contractId in behavioralContractIds)
        {
            if (!combination.Required.Contains(contractId))
                throw new InvalidOperationException(
                    $"Combination '{combination.Id}' does not require behavioral contract '{contractId}'.");
            combination.Covered.Add(contractId);
        }
    }

    internal void VerifyContractDimensions(
        string transportName,
        EventEnvelopeProfile envelopeProfile,
        EventSchemaDescriptor wireSchema)
    {
        var combination = GetCombination(transportName);
        var expectedProfile = combination.EnvelopeProfile;
        var expectedHeaders = expectedProfile.Headers;
        var observedHeaders = envelopeProfile.Headers;
        CleanRoomAssertions.Require(
            string.Equals(expectedProfile.Id, envelopeProfile.Name, StringComparison.Ordinal)
            && expectedProfile.Id.EndsWith($"-v{expectedProfile.Version}", StringComparison.Ordinal)
            && string.Equals(expectedHeaders.ContentType, observedHeaders.ContentType, StringComparison.Ordinal)
            && string.Equals(expectedHeaders.SchemaId, observedHeaders.SchemaId, StringComparison.Ordinal)
            && string.Equals(expectedHeaders.SchemaVersion, observedHeaders.SchemaVersion, StringComparison.Ordinal)
            && string.Equals(expectedHeaders.EventId, observedHeaders.EventId, StringComparison.Ordinal)
            && string.Equals(expectedHeaders.CorrelationId, observedHeaders.CorrelationId, StringComparison.Ordinal)
            && string.Equals(expectedHeaders.TraceParent, observedHeaders.TraceParent, StringComparison.Ordinal),
            $"Combination '{combination.Id}' executed a different envelope profile than the compatibility matrix.");

        var expectedWireSchema = combination.WireSchema;
        var expectedContentType = expectedWireSchema.Format switch
        {
            "json" => "application/json",
            _ => throw new InvalidOperationException(
                $"Combination '{combination.Id}' declares unsupported wire format '{expectedWireSchema.Format}'.")
        };
        CleanRoomAssertions.Require(
            string.Equals(expectedWireSchema.Id, wireSchema.SchemaId, StringComparison.Ordinal)
            && expectedWireSchema.Version == wireSchema.Version
            && string.Equals(expectedContentType, wireSchema.DefaultContentType, StringComparison.Ordinal)
            && wireSchema.SupportedContentTypes.Contains(expectedContentType, StringComparer.Ordinal),
            $"Combination '{combination.Id}' executed a different wire schema than the compatibility matrix.");
    }

    internal void CoverAll(params string[] behavioralContractIds)
    {
        foreach (var transportName in combinationsByTransport.Keys)
            Cover(transportName, behavioralContractIds);
    }

    internal void VerifyComplete()
    {
        foreach (var combination in combinationsByTransport.Values)
        {
            var missing = combination.Required.Except(combination.Covered).Order().ToArray();
            if (missing.Length is not 0)
                throw new InvalidOperationException(
                    $"Combination '{combination.Id}' lacks behavioral evidence: {string.Join(", ", missing)}.");
        }
    }

    private static string RequiredString(JsonElement element, string description) =>
        element.GetString() is { Length: > 0 } value
            ? value
            : throw new InvalidOperationException(
                $"Compatibility matrix contains an empty {description}.");

    private static int RequiredPositiveInt(JsonElement element, string description)
    {
        if (!element.TryGetInt32(out var value) || value <= 0)
            throw new InvalidOperationException(
                $"Compatibility matrix contains an invalid {description}.");

        return value;
    }

    private CombinationEvidence GetCombination(string transportName) =>
        combinationsByTransport.TryGetValue(transportName, out var combination)
            ? combination
            : throw new InvalidOperationException(
                $"Transport '{transportName}' is not present in the compatibility matrix.");

    internal sealed record CombinationEvidence(
        string Id,
        EnvelopeProfileEvidence EnvelopeProfile,
        WireSchemaEvidence WireSchema,
        IReadOnlySet<string> Required,
        HashSet<string> Covered);

    internal sealed record EnvelopeProfileEvidence(
        string Id,
        int Version,
        EnvelopeHeaderEvidence Headers);

    internal sealed record EnvelopeHeaderEvidence(
        string ContentType,
        string SchemaId,
        string SchemaVersion,
        string EventId,
        string CorrelationId,
        string TraceParent);

    internal sealed record WireSchemaEvidence(
        string Id,
        int Version,
        string Format);
}
