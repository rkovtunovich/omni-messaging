using System.Globalization;
using System.Text.Json.Nodes;

namespace OmniResourceSuite.Messaging.CodeGen;

internal static class RecoveryContractParser
{
    public static RecoveryContract Parse(
        JsonObject root,
        IReadOnlyDictionary<string, AsyncApiChannel> channels,
        bool requireContract)
    {
        ArgumentNullException.ThrowIfNull(root);
        ArgumentNullException.ThrowIfNull(channels);

        if (!requireContract)
            return HasRecoveryExtensions(root)
                ? CreateEmpty()
                : CreateFixtureDefault(channels);

        if (root["x-omni-outboxOwners"] is null
            && root["x-omni-retiredOutboxProducerDispositions"] is null
            && root["x-omni-recovery"] is null)
            throw new InvalidOperationException(
                "The canonical AsyncAPI contract must declare recovery metadata and outbox ownership.");

        var owners = ParseOwners(RequireObject(root, "x-omni-outboxOwners"));
        var retired = ParseRetired(root["x-omni-retiredOutboxProducerDispositions"]);
        var recovery = RequireObject(root, "x-omni-recovery");
        var topics = ParseTopics(RequireObject(recovery, "topics"), owners);

        ValidateTopicParity(channels, topics);
        ValidateRetiredDispositions(retired, owners, topics);

        return new RecoveryContract(owners, topics, retired);
    }

    private static bool HasRecoveryExtensions(JsonObject root) =>
        root["x-omni-outboxOwners"] is not null
        || root["x-omni-retiredOutboxProducerDispositions"] is not null
        || root["x-omni-recovery"] is not null;

    private static RecoveryContract CreateEmpty() =>
        new(
            new Dictionary<string, OutboxOwnerDefinition>(StringComparer.Ordinal),
            new Dictionary<string, RecoveryTopicPolicy>(StringComparer.Ordinal),
            []);

    private static RecoveryContract CreateFixtureDefault(
        IReadOnlyDictionary<string, AsyncApiChannel> channels)
    {
        var topics = channels.Values
            .Select(channel => channel.TopicName)
            .Distinct(StringComparer.Ordinal)
            .ToDictionary(
                topic => topic,
                _ => new RecoveryTopicPolicy(
                    "UnclassifiedFixture",
                    "NotDeclared",
                    "DL",
                    false,
                    "NotDeclared",
                    "NotDeclared",
                    "NonCanonicalAsyncApiFixture",
                    [],
                    null,
                    null,
                    null),
                StringComparer.Ordinal);

        return new RecoveryContract(
            new Dictionary<string, OutboxOwnerDefinition>(StringComparer.Ordinal),
            topics,
            []);
    }

    private static IReadOnlyDictionary<string, OutboxOwnerDefinition> ParseOwners(JsonObject ownerObject)
    {
        var owners = new Dictionary<string, OutboxOwnerDefinition>(StringComparer.Ordinal);

        foreach (var pair in ownerObject.OrderBy(pair => pair.Key, StringComparer.Ordinal))
        {
            if (pair.Value is not JsonObject owner)
                throw new InvalidOperationException($"Outbox owner '{pair.Key}' must be an object.");

            owners.Add(
                pair.Key,
                new OutboxOwnerDefinition(
                    pair.Key,
                    RequireString(owner, "dbContext", $"outbox owner '{pair.Key}'"),
                    RequireString(owner, "markerType", $"outbox owner '{pair.Key}'")));
        }

        if (owners.Count is 0)
            throw new InvalidOperationException("x-omni-outboxOwners must declare at least one owner.");

        return owners;
    }

    private static IReadOnlyCollection<RetiredOutboxProducerDisposition> ParseRetired(JsonNode? node)
    {
        if (node is not JsonArray retiredArray)
            throw new InvalidOperationException("x-omni-retiredOutboxProducerDispositions must be an explicit array.");

        var retired = new List<RetiredOutboxProducerDisposition>();
        var keys = new HashSet<string>(StringComparer.Ordinal);

        foreach (var entry in retiredArray)
        {
            if (entry is not JsonObject disposition)
                throw new InvalidOperationException("Every retired outbox producer disposition must be an object.");

            var topic = RequireString(disposition, "topic", "retired outbox producer disposition");
            var ownerKey = RequireString(disposition, "outboxOwnerKey", $"retired producer '{topic}'");
            var pairKey = $"{topic}\0{ownerKey}";

            if (!keys.Add(pairKey))
                throw new InvalidOperationException(
                    $"Retired outbox producer disposition '{topic}'/'{ownerKey}' is duplicated.");

            retired.Add(
                new RetiredOutboxProducerDisposition(
                    topic,
                    ownerKey,
                    RequireString(disposition, "disposition", $"retired producer '{topic}'/'{ownerKey}'"),
                    RequireString(disposition, "reason", $"retired producer '{topic}'/'{ownerKey}'")));
        }

        return retired;
    }

    private static IReadOnlyDictionary<string, RecoveryTopicPolicy> ParseTopics(
        JsonObject topicsObject,
        IReadOnlyDictionary<string, OutboxOwnerDefinition> owners)
    {
        var topics = new Dictionary<string, RecoveryTopicPolicy>(StringComparer.Ordinal);

        foreach (var pair in topicsObject.OrderBy(pair => pair.Key, StringComparer.Ordinal))
        {
            if (pair.Value is not JsonObject topic)
                throw new InvalidOperationException($"Recovery topic '{pair.Key}' must be an object.");

            var outboxProducers = RequireStringArray(topic, "outboxProducers", $"recovery topic '{pair.Key}'");
            foreach (var ownerKey in outboxProducers)
            {
                if (!owners.ContainsKey(ownerKey))
                    throw new InvalidOperationException(
                        $"Recovery topic '{pair.Key}' references unknown outbox owner '{ownerKey}'.");
            }

            var policy = new RecoveryTopicPolicy(
                RequireString(topic, "recoveryClass", $"recovery topic '{pair.Key}'"),
                RequireString(topic, "sourceMechanism", $"recovery topic '{pair.Key}'"),
                RequireString(topic, "dlqPolicy", $"recovery topic '{pair.Key}'"),
                RequireBoolean(topic, "externalArchiveRequired", $"recovery topic '{pair.Key}'"),
                RequireString(topic, "offsetStrategy", $"recovery topic '{pair.Key}'"),
                RequireString(topic, "replayWindow", $"recovery topic '{pair.Key}'"),
                RequireString(topic, "objectiveReference", $"recovery topic '{pair.Key}'"),
                outboxProducers,
                ParseValidationRoute(topic["validationRoute"], pair.Key),
                ParseArchiveVerifier(topic["archiveVerifier"], pair.Key),
                ParseEscrow(topic["escrow"], pair.Key));

            ValidatePolicy(pair.Key, policy);
            topics.Add(pair.Key, policy);
        }

        return topics;
    }

    private static RecoveryValidationRoute? ParseValidationRoute(JsonNode? node, string topic)
    {
        if (node is null)
            return null;

        if (node is not JsonObject route)
            throw new InvalidOperationException($"Recovery topic '{topic}' validationRoute must be an object.");

        return new RecoveryValidationRoute(
            RequireString(route, "mode", $"recovery topic '{topic}' validation route"),
            RequireString(route, "destination", $"recovery topic '{topic}' validation route"),
            RequireStringArray(route, "acceptedSchemaIds", $"recovery topic '{topic}' validation route"),
            ReadOptionalString(route, "producerIdentity"),
            ReadOptionalString(route, "consumerIdentity"),
            ReadOptionalString(route, "consumerGroupPolicy"),
            ReadOptionalString(route, "replayDlqTopic"));
    }

    private static RecoveryArchiveVerifierPolicy? ParseArchiveVerifier(JsonNode? node, string topic)
    {
        if (node is null)
            return null;

        if (node is not JsonObject verifier)
            throw new InvalidOperationException($"Recovery topic '{topic}' archiveVerifier must be an object.");

        return new RecoveryArchiveVerifierPolicy(
            RequireString(verifier, "callerKey", $"recovery topic '{topic}' archive verifier"),
            RequireString(verifier, "topic", $"recovery topic '{topic}' archive verifier"),
            RequireString(verifier, "prefixTemplate", $"recovery topic '{topic}' archive verifier"),
            RequireString(verifier, "audience", $"recovery topic '{topic}' archive verifier"),
            RequireString(verifier, "scope", $"recovery topic '{topic}' archive verifier"),
            RequireString(verifier, "kubernetesServiceAccountKey", $"recovery topic '{topic}' archive verifier"));
    }

    private static RecoveryEscrowPolicy? ParseEscrow(JsonNode? node, string topic)
    {
        if (node is null)
            return null;

        if (node is not JsonObject escrow)
            throw new InvalidOperationException($"Recovery topic '{topic}' escrow must be an object.");

        return new RecoveryEscrowPolicy(
            RequireString(escrow, "consumerKey", $"recovery topic '{topic}' escrow"),
            RequireString(escrow, "keyReference", $"recovery topic '{topic}' escrow"),
            RequireString(escrow, "keyVersion", $"recovery topic '{topic}' escrow"),
            RequireString(escrow, "retention", $"recovery topic '{topic}' escrow"),
            RequireString(escrow, "reconciliationWorker", $"recovery topic '{topic}' escrow"),
            RequireInt32(escrow, "hardRowLimit", $"recovery topic '{topic}' escrow"),
            RequireInt64(escrow, "hardEncryptedByteLimit", $"recovery topic '{topic}' escrow"),
            RequireDecimal(escrow, "warningUtilization", $"recovery topic '{topic}' escrow"));
    }

    private static void ValidatePolicy(string topic, RecoveryTopicPolicy policy)
    {
        if (policy.DlqPolicy is not ("D0" or "DL" or "DX"))
            throw new InvalidOperationException(
                $"Recovery topic '{topic}' has unsupported DLQ policy '{policy.DlqPolicy}'.");

        if (policy.DlqPolicy is "D0")
        {
            if (!policy.ExternalArchiveRequired)
                throw new InvalidOperationException($"D0 recovery topic '{topic}' must require an external archive.");

            if (policy.ValidationRoute is null || policy.ArchiveVerifier is null || policy.Escrow is null)
                throw new InvalidOperationException(
                    $"D0 recovery topic '{topic}' must declare validationRoute, archiveVerifier, and escrow.");

            var sourceTopic = topic.EndsWith(".dlq", StringComparison.Ordinal)
                ? topic[..^4]
                : topic;
            if (!string.Equals(policy.ArchiveVerifier.Topic, sourceTopic, StringComparison.Ordinal))
                throw new InvalidOperationException(
                    $"D0 recovery topic '{topic}' archive verifier topic '{policy.ArchiveVerifier.Topic}' does not match source topic '{sourceTopic}'.");

            if (policy.Escrow.HardRowLimit <= 0 || policy.Escrow.HardEncryptedByteLimit <= 0)
                throw new InvalidOperationException($"D0 recovery topic '{topic}' escrow limits must be positive.");

            if (policy.Escrow.WarningUtilization <= 0 || policy.Escrow.WarningUtilization >= 1)
                throw new InvalidOperationException(
                    $"D0 recovery topic '{topic}' escrow warningUtilization must be greater than zero and less than one.");
        }
        else if (policy.ExternalArchiveRequired || policy.ValidationRoute is not null
                 || policy.ArchiveVerifier is not null || policy.Escrow is not null)
        {
            throw new InvalidOperationException(
                $"Non-D0 recovery topic '{topic}' cannot declare D0 archive, validation, verifier, or escrow behavior.");
        }
    }

    private static void ValidateTopicParity(
        IReadOnlyDictionary<string, AsyncApiChannel> channels,
        IReadOnlyDictionary<string, RecoveryTopicPolicy> topics)
    {
        var channelTopics = channels.Values
            .Select(channel => channel.TopicName)
            .ToHashSet(StringComparer.Ordinal);
        var missing = channelTopics.Except(topics.Keys, StringComparer.Ordinal).Order(StringComparer.Ordinal).ToArray();
        var extra = topics.Keys.Except(channelTopics, StringComparer.Ordinal).Order(StringComparer.Ordinal).ToArray();

        if ((missing, extra) is ([], []))
            return;

        throw new InvalidOperationException(
            $"Recovery contract topic parity failed. Missing: [{string.Join(", ", missing)}]. Extra: [{string.Join(", ", extra)}].");
    }

    private static void ValidateRetiredDispositions(
        IReadOnlyCollection<RetiredOutboxProducerDisposition> retired,
        IReadOnlyDictionary<string, OutboxOwnerDefinition> owners,
        IReadOnlyDictionary<string, RecoveryTopicPolicy> topics)
    {
        foreach (var disposition in retired)
        {
            if (!owners.ContainsKey(disposition.OutboxOwnerKey))
                throw new InvalidOperationException(
                    $"Retired producer '{disposition.Topic}' references unknown outbox owner '{disposition.OutboxOwnerKey}'.");

            if (topics.TryGetValue(disposition.Topic, out var active)
                && active.OutboxProducers.Contains(disposition.OutboxOwnerKey, StringComparer.Ordinal))
                throw new InvalidOperationException(
                    $"Retired producer '{disposition.Topic}'/'{disposition.OutboxOwnerKey}' is still active.");
        }
    }

    private static JsonObject RequireObject(JsonObject source, string propertyName)
    {
        if (source[propertyName] is JsonObject value)
            return value;

        throw new InvalidOperationException($"{propertyName} must be an object.");
    }

    private static string RequireString(JsonObject source, string propertyName, string owner)
    {
        var value = ReadOptionalString(source, propertyName);
        return !string.IsNullOrWhiteSpace(value)
            ? value
            : throw new InvalidOperationException($"{owner} must declare non-empty {propertyName}.");
    }

    private static string? ReadOptionalString(JsonObject source, string propertyName)
    {
        return source[propertyName] is JsonValue value && value.TryGetValue<string>(out var text)
            ? text?.Trim()
            : null;
    }

    private static IReadOnlyList<string> RequireStringArray(
        JsonObject source,
        string propertyName,
        string owner)
    {
        if (source[propertyName] is not JsonArray array)
            throw new InvalidOperationException($"{owner} must declare explicit {propertyName} array.");

        var values = array
            .Select(node => node is JsonValue value && value.TryGetValue<string>(out var text) ? text?.Trim() : null)
            .Where(value => !string.IsNullOrWhiteSpace(value))
            .Cast<string>()
            .ToArray();

        if (values.Length.CompareTo(array.Count) is not 0
            || values.Distinct(StringComparer.Ordinal).Count().CompareTo(values.Length) is not 0)
            throw new InvalidOperationException(
                $"{owner} {propertyName} must contain unique, non-empty string values.");

        return values;
    }

    private static bool RequireBoolean(JsonObject source, string propertyName, string owner)
    {
        if (source[propertyName] is JsonValue value)
        {
            if (value.TryGetValue<bool>(out var result))
                return result;

            if (value.TryGetValue<string>(out var text) && bool.TryParse(text, out result))
                return result;
        }

        throw new InvalidOperationException($"{owner} must declare boolean {propertyName}.");
    }

    private static int RequireInt32(JsonObject source, string propertyName, string owner)
    {
        var value = ReadNumber(source, propertyName, owner);
        return int.TryParse(value, NumberStyles.Integer, CultureInfo.InvariantCulture, out var result)
            ? result
            : throw new InvalidOperationException($"{owner} {propertyName} must be an integer.");
    }

    private static long RequireInt64(JsonObject source, string propertyName, string owner)
    {
        var value = ReadNumber(source, propertyName, owner);
        return long.TryParse(value, NumberStyles.Integer, CultureInfo.InvariantCulture, out var result)
            ? result
            : throw new InvalidOperationException($"{owner} {propertyName} must be an integer.");
    }

    private static decimal RequireDecimal(JsonObject source, string propertyName, string owner)
    {
        var value = ReadNumber(source, propertyName, owner);
        return decimal.TryParse(value, NumberStyles.Number, CultureInfo.InvariantCulture, out var result)
            ? result
            : throw new InvalidOperationException($"{owner} {propertyName} must be a decimal.");
    }

    private static string ReadNumber(JsonObject source, string propertyName, string owner)
    {
        if (source[propertyName] is JsonValue value)
            return value.ToJsonString().Trim('"');

        throw new InvalidOperationException($"{owner} must declare numeric {propertyName}.");
    }
}
