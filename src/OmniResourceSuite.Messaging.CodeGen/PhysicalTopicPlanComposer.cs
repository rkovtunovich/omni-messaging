namespace OmniResourceSuite.Messaging.CodeGen;

internal sealed record PhysicalTopicPlan(
    string ContextName,
    TopicPlan Descriptor,
    IReadOnlyList<string> MessageNames);

internal static class PhysicalTopicPlanComposer
{
    public static IReadOnlyCollection<PhysicalTopicPlan> Compose(GenerationPlan plan)
    {
        ArgumentNullException.ThrowIfNull(plan);

        var topics = new Dictionary<string, PhysicalTopicPlan>(StringComparer.Ordinal);

        foreach (var context in plan.Contexts.OrderBy(candidate => candidate.ContextName, StringComparer.Ordinal))
        {
            foreach (var descriptor in context.TopicPlans.Values.OrderBy(candidate => candidate.Topic, StringComparer.Ordinal))
            {
                var messageNames = context.TopicMessages.TryGetValue(descriptor.Topic, out var messages)
                    ? messages
                    : [];

                if (!topics.TryGetValue(descriptor.Topic, out var existing))
                {
                    topics[descriptor.Topic] = new PhysicalTopicPlan(
                        context.ContextName,
                        descriptor,
                        [.. messageNames.Order(StringComparer.Ordinal)]);
                    continue;
                }

                topics[descriptor.Topic] = existing with
                {
                    Descriptor = existing.Descriptor with
                    {
                        IsSensitive = existing.Descriptor.IsSensitive || descriptor.IsSensitive
                    },
                    MessageNames =
                    [
                        .. existing.MessageNames
                            .Concat(messageNames)
                            .Distinct(StringComparer.Ordinal)
                            .Order(StringComparer.Ordinal)
                    ]
                };
            }
        }

        return [.. topics.Values.OrderBy(topic => topic.Descriptor.Topic, StringComparer.Ordinal)];
    }
}
