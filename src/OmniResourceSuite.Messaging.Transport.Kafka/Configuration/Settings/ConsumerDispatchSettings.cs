using Infrastructure.Messaging.Abstraction;

namespace Infrastructure.Messaging.Kafka.Configuration.Settings;

/// <summary>
/// Configures dispatch parallelism defaults and overrides per schema.
/// </summary>
public sealed class ConsumerDispatchSettings
{
    public bool? ParallelHandlersEnabled { get; set; }

    public int? MaxDegreeOfParallelism { get; set; }

    public Dictionary<string, EventDispatchOverride>? EventOverrides { get; set; }
}

/// <summary>
/// Overrides dispatch options for a specific schema.
/// </summary>
public sealed class EventDispatchOverride
{
    public bool? ParallelHandlersEnabled { get; set; }

    public int? MaxDegreeOfParallelism { get; set; }
}

/// <summary>
/// Resolved dispatch options including defaults and per-schema overrides.
/// </summary>
public sealed record ConsumerDispatchProfile(
    EventDispatchOptions Defaults,
    IReadOnlyDictionary<string, EventDispatchOptions> Overrides)
{
    /// <summary>
    /// Resolves dispatch options for the specified schema identifier.
    /// </summary>
    /// <param name="schemaId">The schema identifier to resolve.</param>
    /// <returns>The dispatch options to use.</returns>
    public EventDispatchOptions Resolve(string? schemaId)
    {
        if (schemaId is not null && Overrides.TryGetValue(schemaId, out var options))
            return options;

        return Defaults;
    }
}
