namespace Infrastructure.Messaging.Serialization;

/// <summary>
/// Configures runtime overrides for logical-route codec selection.
/// </summary>
public sealed record RouteCodecOptions
{
    public string? DefaultContentType { get; init; }

    public List<string> AllowedContentTypes { get; init; } = [];
}

/// <summary>
/// Binds configuration for logical-route codec and ordering policies.
/// </summary>
public sealed record OmniEventsOptions
{
    public const string SectionName = "OmniEvents";

    public bool StrictRouteCatalog { get; init; }

    public bool AllowMigrationWidening { get; init; }

    public bool AllowNarrowing { get; init; }

    public Dictionary<string, RouteCodecOptions> RouteOverrides { get; init; } = new(StringComparer.OrdinalIgnoreCase);

    public Dictionary<string, RouteOrderingOptions> Ordering { get; init; } = new(StringComparer.OrdinalIgnoreCase);
}

public enum OrderingKeyMode
{
    None = 0,
    ByProperty = 1,
    Composite = 2
}

public sealed record OrderingKeyRuleOptions
{
    public OrderingKeyMode Mode { get; init; }

    public string? Property { get; init; }

    public List<string> Properties { get; init; } = [];
}

public sealed record RouteOrderingOptions
{
    public OrderingKeyRuleOptions Rule { get; init; } = new();

    public Dictionary<string, OrderingKeyRuleOptions> SchemaOverrides { get; init; } = new(StringComparer.OrdinalIgnoreCase);
}
