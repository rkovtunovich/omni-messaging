namespace OmniResourceSuite.Messaging.CodeGen;

/// <summary>
/// Declares profile-owned requirements that must be enforced while normalizing an AsyncAPI document.
/// </summary>
public sealed record SchemaTransformationOptions
{
    public bool RequireKafkaContract { get; init; }
}
