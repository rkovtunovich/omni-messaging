namespace Infrastructure.Messaging.Runtime.Catalogs;

/// <summary>
/// Describes one event schema without binding it to a transport.
/// </summary>
public sealed record EventSchemaDescriptor(
    string SchemaId,
    int Version,
    Type ClrType,
    string DefaultContentType,
    IReadOnlyList<string> SupportedContentTypes);

/// <summary>
/// Describes one logical event route and its supported payload formats.
/// </summary>
public sealed record EventRouteDescriptor(
    string Route,
    string DefaultContentType,
    IReadOnlyList<string> AllowedContentTypes,
    IReadOnlyList<string> SchemaIds,
    RouteTransportRequirements? TransportRequirements = null);

/// <summary>
/// Describes security classification for a logical route.
/// </summary>
public sealed record EventSecurityPolicyDescriptor(
    string Route,
    bool IsSensitive);

/// <summary>
/// Describes consumer processing policy for a logical route.
/// </summary>
public sealed record EventConsumerPolicyDescriptor(
    string Route,
    bool RequiresIdempotency,
    string? IdempotencyKey,
    string? OrderingKeyPath);

/// <summary>
/// Describes one Protobuf inheritance relationship owned by a generated contract package.
/// </summary>
public sealed record ProtobufSubtypeDescriptor(
    int FieldNumber,
    Type DerivedType);

/// <summary>
/// Describes a Protobuf member default that differs from the CLR default.
/// </summary>
public sealed record ProtobufMemberDefaultDescriptor(
    int FieldNumber,
    object Value);

/// <summary>
/// Describes the Protobuf runtime-model contribution for one contract type.
/// </summary>
public sealed record ProtobufContractDescriptor(
    Type ContractType,
    IReadOnlyList<ProtobufSubtypeDescriptor> Subtypes,
    IReadOnlyList<ProtobufMemberDefaultDescriptor> MemberDefaults);
