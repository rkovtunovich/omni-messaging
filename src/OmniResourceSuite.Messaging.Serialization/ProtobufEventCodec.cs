using System.IO;
using System.Linq;
using System.Text.Json;
using Contracts.Events;
using Infrastructure.Messaging.Runtime.Catalogs;
using Infrastructure.Messaging.Runtime.Envelopes;
using ProtoBuf;
using ProtoBuf.Meta;

namespace Infrastructure.Messaging.Serialization;

/// <summary>
/// Event codec for Protobuf payloads using registered contract metadata and runtime type model configuration.
/// </summary>
public sealed class ProtobufEventCodec : IEventCodec
{
    private readonly EventEnvelopeHeaderNames headerNames;

    public ProtobufEventCodec(EventEnvelopeProfile envelopeProfile)
        : this(envelopeProfile, EmptyEventCodecMetadataCatalog.Instance)
    {
    }

    public ProtobufEventCodec(
        EventEnvelopeProfile envelopeProfile,
        IEventCodecMetadataCatalog metadataCatalog)
    {
        ArgumentNullException.ThrowIfNull(envelopeProfile);
        ArgumentNullException.ThrowIfNull(metadataCatalog);
        headerNames = envelopeProfile.Headers;
        RuntimeModel = CreateTypeModel(metadataCatalog);
    }

    internal RuntimeTypeModel RuntimeModel { get; }

    public string ContentType => "application/x-protobuf";

    public EventMetadata ReadEnvelope(IReadOnlyDictionary<string, string?> headers, ReadOnlyMemory<byte> payload, JsonSerializerOptions serializerOptions)
    {
        ArgumentNullException.ThrowIfNull(headers);
        ArgumentNullException.ThrowIfNull(serializerOptions);

        var schemaId = headers.GetHeaderValue(headerNames.SchemaId);
        var schemaVersion = headers.GetHeaderValue(headerNames.SchemaVersion).ToSchemaVersion();
        var contentType = headers.GetHeaderValue(headerNames.ContentType) ?? ContentType;

        if (string.IsNullOrWhiteSpace(schemaId) || schemaVersion is null)
            throw new UnknownSchemaException(schemaId, schemaVersion, "Schema metadata could not be resolved from headers.");

        return new EventMetadata(schemaId, schemaVersion.Value, EventCodecRegistry.NormalizeContentType(contentType));
    }

    public object Decode(ReadOnlyMemory<byte> payload, Type eventType, JsonSerializerOptions serializerOptions)
    {
        ArgumentNullException.ThrowIfNull(eventType);
        // Protobuf contracts are configured via compile-time attributes; runtime serializer options are not supported.
        ArgumentNullException.ThrowIfNull(serializerOptions);

        var eventTypeName = eventType.FullName ?? eventType.Name;

        if (!typeof(IEvent).IsAssignableFrom(eventType))
            throw new DecodeException(eventTypeName, ContentType, $"Type '{eventTypeName}' must implement {nameof(IEvent)} to be deserialized.");

        try
        {
            using var stream = new MemoryStream(payload.ToArray());
            var deserialized = RuntimeModel.Deserialize(eventType, stream);
            return deserialized is null
                ? throw new DecodeException(eventTypeName, ContentType, "Protobuf codec returned null instance.")
                : deserialized;
        }
        catch (ProtoException exception)
        {
            throw new DecodeException(eventTypeName, ContentType, "Protobuf decoding failed.", exception);
        }
    }

    public ReadOnlyMemory<byte> Encode(object @event, JsonSerializerOptions serializerOptions)
    {
        ArgumentNullException.ThrowIfNull(@event);
        ArgumentNullException.ThrowIfNull(serializerOptions);

        try
        {
            using var stream = new MemoryStream();
            RuntimeModel.Serialize(stream, @event);
            return stream.ToArray();
        }
        catch (Exception exception)
        {
            throw new EncodeException(@event.GetType().FullName ?? @event.GetType().Name, ContentType, "Protobuf encoding failed.", exception);
        }
    }

    public OutboundTransportMessage WriteEnvelope(
        OutboundTransportMessage outboundEvent,
        JsonSerializerOptions serializerOptions)
    {
        ArgumentNullException.ThrowIfNull(outboundEvent);
        ArgumentNullException.ThrowIfNull(serializerOptions);

        return outboundEvent.WithNormalizedEnvelope(headerNames);
    }

    private static RuntimeTypeModel CreateTypeModel(IEventCodecMetadataCatalog metadataCatalog)
    {
        var model = RuntimeTypeModel.Create();

        model.Add(typeof(DateTimeOffset), false)
            .SetSurrogate(typeof(DateTimeOffsetSurrogate));

        foreach (var descriptor in metadataCatalog.ProtobufContracts.Values
                     .OrderBy(descriptor => descriptor.ContractType.FullName, StringComparer.Ordinal))
        {
            var metaType = model[descriptor.ContractType];
            foreach (var memberDefault in descriptor.MemberDefaults)
            {
                var member = metaType[memberDefault.FieldNumber]
                    ?? throw new InvalidOperationException(
                        $"Protobuf contract '{descriptor.ContractType.FullName}' has no member with field number " +
                        $"'{memberDefault.FieldNumber}' required by its codec metadata.");
                member.DefaultValue = memberDefault.Value;
            }
        }

        foreach (var descriptor in metadataCatalog.ProtobufContracts.Values
                     .OrderBy(descriptor => descriptor.ContractType.FullName, StringComparer.Ordinal))
        {
            var metaType = model[descriptor.ContractType];
            foreach (var subtype in descriptor.Subtypes.OrderBy(subtype => subtype.FieldNumber))
                AddSubTypeIfMissing(metaType, subtype.FieldNumber, subtype.DerivedType);
        }

        return model;
    }

    [ProtoContract]
    private struct DateTimeOffsetSurrogate
    {
        [ProtoMember(1)]
        public DateTime UtcDateTime { get; set; }

        [ProtoMember(2)]
        public short OffsetMinutes { get; set; }

        public static implicit operator DateTimeOffset(DateTimeOffsetSurrogate value)
        {
            var utcDateTime = DateTime.SpecifyKind(value.UtcDateTime, DateTimeKind.Utc);
            return new DateTimeOffset(utcDateTime).ToOffset(TimeSpan.FromMinutes(value.OffsetMinutes));
        }

        public static implicit operator DateTimeOffsetSurrogate(DateTimeOffset value) =>
            new() { UtcDateTime = value.UtcDateTime, OffsetMinutes = (short)value.Offset.TotalMinutes };
    }

    private static void AddSubTypeIfMissing(MetaType metaType, int fieldNumber, Type derivedType)
    {
        if (metaType.GetSubtypes().Any(subType => subType.DerivedType.Type == derivedType))
            return;

        metaType.AddSubType(fieldNumber, derivedType);
    }

    private sealed class EmptyEventCodecMetadataCatalog : IEventCodecMetadataCatalog
    {
        public static EmptyEventCodecMetadataCatalog Instance { get; } = new();

        public IReadOnlyDictionary<Type, ProtobufContractDescriptor> ProtobufContracts { get; } =
            new Dictionary<Type, ProtobufContractDescriptor>();
    }
}
