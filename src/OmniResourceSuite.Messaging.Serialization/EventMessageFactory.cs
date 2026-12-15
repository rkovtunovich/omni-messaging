using System.Diagnostics;
using System.Text.Json;
using Contracts.Events;
using Contracts.Events.Generated;
using Core.Abstraction.Services;
using Infrastructure.Messaging.Abstraction;
using Infrastructure.Messaging.Runtime.Catalogs;
using Infrastructure.Messaging.Runtime.Envelopes;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Infrastructure.Messaging.Serialization;

public sealed class EventMessageFactory(
    IEventCodecRegistry codecRegistry,
    IEventDeserializer deserializer,
    IRouteRuntimePolicy routePolicy,
    IEventSchemaCatalog schemaCatalog,
    IEventRouteCatalog routeCatalog,
    ITransportBindingCatalog bindingCatalog,
    EventEnvelopeProfile envelopeProfile,
    IOrderingKeyResolver orderingKeyResolver,
    IGuidGenerator guidGenerator,
    IOptions<JsonSerializerOptions> serializerOptions,
    IHostEnvironment hostEnvironment,
    ILogger<EventMessageFactory> logger) : IEventMessageFactory, IInboundEventDecoder
{
    private readonly JsonSerializerOptions serializerOptions = serializerOptions.Value;

    public OutboundTransportMessage Create(IEvent @event)
    {
        ArgumentNullException.ThrowIfNull(@event);
        EnsureEventId(@event);

        var schema = schemaCatalog.Get(@event.SchemaId);
        var route = ResolveRoute(@event.SchemaId);
        var routeDescriptor = routePolicy.Get(route);
        var binding = bindingCatalog.GetForRoute(route);
        var contentType = ResolveContentType(routeDescriptor, schema);
        var codec = ResolveCodec(contentType, route);
        var payload = codec.Encode(@event, serializerOptions);
        var headers = BuildHeaders(@event, hostEnvironment.ApplicationName);
        var message = OutboundTransportMessage.Create(
            @event.EventId,
            @event.SchemaId,
            @event.Version,
            binding.Snapshot(),
            contentType,
            headers,
            payload);
        var envelope = codec.WriteEnvelope(message, serializerOptions);
        var orderingKey = orderingKeyResolver.TryResolve(new EventOrderingContext(
            route,
            envelope.ContractId,
            envelope.ContractVersion,
            @event,
            envelope,
            envelope.Headers));

        if (schema.Version != @event.Version)
            logger.LogWarning(
                "Event version {EventVersion} differs from registry descriptor version {DescriptorVersion} for contract {ContractId}. Using event version for outbound headers.",
                @event.Version,
                schema.Version,
                schema.SchemaId);

        logger.LogDebug(
            "Prepared outbound event {ContractId} v{Version} for route {LogicalRoute} through transport {TransportName} with content type {ContentType}.",
            schema.SchemaId,
            @event.Version,
            route,
            binding.TransportName,
            contentType);

        return envelope with { OrderingKey = orderingKey };
    }

    private void EnsureEventId(IEvent @event)
    {
        if (@event.EventId != Guid.Empty)
            return;

        if (@event is not IMutableEventEnvelopeMetadata mutableEnvelope)
            throw new InvalidOperationException(
                $"Event '{@event.SchemaId}' has no EventId and does not expose mutable envelope metadata.");

        var generatedEventId = guidGenerator.Create();
        if (generatedEventId == Guid.Empty)
            throw new InvalidOperationException(
                $"The configured GUID generator returned an empty EventId for event '{@event.SchemaId}'.");

        mutableEnvelope.EventId = generatedEventId;
        if (@event.EventId == Guid.Empty)
            throw new InvalidOperationException(
                $"Event '{@event.SchemaId}' did not retain the generated EventId.");
    }

    public IEvent Decode(InboundTransportMessage message)
    {
        ArgumentNullException.ThrowIfNull(message);

        var request = EventDeserializationRequest
            .CreateBuilder(message.LogicalRoute, message.Payload)
            .WithHeaders(message.Headers)
            .WithSchemaRegistry(schemaCatalog.All)
            .WithRouteDescriptor(routePolicy.Get(message.LogicalRoute))
            .WithSerializerOptions(serializerOptions)
            .Build();

        return deserializer.Deserialize(request);
    }

    private string ResolveRoute(string schemaId)
    {
        if (routeCatalog.TryGetRouteForSchema(schemaId, out var route))
            return route;

        throw new InvalidOperationException($"No logical route is registered for contract '{schemaId}'.");
    }

    private static string ResolveContentType(
        EventRouteDescriptor routeDescriptor,
        EventSchemaDescriptor schemaDescriptor)
    {
        var desiredContentType = EventCodecRegistry.NormalizeContentType(routeDescriptor.DefaultContentType)
            .ToLowerInvariant();
        var allowed = routeDescriptor.AllowedContentTypes
            .Select(EventCodecRegistry.NormalizeContentType)
            .Any(contentType => contentType.Equals(desiredContentType, StringComparison.OrdinalIgnoreCase));
        var supported = schemaDescriptor.SupportedContentTypes
            .Select(EventCodecRegistry.NormalizeContentType)
            .Any(contentType => contentType.Equals(desiredContentType, StringComparison.OrdinalIgnoreCase));

        if (!allowed || !supported)
            throw new CodecNotSupportedException(
                desiredContentType,
                routeDescriptor.Route,
                $"Content type '{desiredContentType}' is not supported by contract '{schemaDescriptor.SchemaId}'.");

        return desiredContentType;
    }

    private IEventCodec ResolveCodec(string contentType, string logicalRoute)
    {
        if (codecRegistry.TryResolve(contentType, out var codec) && codec is not null)
            return codec;

        throw new CodecNotSupportedException(contentType, logicalRoute);
    }

    private IReadOnlyDictionary<string, string?> BuildHeaders(IEvent @event, string applicationName)
    {
        var headers = new Dictionary<string, string?>(StringComparer.OrdinalIgnoreCase);
        var traceParent = Activity.Current?.Id ?? CreateDetachedTraceParent();
        headers[envelopeProfile.Headers.TraceParent] = traceParent;

        if (!string.IsNullOrWhiteSpace(@event.CorrelationId))
            headers[envelopeProfile.Headers.CorrelationId] = @event.CorrelationId;

        headers[OmniHeaders.ProducerApp] = applicationName;
        return headers;
    }

    private static string CreateDetachedTraceParent()
    {
        var traceId = ActivityTraceId.CreateRandom();
        var spanId = ActivitySpanId.CreateRandom();
        const string traceFlags = "01";

        return $"00-{traceId}-{spanId}-{traceFlags}";
    }
}
