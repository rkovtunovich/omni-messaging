using System.Text.Json;
using Infrastructure.Messaging.Runtime.Catalogs;

namespace Infrastructure.Messaging.Serialization;

/// <summary>
/// Represents an immutable request to decode an event on a logical route.
/// </summary>
public sealed class EventDeserializationRequest(
    string logicalRoute,
    ReadOnlyMemory<byte> payload,
    IReadOnlyDictionary<string, string?> headers,
    IReadOnlyDictionary<string, EventSchemaDescriptor> schemaRegistry,
    EventRouteDescriptor routeDescriptor,
    JsonSerializerOptions serializerOptions)
{
    public string LogicalRoute { get; } =
        !string.IsNullOrWhiteSpace(logicalRoute)
            ? logicalRoute
            : throw new ArgumentException("Logical route is required.", nameof(logicalRoute));

    public ReadOnlyMemory<byte> Payload { get; } = payload;

    public IReadOnlyDictionary<string, string?> Headers { get; } =
        headers ?? throw new ArgumentNullException(nameof(headers));

    public IReadOnlyDictionary<string, EventSchemaDescriptor> SchemaRegistry { get; } =
        schemaRegistry ?? throw new ArgumentNullException(nameof(schemaRegistry));

    public EventRouteDescriptor RouteDescriptor { get; } =
        routeDescriptor ?? throw new ArgumentNullException(nameof(routeDescriptor));

    public JsonSerializerOptions SerializerOptions { get; } =
        serializerOptions ?? throw new ArgumentNullException(nameof(serializerOptions));

    public static Builder CreateBuilder(string logicalRoute, ReadOnlyMemory<byte> payload) =>
        new(logicalRoute, payload);

    public sealed class Builder(string logicalRoute, ReadOnlyMemory<byte> payload)
    {
        private IReadOnlyDictionary<string, string?>? headers;
        private IReadOnlyDictionary<string, EventSchemaDescriptor>? schemaRegistry;
        private EventRouteDescriptor? routeDescriptor;
        private JsonSerializerOptions? serializerOptions;

        public Builder WithHeaders(IReadOnlyDictionary<string, string?> value)
        {
            headers = value ?? throw new ArgumentNullException(nameof(value));
            return this;
        }

        public Builder WithSchemaRegistry(IReadOnlyDictionary<string, EventSchemaDescriptor> value)
        {
            schemaRegistry = value ?? throw new ArgumentNullException(nameof(value));
            return this;
        }

        public Builder WithRouteDescriptor(EventRouteDescriptor value)
        {
            routeDescriptor = value ?? throw new ArgumentNullException(nameof(value));
            return this;
        }

        public Builder WithSerializerOptions(JsonSerializerOptions value)
        {
            serializerOptions = value ?? throw new ArgumentNullException(nameof(value));
            return this;
        }

        public EventDeserializationRequest Build() => new(
            logicalRoute,
            payload,
            headers ?? throw new InvalidOperationException(
                "Headers must be provided before building an EventDeserializationRequest."),
            schemaRegistry ?? throw new InvalidOperationException(
                "Schema registry must be provided before building an EventDeserializationRequest."),
            routeDescriptor ?? throw new InvalidOperationException(
                "Route descriptor must be provided before building an EventDeserializationRequest."),
            serializerOptions ?? throw new InvalidOperationException(
                "Serializer options must be provided before building an EventDeserializationRequest."));
    }
}
