namespace Contracts.Events.Generated;

/// <summary>
/// Header names retained by the Omni envelope profile and operator replay workflows.
/// </summary>
public static class OmniHeaders
{
    public const string ContentType = "omni.contentType";
    public const string SchemaId = "omni.schemaId";
    public const string SchemaVersion = "omni.schemaVersion";
    public const string EventId = "omni.eventId";
    public const string CorrelationId = "omni.correlationId";
    public const string TraceParent = "traceparent";
    public const string Replayed = "omni.replayed";
    public const string ReplayId = "omni.replayId";
    public const string ProducerApp = "omni.producer.app";
}
