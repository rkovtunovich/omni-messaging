namespace Contracts.Events;

public interface IEvent
{
    Guid EventId { get; }

    DateTime OccurredOn { get; }

    string SchemaId { get; }

    int Version { get; }

    string EventType { get; }

    string? CorrelationId { get; }

    string? ActivityId { get; }

    string? ActivityType { get; }
}
