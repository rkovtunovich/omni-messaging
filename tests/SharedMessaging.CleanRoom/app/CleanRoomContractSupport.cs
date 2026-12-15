using System.Collections.Concurrent;
using CleanRoom.Synthetic;
using CleanRoom.Synthetic.Widgets;
using Contracts.Events;
using Core.Abstraction.Services;
using Infrastructure.Messaging.Abstraction;
using Infrastructure.Messaging.Runtime.Catalogs;
using Infrastructure.Messaging.Runtime.Envelopes;

internal static class CleanRoomContractSupport
{
    internal const string ContractId = "clean-room.widget.changed.v1";
    internal const string Destination = "clean-room.widgets.changed";
    internal const string DeadLetterDestination = "clean-room.widgets.changed.dlq";
    internal const string LogicalRoute = "widgets.changed";
    internal const string Subscription = "clean-room-widget-consumer";

    internal static EventEnvelopeProfile EnvelopeProfile { get; } = new(
        "clean-room-v1",
        new EventEnvelopeHeaderNames(
            "clean-room.content-type",
            "clean-room.schema-id",
            "clean-room.schema-version",
            "clean-room.event-id",
            "clean-room.correlation-id",
            "traceparent"));

    internal static EventContractCatalogSet Catalogs { get; } =
        new([new GeneratedEventContractCatalogModule()]);

    internal static WidgetChangedEvent CreateEvent(string correlationId) => new()
    {
        EventId = Guid.CreateVersion7(),
        OccurredOn = DateTimeOffset.UtcNow,
        SchemaId = ContractId,
        Version = 1,
        EventType = ContractId,
        CorrelationId = correlationId,
        ActivityType = ContractId,
        WidgetId = Guid.CreateVersion7(),
        Mode = WidgetMode.Standard,
        Quantity = 7
    };
}

internal sealed class CleanRoomGuidGenerator : IGuidGenerator
{
    private readonly ConcurrentDictionary<Guid, byte> _issued = new();

    public Guid Create()
    {
        var id = Guid.CreateVersion7();
        _issued.TryAdd(id, 0);
        return id;
    }

    internal bool Issued(Guid id) => _issued.ContainsKey(id);
}

internal sealed class CleanRoomEventHandler : IEventHandler<WidgetChangedEvent>
{
    private readonly List<WidgetChangedEvent> handled = [];

    internal IReadOnlyList<WidgetChangedEvent> Handled => handled.AsReadOnly();

    public Task HandleAsync(WidgetChangedEvent @event, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        handled.Add(@event);
        return Task.CompletedTask;
    }
}

internal sealed class CleanRoomEventDispatcher(CleanRoomEventHandler handler) : IEventDispatcher
{
    public Task DispatchAsync(
        IEvent @event,
        CancellationToken ct = default,
        EventDispatchOptions? options = null) =>
        @event is WidgetChangedEvent widgetChanged
            ? handler.HandleAsync(widgetChanged, ct)
            : throw new InvalidOperationException(
                $"The clean-room dispatcher cannot handle '{@event.GetType().FullName}'.");
}
