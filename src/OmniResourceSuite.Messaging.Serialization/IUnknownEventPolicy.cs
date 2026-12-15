using Contracts.Events;

namespace Infrastructure.Messaging.Serialization;

/// <summary>
/// Defines a handler for events whose schema cannot be resolved, allowing policies to dead-letter,
/// log, or otherwise handle unknown payloads consistently.
/// </summary>
public interface IUnknownEventPolicy
{
    /// <summary>
    /// Handles an event that could not be deserialized due to an unrecognized schema, applying the configured policy
    /// (for example, dead-lettering or logging and skipping) and emitting any associated metrics.
    /// </summary>
    /// <param name="context">Envelope, location, and header metadata for the unknown event.</param>
    /// <param name="ct">Cancellation token for aborting the handling operation.</param>
    Task HandleAsync(UnknownEventContext context, CancellationToken ct);
}
