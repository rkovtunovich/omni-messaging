namespace Infrastructure.Messaging.Abstraction;

/// <summary>
/// Configures how event handlers are dispatched, including parallel execution settings.
/// </summary>
public sealed record EventDispatchOptions(bool ParallelHandlersEnabled, int MaxDegreeOfParallelism)
{
    /// <summary>
    /// Gets the default sequential dispatch configuration.
    /// </summary>
    public static EventDispatchOptions Sequential { get; } = new(false, 1);

    /// <summary>
    /// Normalizes the current options to enforce valid parallelism bounds.
    /// </summary>
    /// <returns>A new <see cref="EventDispatchOptions"/> with normalized values.</returns>
    public EventDispatchOptions Normalize()
    {
        var normalizedDegree = Math.Max(1, MaxDegreeOfParallelism);

        if (!ParallelHandlersEnabled)
            return new EventDispatchOptions(false, 1);

        return new EventDispatchOptions(true, normalizedDegree);
    }
}
