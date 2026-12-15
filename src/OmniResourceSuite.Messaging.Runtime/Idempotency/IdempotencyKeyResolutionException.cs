namespace Infrastructure.Messaging.Idempotency.Abstractions;

/// <summary>
/// Represents a decoded event that does not satisfy a route's configured idempotency-key contract.
/// </summary>
public sealed class IdempotencyKeyResolutionException(
    string logicalRoute,
    string propertyPath,
    Type decodedEventType,
    Type? resolvedValueType = null)
    : Exception(resolvedValueType is null
        ? $"Configured idempotency key '{propertyPath}' for logical route '{logicalRoute}' could not be resolved "
          + $"from decoded event type '{decodedEventType.FullName}'."
        : $"Configured idempotency key '{propertyPath}' for logical route '{logicalRoute}' resolved to unsupported value type "
          + $"'{resolvedValueType.FullName}' on decoded event type '{decodedEventType.FullName}'.")
{
    public string LogicalRoute { get; } = logicalRoute;

    public string PropertyPath { get; } = propertyPath;

    public Type DecodedEventType { get; } = decodedEventType;

    public Type? ResolvedValueType { get; } = resolvedValueType;
}
