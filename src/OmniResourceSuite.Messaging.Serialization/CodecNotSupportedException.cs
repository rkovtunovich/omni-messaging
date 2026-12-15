namespace Infrastructure.Messaging.Serialization;

/// <summary>
/// Raised when a logical route requires a codec or content type that is not registered or allowed.
/// </summary>
public sealed class CodecNotSupportedException(
    string contentType,
    string logicalRoute,
    string? message = null)
    : Exception(message ?? $"ContentType '{contentType}' is not supported for logical route '{logicalRoute}'.")
{
    public string ContentType { get; } = contentType;

    public string LogicalRoute { get; } = logicalRoute;
}
