using FluentValidation.Results;

namespace Infrastructure.Messaging.Serialization;

/// <summary>
/// Exception raised when payload validation fails for a deserialized event.
/// </summary>
/// <remarks>
/// The exception provides the <see cref="ValidationResult"/> detailing individual validation errors so
/// consumers can log or return actionable feedback. Treat this as a deterministic failure for the current
/// message (dead-letter or internal logging) unless the validation rules are transiently misconfigured.
/// </remarks>
/// <remarks>
/// Initializes a new instance of the <see cref="ValidationException"/> class.
/// </remarks>
/// <param name="eventType">Type of the event instance that failed validation.</param>
/// <param name="validationResult">Validation result containing the rule violations.</param>
public sealed class ValidationException(Type eventType, ValidationResult validationResult) : Exception(BuildMessage(eventType, validationResult))
{

    /// <summary>
    /// The deserialized event type that did not pass validation.
    /// </summary>
    public Type EventType { get; } = eventType;

    /// <summary>
    /// Detailed validation outcome including individual rule failures.
    /// </summary>
    public ValidationResult ValidationResult { get; } = validationResult;

    private static string BuildMessage(Type eventType, ValidationResult validationResult)
    {
        var errorDetails = validationResult.Errors.Count is 0
            ? "No validation errors were provided."
            : string.Join(", ", validationResult.Errors.Select(error =>
                string.IsNullOrWhiteSpace(error.PropertyName)
                    ? error.ErrorMessage
                    : $"{error.PropertyName}: {error.ErrorMessage}"));

        return $"Validation failed for event type '{eventType.Name}'. Errors: {errorDetails}";
    }
}
