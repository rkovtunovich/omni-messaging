using Microsoft.Extensions.Options;

namespace Infrastructure.Messaging.Outbox;

internal sealed class OutboxCleanupOptionsValidator : IValidateOptions<OutboxOptions>
{
    internal const int MaximumBatchSize = 1_000;

    public ValidateOptionsResult Validate(string? name, OutboxOptions options)
    {
        var failures = new List<string>();
        if (options.DispatchedRetention <= TimeSpan.Zero || options.DispatchedRetention > TimeSpan.FromDays(36_500))
            failures.Add("Outbox:DispatchedRetention must be positive and no greater than 100 years.");
        if (options.CleanupInterval < TimeSpan.FromSeconds(1) || options.CleanupInterval > TimeSpan.FromDays(1))
            failures.Add("Outbox:CleanupInterval must be between one second and one day.");
        if (options.CleanupBatchSize is < 1 or > MaximumBatchSize)
            failures.Add("Outbox:CleanupBatchSize must be between 1 and 1000.");
        if (options.CleanupTimeout < TimeSpan.FromSeconds(1) || options.CleanupTimeout > TimeSpan.FromMinutes(5))
            failures.Add("Outbox:CleanupTimeout must be between one second and five minutes.");

        return failures.Count is 0 ? ValidateOptionsResult.Success : ValidateOptionsResult.Fail(failures);
    }
}
