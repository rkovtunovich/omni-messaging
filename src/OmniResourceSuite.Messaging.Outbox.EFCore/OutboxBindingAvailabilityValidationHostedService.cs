using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;

namespace Infrastructure.Messaging.Outbox;

public sealed class OutboxBindingAvailabilityValidationHostedService<TDbContext>(
    IServiceScopeFactory scopeFactory,
    IEnumerable<TransportPublishingSelection> publishingSelections,
    IOptions<OutboxOptions> options) : IHostedService
    where TDbContext : DbContext, IOutboxDbContext
{
    public async Task StartAsync(CancellationToken cancellationToken)
    {
        if (options.Value.DispatchEnabled && !publishingSelections.Any())
            throw new OutboxBindingAvailabilityException([
                "Outbox dispatch is enabled but no transport publisher is selected. Register a transport publisher or set Outbox:DispatchEnabled to false."
            ]);

        await using var scope = scopeFactory.CreateAsyncScope();
        var gate = scope.ServiceProvider
            .GetRequiredService<EfCoreOutboxBindingRetirementGate<TDbContext>>();
        await gate.ValidatePendingBindingsAsync(cancellationToken);
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}
