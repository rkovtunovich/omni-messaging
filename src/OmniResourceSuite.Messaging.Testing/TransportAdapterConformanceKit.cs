using Infrastructure.Messaging.Abstraction;

namespace Infrastructure.Messaging.Testing;

/// <summary>
/// Adapter-owned harness used by the package-level transport conformance kit.
/// </summary>
public interface ITransportAdapterConformanceHarness : IAsyncDisposable
{
    string TransportName { get; }

    TransportCapabilities Capabilities { get; }

    Task<string?> PublishAndReadOrderingKeyAsync(
        string orderingKey,
        CancellationToken ct = default);

    Task PublishOversizedAsync(CancellationToken ct = default);

    Task<TransportDispositionObservation> ProcessDispositionAsync(
        MessageDisposition disposition,
        CancellationToken ct = default);

    Task<IReadOnlyList<TransportDeliveryIdentity>> ObserveDuplicateDeliveryIdentitiesAsync(
        CancellationToken ct = default);

    Task<bool> StopReceivingAsync(CancellationToken ct = default);
}

public sealed record TransportDispositionObservation(
    bool Completed,
    bool Retried,
    bool DeadLettered,
    bool Halted);

public sealed class TransportConformanceException(string transportName, string scenario, string detail)
    : InvalidOperationException(
        $"Transport '{transportName}' failed conformance scenario '{scenario}': {detail}")
{
    public string TransportName { get; } = transportName;

    public string Scenario { get; } = scenario;
}

/// <summary>
/// Runs the portable transport scenarios advertised by <c>OmniResourceSuite.Messaging.Testing</c>.
/// </summary>
public static class TransportAdapterConformanceKit
{
    private const TransportCapability RequiredCapabilities =
        TransportCapability.AtLeastOnceDelivery
        | TransportCapability.PerKeyOrdering
        | TransportCapability.DeadLetter
        | TransportCapability.DelayedRedelivery
        | TransportCapability.RestartStableDeliveryIdentity;

    public static async Task VerifyAsync(
        ITransportAdapterConformanceHarness harness,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(harness);

        VerifyCapabilities(harness);
        await VerifyOrderingAsync(harness, ct);
        await VerifyOversizedMessageAsync(harness, ct);
        await VerifyCancellationAsync(harness, ct);
        await VerifyDispositionsAsync(harness, ct);
        await VerifyDuplicateIdentityAsync(harness, ct);
        await VerifyShutdownAsync(harness, ct);
    }

    private static void VerifyCapabilities(ITransportAdapterConformanceHarness harness)
    {
        if (!harness.Capabilities.Supports(RequiredCapabilities))
            throw Failure(
                harness,
                "capabilities",
                $"expected {RequiredCapabilities}, observed {harness.Capabilities.Supported}.");
    }

    private static async Task VerifyOrderingAsync(
        ITransportAdapterConformanceHarness harness,
        CancellationToken ct)
    {
        const string ExpectedOrderingKey = "tenant:42";
        var observed = await harness.PublishAndReadOrderingKeyAsync(ExpectedOrderingKey, ct);

        if (!string.Equals(observed, ExpectedOrderingKey, StringComparison.Ordinal))
            throw Failure(
                harness,
                "ordering-key",
                $"expected '{ExpectedOrderingKey}', observed '{observed ?? "<null>"}'.");
    }

    private static async Task VerifyOversizedMessageAsync(
        ITransportAdapterConformanceHarness harness,
        CancellationToken ct)
    {
        try
        {
            await harness.PublishOversizedAsync(ct);
        }
        catch (MessageTooLargeEventPublishingException)
        {
            return;
        }

        throw Failure(harness, "maximum-message-size", "an oversized publish completed successfully.");
    }

    private static async Task VerifyCancellationAsync(
        ITransportAdapterConformanceHarness harness,
        CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        using var cancellation = new CancellationTokenSource();
        cancellation.Cancel();

        try
        {
            await harness.PublishAndReadOrderingKeyAsync("cancelled", cancellation.Token);
        }
        catch (OperationCanceledException)
        {
            return;
        }

        throw Failure(harness, "publish-cancellation", "a pre-cancelled publish completed successfully.");
    }

    private static async Task VerifyDispositionsAsync(
        ITransportAdapterConformanceHarness harness,
        CancellationToken ct)
    {
        MessageDisposition[] dispositions =
        [
            MessageDisposition.Complete,
            MessageDisposition.Retry,
            MessageDisposition.DeadLetter,
            MessageDisposition.Halt
        ];

        foreach (var disposition in dispositions)
        {
            var observed = await harness.ProcessDispositionAsync(disposition, ct);
            var expected = disposition switch
            {
                MessageDisposition.Complete => new TransportDispositionObservation(true, false, false, false),
                MessageDisposition.Retry => new TransportDispositionObservation(false, true, false, false),
                MessageDisposition.DeadLetter => new TransportDispositionObservation(true, false, true, false),
                MessageDisposition.Halt => new TransportDispositionObservation(false, false, false, true),
                _ => throw new ArgumentOutOfRangeException(nameof(disposition), disposition, null)
            };

            if (observed != expected)
                throw Failure(
                    harness,
                    $"disposition-{disposition}",
                    $"expected {expected}, observed {observed}.");
        }
    }

    private static async Task VerifyDuplicateIdentityAsync(
        ITransportAdapterConformanceHarness harness,
        CancellationToken ct)
    {
        var identities = await harness.ObserveDuplicateDeliveryIdentitiesAsync(ct);
        if (identities is not [var first, var second])
            throw Failure(
                harness,
                "duplicate-stable-identity",
                $"expected two delivery identities, observed {identities.Count}.");

        if (first != second)
            throw Failure(
                harness,
                "duplicate-stable-identity",
                $"expected identical delivery identities, observed '{first}' and '{second}'.");
    }

    private static async Task VerifyShutdownAsync(
        ITransportAdapterConformanceHarness harness,
        CancellationToken ct)
    {
        if (!await harness.StopReceivingAsync(ct))
            throw Failure(harness, "shutdown", "the receive loop did not stop cleanly.");
    }

    private static TransportConformanceException Failure(
        ITransportAdapterConformanceHarness harness,
        string scenario,
        string detail) =>
        new(harness.TransportName, scenario, detail);
}
