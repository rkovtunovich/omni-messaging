namespace Infrastructure.Messaging.Idempotency.Sqlite.IntegrationTests;

public sealed class EfCoreConsumerRetryAttemptStoreShould
{
    [Fact]
    public async Task IncrementAsync_WhenRestarted_ShouldResumeAttemptsAndClearOnlyTheSelectedDelivery()
    {
        // Arrange
        using var ledger = new SqliteLedger();
        await ledger.InitializeAsync();
        var key = new ConsumerRetryAttemptKey("synthetic", "widgets", "widgets.changed", "delivery-1");
        var other = key with { StableDeliveryKey = "delivery-2" };
        var metadata = new ConsumerRetryAttemptMetadata("widgets", "widgets.changed");
        var start = ledger.Now;
        await using (var first = ledger.Open())
        {
            await first.Retries.IncrementAsync(key, metadata, CancellationToken.None);
            await first.Retries.IncrementAsync(other, metadata, CancellationToken.None);
        }

        // Act
        ledger.Now = start.AddMinutes(1);
        ConsumerRetryAttempt resumed;
        bool cleared;
        await using (var restarted = ledger.Open())
        {
            resumed = await restarted.Retries.IncrementAsync(key, metadata, CancellationToken.None);
            cleared = await restarted.Retries.ClearAsync(key, CancellationToken.None);
        }

        ledger.Now = start.AddMinutes(2);
        await using var verification = ledger.Open();
        var clearedAgain = await verification.Retries.ClearAsync(key, CancellationToken.None);
        var fresh = await verification.Retries.IncrementAsync(key, metadata, CancellationToken.None);
        var retained = await verification.Retries.IncrementAsync(other, metadata, CancellationToken.None);

        // Assert
        resumed.Should().Be(new ConsumerRetryAttempt(2, start, start.AddMinutes(1)));
        cleared.Should().BeTrue();
        clearedAgain.Should().BeFalse();
        fresh.Should().Be(new ConsumerRetryAttempt(1, ledger.Now, ledger.Now));
        retained.Should().Be(new ConsumerRetryAttempt(2, start, ledger.Now));
    }
}
