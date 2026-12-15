using Microsoft.EntityFrameworkCore.Diagnostics;

namespace Infrastructure.Messaging.Idempotency.Sqlite.IntegrationTests;

public sealed class EfCoreConsumerIdempotencyStoreShould
{
    private static readonly IdempotencyOptions Options = new()
    {
        Enabled = true,
        InProgressResetAfter = TimeSpan.FromMinutes(5)
    };

    [Fact]
    public async Task TryClaimAsync_WhenCompletedBeforeRestart_ShouldSuppressRedelivery()
    {
        // Arrange
        using var ledger = new SqliteLedger();
        await ledger.InitializeAsync();
        var token = IdempotencyTokenFactory.ForConsumer("widgets", Guid.NewGuid());
        IdempotencyClaim claim;
        await using (var first = ledger.Open())
        {
            claim = await first.Claims.TryClaimAsync(token, "first", Options, CancellationToken.None);
            await first.Claims.MarkCompletedAsync(claim.RecordId!.Value, "first", CancellationToken.None);
        }

        // Act
        ledger.Now += Options.InProgressResetAfter + TimeSpan.FromSeconds(1);
        await using var restarted = ledger.Open();
        var replay = await restarted.Claims.TryClaimAsync(token, "second", Options, CancellationToken.None);

        // Assert
        claim.Status.Should().Be(IdempotencyClaimStatus.Proceed);
        replay.Should().Be(new IdempotencyClaim(IdempotencyClaimStatus.AlreadyProcessed, claim.RecordId, 1));
        var row = await restarted.ProcessedMessages.AsNoTracking().SingleAsync();
        row.State.Should().Be(IdempotencyProcessingState.Completed);
        row.OwnerId.Should().Be("first");
    }

    [Fact]
    public async Task TryClaimAsync_WhenAbandoned_ShouldTransferOnlyAfterExpiryAndRejectStaleWrites()
    {
        // Arrange
        using var ledger = new SqliteLedger();
        await ledger.InitializeAsync();
        var token = IdempotencyTokenFactory.ForConsumer("widgets", Guid.NewGuid());
        IdempotencyClaim claim;
        await using (var first = ledger.Open())
            claim = await first.Claims.TryClaimAsync(token, "first", Options, CancellationToken.None);

        var expiry = ledger.Now + Options.InProgressResetAfter;
        var id = claim.RecordId!.Value;

        // Act
        await using var second = ledger.Open();
        ledger.Now = expiry;
        var blocked = await second.Claims.TryClaimAsync(token, "second", Options, CancellationToken.None);
        ledger.Now = expiry.AddTicks(1);
        var recovered = await second.Claims.TryClaimAsync(token, "second", Options, CancellationToken.None);
        await using var stale = ledger.Open();
        var complete = () => stale.Claims.MarkCompletedAsync(id, "first", CancellationToken.None);
        var fail = () => stale.Claims.MarkFailedAsync(id, "first", "interrupted", CancellationToken.None);

        // Assert
        blocked.Should().Be(new IdempotencyClaim(IdempotencyClaimStatus.InProgressOther, id, 1, expiry));
        recovered.Should().Be(new IdempotencyClaim(IdempotencyClaimStatus.Proceed, id, 2));
        await complete.Should().ThrowAsync<InvalidOperationException>();
        await fail.Should().ThrowAsync<InvalidOperationException>();
        await second.Claims.MarkCompletedAsync(id, "second", CancellationToken.None);
        await using var verification = ledger.Open();
        var row = await verification.ProcessedMessages.AsNoTracking().SingleAsync();
        row.OwnerId.Should().Be("second");
        row.Attempt.Should().Be(2);
        row.State.Should().Be(IdempotencyProcessingState.Completed);
    }

    [Fact]
    public async Task TryClaimAsync_WhenAnotherConsumerWinsTheInsert_ShouldReturnTheWinningClaim()
    {
        // Arrange
        using var ledger = new SqliteLedger();
        await ledger.InitializeAsync();
        var token = IdempotencyTokenFactory.ForConsumer("widgets", Guid.NewGuid());
        var competitor = new CompetingInsert(ledger, token);
        await using var contender = ledger.Open(competitor);

        // Act
        var result = await contender.Claims.TryClaimAsync(token, "contender", Options, CancellationToken.None);

        // Assert
        await using var verification = ledger.Open();
        var row = await verification.ProcessedMessages.AsNoTracking().SingleAsync();
        row.OwnerId.Should().Be("winner");
        competitor.Claim.Should().Be(new IdempotencyClaim(IdempotencyClaimStatus.Proceed, row.Id, 1));
        result.Should().Be(new IdempotencyClaim(
            IdempotencyClaimStatus.InProgressOther, row.Id, 1, ledger.Now + Options.InProgressResetAfter));
    }

    private sealed class CompetingInsert(SqliteLedger ledger, IdempotencyToken token) : SaveChangesInterceptor
    {
        public IdempotencyClaim? Claim { get; private set; }

        public override async ValueTask<InterceptionResult<int>> SavingChangesAsync(
            DbContextEventData eventData, InterceptionResult<int> result, CancellationToken cancellationToken = default)
        {
            // Commit between the contender's lookup and insert without relying on thread scheduling.
            await using var winner = ledger.Open();
            Claim = await winner.Claims.TryClaimAsync(token, "winner", Options, cancellationToken);
            return result;
        }
    }
}
