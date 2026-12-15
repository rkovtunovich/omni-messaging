using Infrastructure.Messaging.Idempotency.Abstractions;

namespace Infrastructure.Messaging.Runtime.UnitTests.Idempotency;

public sealed class NullConsumerIdempotencyStoreShould
{
    [Fact]
    public async Task TryClaimAsync_WhenCalled_ShouldReturnProceedClaim()
    {
        // Arrange
        var store = new NullConsumerIdempotencyStore();
        var token = new IdempotencyToken("consumer", Guid.NewGuid().ToString("D"));
        var options = new IdempotencyOptions { Enabled = false };

        // Act
        var claim = await store.TryClaimAsync(token, "owner", options, CancellationToken.None);

        // Assert
        claim.Status.Should().Be(IdempotencyClaimStatus.Proceed);
        claim.RecordId.Should().BeNull();
        claim.Attempt.Should().Be(0);
    }
}
