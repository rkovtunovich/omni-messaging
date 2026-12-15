using Infrastructure.Messaging.Idempotency.Abstractions;

namespace Infrastructure.Messaging.Runtime.UnitTests.Idempotency;

public sealed class IdempotencyTokenFactoryShould
{
    [Fact]
    public void ForConsumer_WhenCalled_ShouldUseEventIdInDFormat()
    {
        // Arrange
        var eventId = Guid.NewGuid();

        // Act
        var token = IdempotencyTokenFactory.ForConsumer("consumer", eventId, "topic", "schema", 1);

        // Assert
        token.Scope.Should().Be("consumer");
        token.Key.Should().Be(eventId.ToString("D"));
        token.LogicalRoute.Should().Be("topic");
        token.ContractId.Should().Be("schema");
        token.ContractVersion.Should().Be(1);
    }

    [Fact]
    public void ForConsumerKey_WhenKeyIsGuidText_ShouldUseStableRouteScopedHash()
    {
        // Arrange
        var idempotencyKey = Guid.NewGuid();

        // Act
        var token = IdempotencyTokenFactory.ForConsumerKey("consumer", idempotencyKey.ToString("N"), "topic", "schema", 1);

        // Assert
        token.Scope.Should().Be("consumer");
        token.Key.Should().StartWith("sha256:");
        token.Key.Length.Should().BeLessThanOrEqualTo(128);
        token.Key.Should().NotContain(idempotencyKey.ToString("N"));
        token.LogicalRoute.Should().Be("topic");
        token.ContractId.Should().Be("schema");
        token.ContractVersion.Should().Be(1);
    }

    [Fact]
    public void ForConsumerKey_WhenKeyIsNonGuid_ShouldUseStableBoundedHash()
    {
        // Arrange
        var idempotencyKey = $"widget:{new string('x', 220)}";

        // Act
        var token = IdempotencyTokenFactory.ForConsumerKey("consumer", idempotencyKey, "topic", "schema", 1);
        var repeatedToken = IdempotencyTokenFactory.ForConsumerKey("consumer", idempotencyKey, "topic", "schema", 1);
        var otherRouteToken = IdempotencyTokenFactory.ForConsumerKey(
            "consumer",
            idempotencyKey,
            "other-route",
            "schema",
            1);

        // Assert
        token.Scope.Should().Be("consumer");
        token.Key.Should().StartWith("sha256:");
        token.Key.Length.Should().BeLessThanOrEqualTo(128);
        token.Key.Should().Be(repeatedToken.Key);
        token.Key.Should().NotBe(otherRouteToken.Key);
        token.Key.Should().NotContain(idempotencyKey);
        token.LogicalRoute.Should().Be("topic");
        token.ContractId.Should().Be("schema");
        token.ContractVersion.Should().Be(1);
    }

    [Fact]
    public void ForConsumerReplay_WhenCalled_ShouldUseStableBoundedReplayKey()
    {
        // Arrange
        var eventId = Guid.NewGuid();
        const string ReplayId = "dlq:widgets.changed:0:42:1778068800000:HandlerFailed";

        // Act
        var token = IdempotencyTokenFactory.ForConsumerReplay("consumer", eventId, ReplayId, "topic", "schema", 1);
        var repeatedToken = IdempotencyTokenFactory.ForConsumerReplay("consumer", eventId, ReplayId, "topic", "schema", 1);

        // Assert
        token.Scope.Should().Be("consumer");
        token.Key.Should().StartWith($"{eventId:D}:replay:");
        token.Key.Length.Should().BeLessThanOrEqualTo(128);
        token.Key.Should().Be(repeatedToken.Key);
        token.LogicalRoute.Should().Be("topic");
        token.ContractId.Should().Be("schema");
        token.ContractVersion.Should().Be(1);
    }

    [Fact]
    public void ForConsumerReplayKey_WhenKeyIsNonGuid_ShouldUseStableBoundedReplayHash()
    {
        // Arrange
        var idempotencyKey = $"payload-key:{new string('y', 220)}";
        const string ReplayId = "dlq:widgets.changed:0:42:1778068800000:HandlerFailed";

        // Act
        var token = IdempotencyTokenFactory.ForConsumerReplayKey("consumer", idempotencyKey, ReplayId, "topic", "schema", 1);
        var repeatedToken = IdempotencyTokenFactory.ForConsumerReplayKey("consumer", idempotencyKey, ReplayId, "topic", "schema", 1);
        var originalToken = IdempotencyTokenFactory.ForConsumerKey("consumer", idempotencyKey, "topic", "schema", 1);

        // Assert
        token.Scope.Should().Be("consumer");
        token.Key.Should().StartWith("sha256:");
        token.Key.Length.Should().BeLessThanOrEqualTo(128);
        token.Key.Should().Be(repeatedToken.Key);
        token.Key.Should().NotBe(originalToken.Key);
        token.LogicalRoute.Should().Be("topic");
        token.ContractId.Should().Be("schema");
        token.ContractVersion.Should().Be(1);
    }
}
