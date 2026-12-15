using Infrastructure.Messaging.Runtime.Envelopes;

namespace Infrastructure.Messaging.Runtime.UnitTests.Envelopes;

public sealed class EventEnvelopeProfileShould
{
    [Fact]
    public void Constructor_WhenHeaderNamesContainWhitespace_ShouldNormalizeProfile()
    {
        // Arrange
        var headers = new EventEnvelopeHeaderNames(
            " content-type ", " schema-id ", " schema-version ", " event-id ", " correlation-id ", " traceparent ");

        // Act
        var profile = new EventEnvelopeProfile(" portable-v1 ", headers);

        // Assert
        profile.Name.Should().Be("portable-v1");
        profile.Headers.Should().Be(new EventEnvelopeHeaderNames(
            "content-type", "schema-id", "schema-version", "event-id", "correlation-id", "traceparent"));
    }

    [Fact]
    public void Constructor_WhenSemanticFieldsReuseHeaderName_ShouldFail()
    {
        // Arrange
        var headers = new EventEnvelopeHeaderNames(
            "content-type", "schema-id", "schema-version", "event-id", " EVENT-ID ", "traceparent");

        // Act
        var act = () => new EventEnvelopeProfile("portable-v1", headers);

        // Assert
        act.Should().Throw<ArgumentException>()
            .WithMessage("*more than one semantic field*event-id*");
    }
}
