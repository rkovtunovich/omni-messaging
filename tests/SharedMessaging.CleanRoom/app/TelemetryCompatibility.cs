using System.Reflection;
using Infrastructure.Messaging.Abstraction;

internal static class TelemetryCompatibility
{
    internal static void Verify()
    {
        VerifyConstant(
            typeof(MessagingTelemetry.Runtime),
            nameof(MessagingTelemetry.Runtime.ActivitySourceName),
            "Infrastructure.Messaging.Runtime");
        VerifyConstant(
            typeof(MessagingTelemetry.Runtime),
            nameof(MessagingTelemetry.Runtime.MeterName),
            "Infrastructure.Messaging.Runtime");
        VerifyConstant(
            typeof(MessagingTelemetry.Outbox),
            nameof(MessagingTelemetry.Outbox.ActivitySourceName),
            "Infrastructure.Messaging.Outbox");
        VerifyConstant(
            typeof(MessagingTelemetry.Outbox),
            nameof(MessagingTelemetry.Outbox.MeterName),
            "Infrastructure.Messaging.Outbox");
    }

    private static void VerifyConstant(Type declaringType, string fieldName, string expected)
    {
        var observed = declaringType
            .GetField(fieldName, BindingFlags.Public | BindingFlags.Static)
            ?.GetRawConstantValue() as string;
        CleanRoomAssertions.Require(
            string.Equals(observed, expected, StringComparison.Ordinal),
            $"Telemetry name '{declaringType.Name}.{fieldName}' changed from '{expected}' to '{observed}'.");
    }
}
