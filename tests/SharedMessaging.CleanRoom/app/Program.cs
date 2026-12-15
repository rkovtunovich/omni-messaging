using Infrastructure.Messaging.Testing;

var compatibility = BehavioralCompatibilityEvidence.Load();
await RegistrationSmoke.VerifyAsync();
TelemetryCompatibility.Verify();
compatibility.CoverAll("configuration-validation", "telemetry-names");

foreach (var composition in CleanRoomTransportCompositions.All)
{
    await CleanRoomWorkflow.RunAsync(composition, compatibility);
    compatibility.Cover(
        composition.TransportName,
        "envelope-profile",
        "generated-code",
        "idempotency",
        "outbox-binding-snapshot",
        "route-binding-resolution",
        "serialization-round-trip");
}

await using (var deterministic = new DeterministicTransportConformanceHarness())
{
    await TransportAdapterConformanceKit.VerifyAsync(deterministic);
    compatibility.Cover(
        deterministic.TransportName,
        "adapter-capabilities",
        "retry-dispositions");
}

await using (var kafka = new KafkaTransportConformanceHarness())
{
    await TransportAdapterConformanceKit.VerifyAsync(kafka);
    compatibility.Cover(
        kafka.TransportName,
        "adapter-capabilities",
        "retry-dispositions");
}

compatibility.VerifyComplete();

Console.WriteLine("Shared messaging clean-room package smoke test passed.");
