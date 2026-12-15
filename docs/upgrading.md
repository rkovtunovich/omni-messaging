# Upgrading a preview checkout

Use the Git revision to identify a build during this source preview. Two revisions can share the local package version in [Directory.Build.props](../Directory.Build.props). Keep each build's feed and package cache separate so a successful restore loads the intended binaries.

## Compare the two revisions

1. Record the revision your application uses, the generator version, contract inputs and configuration. Keep the previous binaries and a tested recovery path for stored data.
2. Check the new [SDK selection](../global.json), [dependency versions](../Directory.Packages.props), [license](../LICENSE) and [notices](../THIRD-PARTY-NOTICES). Run the [sample](../README.md#run-the-sample) and [package check](../README.md#verify-the-packages) from a clean checkout of the candidate.
3. Build your application against the candidate. Regenerate its contracts with the matching tool. Review generated names, field IDs, codecs, headers and logical routes. The [sample project](../tests/SharedMessaging.CleanRoom/contracts/CleanRoom.Synthetic.Contracts.csproj) writes its field ID map under `obj`. For contracts you share, retain the map across builds and review changes alongside the specification.

## Test mixed versions

| Before changing | Exercise with synthetic data |
| --- | --- |
| Payloads or envelope headers | Decode an old event with the new consumer. If old consumers will still run, also decode a new event with the old consumer. Include stored outbox payloads and dead letters. |
| Transport or route bindings | Send a row staged by the previous version. Keep the old adapter and binding available while any undispatched row references them. After stopping old writers, call [EnsureCanRetireAsync](../src/OmniResourceSuite.Messaging.Outbox.EFCore/EfCoreOutboxBindingRetirementGate.cs) before removing a binding. Failed rows count too. |
| Consumer group, scope or key | Restart at the last committed offset and redeliver the same event. Check which handler effects, retry counts and retained claims survive. A changed scope can make an old event look new. |
| EF Core mappings or cleanup settings | Review the application's migration and retention changes. Test the candidate and any version that may still run against the resulting schema, including in-progress claims. |

## Roll out and recover

Deploy readers that can accept the new format before switching writers. Watch the oldest pending outbox row, consumer lag, duplicate outcomes, retries and dead letters. Compare them with the previous version's behavior.

If results diverge, pause affected writers and reconcile [uncertain outcomes](delivery-guarantees.md#where-a-failure-leaves-you). Roll back binaries only if the earlier version can read the current schema, pending rows and emitted events. Otherwise keep compatible readers available and fix forward. Preserve offsets, claims and outbox rows while investigating. See [delivery problems](troubleshooting.md#delivery-problems).
