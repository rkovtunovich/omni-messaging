# Troubleshooting

Start with the [sample commands](../README.md#run-the-sample). Identify the first failing command and keep its original error. A later missing file often means an earlier step failed.

## Build and sample problems

| Symptom | What to check |
| --- | --- |
| The SDK cannot open the solution | Run from the checkout root with an SDK that satisfies [global.json](../global.json). The solution uses the `.slnx` format. |
| Restore fails or asks for a private feed | Use the repository's [NuGet.config](../NuGet.config) as shown in the quickstart. Check connectivity to the configured source. The sample builds the framework from project references. |
| `WidgetChangedEvent` or the registration method is missing | Look for the first error from `GenerateWidgetContracts` in the [contracts build](../tests/SharedMessaging.CleanRoom/contracts/CleanRoom.Synthetic.Contracts.csproj). Check the spec path and the generated files under `obj`. Rebuild the solution in Release before using `--no-build`. |
| The compiler reports `CS0618` for `CreateTopicsOnStartup` | The adapter still reads a deprecated setting. Leave it out of new configurations. Provision topics separately for your broker. The sample needs no topics. |
| The sample succeeds but no Kafka record arrives | The [sample transport](../tests/SharedMessaging.CleanRoom/app/CleanRoomTransportComposition.cs) captures the send with a producer substitute. Check connectivity and permissions in a separate host using your own test broker. |
| The package check says `Managed source drift` | The committed snapshot differs from the verifier's approved tree. Check the source update with the maintainer before changing the baseline. See [contributing](../CONTRIBUTING.md). |
| A container fails to start | Check that Docker can run Linux containers, pull the pinned SDK and mount the temporary directory. The [package check](../README.md#verify-the-packages) needs network access for the first build only. |

## Delivery problems

**No outbox row after enqueue.** Check `Outbox:Enabled`. When disabled, [registration](../src/OmniResourceSuite.Messaging.Outbox.EFCore/OutboxServiceCollectionExtensions.cs) supplies a no-op outbox by default. When enabled, confirm the scoped context saved the row and the transaction committed. Check whether the dispatcher already sent it and cleanup removed it.

**Rows stay pending.** The [sample](../tests/SharedMessaging.CleanRoom/app/CleanRoomWorkflow.cs) deliberately disables dispatch. In a running host, check `Outbox:DispatchEnabled`, the stored binding version and destination, and the next attempt time. Find the earliest unfinished row for that route and ordering key. Resolve its failure before expecting later rows to move.

**Startup reports “Consumer idempotency is enabled but no store is registered.”** Register the [EF Core store](../src/OmniResourceSuite.Messaging.Idempotency.EFCore/EfCoreIdempotencyServiceCollectionExtensions.cs) on the same service collection as the consumer. Confirm that the context maps the tables and the target database has the migrations. Disabling idempotency changes how duplicates are handled.

**Processing halts with `retry-accounting-failed`.** Check the underlying exception. If retry storage is missing, register `AddEfCoreConsumerIdempotency<TDbContext>` or another implementation of [IConsumerRetryAttemptStore](../src/OmniResourceSuite.Messaging.Runtime/Idempotency/IConsumerRetryAttemptStore.cs). The [EF Core retry store](../src/OmniResourceSuite.Messaging.Idempotency.EFCore/EfCoreConsumerRetryAttemptStore.cs) needs write access to the processed messages table. Increasing `MaxProcessingAttempts` cannot fix a storage failure.

**A handler runs twice or a valid change disappears.** Compare the scope, resolved key and claim state for both attempts. A new event ID on retry can bypass suppression. Reusing a widget ID as the only key can suppress a later change. Compare the [widget walkthrough](getting-started.md#4-observe-duplicate-handling) with your retention and replay settings.

**The same Kafka offset keeps returning.** Distinguish a busy claim from a handler failure. Check retry accounting, access to the dead-letter destination and offset commit failures. For authentication errors, verify that the host can resolve the configured [credential reference](../src/OmniResourceSuite.Messaging.Transport.Kafka/Configuration/IKafkaCredentialSource.cs) without logging its value. Review [Kafka outcomes](delivery-guarantees.md#kafka-outcomes) before replaying or advancing offsets.

## Reproduce recovery locally

The quickstart test run includes two useful places to set breakpoints. In the [claim tests](../tests/Infrastructure.Messaging.Idempotency.Sqlite.IntegrationTests/EfCoreConsumerIdempotencyStoreShould.cs), watch an abandoned claim transfer after expiry and the original owner lose permission to write. In the [retry test](../tests/Infrastructure.Messaging.Idempotency.Sqlite.IntegrationTests/EfCoreConsumerRetryAttemptStoreShould.cs), watch the count survive a restart and clear for just one delivery.

For non-security bugs, [open a GitHub issue with a synthetic reproduction](../CONTRIBUTING.md#bugs-and-feature-requests). If you suspect a vulnerability, [report it privately](../SECURITY.md) before sharing any details.
