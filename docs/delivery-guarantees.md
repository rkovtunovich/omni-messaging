# Delivery guarantees and failure windows

Design for **possible redelivery**. Durable staging and manual Kafka commits support at-least-once delivery while records remain available and workers keep retrying. A message can still fail permanently or go to a dead-letter destination before the handler succeeds. The framework cannot make a database commit, a broker acknowledgment and an external side effect atomic.

## Where a failure leaves you

| Failure window | What could happen | Design response |
| --- | --- | --- |
| Database commit and direct publish happen separately | A crash between them leaves either the data or the event missing. | Stage the event in the same transaction as the data when both must survive together. |
| Broker accepts an outbox publish before the dispatcher records success | A recovered worker can publish the row again. | Keep the event ID stable across retries. |
| Handler performs an effect before the consumer records completion | Recovery can invoke the handler again. | Use a business uniqueness constraint or pass an idempotency key to the downstream system. |
| Consumer records completion before committing the offset | The broker can redeliver the record. | Retain the completed claim through the expected replay window. |
| Dead-letter publish succeeds before confirmation or offset commit | Another dead-letter copy can appear. | Correlate dead letters with their original delivery before replay. |

For example, a payment handler can send the same event ID to a provider that accepts idempotency keys. If the process stops after the provider accepts the request, the next attempt can use that same key to retrieve the outcome. The local completion record alone cannot answer whether the provider acted.

## Outbox and ordering

[EnqueueAsync](../src/OmniResourceSuite.Messaging.Outbox.EFCore/EfCoreEventOutbox.cs) resolves a binding and adds a row to the caller's EF Core context. Your code must save and commit. A rollback removes the business change and the staged event together when they share the transaction. The row keeps the original destination and binding version.

The [dispatcher](../src/OmniResourceSuite.Messaging.Outbox.EFCore/OutboxDispatcher.cs) leases due rows, uses the stored binding and saves the publish outcome. Transient failures return to `Pending` with a delay. A positive `Outbox:MaxTransientAttempts` caps those attempts. By default that cap is unset. A permanent failure or exhausted budget moves the row to `Failed`. Inspect the [outbox options](../src/OmniResourceSuite.Messaging.Outbox.EFCore/OutboxOptions.cs) separately from consumer retry settings.

An earlier failed, in-progress or delayed row can hold up later rows with the same logical route and non-null ordering key. Investigate the earliest blocked row first. Different keys can advance independently. Dispatch ordering gives no global order across Kafka partitions or concurrent handlers.

Check your provider before relying on keyed ordering. The [save interceptor](../src/OmniResourceSuite.Messaging.Outbox.EFCore/OutboxOrderingSaveChangesInterceptor.cs) uses transaction locks with Npgsql. It accepts SQLite and EF Core InMemory without those locks and rejects other providers for keyed writes. The single-row sample cannot demonstrate concurrent ordering.

## Consumer identity

The [processor](../src/OmniResourceSuite.Messaging.Runtime/Processing/InboundMessageProcessor.cs) distinguishes two kinds of identity.

- **Delivery identity** identifies a transport delivery for retry accounting. A new broker record can carry the same event with a different delivery identity.
- **Idempotency identity** pairs a consumer scope with a resolved key. The [key resolver](../src/OmniResourceSuite.Messaging.Runtime/Processing/DefaultIdempotencyKeyResolver.cs) can use the event ID or a configured business key. Two unrelated changes sharing a key can suppress one another. Test the key with real business scenarios using synthetic data.

Enable idempotency, register a durable store and ensure the key resolves. Without a claim the processor can dispatch without duplicate suppression. The [EF Core store](../src/OmniResourceSuite.Messaging.Idempotency.EFCore/EfCoreConsumerIdempotencyStore.cs) treats completed and previously failed claims as terminal. An active claim held by another owner produces a retry. After its reset interval, a different owner can take over an abandoned claim. Set the interval with long-running handlers in mind.

A claim only protects a key while it exists. Choose retention to cover expected redelivery and recovery delays. The [EF Core registration methods](../src/OmniResourceSuite.Messaging.Idempotency.EFCore/EfCoreIdempotencyServiceCollectionExtensions.cs) differ here. `AddEfCoreConsumerIdempotency` installs the stores. `AddConsumerIdempotency` also registers a background cleanup service. The [SQLite tests](../tests/Infrastructure.Messaging.Idempotency.Sqlite.IntegrationTests/EfCoreConsumerIdempotencyStoreShould.cs) demonstrate restart, ownership transfer and competing inserts with SQLite.

## Kafka outcomes

With the [default manual commit settings](../src/OmniResourceSuite.Messaging.Transport.Kafka/Configuration/Settings/ConsumerDefaults.cs), the [Kafka consumer](../src/OmniResourceSuite.Messaging.Transport.Kafka/EventConsumer.Processing.cs) handles each outcome as follows.

| Disposition | What happens next |
| --- | --- |
| `Complete` | Track the next offset for commit. This includes a suppressed duplicate. [Buffered commits](../src/OmniResourceSuite.Messaging.Transport.Kafka/BufferedOffsetCommitter.cs) can outlive the individual handler call. |
| `Retry` | Wait, then seek back to the same record. Retryable processing failures consume the configured attempt budget. Waiting on another owner's claim is a separate retry path. |
| `DeadLetter` | Publish to the dead-letter destination, confirm the outcome with the processor, then complete the offset. A transient failure during either step can cause a retry. |
| `Halt` | Stop processing the affected delivery without marking it complete. Investigate the underlying failure before resuming. |

**Register a retry store even if duplicate suppression is disabled.** [Kafka registration](../src/OmniResourceSuite.Messaging.Transport.Kafka/Configuration/ConfigureMessaging.cs) supplies a [fallback store](../src/OmniResourceSuite.Messaging.Runtime/Idempotency/UnavailableConsumerRetryAttemptStore.cs) that rejects the first attempt to record a retry. The processor halts that delivery. Both EF Core registration methods above install a durable retry store.

With a working store, the [Kafka retry policy](../src/OmniResourceSuite.Messaging.Transport.Kafka/KafkaInboundProcessingPolicyResolver.cs) uses the consumer's `MaxProcessingAttempts` override or the configured default. With the built-in default, the fifth retryable failure goes to dead-letter handling. The [delay](../src/OmniResourceSuite.Messaging.Transport.Kafka/KafkaRetryDelay.cs) grows exponentially with jitter up to 30 seconds. The [failure classifier](../src/OmniResourceSuite.Messaging.Transport.Kafka/KafkaInboundFailureClassifier.cs) sends decoding and validation errors straight to dead-letter handling.

Auto-commit changes these assumptions. Test offset behavior with your own settings and broker. Before replaying, reconcile any external effects and decide whether to suppress a duplicate or deliberately reprocess it. The [token factory](../src/OmniResourceSuite.Messaging.Runtime/Idempotency/IdempotencyTokenFactory.cs) supports replay-specific keys. Reuse a stable replay ID for repeated attempts of one approved replay.

[Diagnose a blocked delivery](troubleshooting.md#delivery-problems) · [Plan an upgrade](upgrading.md)
