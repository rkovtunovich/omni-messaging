# Follow a widget event

[Run the sample](../README.md#run-the-sample) first. Then open [the workflow](../tests/SharedMessaging.CleanRoom/app/CleanRoomWorkflow.cs) in your debugger. The steps below follow the same code in execution order. Each excerpt uses the surrounding types and variables in its linked file.

## 1. Define the event

The application publishes a change to a widget's quantity. Each change gets a new `EventId`. Two changes to the same widget can share a `WidgetId` and still represent different work.

The [AsyncAPI document](../tests/SharedMessaging.CleanRoom/contracts/clean-room.events.yaml) declares the route and the field used to recognize a repeat.

```yaml
channels:
  widgets.changed:
    x-omni-idempotency-key: eventId
    publish:
      message:
        $ref: '#/components/messages/WidgetChanged'
```

Follow `WidgetChanged` to its [payload schema](../tests/SharedMessaging.CleanRoom/contracts/clean-room.events.yaml). It combines the shared envelope with three fields specific to this change.

```yaml
WidgetChangedEvent:
  allOf:
    - $ref: '#/components/schemas/CleanRoomEventEnvelope'
    - type: object
      required:
        - widgetId
        - mode
        - quantity
      properties:
        widgetId:
          type: string
          format: uuid
        mode:
          $ref: '#/components/schemas/WidgetMode'
        quantity:
          type: integer
          format: int32
```

The [contracts project](../tests/SharedMessaging.CleanRoom/contracts/CleanRoom.Synthetic.Contracts.csproj) runs the generator before compilation. It supplies the neutral profile, the spec and a field ID file, then compiles the generated C# under `obj`. Look for `WidgetChangedEvent` and `AddCleanRoomSyntheticContracts` in the generated files after building. To define your own event, give it a route, a message ID and a payload schema in your specification, then regenerate.

## 2. Connect the contract to a destination

The [sample's contract helpers](../tests/SharedMessaging.CleanRoom/app/CleanRoomContractSupport.cs) distinguish four names that often get confused.

| Name | Sample value | Question it answers |
| --- | --- | --- |
| Contract ID | `clean-room.widget.changed.v1` | How should the receiver decode the payload? |
| Logical route | `widgets.changed` | Which event stream does the publisher address? |
| Destination | `clean-room.widgets.changed` | Where does the selected transport send it? |
| Subscription | `clean-room-widget-consumer` | Which consumer is processing the delivery? |

Register the envelope header names, generated contracts, catalogs and codecs before resolving a publisher. The [sample composition](../tests/SharedMessaging.CleanRoom/app/CleanRoomWorkflow.cs) delegates the last step to the chosen transport.

```csharp
services.AddEventEnvelopeProfile(CleanRoomContractSupport.EnvelopeProfile);
services.AddCleanRoomSyntheticContracts();
services.AddEventContractCatalogs();
services.AddEventSerialization(configuration);
transportComposition.AddTransport(services, configuration);
```

For a first integration test, use the [deterministic transport](../tests/SharedMessaging.CleanRoom/app/CleanRoomTransportComposition.cs). It keeps deliveries in memory so you can inspect them without a network connection.

```csharp
services.AddDeterministicTestTransport(options => options.AddRoute(
    CleanRoomContractSupport.LogicalRoute,
    CleanRoomContractSupport.Destination));
```

## 3. Choose how to send

For an immediate send, the [workflow](../tests/SharedMessaging.CleanRoom/app/CleanRoomWorkflow.cs) resolves a publisher and awaits it.

```csharp
var directlyPublished = CleanRoomContractSupport.CreateEvent("direct-publish");
await provider.GetRequiredService<IEventPublisher>().PublishAsync(directlyPublished);
```

Put a breakpoint in `WasPublished`. The deterministic implementation finds the ID in its pending deliveries. The Kafka implementation looks for the ID in headers captured by a substitute producer. Neither observation proves that a downstream handler ran.

For a change that must commit with business data, use the second path. The [sample context](../tests/SharedMessaging.CleanRoom/app/CleanRoomDbContext.cs) implements the two store interfaces and maps both tables.

```csharp
modelBuilder.ConfigureOutbox();
modelBuilder.ConfigureConsumerIdempotency();
```

In [StageOutboxAsync](../tests/SharedMessaging.CleanRoom/app/CleanRoomWorkflow.cs), the outbox and context come from one scope. The sample assigns `1` to its single SQLite row. In your own application, configure the database to generate the enqueue sequence and save business changes in that same context and transaction.

```csharp
await using var scope = provider.CreateAsyncScope();
var dbContext = scope.ServiceProvider.GetRequiredService<CleanRoomDbContext>();
await using var transaction = await dbContext.Database.BeginTransactionAsync();
await scope.ServiceProvider.GetRequiredService<IEventOutbox>().EnqueueAsync(@event);
dbContext.OutboxMessages.Local.Single().EnqueueSequence = 1;
await dbContext.SaveChangesAsync();
await transaction.CommitAsync();
```

## 4. Observe duplicate handling

The sample sets `Outbox:DispatchEnabled` to `false` so you can inspect the pending row. It converts the stored payload, headers and binding into an inbound delivery itself. The [processor calls](../tests/SharedMessaging.CleanRoom/app/CleanRoomWorkflow.cs) change only the delivery identity on the second attempt.

```csharp
var first = await processor.ProcessAsync(inbound);
var duplicate = await processor.ProcessAsync(inbound with
{
    DeliveryIdentity = TransportDeliveryIdentity.Create(
        transportComposition.TransportName,
        CleanRoomContractSupport.Subscription,
        outbound.Binding.Destination,
        "delivery-2")
});
```

Break at `VerifyHandledEvent`. Both dispositions are `Complete`. The second result has outcome `duplicate`, and the handler contains one event with quantity `7`. This is where a transport redelivery differs from a new widget change.

## 5. Move to your own host

1. Start with your own envelope profile, generated catalog and route mapping. Supply an `IGuidGenerator` for persistence IDs and implement `IEventDispatcher` to call your handlers. The [sample dispatcher](../tests/SharedMessaging.CleanRoom/app/CleanRoomContractSupport.cs) handles just one event type.
2. Configure your database provider and migrations. Register `AddEfCoreConsumerIdempotency<TDbContext>` and enable `OmniEvents:Idempotency:Enabled` for durable duplicate handling. Use `AddOutbox<TDbContext>` for transactional publishing. Start the host so its validation and background services run.
3. For Kafka publishing and consuming, follow the [registration example](../tests/SharedMessaging.CleanRoom/app/RegistrationSmoke.cs). Register the [transport and recovery manifests](../tests/SharedMessaging.CleanRoom/app/SyntheticKafkaManifests.cs) before calling [AddMessaging(configuration)](../src/OmniResourceSuite.Messaging.Transport.Kafka/Configuration/ConfigureMessaging.cs). Supply your own bindings, topics, consumer settings and a host implementation of [IKafkaCredentialSource](../src/OmniResourceSuite.Messaging.Transport.Kafka/Configuration/IKafkaCredentialSource.cs) when credentials are needed. Keep secret values outside source control.
4. Exercise a broker restart, an interrupted handler and dead-letter recovery in an isolated environment before relying on delivery behavior. Use [delivery guarantees](delivery-guarantees.md) to decide what to observe.
