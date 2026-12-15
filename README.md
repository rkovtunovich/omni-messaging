# OmniResourceSuite.Messaging

Publish typed .NET events directly or save them with an EF Core transaction. On the receiving side, use the same contract to decode a delivery, recognize duplicates and decide whether to retry or dead-letter it. The framework includes a Kafka adapter, a deterministic test transport and an AsyncAPI generator.

**Source preview for .NET 10.** Start from this checkout. The verification build creates local packages. You do not need a published version of this framework.

## Run the sample

What happens when the same event arrives twice with different delivery IDs? The [widget sample](tests/SharedMessaging.CleanRoom/app/Program.cs) checks that the handler runs once. It uses in-memory SQLite, the deterministic transport and a Kafka producer substitute. No broker, external database or credentials are required.

Install the SDK selected by [global.json](global.json) and allow the first restore to reach the package source in [NuGet.config](NuGet.config). From the repository root, run these commands in order.

```sh
dotnet restore OmniResourceSuite.Messaging.slnx --configfile NuGet.config
dotnet build OmniResourceSuite.Messaging.slnx -c Release --no-restore
dotnet test OmniResourceSuite.Messaging.slnx -c Release --no-build --no-restore
dotnet run --project tests/SharedMessaging.CleanRoom/app -c Release --no-build --no-restore
```

The two suites cover Runtime and SQLite. The sample finishes with this line.

```text
Shared messaging clean-room package smoke test passed.
```

[Follow the event through the code](docs/getting-started.md) or [diagnose a failed step](docs/troubleshooting.md).

## Choose a publishing path

| When you need to… | Start with | What success means |
| --- | --- | --- |
| Send an event immediately | [IEventPublisher](src/OmniResourceSuite.Messaging.Abstractions/IEventPublisher.cs) | The adapter's publish call returned. The consumer may still be waiting. |
| Commit a state change and its event together | [IEventOutbox](src/OmniResourceSuite.Messaging.Abstractions/IEventOutbox.cs) | With the EF Core outbox enabled, saving and committing the shared transaction makes the row available for dispatch. |
| Handle redelivery | [Inbound processor](src/OmniResourceSuite.Messaging.Runtime/Processing/InboundMessageProcessor.cs) and [EF Core store](src/OmniResourceSuite.Messaging.Idempotency.EFCore/EfCoreConsumerIdempotencyStore.cs) | A completed, retained claim can suppress another dispatch for the same scope and key. |

The [contract](tests/SharedMessaging.CleanRoom/contracts/clean-room.events.yaml) defines a logical route. A [transport binding](tests/SharedMessaging.CleanRoom/app/CleanRoomTransportComposition.cs) maps it to a destination. This lets the sample exercise the same event and handler through both adapters. Read [delivery guarantees](docs/delivery-guarantees.md) before choosing retry, ordering and retention policies.

## Verify the packages

With Git, Python 3.10+ and Docker running Linux containers, run the [CI verifier](.github/ci/verify.py) from the root of a Git checkout.

```sh
python3 -u .github/ci/verify.py
```

Use `py -3` in place of `python3` on Windows. The verifier reads the managed files from `HEAD`. It restores and builds in a fresh SDK container, checks the test results, and packs nine libraries and one tool. A second container installs the generator and runs the sample using package references with networking disabled. The first container needs network access. Packages stay local to the check.

## Getting help

- Suspect a vulnerability? [Report it privately](SECURITY.md). Keep details out of public issues and pull requests.
- For non-security bugs and feature requests, see [how to use GitHub Issues](CONTRIBUTING.md#bugs-and-feature-requests). The [support policy](SECURITY.md#support) covers the current preview.

## Maintainer and user guides

- [Upgrade a checkout or application](docs/upgrading.md)
- [Propose a change and check documentation](CONTRIBUTING.md)
- [MIT license](LICENSE) and [third-party notices](THIRD-PARTY-NOTICES)
