# Community.NServiceBus.Transport.Nats

A community NServiceBus transport for NATS JetStream, published to NuGet as `Community.NServiceBus.Transport.Nats`. It is independent of Particular Software.

## Why this exists

- Teams that run NATS can use NServiceBus on it: there is a community transport where Particular Software does not ship one.

## Outcomes

- NServiceBus endpoints send, publish and subscribe, delay delivery, recover from failures and scale out as competing consumers on JetStream, using the server's own features.
- Particular's transport and acceptance test suites verify the behaviour.
- The transport offers only the transaction modes JetStream can honour: `ReceiveOnly` and `None`.

## Glossary

- [Endpoint stream](docs/terms/endpoint-stream.yml): the stream holding one endpoint's messages.
- [Events stream](docs/terms/events-stream.yml): the central stream that captures every published event.
- [Delayed stream](docs/terms/delayed-stream.yml): the central stream that holds scheduled messages until they are due.
- [Sourcing](docs/terms/sourcing.yml): server-side copying of messages between streams.
- [Stream prefix](docs/terms/stream-prefix.yml): the string that starts stream and subject names.

## Orient

```tree
.
├── .intentional/   # the release unit and pending change intents
└── src/
    ├── Community.NServiceBus.Transport.Nats/                   # the published package
    ├── Community.NServiceBus.Transport.Nats.Tests/             # unit tests, no server needed
    ├── Community.NServiceBus.Transport.Nats.TransportTests/    # Particular's transport suite, needs NATS
    └── Community.NServiceBus.Transport.Nats.AcceptanceTests/   # Particular's end-to-end suite, needs NATS
```

- Checks: `task nats:up`, then `task check`. [CONTRIBUTING.md](CONTRIBUTING.md) has the rest.
- Read [docs/architecture.md](docs/architecture.md) before changing stream topology or message flow.
- Releases are managed by Intentional: add an intent for a consumer-facing change to release unit `nats-transport`, and leave the project version and `CHANGELOG.md` to the release tooling. `intentional skill` gives the agent workflow. Read [docs/releasing.md](docs/releasing.md) before preparing a release.
- Follow Particular's conventions: bare SemVer tags such as `1.0.0` or `1.0.0-beta1`, PowerShell as the default shell in workflows, and packages written to `nugets/`.
- To watch message flow: `nats sub "nsb.>"`, `nats stream view nsb-sales --count 10`, `nats stream info nsb-sales` (shows subscribed event subjects) and `nats consumer info nsb-sales sales-main`.

## Thar be Dragons

- `NatsHeaders` become read-only once published. When publishing to several subjects, such as a polymorphic event, clone the headers for each publish.

```csharp
foreach (var typeName in typeHierarchy)
{
    var publishHeaders = CloneHeaders(headers);  // Must clone!
    publishHeaders["Nats-Msg-Id"] = $"{messageId}-{typeName}";
    await jetStream.PublishAsync(subject, body, headers: publishHeaders);
}
```

- A JetStream stream cannot have both `Sources` and `AllowMsgSchedules`. That is why events and delayed messages use separate central streams and endpoint streams only source.
- The two integration suites read different variables: the transport tests read `NatsTransport_ConnectionString` or `NATS_URL` (plus `NATS_MONITOR_URL`, defaulting to port `8222` on the NATS host, for connection cleanup checks), and the acceptance tests read `NATS_CONNECTION_STRING`, defaulting to `nats://nats:4222`. `task test` sets both connection variables; a bare `dotnet test` needs them set and needs NATS running with `-m 8222`.
