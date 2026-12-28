# AGENTS.md

High-level overview for AI agents working on this repository.

## What This Is

NServiceBus transport implementation for NATS JetStream. Enables NServiceBus messaging over NATS with durable streams, pub/sub, and delayed delivery.

## Repository Structure

```
src/
  Community.NServiceBus.Transport.Nats/        # Main transport library
    NatsTransport.cs                           # Entry point, TransportDefinition
    NatsTransportInfrastructure.cs             # Creates pumps/dispatcher
    Sending/MessageDispatcher.cs               # Sends messages to JetStream
    Receiving/MessagePump.cs                   # Single consumer loop for all message types
    Administration/TopologyManager.cs          # Manages streams/consumers, subscription management
    Administration/SubscriptionManager.cs      # NServiceBus ISubscriptionManager implementation
    Diagnostics/NatsTransportDiagnostics.cs    # OpenTelemetry instrumentation
  Community.NServiceBus.Transport.Nats.TransportTests/     # Unit/integration tests
  Community.NServiceBus.Transport.Nats.AcceptanceTests/    # End-to-end tests

docs/
  configuration.md    # End-user configuration guide
  operations.md       # Deployment, NATS CLI commands
  architecture.md     # Technical implementation details
```

## Key Concepts

### Stream Topology
- `{prefix}-events` - Central events stream captures all published events
- `{prefix}-delayed` - Central delayed stream with native scheduling (AllowMsgSchedules=true)
- `{prefix}-{endpoint}` - Per-endpoint stream with Sources from events and delayed streams
- `{prefix}-{endpoint}-error` - Error queue stream

### Message Flow

1. **Unicast**: Publish to `{prefix}.endpoint.{destination}` → endpoint stream → consumer
2. **Multicast**: Publish to `{prefix}.events.{type}` → central events stream → sourcing copies to subscribed endpoint streams → consumer
3. **Delayed**: Publish to `{prefix}.delayed.{endpoint}.{id}` with `Nats-Schedule` headers → NATS holds until scheduled time → delivers to `{prefix}.ready.{endpoint}` → sourcing copies to endpoint stream → consumer

### JetStream Sourcing
Endpoint streams use Sources (server-side message copying) to receive events and delayed messages:
- Sources from `{prefix}-events` with filter for subscribed event types
- Sources from `{prefix}-delayed` with filter `{prefix}.ready.{endpoint}`

**Constraint**: Streams with Sources cannot have `AllowMsgSchedules = true` (mutually exclusive). This is why we use separate central streams.

## Running Tests

```bash
# Start NATS (devcontainer has this pre-configured)
docker run -d --name nats -p 4222:4222 -p 8222:8222 nats:2.15.2-alpine --jetstream -m 8222

# Run tests
dotnet test src/Community.NServiceBus.Transport.Nats.TransportTests
dotnet test src/Community.NServiceBus.Transport.Nats.AcceptanceTests
```

Environment variable: `NATS_CONNECTION_STRING` (default: `nats://localhost:4222` or `nats://nats:4222` in devcontainer)

## Lessons Learned

### NatsHeaders Becomes Read-Only After Publish
After calling `jetStream.PublishAsync()`, the headers object becomes immutable. When publishing to multiple subjects (polymorphic events), clone headers for each publish:

```csharp
foreach (var typeName in typeHierarchy)
{
    var publishHeaders = CloneHeaders(headers);  // Must clone!
    publishHeaders["Nats-Msg-Id"] = $"{messageId}-{typeName}";
    await jetStream.PublishAsync(subject, body, headers: publishHeaders);
}
```

### CI/CD Pattern

Release versions and pending changes are managed by Intentional. Read
`.intentional/config.yml`, run `intentional status` and `intentional check`,
and use `intentional skill` for the CLI's agent workflow. Add an intent for
consumer-facing changes to release unit `nats-transport`; do not change its
project version manually. See [docs/releasing.md](docs/releasing.md) before
preparing a release.

Follows Particular's conventions:
- Version tags without `v` prefix: `1.0.0`, `1.0.0-beta1`
- PowerShell as default shell in workflows
- Packages output to `nugets/` folder

### Debug Message Flow
```bash
# Watch messages in real-time
nats sub "nsb.>"

# View endpoint stream contents (includes unicast, events, scheduled)
nats stream view nsb-sales --count 10

# Check consumer state
nats consumer info nsb-sales sales-main

# View stream subjects (to see subscribed event types)
nats stream info nsb-sales
```

## Important Files

| File | Purpose |
|------|---------|
| `MessageDispatcher.cs` | All message sending logic, polymorphic publishing, delayed delivery |
| `MessagePump.cs` | Single consumer loop, concurrency control |
| `TopologyManager.cs` | Stream/consumer CRUD, manages Sources for subscriptions |
| `NatsTransportDiagnostics.cs` | OpenTelemetry instrumentation |
