---
nats-transport: patch
---

Update NServiceBus to 10.2.11 and close the NATS connection if transport initialization fails.

NServiceBus now asks the transport to create its JetStream streams when installers are enabled with `AddNServiceBusInstallers`. Installer-only runs close the NATS connection on shutdown.
