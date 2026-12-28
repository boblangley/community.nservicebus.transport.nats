![NuGet Version](https://img.shields.io/nuget/v/community.nservicebus.transport.nats?style=flat&link=https%3A%2F%2Fwww.nuget.org%2Fpackages%2FCommunity.NServiceBus.Transport.Nats%2F)
![GitHub Release](https://img.shields.io/github/v/release/boblangley/community.nservicebus.transport.nats)
![GitHub Actions Workflow Status](https://img.shields.io/github/actions/workflow/status/boblangley/community.nservicebus.transport.nats/release.yml)

# Community.NServiceBus.Transport.Nats

A NATS.io transport for NServiceBus.

Run NServiceBus endpoints on NATS JetStream, with durable streams and no other broker to operate. This community-maintained package is independent: it is not affiliated with, endorsed by, or supported by [Particular Software](https://particular.net). NServiceBus is a registered trademark of Particular Software.

## Features

- Send commands, and publish and subscribe to events, including polymorphic subscriptions.
- Delay delivery for delayed retries and saga timeouts, using NATS message scheduling.
- Scale an endpoint out by running more instances of it.
- Report connection health through ASP.NET Core health checks or a TCP probe.
- Trace messaging with OpenTelemetry.

## Install

NuGet:

```sh
dotnet add package Community.NServiceBus.Transport.Nats
```

## Prerequisites

- .NET 10 or later.
- NATS Server 2.12 or later with JetStream enabled.
- An [NServiceBus license](https://particular.net/pricing) for anything beyond the trial. NServiceBus is licensed separately from this transport.

## Quickstart

Start NATS and create a console app:

```sh
docker run -d --name nats -p 4222:4222 nats:2.15.4-alpine --jetstream
dotnet new console -n Quickstart
cd Quickstart
dotnet add package Community.NServiceBus.Transport.Nats
dotnet add package Microsoft.Extensions.Hosting
```

Replace `Program.cs` with:

```csharp
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using NServiceBus;

var configuration = new EndpointConfiguration("Quickstart");
configuration.UseTransport(new NatsTransport("nats://localhost:4222"));
configuration.UseSerialization<SystemJsonSerializer>();
configuration.EnableInstallers();

var builder = Host.CreateApplicationBuilder(args);
builder.Services.AddNServiceBusEndpoint(configuration);

using var host = builder.Build();
await host.StartAsync();

var session = host.Services.GetRequiredService<IMessageSession>();
await session.SendLocal(new Ping("Hello over NATS JetStream"));

await Task.Delay(TimeSpan.FromSeconds(2));
await host.StopAsync();

public record Ping(string Text) : ICommand;

public class PingHandler : IHandleMessages<Ping>
{
    public Task Handle(Ping message, IMessageHandlerContext context)
    {
        Console.WriteLine($"Received: {message.Text}");
        return Task.CompletedTask;
    }
}
```

Run it, and it prints `Received: Hello over NATS JetStream`:

```sh
dotnet run
```

## Documentation

- [Configuration guide](docs/configuration.md): how to configure and use the transport.
- [Operations guide](docs/operations.md): deployment, NATS CLI commands and infrastructure setup.
- [Architecture](docs/architecture.md): how the transport is built.
- [Changelog](src/Community.NServiceBus.Transport.Nats/CHANGELOG.md): release history and upgrade notes.
- [Releasing](docs/releasing.md): change intents and the release procedure.

## Credits

- [NServiceBus](https://github.com/Particular/NServiceBus) by Particular Software, including the transport and acceptance test suites this transport is verified with.
- [NATS.Net](https://github.com/nats-io/nats.net), the .NET client for NATS.
