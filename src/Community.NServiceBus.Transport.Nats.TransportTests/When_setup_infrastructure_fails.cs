using System.Text.Json;
using NATS.Client.Core;
using NServiceBus;
using NServiceBus.Transport;
using NUnit.Framework;

[TestFixture]
public class When_setup_infrastructure_fails
{
    [Test]
    public async Task Initialize_closes_the_connection()
    {
        var connectionString = Environment.GetEnvironmentVariable("NATS_CONNECTION_STRING") ?? "nats://localhost:4222";
        var connectionName = $"failed-setup-{Guid.NewGuid():N}";
        var transport = new NatsTransport(connectionString)
        {
            ConnectionName = connectionName,
            StreamPrefix = "invalid/stream"
        };
        var hostSettings = new HostSettings(
            nameof(When_setup_infrastructure_fails),
            string.Empty,
            new StartupDiagnosticEntries(),
            (_, exception, _) => Assert.Fail(exception.ToString()),
            setupInfrastructure: true);

        var exception = Assert.CatchAsync(() => transport.Initialize(hostSettings, [], []));

        Assert.That(exception!.Message, Does.Contain("stream name").IgnoreCase);
        Assert.That(transport.GetConnectionState(), Is.EqualTo(NatsConnectionState.Closed));

        var monitorUrl = Environment.GetEnvironmentVariable("NATS_MONITOR_URL")
            ?? new UriBuilder("http", new Uri(connectionString).Host, 8222).Uri.AbsoluteUri;
        using var monitor = new HttpClient { BaseAddress = new Uri(monitorUrl) };

        for (var attempt = 0; attempt < 30; attempt++)
        {
            using var response = await monitor.GetStreamAsync("/connz?state=closed&limit=10000");
            using var result = await JsonDocument.ParseAsync(response);
            if (result.RootElement.TryGetProperty("connections", out var connections) &&
                connections.ValueKind == JsonValueKind.Array &&
                connections.EnumerateArray().Any(connection =>
                    connection.TryGetProperty("name", out var name) && name.GetString() == connectionName))
            {
                return;
            }

            await Task.Delay(100);
        }

        Assert.Fail($"NATS did not report the failed setup connection '{connectionName}' as closed.");
    }
}
