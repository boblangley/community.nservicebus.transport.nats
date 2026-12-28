using NATS.Client.Core;
using NServiceBus;
using NServiceBus.Transport;
using NUnit.Framework;

[TestFixture]
public class When_setup_infrastructure_fails
{
    [Test]
    public void Initialize_closes_the_connection()
    {
        var connectionString = Environment.GetEnvironmentVariable("NATS_CONNECTION_STRING") ?? "nats://localhost:4222";
        var transport = new NatsTransport(connectionString)
        {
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
    }
}
