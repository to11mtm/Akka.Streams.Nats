using Docker.DotNet;
using Docker.DotNet.Models;
using NATS.Client.Core;

namespace Akka.Streams.Nats.Tests;

/// <summary>
/// Runs one NATS server container for the lifetime of a test class.
/// Every instance gets its own container name and a host port picked by Docker, so test classes can run in parallel.
/// </summary>
public abstract class NatsContainer : IAsyncLifetime
{
    private const string Repository = "nats";
    private const string Tag = "2.10-alpine";
    private const string Image = Repository + ":" + Tag;
    private const string ClientPort = "4222/tcp";

    private static readonly TimeSpan StartTimeout = TimeSpan.FromSeconds(30);

    // Two fixtures starting together must not both pull the image.
    private static readonly SemaphoreSlim PullLock = new(1, 1);

    private readonly DockerClient _client = new DockerClientConfiguration().CreateClient();
    private readonly string[] _serverArgs;
    private string? _containerId;

    protected NatsContainer(params string[] serverArgs)
    {
        _serverArgs = serverArgs;
    }

    /// <summary>The URL of the server. Valid once the fixture is initialized.</summary>
    public string NatsUrl { get; private set; } = string.Empty;

    public async Task InitializeAsync()
    {
        try
        {
            await EnsureImageAsync();

            var container = await _client.Containers.CreateContainerAsync(new CreateContainerParameters
            {
                Image = Image,
                Name = $"akka-streams-nats-test-{Guid.NewGuid():N}",
                Cmd = _serverArgs,
                ExposedPorts = new Dictionary<string, EmptyStruct> { [ClientPort] = default },
                HostConfig = new HostConfig
                {
                    AutoRemove = true,
                    PortBindings = new Dictionary<string, IList<PortBinding>>
                    {
                        // Port 0 lets Docker pick a free port.
                        [ClientPort] = new List<PortBinding> { new() { HostIP = "127.0.0.1", HostPort = "0" } }
                    }
                }
            });
            _containerId = container.ID;

            await _client.Containers.StartContainerAsync(_containerId, new ContainerStartParameters());

            var details = await _client.Containers.InspectContainerAsync(_containerId);
            NatsUrl = $"nats://127.0.0.1:{details.NetworkSettings.Ports[ClientPort].First().HostPort}";

            await WaitUntilReadyAsync();
        }
        catch
        {
            // xUnit does not dispose a fixture whose initialization failed.
            await DisposeAsync();
            throw;
        }
    }

    public async Task DisposeAsync()
    {
        try
        {
            if (_containerId != null)
            {
                await _client.Containers.RemoveContainerAsync(
                    _containerId,
                    new ContainerRemoveParameters { Force = true });
            }
        }
        catch (DockerApiException)
        {
            // Already gone, or being removed by AutoRemove.
        }
        finally
        {
            _client.Dispose();
        }
    }

    private async Task EnsureImageAsync()
    {
        await PullLock.WaitAsync();
        try
        {
            await _client.Images.InspectImageAsync(Image);
        }
        catch (DockerImageNotFoundException)
        {
            await _client.Images.CreateImageAsync(
                new ImagesCreateParameters { FromImage = Repository, Tag = Tag },
                null,
                new Progress<JSONMessage>());
        }
        finally
        {
            PullLock.Release();
        }
    }

    private async Task WaitUntilReadyAsync()
    {
        using var timeout = new CancellationTokenSource(StartTimeout);
        while (true)
        {
            try
            {
                await using var connection = new NatsConnection(new NatsOpts { Url = NatsUrl });
                await connection.ConnectAsync();
                return;
            }
            catch (NatsException) when (!timeout.IsCancellationRequested)
            {
                await Task.Delay(100);
            }
        }
    }
}
