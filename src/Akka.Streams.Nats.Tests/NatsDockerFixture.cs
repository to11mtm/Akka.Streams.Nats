using Docker.DotNet;
using Docker.DotNet.Models;

namespace Akka.Streams.Nats.Tests;

/// <summary>
/// Super kawaii Docker fixture for spinning up NATS containers during testing~! 🐳✨
/// This fixture handles the entire lifecycle of a NATS container so your tests can run smoothly! uwu
/// </summary>
/// <remarks>
/// CopilotNotes: This is an IAsyncLifetime fixture that starts a NATS container before tests
/// and cleans it up afterwards. Uses Docker.DotNet to manage containers programmatically.
/// The fixture is shared across test classes using IClassFixture&lt;T&gt; pattern.
/// </remarks>
public class NatsDockerFixture : IAsyncLifetime
{
    private const string NatsImage = "nats:latest";
    private const string ContainerName = "akka-streams-nats-test";
    private const int NatsPort = 4222;
    
    private DockerClient? _client;
    private string? _containerId;

    /// <summary>
    /// The NATS server URL to connect to! Use this in your tests~! 📬✨
    /// </summary>
    public string NatsUrl => $"nats://localhost:{NatsPort}";

    /// <summary>
    /// Initialize the Docker client and start the NATS container~! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧
    /// </summary>
    public async Task InitializeAsync()
    {
        // Create a Docker client based on the OS! Cross-platform magic~! uwu
        _client = new DockerClientConfiguration().CreateClient();

        try
        {
            // First, let's check if the image exists, and pull it if needed! 🎀
            var images = await _client.Images.ListImagesAsync(new ImagesListParameters
            {
                Filters = new Dictionary<string, IDictionary<string, bool>>
                {
                    ["reference"] = new Dictionary<string, bool> { [NatsImage] = true }
                }
            });

            if (!images.Any())
            {
                // Pull the NATS image~! This might take a moment uwu~
                await _client.Images.CreateImageAsync(
                    new ImagesCreateParameters { FromImage = NatsImage, Tag = "latest" },
                    null,
                    new Progress<JSONMessage>());
            }

            // Clean up any existing container with the same name! ✨
            await CleanupExistingContainerAsync();

            // Create and start the container~! So exciting! (◕‿◕)♡
            var container = await _client.Containers.CreateContainerAsync(new CreateContainerParameters
            {
                Image = NatsImage,
                Name = ContainerName,
                ExposedPorts = new Dictionary<string, EmptyStruct>
                {
                    [$"{NatsPort}/tcp"] = default
                },
                HostConfig = new HostConfig
                {
                    PortBindings = new Dictionary<string, IList<PortBinding>>
                    {
                        [$"{NatsPort}/tcp"] = new List<PortBinding>
                        {
                            new() { HostPort = NatsPort.ToString() }
                        }
                    },
                    PublishAllPorts = true
                }
            });

            _containerId = container.ID;

            // Start it up~! ヾ(≧▽≦*)o
            await _client.Containers.StartContainerAsync(_containerId, new ContainerStartParameters());

            // Give NATS a moment to fully start up! Patience is a virtue uwu~
            await Task.Delay(TimeSpan.FromSeconds(2));
        }
        catch (Exception ex)
        {
            throw new InvalidOperationException($"Failed to start NATS container! (╥﹏╥) Error: {ex.Message}", ex);
        }
    }

    /// <summary>
    /// Clean up and stop the NATS container! Sayonara~! (｡•́︿•̀｡)
    /// </summary>
    public async Task DisposeAsync()
    {
        if (_client == null || string.IsNullOrEmpty(_containerId))
            return;

        try
        {
            // Stop the container gracefully! 🌸
            await _client.Containers.StopContainerAsync(
                _containerId,
                new ContainerStopParameters { WaitBeforeKillSeconds = 5 });

            // Remove the container! Clean cleanup is important uwu~
            await _client.Containers.RemoveContainerAsync(
                _containerId,
                new ContainerRemoveParameters { Force = true });
        }
        catch (Exception)
        {
            // Best effort cleanup - sometimes containers are already gone! ✨
        }
        finally
        {
            _client?.Dispose();
        }
    }

    /// <summary>
    /// Helper to clean up any existing container with our name! 🧹✨
    /// </summary>
    private async Task CleanupExistingContainerAsync()
    {
        if (_client == null)
            return;

        try
        {
            var containers = await _client.Containers.ListContainersAsync(new ContainersListParameters
            {
                All = true,
                Filters = new Dictionary<string, IDictionary<string, bool>>
                {
                    ["name"] = new Dictionary<string, bool> { [ContainerName] = true }
                }
            });

            foreach (var container in containers)
            {
                // Stop if running! uwu
                if (container.State == "running")
                {
                    await _client.Containers.StopContainerAsync(
                        container.ID,
                        new ContainerStopParameters { WaitBeforeKillSeconds = 2 });
                }

                // Remove it~! ✨
                await _client.Containers.RemoveContainerAsync(
                    container.ID,
                    new ContainerRemoveParameters { Force = true });
            }
        }
        catch (Exception)
        {
            // Ignore errors during cleanup - we tried our best! (◕‿◕)
        }
    }
}

