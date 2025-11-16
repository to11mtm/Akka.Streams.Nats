using Docker.DotNet;
using Docker.DotNet.Models;

namespace Akka.Streams.Nats.Tests.KeyValueStore;

/// <summary>
/// Super kawaii Docker fixture for NATS with JetStream enabled~! 🐳✨
/// This is needed for testing KeyValue Store and other JetStream features! uwu
/// </summary>
/// <remarks>
/// CopilotNotes: Similar to NatsDockerFixture but starts NATS with JetStream enabled.
/// Uses the -js flag to enable JetStream functionality for KV store testing.
/// </remarks>
public class NatsJetStreamDockerFixture : IAsyncLifetime
{
    private const string NatsImage = "nats:latest";
    private const string ContainerName = "akka-streams-nats-jetstream-test";
    private const int ContainerNatsPort = 4222; // NATS default port inside container! ✨
    private const int HostNatsPort = 4223; // Different host port to avoid conflicts! uwu
    
    private DockerClient? _client;
    private string? _containerId;

    /// <summary>
    /// The NATS server URL to connect to! Use this in your tests~! 📬✨
    /// </summary>
    public string NatsUrl => $"nats://localhost:{HostNatsPort}";

    /// <summary>
    /// Initialize the Docker client and start the NATS container with JetStream~! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧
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

            // Create and start the container with JetStream enabled~! So exciting! (◕‿◕)♡
            var container = await _client.Containers.CreateContainerAsync(new CreateContainerParameters
            {
                Image = NatsImage,
                Name = ContainerName,
                // Enable JetStream with the -js flag! This is super important~! ✨
                Cmd = new[] { "-js" },
                ExposedPorts = new Dictionary<string, EmptyStruct>
                {
                    [$"{ContainerNatsPort}/tcp"] = default
                },
                HostConfig = new HostConfig
                {
                    PortBindings = new Dictionary<string, IList<PortBinding>>
                    {
                        // Map container port 4222 -> host port 4223! (◕‿◕)♡
                        [$"{ContainerNatsPort}/tcp"] = new List<PortBinding>
                        {
                            new() { HostPort = HostNatsPort.ToString() }
                        }
                    },
                    PublishAllPorts = true
                }
            });

            _containerId = container.ID;

            // Start it up~! ヾ(≧▽≦*)o
            await _client.Containers.StartContainerAsync(_containerId, new ContainerStartParameters());

            // Give NATS and JetStream a moment to fully start up! Patience is a virtue uwu~
            await Task.Delay(TimeSpan.FromSeconds(3));
        }
        catch (Exception ex)
        {
            throw new InvalidOperationException($"Failed to start NATS JetStream container! (╥﹏╥) Error: {ex.Message}", ex);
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
            // Stop the container gracefully! ✨
            await _client.Containers.StopContainerAsync(_containerId, new ContainerStopParameters
            {
                WaitBeforeKillSeconds = 5
            });

            // Remove the container! Clean up is important~! 🧹
            await _client.Containers.RemoveContainerAsync(_containerId, new ContainerRemoveParameters
            {
                Force = true
            });
        }
        catch (Exception ex)
        {
            // Log but don't fail - cleanup is best effort! uwu
            Console.WriteLine($"Warning: Failed to cleanup NATS JetStream container: {ex.Message}");
        }
        finally
        {
            _client?.Dispose();
        }
    }

    /// <summary>
    /// Helper method to clean up any existing container with our name! 🧹✨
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
                // Stop and remove any existing container! Clean slate~! uwu
                try
                {
                    await _client.Containers.StopContainerAsync(container.ID, new ContainerStopParameters
                    {
                        WaitBeforeKillSeconds = 2
                    });
                }
                catch
                {
                    // Might already be stopped, that's okay! (◕‿◕)♡
                }

                await _client.Containers.RemoveContainerAsync(container.ID, new ContainerRemoveParameters
                {
                    Force = true
                });
            }
        }
        catch (Exception ex)
        {
            Console.WriteLine($"Warning: Failed to cleanup existing containers: {ex.Message}");
        }
    }
}

