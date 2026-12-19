using System.Collections.Immutable;
using Akka.Actor;
using Akka.Streams.Dsl;
using Akka.Streams.Nats.Shared;
using Akka.Streams.Supervision;

namespace Akka.Streams.Nats.Tests.KeyValueStore;

/// <summary>
/// Comprehensive tests for FlowWithResourceAsync stage logic! ✨(ﾉ◕ヮ◕)ﾉ*:･ﾟ✧
/// </summary>
/// <remarks>
/// CopilotNotes: These tests verify the resource lifecycle management, error handling,
/// supervision strategies, and proper cleanup of the FlowWithResourceAsync stage.
/// We use simple test resources instead of NATS to isolate the stage behavior! uwu
/// </remarks>
public class FlowWithResourceAsyncTests : IAsyncLifetime
{
    private ActorSystem? _system;
    private ActorMaterializer? _materializer;

    /// <summary>
    /// Set up our Akka.Streams infrastructure before each test! (ﾉ◕ヮ◕)ﾉ*:・ﾟ✧
    /// </summary>
    public Task InitializeAsync()
    {
        _system = ActorSystem.Create("FlowWithResourceAsyncTestSystem");
        _materializer = _system.Materializer();
        return Task.CompletedTask;
    }

    /// <summary>
    /// Clean up after each test! Keep things tidy~! 🧹✨
    /// </summary>
    public async Task DisposeAsync()
    {
        if (_system != null)
        {
            await _system.Terminate();
        }
    }

    #region Test Resources

    /// <summary>
    /// Simple test resource that tracks its lifecycle (◕‿◕)
    /// </summary>
    private class TestResource
    {
        public int Id { get; }
        public bool IsClosed { get; private set; }
        public int ProcessCount { get; private set; }

        public TestResource(int id)
        {
            Id = id;
        }

        public void Process()
        {
            if (IsClosed)
                throw new InvalidOperationException($"Resource {Id} is closed!");
            ProcessCount++;
        }

        public void Close()
        {
            IsClosed = true;
        }
    }

    /// <summary>
    /// Resource tracker to verify lifecycle callbacks (｡•̀ᴗ-)✧
    /// </summary>
    private class ResourceTracker
    {
        public int CreateCount { get; private set; }
        public int CloseCount { get; private set; }
        public List<int> ProcessedItems { get; } = new();
        public Exception? CreateException { get; set; }

        public async Task<TestResource> Create()
        {
            CreateCount++;
            await Task.Delay(10); // Simulate async work
            if (CreateException != null)
                throw CreateException;
            return new TestResource(CreateCount);
        }

        public async Task<int> Process(TestResource resource, int input)
        {
            await Task.Delay(5); // Simulate async work
            
            resource.Process();
            ProcessedItems.Add(input);
            return input * 2; // Double the input as output
        }

        public async Task Close(TestResource resource)
        {
            //await Task.Delay(5); // Simulate async work
            resource.Close();
            CloseCount++;
        }
    }

    #endregion

    /// <summary>
    /// Test that the flow processes elements correctly with a managed resource! (✧ω✧)
    /// </summary>
    [Fact]
    public async Task FlowWithResourceAsync_ShouldProcessElementsCorrectly()
    {
        // Arrange ✨
        var tracker = new ResourceTracker();
        var flow = FlowWithResourceAsyncDsl.FlowWithResourceAsync<int, int, TestResource>(
            create: tracker.Create,
            process: tracker.Process,
            close: tracker.Close
        );

        var input = Enumerable.Range(1, 5).ToList();

        // Act (ﾉ◕ヮ◕)ﾉ*:･ﾟ✧
        var result = await Source.From(input)
            .Via(flow)
            .RunWith(Sink.Seq<int>(), _materializer!);

        // Assert 💫
        Assert.Equal(1, tracker.CreateCount); // Resource created once
        Assert.Equal(1, tracker.CloseCount); // Resource closed once
        Assert.Equal(input, tracker.ProcessedItems); // All items processed
        Assert.Equal(new[] { 2, 4, 6, 8, 10 }, result); // Correct outputs (doubled)
    }

    /// <summary>
    /// Test that the resource is properly closed even when stream completes early! (◕‿◕✿)
    /// </summary>
    [Fact]
    public async Task FlowWithResourceAsync_ShouldCloseResourceOnEarlyCompletion()
    {
        // Arrange ✨
        var tracker = new ResourceTracker();
        var flow = FlowWithResourceAsyncDsl.FlowWithResourceAsync<int, int, TestResource>(
            create: tracker.Create,
            process: tracker.Process,
            close: tracker.Close
        );

        // Act - Take only 3 elements (ﾉ◕ヮ◕)ﾉ*:･ﾟ✧
        var result = await Source.From(Enumerable.Range(1, 100))
            .Via(flow)
            .Take(3)
            .RunWith(Sink.Seq<int>(), _materializer!);

        // Give it a moment to clean up nya~
        await Task.Delay(100);

        // Assert 💫
        Assert.Equal(1, tracker.CreateCount); // Resource created once
        Assert.Equal(1, tracker.CloseCount); // Resource still closed despite early completion!
        Assert.Equal(3, tracker.ProcessedItems.Count); // Only 3 items processed
        Assert.Equal(new[] { 2, 4, 6 }, result);
    }

    /// <summary>
    /// Test that resource creation failure properly fails the stream! (｡•́︿•̀｡)
    /// </summary>
    [Fact]
    public async Task FlowWithResourceAsync_ShouldFailStreamOnResourceCreationError()
    {
        // Arrange ✨
        var tracker = new ResourceTracker
        {
            CreateException = new InvalidOperationException("Creation failed!")
        };

        var flow = FlowWithResourceAsyncDsl.FlowWithResourceAsync<int, int, TestResource>(
            create: tracker.Create,
            process: tracker.Process,
            close: tracker.Close
        );

        // Act & Assert (ﾉ◕ヮ◕)ﾉ*:･ﾟ✧
        var exception = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
        {
            await Source.From(new[] { 1, 2, 3 })
                .Via(flow)
                .RunWith(Sink.Seq<int>(), _materializer!);
        });

        Assert.Equal("Creation failed!", exception.Message);
        Assert.NotNull(exception); // Verify we got the exception
        Assert.Equal(1, tracker.CreateCount); // Attempted to create
        Assert.Equal(0, tracker.CloseCount); // No resource to close
        Assert.Empty(tracker.ProcessedItems); // No processing happened
    }

    /// <summary>
    /// Test that processing errors stop the stream by default! (╥﹏╥)
    /// </summary>
    [Fact]
    public async Task FlowWithResourceAsync_ShouldStopStreamOnProcessingError()
    {
        // Arrange ✨
        var tracker = new ResourceTracker();
        var processCount = 0;

        var flow = FlowWithResourceAsyncDsl.FlowWithResourceAsync<int, int, TestResource>(
            create: tracker.Create,
            process: async (resource, input) =>
            {
                processCount++;
                if (processCount == 3)
                {
                    throw new InvalidOperationException("Processing error on element 3!");
                }
                return await tracker.Process(resource, input);
            },
            close: tracker.Close
        );

        // Act & Assert (ﾉ◕ヮ◕)ﾉ*:･ﾟ✧
        var exception = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
        {
            await Source.From(new[] { 1, 2, 3, 4, 5 })
                .Via(flow)
                .RunWith(Sink.Seq<int>(), _materializer!);
        });

        Assert.Equal("Processing error on element 3!", exception.Message);
        Assert.NotNull(exception); // Verify exception was thrown
        Assert.Equal(1, tracker.CreateCount); // Resource created
        Assert.Equal(2, tracker.ProcessedItems.Count); // Only first 2 processed successfully
        Assert.Equal(3, processCount); // Attempted to process 3 elements
        
        // Give cleanup a moment nya~
        await Task.Delay(100);
        Assert.Equal(1, tracker.CloseCount); // Resource closed on error
    }

    /// <summary>
    /// Test Resume supervision strategy - errors are skipped! (◕‿◕)
    /// </summary>
    [Fact]
    public async Task FlowWithResourceAsync_WithResumeSupervision_ShouldSkipFailedElements()
    {
        // Arrange ✨
        var tracker = new ResourceTracker();
        var processCount = 0;

        var flow = FlowWithResourceAsyncDsl.FlowWithResourceAsync<int, int, TestResource>(
            create: tracker.Create,
            process: async (resource, input) =>
            {
                processCount++;
                if (input == 3)
                {
                    throw new InvalidOperationException("Skip me!");
                }
                return await tracker.Process(resource, input);
            },
            close: tracker.Close
        ).WithAttributes(ActorAttributes.CreateSupervisionStrategy(Deciders.ResumingDecider));

        // Act (ﾉ◕ヮ◕)ﾉ*:･ﾟ✧
        var result = await Source.From(new[] { 1, 2, 3, 4, 5 })
            .Via(flow)
            .RunWith(Sink.Seq<int>(), _materializer!);

        // Assert 💫
        Assert.Equal(1, tracker.CreateCount);
        Assert.Equal(new[] { 1, 2, 4, 5 }, tracker.ProcessedItems); // Element 3 was skipped!
        Assert.Equal(new[] { 2, 4, 8, 10 }, result); // Outputs for 1,2,4,5 only
        Assert.Equal(5, processCount); // Attempted all 5 elements
        Assert.Equal(1, tracker.CloseCount); // Resource closed normally
    }

    /// <summary>
    /// Test Restart supervision strategy - resource is recreated on error! (ง'̀-'́)ง
    /// </summary>
    [Fact]
    public async Task FlowWithResourceAsync_WithRestartSupervision_ShouldRecreateResource()
    {
        // Arrange ✨
        var tracker = new ResourceTracker();
        var processAttempts = 0;

        var flow = FlowWithResourceAsyncDsl.FlowWithResourceAsync<int, int, TestResource>(
            create: tracker.Create,
            process: async (resource, input) =>
            {
                processAttempts++;
                if (processAttempts == 3) // Fail on third call
                {
                    throw new InvalidOperationException("Restart me!");
                }
                return await tracker.Process(resource, input);
            },
            close: tracker.Close
        ).WithAttributes(ActorAttributes.CreateSupervisionStrategy(Deciders.RestartingDecider));

        // Act (ﾉ◕ヮ◕)ﾉ*:･ﾟ✧
        var result = await Source.From(new[] { 1, 2, 3, 4, 5 })
            .Via(flow)
            .RunWith(Sink.Seq<int>(), _materializer!);

        // Assert 💫
        Assert.True(tracker.CreateCount >= 2, $"Expected at least 2 creates, got {tracker.CreateCount}"); // Initial + restart
        Assert.True(tracker.CloseCount >= 1, $"Expected at least 1 close, got {tracker.CloseCount}"); // Closed before restart
        Assert.Equal(new[] { 1, 2, 4, 5 }, tracker.ProcessedItems); // Element 3 skipped due to error
        Assert.Equal(4, result.Count); // Got 4 outputs
        Assert.Equal(5, processAttempts); // 3rd attempt failed, then processed 4 and 5
    }

    /// <summary>
    /// Test that the flow handles empty input correctly! (｡•̀ᴗ-)✧
    /// </summary>
    [Fact]
    public async Task FlowWithResourceAsync_ShouldHandleEmptySource()
    {
        // Arrange ✨
        var tracker = new ResourceTracker();
        var flow = FlowWithResourceAsyncDsl.FlowWithResourceAsync<int, int, TestResource>(
            create: tracker.Create,
            process: tracker.Process,
            close: tracker.Close
        );

        // Act (ﾉ◕ヮ◕)ﾉ*:･ﾟ✧
        var result = await Source.Empty<int>()
            .Via(flow)
            .RunWith(Sink.Seq<int>(), _materializer!);

        // Assert 💫
        Assert.Equal(1, tracker.CreateCount); // Resource created
        Assert.Equal(0, tracker.CloseCount); // but no close
        Assert.Empty(tracker.ProcessedItems); // No processing
        Assert.Empty(result); // No output
    }

    /// <summary>
    /// Test that the flow handles high throughput correctly! (ﾉ◕ヮ◕)ﾉ*:･ﾟ✧
    /// </summary>
    [Fact]
    public async Task FlowWithResourceAsync_ShouldHandleHighThroughput()
    {
        // Arrange ✨
        var tracker = new ResourceTracker();
        var flow = FlowWithResourceAsyncDsl.FlowWithResourceAsync<int, int, TestResource>(
            create: tracker.Create,
            process: tracker.Process,
            close: tracker.Close
        );

        var itemCount = 1000;
        var input = Enumerable.Range(1, itemCount).ToList();

        // Act (ﾉ◕ヮ◕)ﾉ*:･ﾟ✧
        var result = await Source.From(input)
            .Via(flow)
            .RunWith(Sink.Seq<int>(), _materializer!);

        // Assert 💫
        Assert.Equal(1, tracker.CreateCount); // Still just one resource!
        Assert.Equal(1, tracker.CloseCount); // Closed once
        Assert.Equal(itemCount, tracker.ProcessedItems.Count); // All items processed
        Assert.Equal(input, tracker.ProcessedItems); // In correct order
        Assert.Equal(itemCount, result.Count); // All outputs received
    }

    /// <summary>
    /// Test that concurrent flows each get their own resource! (◕‿◕✿)
    /// </summary>
    [Fact]
    public async Task FlowWithResourceAsync_ShouldIsolateResourcesAcrossFlows()
    {
        // Arrange ✨
        var tracker1 = new ResourceTracker();
        var tracker2 = new ResourceTracker();

        var flow1 = FlowWithResourceAsyncDsl.FlowWithResourceAsync<int, int, TestResource>(
            create: tracker1.Create,
            process: tracker1.Process,
            close: tracker1.Close
        );

        var flow2 = FlowWithResourceAsyncDsl.FlowWithResourceAsync<int, int, TestResource>(
            create: tracker2.Create,
            process: tracker2.Process,
            close: tracker2.Close
        );

        var input = Enumerable.Range(1, 10).ToImmutableList();

        // Act - Run two flows concurrently (ﾉ◕ヮ◕)ﾉ*:･ﾟ✧
        var task1 = Source.From(input)
            .Via(flow1)
            .RunWith(Sink.Seq<int>(), _materializer!);

        var task2 = Source.From(input)
            .Via(flow2)
            .RunWith(Sink.Seq<int>(), _materializer!);

        await Task.WhenAll(task1, task2);

        // Assert 💫
        Assert.Equal(1, tracker1.CreateCount); // Each flow creates its own resource
        Assert.Equal(1, tracker2.CreateCount);
        Assert.Equal(1, tracker1.CloseCount); // Each flow closes its own resource
        Assert.Equal(1, tracker2.CloseCount);
        Assert.Equal(input, tracker1.ProcessedItems); // Both processed all items
        Assert.Equal(input, tracker2.ProcessedItems);
    }

    /// <summary>
    /// Test that the flow properly handles slow processing! (◕‿◕)
    /// </summary>
    [Fact]
    public async Task FlowWithResourceAsync_ShouldHandleSlowProcessing()
    {
        // Arrange ✨
        var tracker = new ResourceTracker();

        var flow = FlowWithResourceAsyncDsl.FlowWithResourceAsync<int, int, TestResource>(
            create: tracker.Create,
            process: async (resource, input) =>
            {
                await Task.Delay(50); // Slow processing
                return await tracker.Process(resource, input);
            },
            close: tracker.Close
        );

        // Act (ﾉ◕ヮ◕)ﾉ*:･ﾟ✧
        var result = await Source.From(Enumerable.Range(1, 10))
            .Via(flow)
            .RunWith(Sink.Seq<int>(), _materializer!);

        // Assert 💫
        Assert.Equal(10, tracker.ProcessedItems.Count);
        Assert.Equal(Enumerable.Range(1, 10), tracker.ProcessedItems);
        Assert.Equal(Enumerable.Range(1, 10).Select(x => x * 2), result); // Verify outputs
        Assert.Equal(1, tracker.CreateCount);
        await Task.Delay(100); // Give cleanup time
        Assert.Equal(1, tracker.CloseCount);
    }

    /// <summary>
    /// Test that downstream cancellation properly cleans up the resource! (｡•́︿•̀｡)
    /// </summary>
    [Fact]
    public async Task FlowWithResourceAsync_ShouldCloseResourceOnDownstreamCancellation()
    {
        // Arrange ✨
        var tracker = new ResourceTracker();
        var flow = FlowWithResourceAsyncDsl.FlowWithResourceAsync<int, int, TestResource>(
            create: tracker.Create,
            process: tracker.Process,
            close: tracker.Close
        );

        // Act - Cancel by taking only first 3 elements (ﾉ◕ヮ◕)ﾉ*:･ﾟ✧
        var result = await Source.From(Enumerable.Range(1, 100))
            .Via(flow)
            .Take(3)
            .RunWith(Sink.Seq<int>(), _materializer!);

        // Give cleanup time nya~
        await Task.Delay(100);

        // Assert 💫
        Assert.Equal(1, tracker.CreateCount);
        Assert.Equal(3, result.Count);
        Assert.Equal(1, tracker.CloseCount); // Resource cleaned up on cancellation!
    }
}

