extern alias protocol;
using Grpc.Net.Client;
using protocol::Temporalio.Api.History.V1;
using protocol::Temporalio.Api.WorkflowService.V1;
using Temporalio.Activities;
using Temporalio.Client;
using Temporalio.Worker;
using Temporalio.Workflows;
using WorkflowExecution = protocol::Temporalio.Api.Common.V1.WorkflowExecution;
using WorkflowServiceClient = protocol::Temporalio.Api.WorkflowService.V1.WorkflowService.WorkflowServiceClient;

namespace Seyir.Sdk.Tests;

/// <summary>History sayfaları (ileri ve tersten) çok olaylı journal düğümlerinde de bütün history'yi verir.</summary>
public sealed class HistoryPagingTests
{
    private const string TaskQueue = "history-paging";

    [Fact]
    public async Task Forward_and_reverse_pages_cover_the_whole_history_for_every_page_size()
    {
        await using var server = await TestServer.StartAsync();
        var client = await server.ConnectAsync();
        using var channel = GrpcChannel.ForAddress($"http://localhost:{server.Port}");
        var workflows = new WorkflowServiceClient(channel);
        using var worker = new TemporalWorker(client, new TemporalWorkerOptions(TaskQueue)
            .AddWorkflow<FanOutWorkflow>()
            .AddActivity(FanOutWorkflow.EchoAsync));

        await worker.ExecuteAsync(() => Within(async () =>
        {
            string id = $"paging-{Guid.NewGuid():N}";
            // Paralel activity'ler: turn tamamlama düğümleri birden çok olay taşır (sayfa sınırı düğüm ortasına düşebilir).
            var handle = await client.StartWorkflowAsync((FanOutWorkflow wf) => wf.RunAsync(3, 3), new WorkflowOptions(id, TaskQueue));
            await handle.GetResultAsync();
            var execution = new WorkflowExecution { WorkflowId = id, RunId = handle.ResultRunId! };

            var whole = await workflows.GetWorkflowExecutionHistoryAsync(new GetWorkflowExecutionHistoryRequest
            {
                Namespace = "default", Execution = execution,
            }, cancellationToken: Ct);
            var expected = whole.History.Events.Select(e => e.EventId).ToList();
            Assert.Equal(Enumerable.Range(1, expected.Count).Select(i => (long)i), expected);
            Assert.True(whole.NextPageToken.IsEmpty);

            for (int size = 1; size <= 7; size++)
            {
                var forward = new List<HistoryEvent>();
                var token = Google.Protobuf.ByteString.Empty;
                do
                {
                    var page = await workflows.GetWorkflowExecutionHistoryAsync(new GetWorkflowExecutionHistoryRequest
                    {
                        Namespace = "default", Execution = execution, MaximumPageSize = size, NextPageToken = token,
                    }, cancellationToken: Ct);
                    Assert.NotEmpty(page.History.Events);
                    forward.AddRange(page.History.Events);
                    token = page.NextPageToken;
                }
                while (!token.IsEmpty);
                Assert.Equal(expected, forward.Select(e => e.EventId));

                var reverse = new List<HistoryEvent>();
                token = Google.Protobuf.ByteString.Empty;
                do
                {
                    var page = await workflows.GetWorkflowExecutionHistoryReverseAsync(new GetWorkflowExecutionHistoryReverseRequest
                    {
                        Namespace = "default", Execution = execution, MaximumPageSize = size, NextPageToken = token,
                    }, cancellationToken: Ct);
                    Assert.NotEmpty(page.History.Events);
                    reverse.AddRange(page.History.Events);
                    token = page.NextPageToken;
                }
                while (!token.IsEmpty);
                Assert.Equal(Enumerable.Reverse(expected), reverse.Select(e => e.EventId));
                Assert.Equal(whole.History.Events[^1], reverse[0]);
            }
        }), Ct);
    }

    [Fact]
    public async Task Workflow_task_history_longer_than_one_page_is_paged_and_replayed()
    {
        await using var server = await TestServer.StartAsync();
        var client = await server.ConnectAsync();
        using var channel = GrpcChannel.ForAddress($"http://localhost:{server.Port}");
        var workflows = new WorkflowServiceClient(channel);
        string queue = $"turn-paging-{Guid.NewGuid():N}";
        const int signals = 1300;
        await Within(async () =>
        {
            string id = $"turn-paging-{Guid.NewGuid():N}";
            var handle = await client.StartWorkflowAsync((CountingWorkflow wf) => wf.RunAsync(signals), new WorkflowOptions(id, queue));
            // Worker yokken birikmiş signal'lar: ilk workflow task'ın geçmişi bir sayfadan (1000 olay) uzun.
            for (int i = 0; i < signals; i += 100)
            {
                await Task.WhenAll(Enumerable.Range(i, Math.Min(100, signals - i)).Select(_ => handle.SignalAsync(wf => wf.AddAsync())));
            }
            // Önbelleksiz worker: her task baştan replay edilir, geçmişin devamı GetWorkflowExecutionHistory ile çekilir.
            using var worker = new TemporalWorker(client, new TemporalWorkerOptions(queue) { MaxCachedWorkflows = 0 }
                .AddWorkflow<CountingWorkflow>());
            await worker.ExecuteAsync(async () => Assert.Equal(signals, await handle.GetResultAsync()), Ct);

            var history = await workflows.GetWorkflowExecutionHistoryAsync(new GetWorkflowExecutionHistoryRequest
            {
                Namespace = "default", Execution = new WorkflowExecution { WorkflowId = id, RunId = handle.ResultRunId! },
            }, cancellationToken: Ct);
            Assert.True(history.History.Events.Count + (history.NextPageToken.IsEmpty ? 0 : 1000) > signals);
        });
    }

    [Fact]
    public async Task Poll_response_carries_the_first_page_and_a_token_for_the_rest_up_to_the_started_event()
    {
        await using var server = await TestServer.StartAsync();
        var client = await server.ConnectAsync();
        using var channel = GrpcChannel.ForAddress($"http://localhost:{server.Port}");
        var workflows = new WorkflowServiceClient(channel);
        string queue = $"turn-paging-raw-{Guid.NewGuid():N}";
        await Within(async () =>
        {
            string id = $"turn-paging-raw-{Guid.NewGuid():N}";
            var handle = await client.StartWorkflowAsync((CountingWorkflow wf) => wf.RunAsync(1), new WorkflowOptions(id, queue));
            for (int i = 0; i < 1200; i += 100)
            {
                await Task.WhenAll(Enumerable.Range(0, 100).Select(_ => handle.SignalAsync(wf => wf.AddAsync())));
            }
            var task = await workflows.PollWorkflowTaskQueueAsync(new PollWorkflowTaskQueueRequest
            {
                Namespace = "default", TaskQueue = new protocol::Temporalio.Api.TaskQueue.V1.TaskQueue { Name = queue }, Identity = "raw",
            }, cancellationToken: Ct);
            Assert.InRange(task.History.Events.Count, 1, 1000);
            Assert.False(task.NextPageToken.IsEmpty);
            var events = task.History.Events.ToList();
            var token = task.NextPageToken;
            while (!token.IsEmpty)
            {
                var page = await workflows.GetWorkflowExecutionHistoryAsync(new GetWorkflowExecutionHistoryRequest
                {
                    Namespace = "default", Execution = task.WorkflowExecution, NextPageToken = token,
                }, cancellationToken: Ct);
                events.AddRange(page.History.Events);
                token = page.NextPageToken;
            }
            // Sürekli ve tam olarak turn'ün başlatma olayında biter (sonradan gelen signal'lar girmez).
            await handle.SignalAsync(wf => wf.AddAsync());
            Assert.Equal(Enumerable.Range(1, events.Count).Select(i => (long)i), events.Select(e => e.EventId));
            Assert.Equal(task.StartedEventId, events[^1].EventId);
            Assert.Equal(protocol::Temporalio.Api.Enums.V1.EventType.WorkflowTaskStarted, events[^1].EventType);

            var bad = await Assert.ThrowsAsync<Grpc.Core.RpcException>(async () => await workflows.GetWorkflowExecutionHistoryAsync(
                new GetWorkflowExecutionHistoryRequest
                {
                    Namespace = "default", Execution = task.WorkflowExecution,
                    NextPageToken = Google.Protobuf.ByteString.CopyFromUtf8("seyir-turn-history:garbage"),
                }, cancellationToken: Ct));
            Assert.Equal(Grpc.Core.StatusCode.InvalidArgument, bad.StatusCode);
        });
    }

    [Fact]
    public async Task Reverse_history_without_a_run_id_reads_the_current_run_and_rejects_bad_tokens()
    {
        await using var server = await TestServer.StartAsync();
        var client = await server.ConnectAsync();
        using var channel = GrpcChannel.ForAddress($"http://localhost:{server.Port}");
        var workflows = new WorkflowServiceClient(channel);
        await Within(async () =>
        {
            string id = $"paging-reverse-{Guid.NewGuid():N}";
            var handle = await client.StartWorkflowAsync("NoWorker", [], new WorkflowOptions(id, TaskQueue));
            await handle.TerminateAsync("bitti");

            var page = await workflows.GetWorkflowExecutionHistoryReverseAsync(new GetWorkflowExecutionHistoryReverseRequest
            {
                Namespace = "default", Execution = new WorkflowExecution { WorkflowId = id },
            }, cancellationToken: Ct);
            Assert.Equal(protocol::Temporalio.Api.Enums.V1.EventType.WorkflowExecutionTerminated, page.History.Events[0].EventType);
            Assert.Equal(1, page.History.Events[^1].EventId);
            Assert.True(page.NextPageToken.IsEmpty);

            var bad = await Assert.ThrowsAsync<Grpc.Core.RpcException>(async () => await workflows.GetWorkflowExecutionHistoryReverseAsync(
                new GetWorkflowExecutionHistoryReverseRequest
                {
                    Namespace = "default",
                    Execution = new WorkflowExecution { WorkflowId = id },
                    NextPageToken = Google.Protobuf.ByteString.CopyFromUtf8("bozuk"),
                }, cancellationToken: Ct));
            Assert.Equal(Grpc.Core.StatusCode.InvalidArgument, bad.StatusCode);

            var missing = await Assert.ThrowsAsync<Grpc.Core.RpcException>(async () => await workflows.GetWorkflowExecutionHistoryReverseAsync(
                new GetWorkflowExecutionHistoryReverseRequest
                {
                    Namespace = "default", Execution = new WorkflowExecution { WorkflowId = $"yok-{Guid.NewGuid():N}" },
                }, cancellationToken: Ct));
            Assert.Equal(Grpc.Core.StatusCode.NotFound, missing.StatusCode);
        });
    }
}

/// <summary>Her turda <c>width</c> activity'yi paralel çalıştırır.</summary>
[Workflow]
public class FanOutWorkflow
{
    [WorkflowRun]
    public async Task<int> RunAsync(int rounds, int width)
    {
        int total = 0;
        for (int r = 0; r < rounds; r++)
        {
            var calls = Enumerable.Range(0, width).Select(i => Workflow.ExecuteActivityAsync(() => EchoAsync(i),
                new ActivityOptions { StartToCloseTimeout = TimeSpan.FromSeconds(30) }));
            total += (await Task.WhenAll(calls)).Sum();
        }
        return total;
    }

    [Activity]
    public static Task<int> EchoAsync(int value) => Task.FromResult(value);
}

[Workflow]
public class CountingWorkflow
{
    private int _count;

    [WorkflowRun]
    public async Task<int> RunAsync(int expected)
    {
        await Workflow.WaitConditionAsync(() => _count >= expected);
        return _count;
    }

    [WorkflowSignal]
    public Task AddAsync()
    {
        _count++;
        return Task.CompletedTask;
    }
}
