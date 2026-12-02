extern alias protocol;
using Grpc.Net.Client;
using protocol::Temporalio.Api.Enums.V1;
using protocol::Temporalio.Api.WorkflowService.V1;
using Temporalio.Client;
using Temporalio.Worker;
using Temporalio.Workflows;
using WorkflowExecution = protocol::Temporalio.Api.Common.V1.WorkflowExecution;
using WorkflowServiceClient = protocol::Temporalio.Api.WorkflowService.V1.WorkflowService.WorkflowServiceClient;

namespace Seyir.Sdk.Tests;

/// <summary>Update'lerin reset'te yeniden uygulanması, gerçek bir worker'la: yeni run update'i geçmişten okuyup yeniden işler.</summary>
public sealed class ResetUpdateTests
{
    [Fact]
    public async Task Accepted_update_after_the_reset_point_runs_again_in_the_new_run()
    {
        await using var server = await TestServer.StartAsync();
        var client = await server.ConnectAsync();
        using var channel = GrpcChannel.ForAddress($"http://localhost:{server.Port}");
        var api = new WorkflowServiceClient(channel);
        using var worker = new TemporalWorker(client, new TemporalWorkerOptions("reset-update").AddWorkflow<ResetCounterWorkflow>());
        await worker.ExecuteAsync(() => Within(async () =>
        {
            string id = $"reset-update-{Guid.NewGuid():N}";
            var handle = await client.StartWorkflowAsync((ResetCounterWorkflow wf) => wf.RunAsync(), new WorkflowOptions(id, "reset-update"));
            string run = handle.ResultRunId!;
            Assert.Equal(5, await handle.ExecuteUpdateAsync(wf => wf.AddAsync(5), new WorkflowUpdateOptions { Id = "add-5" }));

            async Task<Google.Protobuf.Collections.RepeatedField<protocol::Temporalio.Api.History.V1.HistoryEvent>> HistoryAsync(string runId) =>
                (await api.GetWorkflowExecutionHistoryAsync(new GetWorkflowExecutionHistoryRequest
                {
                    Namespace = "default", Execution = new WorkflowExecution { WorkflowId = id, RunId = runId },
                }, cancellationToken: Ct)).History.Events;
            long point = (await HistoryAsync(run)).First(e => e.EventType == EventType.WorkflowTaskCompleted).EventId;

            string newRun = (await api.ResetWorkflowExecutionAsync(new ResetWorkflowExecutionRequest
            {
                Namespace = "default", WorkflowExecution = new WorkflowExecution { WorkflowId = id, RunId = run },
                WorkflowTaskFinishEventId = point, Reason = "deneme", RequestId = Guid.NewGuid().ToString(),
            }, cancellationToken: Ct)).RunId;

            // Yeni run'ın sonucu: update yeniden işlendi (toplam 5), aynı kimlikle sonucu da alınır.
            var fresh = client.GetWorkflowHandle<ResetCounterWorkflow>(id, runId: newRun);
            Assert.Equal(5, await fresh.GetUpdateHandle<int>("add-5").GetResultAsync());
            await fresh.SignalAsync(wf => wf.DoneAsync());
            Assert.Equal(5, await fresh.GetResultAsync<int>());
            var types = (await HistoryAsync(newRun)).Select(e => e.EventType).ToList();
            Assert.True(types.IndexOf(EventType.WorkflowExecutionUpdateAdmitted) < types.IndexOf(EventType.WorkflowExecutionUpdateAccepted));
            Assert.Contains(EventType.WorkflowExecutionUpdateCompleted, types);
        }), Ct);
    }
}

[Workflow("ResetCounterFlow")]
public sealed class ResetCounterWorkflow
{
    private int _total;
    private bool _done;

    [WorkflowRun]
    public async Task<int> RunAsync()
    {
        await Workflow.WaitConditionAsync(() => _done);
        return _total;
    }

    [WorkflowUpdate]
    public Task<int> AddAsync(int n)
    {
        _total += n;
        return Task.FromResult(_total);
    }

    [WorkflowSignal]
    public Task DoneAsync()
    {
        _done = true;
        return Task.CompletedTask;
    }
}

/// <summary>Update'in yerel activity'si: ilk çalışmada devir bitene kadar bekler.</summary>
public sealed class SpeculativeProbe
{
    private int _runs;

    public TaskCompletionSource FirstRun { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    public TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    public int Runs => Volatile.Read(ref _runs);

    [Temporalio.Activities.Activity]
    public async Task<int> HoldAsync(int n)
    {
        if (Interlocked.Increment(ref _runs) == 1)
        {
            FirstRun.TrySetResult();
            await Release.Task;
        }
        return n;
    }
}

[Workflow("HandoverCounterFlow")]
public sealed class HandoverCounterWorkflow
{
    private bool _done;

    [WorkflowQuery]
    public int Total { get; private set; }

    [WorkflowRun]
    public async Task<int> RunAsync()
    {
        await Workflow.WaitConditionAsync(() => _done);
        return Total;
    }

    [WorkflowUpdate]
    public async Task<int> AddAsync(int n)
    {
        Total += await Workflow.ExecuteLocalActivityAsync((SpeculativeProbe p) => p.HoldAsync(n),
            new LocalActivityOptions { StartToCloseTimeout = TimeSpan.FromSeconds(60) });
        return Total;
    }

    [WorkflowSignal]
    public Task DoneAsync()
    {
        _done = true;
        return Task.CompletedTask;
    }
}
