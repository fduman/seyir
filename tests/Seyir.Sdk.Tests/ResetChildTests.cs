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

/// <summary>Bekleyen child'la reset, gerçek bir worker'la: yeni run child'ı devralır, child'ın sonucu yeni run'a ulaşır.</summary>
public sealed class ResetChildTests
{
    [Fact]
    public async Task Reset_parent_keeps_its_running_child_and_receives_its_result()
    {
        await using var server = await TestServer.StartAsync();
        var client = await server.ConnectAsync();
        using var channel = GrpcChannel.ForAddress($"http://localhost:{server.Port}");
        var api = new WorkflowServiceClient(channel);
        using var worker = new TemporalWorker(client, new TemporalWorkerOptions("reset-child")
            .AddWorkflow<ResetParentWorkflow>().AddWorkflow<ResetChildWorkflow>());
        await worker.ExecuteAsync(() => Within(async () =>
        {
            string id = $"reset-parent-{Guid.NewGuid():N}";
            var handle = await client.StartWorkflowAsync((ResetParentWorkflow wf) => wf.RunAsync(), new WorkflowOptions(id, "reset-child"));
            string run = handle.ResultRunId!;

            // Reset noktası: child başladıktan sonra tamamlanan ilk turn.
            long point;
            while (true)
            {
                var events = (await api.GetWorkflowExecutionHistoryAsync(new GetWorkflowExecutionHistoryRequest
                {
                    Namespace = "default", Execution = new WorkflowExecution { WorkflowId = id, RunId = run },
                }, cancellationToken: Ct)).History.Events;
                var started = events.FirstOrDefault(e => e.EventType == EventType.ChildWorkflowExecutionStarted);
                if (started is not null && events.FirstOrDefault(e => e.EventId > started.EventId && e.EventType == EventType.WorkflowTaskCompleted) is { } completed)
                {
                    point = completed.EventId;
                    break;
                }
                await Task.Delay(50, Ct);
            }

            string newRun = (await api.ResetWorkflowExecutionAsync(new ResetWorkflowExecutionRequest
            {
                Namespace = "default", WorkflowExecution = new WorkflowExecution { WorkflowId = id, RunId = run },
                WorkflowTaskFinishEventId = point, Reason = "deneme", RequestId = Guid.NewGuid().ToString(),
            }, cancellationToken: Ct)).RunId;

            var old = await api.DescribeWorkflowExecutionAsync(new DescribeWorkflowExecutionRequest
            {
                Namespace = "default", Execution = new WorkflowExecution { WorkflowId = id, RunId = run },
            }, cancellationToken: Ct);
            Assert.Equal((WorkflowExecutionStatus.Terminated, newRun), (old.WorkflowExecutionInfo.Status, old.WorkflowExtendedInfo.ResetRunId));

            // Eski run'ın kapanış politikası (Terminate) child'a uygulanmadı: sinyal alıp biter, sonucu yeni run'a gider.
            await client.GetWorkflowHandle<ResetChildWorkflow>($"{id}-child").SignalAsync(wf => wf.FinishAsync());
            Assert.Equal("child bitti", await client.GetWorkflowHandle<ResetParentWorkflow>(id, runId: newRun).GetResultAsync<string>());
        }), Ct);
    }
}

[Workflow("ResetParentFlow")]
public sealed class ResetParentWorkflow
{
    [WorkflowRun]
    public async Task<string> RunAsync() =>
        await Workflow.ExecuteChildWorkflowAsync((ResetChildWorkflow wf) => wf.RunAsync(), new() { Id = $"{Workflow.Info.WorkflowId}-child" });
}

[Workflow("ResetChildFlow")]
public sealed class ResetChildWorkflow
{
    private bool _done;

    [WorkflowRun]
    public async Task<string> RunAsync()
    {
        await Workflow.WaitConditionAsync(() => _done);
        return "child bitti";
    }

    [WorkflowSignal]
    public Task FinishAsync()
    {
        _done = true;
        return Task.CompletedTask;
    }
}
