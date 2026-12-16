extern alias protocol;
using Grpc.Net.Client;
using protocol::Temporalio.Api.Enums.V1;
using Seyir.Ui.Services;
using Temporalio.Client;
using Temporalio.Worker;
using Temporalio.Workflows;
using OperatorServiceClient = protocol::Temporalio.Api.OperatorService.V1.OperatorService.OperatorServiceClient;
using WorkflowServiceClient = protocol::Temporalio.Api.WorkflowService.V1.WorkflowService.WorkflowServiceClient;

namespace Seyir.Sdk.Tests;

/// <summary>Arayüzün reset işlemi gerçek bir worker'la: yeni run, tekrarlanan istek, geçersiz nokta.</summary>
public sealed class UiResetTests
{
    [Fact]
    public async Task The_ui_resets_to_a_completed_workflow_task_once_per_request()
    {
        await using var server = await TestServer.StartAsync();
        var client = await server.ConnectAsync();
        using var channel = GrpcChannel.ForAddress($"http://localhost:{server.Port}");
        var api = new SeyirApi(new WorkflowServiceClient(channel), new OperatorServiceClient(channel), options: new UiOptions(ReadOnly: false));
        using var worker = new TemporalWorker(client, new TemporalWorkerOptions("ui-reset").AddWorkflow<UiResetWorkflow>());
        await worker.ExecuteAsync(() => Within(async () =>
        {
            string id = $"ui-reset-{Guid.NewGuid():N}";
            var handle = await client.StartWorkflowAsync((UiResetWorkflow wf) => wf.RunAsync(), new WorkflowOptions(id, "ui-reset"));
            string run = handle.ResultRunId!;
            long point;
            while (true)
            {
                var events = await api.HistoryAsync("default", id, run, 100, Ct);
                if (events.FirstOrDefault(e => e.EventType == EventType.WorkflowTaskCompleted) is { } completed)
                {
                    point = completed.EventId;
                    break;
                }
                await Task.Delay(50, Ct);
            }

            string request = Guid.NewGuid().ToString();
            string newRun = await api.ResetAsync("default", id, run, point, "deneme", new ResetReapply(), request, Ct);
            Assert.NotEqual(run, newRun);
            // Süre aşımından sonra yeniden deneme: ikinci bir reset yapılmaz, aynı run döner.
            Assert.Equal(newRun, await api.ResetAsync("default", id, run, point, "deneme", new ResetReapply(), request, Ct));
            var old = await api.DescribeAsync("default", id, run, Ct);
            Assert.Equal(WorkflowExecutionStatus.Terminated, old.WorkflowExecutionInfo.Status);
            var current = await api.DescribeAsync("default", id, "", Ct);
            Assert.Equal(newRun, current.WorkflowExecutionInfo.Execution.RunId);

            var bad = await Assert.ThrowsAsync<Grpc.Core.RpcException>(() =>
                api.ResetAsync("default", id, newRun, 1, "", new ResetReapply { Signals = false }, Guid.NewGuid().ToString(), Ct));
            Assert.Equal(Grpc.Core.StatusCode.InvalidArgument, bad.StatusCode);
            await api.TerminateAsync("default", id, newRun, "bitti", Ct);
        }), Ct);
    }
}

[Workflow("UiResetFlow")]
public sealed class UiResetWorkflow
{
    private bool _done;

    [WorkflowRun]
    public async Task RunAsync() => await Workflow.WaitConditionAsync(() => _done);

    [WorkflowSignal]
    public Task DoneAsync()
    {
        _done = true;
        return Task.CompletedTask;
    }
}
