extern alias protocol;
using Grpc.Net.Client;
using Seyir.Ui.Services;
using BatchOperationState = protocol::Temporalio.Api.Enums.V1.BatchOperationState;
using OperatorServiceClient = protocol::Temporalio.Api.OperatorService.V1.OperatorService.OperatorServiceClient;
using StartWorkflowExecutionRequest = protocol::Temporalio.Api.WorkflowService.V1.StartWorkflowExecutionRequest;
using TaskQueue = protocol::Temporalio.Api.TaskQueue.V1.TaskQueue;
using WorkflowServiceClient = protocol::Temporalio.Api.WorkflowService.V1.WorkflowService.WorkflowServiceClient;
using WorkflowType = protocol::Temporalio.Api.Common.V1.WorkflowType;

namespace Seyir.Sdk.Tests;

/// <summary>Arayüzün toplu işlem çağrıları (plan-batch B5): başlatma, ilerleme, liste, durdurma, salt-okunur ayar, CLI karşılığı.</summary>
public sealed class UiBatchTests
{
    [Fact]
    public async Task Batches_are_started_followed_listed_and_stopped_from_the_ui()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = GrpcChannel.ForAddress($"http://localhost:{server.Port}");
        var service = new WorkflowServiceClient(channel);
        var api = new SeyirApi(service, new OperatorServiceClient(channel), options: new UiOptions(ReadOnly: false));
        string type = "UiBatch" + Guid.NewGuid().ToString("N");
        await Within(async () =>
        {
            for (int i = 0; i < 4; i++)
            {
                await service.StartWorkflowExecutionAsync(new StartWorkflowExecutionRequest
                {
                    Namespace = "default", WorkflowId = $"{type}-{i}", WorkflowType = new WorkflowType { Name = type },
                    TaskQueue = new TaskQueue { Name = "q-" + type }, RequestId = Guid.NewGuid().ToString(),
                }, cancellationToken: Ct);
            }
            string query = $"WorkflowType = {WorkflowFilter.Quote(type)}";
            await Until(async () => (await api.CountByStatusAsync("default", query, Ct)).Total == 4);

            // Yavaş iş: durdurulabilsin. İlk hedeften sonra 100 sn bekler.
            string slow = await api.StartBatchAsync("default", new BatchDraft(BatchKind.Signal, query, "", "go", "{\"x\": 1}", Rate: 0.01f),
                Guid.NewGuid().ToString(), Ct);
            var running = await api.DescribeBatchAsync("default", slow, Ct);
            Assert.Equal((BatchOperationState.Running, 4L, "Arayüzden toplu işlem."), (running.State, running.TotalOperationCount, running.Reason));
            Assert.Equal("Signal", BatchText.Operation(running.OperationType));
            await api.StopBatchAsync("default", slow, null, Ct);
            var stopped = await api.DescribeBatchAsync("default", slow, Ct);
            Assert.Equal(BatchOperationState.Failed, stopped.State);

            // Namespace başına bir iş: durdurulan işin kapanışı görünürlüğe yansıyınca yenisi başlar.
            string job = Guid.NewGuid().ToString();
            await Until(async () =>
            {
                try
                {
                    await api.StartBatchAsync("default", new BatchDraft(BatchKind.Terminate, query, "toplu"), job, Ct);
                    return true;
                }
                catch (Grpc.Core.RpcException e) when (e.StatusCode == Grpc.Core.StatusCode.ResourceExhausted)
                {
                    Assert.Equal("Başka bir toplu işlem çalışıyor", BatchText.Explain(e).Title);
                    return false;
                }
            });
            protocol::Temporalio.Api.WorkflowService.V1.DescribeBatchOperationResponse done = null!;
            await Until(async () => (done = await api.DescribeBatchAsync("default", job, Ct)).State != BatchOperationState.Running);
            Assert.Equal((BatchOperationState.Completed, 4L, 100), (done.State, done.CompleteOperationCount, BatchText.Percent(done)));
            Assert.Equal("Sonlandırma", BatchText.Operation(done.OperationType));

            BatchPage page = null!;
            await Until(async () => (page = await api.ListBatchesAsync("default", 50, null, Ct)).Items.Count == 2
                && page.Items.All(i => i.State != BatchOperationState.Running));
            Assert.Equal([job, slow], page.Items.Select(i => i.JobId));

            var missing = await Assert.ThrowsAsync<Grpc.Core.RpcException>(() => api.DescribeBatchAsync("default", "no-such-job", Ct));
            Assert.Equal("Toplu işlem bulunamadı", BatchText.Explain(missing).Title);
        }, 60);
    }

    [Fact]
    public async Task Read_only_ui_does_not_start_or_stop_batches()
    {
        using var channel = GrpcChannel.ForAddress("http://localhost:1"); // çağrı sunucuya gitmeden reddedilir
        var api = new SeyirApi(new WorkflowServiceClient(channel), new OperatorServiceClient(channel));
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            api.StartBatchAsync("default", new BatchDraft(BatchKind.Terminate, "WorkflowType = 'x'", ""), "j", Ct));
        await Assert.ThrowsAsync<InvalidOperationException>(() => api.StopBatchAsync("default", "j", null, Ct));
    }

    [Fact]
    public void Cli_equivalents_quote_the_query_and_reason()
    {
        var options = new UiOptions { CliAddress = "localhost:7233" };
        var signal = CliCommands.ForBatchStart(options, "default", new BatchDraft(BatchKind.Signal, "WorkflowType = 'Order'", "toplu onay", "approve", "{\"ok\": true}", 5));
        Assert.Equal("temporal workflow signal --name approve --input '{\"ok\": true}' --query 'WorkflowType = '\\''Order'\\''' --reason 'toplu onay' --rps 5 --yes --namespace default --address localhost:7233",
            signal.Text);
        var reset = CliCommands.ForBatchStart(options, "default", new BatchDraft(BatchKind.ResetLast, "ExecutionStatus = 'Running'", ""));
        Assert.StartsWith("temporal workflow reset --type LastWorkflowTask --query ", reset.Text, StringComparison.Ordinal);
        Assert.Contains("--reason 'arayüzden'", reset.Text, StringComparison.Ordinal);
        Assert.Equal(["Ayrıntı", "Bütün toplu işlemler", "Durdur"], CliCommands.ForBatch(options, "default", "job-1", running: true).Select(c => c.Label));
        Assert.Equal(2, CliCommands.ForBatch(options, "default", "job-1", running: false).Count);
    }

    private static async Task Until(Func<Task<bool>> condition)
    {
        while (!await condition())
        {
            await Task.Delay(100, Ct);
        }
    }
}
