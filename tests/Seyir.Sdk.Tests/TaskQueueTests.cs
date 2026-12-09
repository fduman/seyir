extern alias protocol;
using Grpc.Net.Client;
using protocol::Temporalio.Api.Enums.V1;
using protocol::Temporalio.Api.WorkflowService.V1;
using Temporalio.Client;
using Temporalio.Worker;
using TaskQueue = protocol::Temporalio.Api.TaskQueue.V1.TaskQueue;
using WorkflowServiceClient = protocol::Temporalio.Api.WorkflowService.V1.WorkflowService.WorkflowServiceClient;

namespace Seyir.Sdk.Tests;

/// <summary>DescribeTaskQueue ve ListTaskQueuePartitions: poll eden worker'lar, backlog ve iş hızları.</summary>
public sealed class TaskQueueTests
{
    [Fact]
    public async Task Describe_shows_the_polling_workers_of_each_task_type()
    {
        await using var server = await TestServer.StartAsync();
        var client = await TemporalClient.ConnectAsync(new TemporalClientConnectOptions($"localhost:{server.Port}") { Identity = "describe-worker" });
        using var channel = GrpcChannel.ForAddress($"http://localhost:{server.Port}");
        var workflows = new WorkflowServiceClient(channel);
        string queue = $"describe-{Guid.NewGuid():N}";
        // Eager activity'ler task queue'ya girmez (Temporal'da da), activity istatistiği boş kalırdı.
        using var worker = new TemporalWorker(client, new TemporalWorkerOptions(queue) { DisableEagerActivityExecution = true }
            .AddWorkflow<FanOutWorkflow>()
            .AddActivity(FanOutWorkflow.EchoAsync));

        await worker.ExecuteAsync(() => Within(async () =>
        {
            Assert.Equal(3, await client.ExecuteWorkflowAsync((FanOutWorkflow wf) => wf.RunAsync(1, 3), new WorkflowOptions($"{queue}-wf", queue)));

            foreach (var type in new[] { TaskQueueType.Workflow, TaskQueueType.Activity })
            {
                var described = await WaitAsync(() => DescribeAsync(workflows, queue, type, stats: true), r => r.Pollers.Count > 0);
                var poller = Assert.Single(described.Pollers);
                Assert.Equal("describe-worker", poller.Identity);
                Assert.True(DateTimeOffset.UtcNow - poller.LastAccessTime.ToDateTimeOffset() < TimeSpan.FromMinutes(1));
                Assert.True(poller.RatePerSecond > 0);
                Assert.Equal(0, described.Stats.ApproximateBacklogCount);
                Assert.True(described.Stats.TasksAddRate > 0);
                Assert.True(described.Stats.TasksDispatchRate > 0);
            }

            // Varsayılan tür workflow; istatistik istenmeden verilmez.
            var plain = await DescribeAsync(workflows, queue, TaskQueueType.Unspecified, stats: false);
            Assert.Single(plain.Pollers);
            Assert.Null(plain.Stats);
        }), Ct);
    }

    [Fact]
    public async Task Describe_counts_the_backlog_of_a_task_queue_without_workers()
    {
        await using var server = await TestServer.StartAsync();
        var client = await server.ConnectAsync();
        using var channel = GrpcChannel.ForAddress($"http://localhost:{server.Port}");
        var workflows = new WorkflowServiceClient(channel);
        string queue = $"backlog-{Guid.NewGuid():N}";
        await Within(async () =>
        {
            for (int i = 0; i < 3; i++)
            {
                await client.StartWorkflowAsync("NoWorker", [], new WorkflowOptions($"{queue}-{i}", queue));
            }
            var described = await WaitAsync(() => DescribeAsync(workflows, queue, TaskQueueType.Workflow, stats: true),
                r => r.Stats.ApproximateBacklogCount == 3);
            Assert.Empty(described.Pollers);
            Assert.Equal(0, (await DescribeAsync(workflows, queue, TaskQueueType.Activity, stats: true)).Stats.ApproximateBacklogCount);

#pragma warning disable CS0612
            var status = await workflows.DescribeTaskQueueAsync(new DescribeTaskQueueRequest
            {
                Namespace = "default", TaskQueue = new TaskQueue { Name = queue }, IncludeTaskQueueStatus = true,
            }, cancellationToken: Ct);
            Assert.Equal(3, status.TaskQueueStatus.BacklogCountHint);

            // Eski enhanced kip (Temporal CLI'ın varsayılanı): sürümsüz döküm, türlere göre.
            var enhanced = await workflows.DescribeTaskQueueAsync(new DescribeTaskQueueRequest
            {
                Namespace = "default", TaskQueue = new TaskQueue { Name = queue }, ApiMode = DescribeTaskQueueMode.Enhanced,
                ReportStats = true, ReportPollers = true,
                Versions = new protocol::Temporalio.Api.TaskQueue.V1.TaskQueueVersionSelection { Unversioned = true, BuildIds = { "b1" } },
            }, cancellationToken: Ct);
            var unversioned = enhanced.VersionsInfo[""];
            Assert.Equal(3, unversioned.TypesInfo[(int)TaskQueueType.Workflow].Stats.ApproximateBacklogCount);
            Assert.Equal(0, unversioned.TypesInfo[(int)TaskQueueType.Activity].Stats.ApproximateBacklogCount);
            Assert.Empty(enhanced.VersionsInfo["b1"].TypesInfo);
#pragma warning restore CS0612

            var sticky = await Assert.ThrowsAsync<Grpc.Core.RpcException>(async () => await workflows.DescribeTaskQueueAsync(new DescribeTaskQueueRequest
            {
                Namespace = "default", TaskQueue = new TaskQueue { Name = queue, Kind = TaskQueueKind.Sticky }, TaskQueueType = TaskQueueType.Activity,
            }, cancellationToken: Ct));
            Assert.Equal(Grpc.Core.StatusCode.InvalidArgument, sticky.StatusCode);

            var partitions = await workflows.ListTaskQueuePartitionsAsync(new ListTaskQueuePartitionsRequest
            {
                Namespace = "default", TaskQueue = new TaskQueue { Name = queue },
            }, cancellationToken: Ct);
            Assert.Equal(queue, Assert.Single(partitions.WorkflowTaskQueuePartitions).Key);
            Assert.Equal(queue, Assert.Single(partitions.ActivityTaskQueuePartitions).Key);
            Assert.NotEmpty(partitions.WorkflowTaskQueuePartitions[0].OwnerHostName);
        });
    }

    [Fact]
    public async Task Polls_carry_poller_scaling_suggestions_and_autoscaling_workers_run()
    {
        await using var server = await TestServer.StartAsync();
        var client = await server.ConnectAsync();
        using var channel = GrpcChannel.ForAddress($"http://localhost:{server.Port}");
        var workflows = new WorkflowServiceClient(channel);
        string queue = $"scaling-{Guid.NewGuid():N}";
        await Within(async () =>
        {
            var ns = await workflows.DescribeNamespaceAsync(new DescribeNamespaceRequest { Namespace = "default" }, cancellationToken: Ct);
            Assert.True(ns.NamespaceInfo.Capabilities.PollerAutoscaling);
            Assert.True(ns.NamespaceInfo.Capabilities.PollerAutoscalingAutoEnroll);

            // Worker yokken birikmiş iş: backlog'da 200 ms'den uzun bekleyen task'ın poll yanıtı poller artırmayı önerir.
            await client.StartWorkflowAsync("NoWorker", [], new WorkflowOptions($"{queue}-wf", queue));
            await Task.Delay(300, Ct);
            var polled = await workflows.PollWorkflowTaskQueueAsync(new PollWorkflowTaskQueueRequest
            {
                Namespace = "default", TaskQueue = new TaskQueue { Name = queue }, Identity = "raw-poller",
            }, cancellationToken: Ct);
            Assert.False(polled.TaskToken.IsEmpty);
            Assert.Equal(1, polled.PollerScalingDecision.PollRequestDeltaSuggestion);
        });

        // SDK'nın poller ölçeklemesiyle çalışan worker öneriyi işler ve işleri bitirir.
        string autoQueue = $"autoscale-{Guid.NewGuid():N}";
        using var worker = new TemporalWorker(client, new TemporalWorkerOptions(autoQueue)
        {
            WorkflowTaskPollerBehavior = new Temporalio.Worker.Tuning.PollerBehavior.Autoscaling(),
            ActivityTaskPollerBehavior = new Temporalio.Worker.Tuning.PollerBehavior.Autoscaling(),
        }.AddWorkflow<FanOutWorkflow>().AddActivity(FanOutWorkflow.EchoAsync));
        await worker.ExecuteAsync(() => Within(async () =>
            Assert.Equal(10, await client.ExecuteWorkflowAsync((FanOutWorkflow wf) => wf.RunAsync(1, 5), new WorkflowOptions($"{autoQueue}-wf", autoQueue)))), Ct);
    }

    internal static Task<DescribeTaskQueueResponse> DescribeAsync(WorkflowServiceClient workflows, string queue, TaskQueueType type, bool stats) =>
        workflows.DescribeTaskQueueAsync(new DescribeTaskQueueRequest
        {
            Namespace = "default", TaskQueue = new TaskQueue { Name = queue }, TaskQueueType = type, ReportStats = stats,
        }, cancellationToken: Ct).ResponseAsync;

    internal static async Task<T> WaitAsync<T>(Func<Task<T>> read, Func<T, bool> done)
    {
        while (true)
        {
            var value = await read();
            if (done(value))
            {
                return value;
            }
            await Task.Delay(50, Ct);
        }
    }
}
