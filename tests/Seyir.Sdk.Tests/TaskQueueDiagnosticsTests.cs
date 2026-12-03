extern alias protocol;
using Google.Protobuf.WellKnownTypes;
using Seyir.Features.Diagnostics;
using Seyir.Protocol.Admin;
using Temporalio.Client;

namespace Seyir.Sdk.Tests;

/// <summary>Task queue teşhisi: kurallar (saf) ve yönetim servisinin DiagnoseTaskQueue'su gerçek bir sunucuya karşı.</summary>
public sealed class TaskQueueDiagnosticsTests
{
    private static LanePart Part(TaskKind kind, long backlog = 0, int pollers = 0, int waiting = 0, TimeSpan? sinceLastPoll = null,
        double add = 0, double dispatch = 0, double busy = 0)
    {
        var stats = new LaneStats
        {
            BacklogCount = backlog, WaitingPollers = waiting, AddRate = add, DispatchRate = dispatch, BusyRate = busy, BusyTotal = busy > 0 ? 3 : 0,
            SinceLastPoll = sinceLastPoll is { } s ? Duration.FromTimeSpan(s) : null,
        };
        for (int i = 0; i < pollers; i++)
        {
            stats.Pollers.Add(new LanePoller { Identity = $"w{i}" });
        }
        return new LanePart { Kind = kind, Observed = true, Stats = stats };
    }

    private static string[] Codes(params LanePart[] parts) => [.. TaskQueueRules.Evaluate(parts).Select(f => f.Code)];

    [Fact]
    public void A_healthy_queue_has_no_findings()
    {
        Assert.Empty(Codes(Part(TaskKind.Workflow, pollers: 2, waiting: 2, sinceLastPoll: TimeSpan.FromSeconds(3)), Part(TaskKind.Activity)));
    }

    [Fact]
    public void Tasks_without_any_poller_are_critical()
    {
        var findings = TaskQueueRules.Evaluate([Part(TaskKind.Activity, backlog: 5)]);
        var finding = Assert.Single(findings);
        Assert.Equal(("task_queue.no_worker", FindingSeverity.Critical, "Activity görevleri"), (finding.Code, finding.Severity, finding.Scope));
        Assert.Contains(finding.Evidence, e => e.Signal == "bekleyen görev" && e.Value == "5");
    }

    [Fact]
    public void Seen_workers_that_stopped_polling_are_reported_only_past_a_long_poll()
    {
        Assert.Equal(["task_queue.pollers_stalled"], Codes(Part(TaskKind.Workflow, backlog: 3, pollers: 1, sinceLastPoll: TimeSpan.FromSeconds(90))));
        // Sağlıklı worker'ın long poll'u bir dakikaya yakın sürebilir: bu kadarı bulgu değil.
        Assert.Empty(Codes(Part(TaskKind.Workflow, backlog: 3, pollers: 1, sinceLastPoll: TimeSpan.FromSeconds(60))));
        // Bekleyen poll varsa worker iş istiyor demektir.
        Assert.Empty(Codes(Part(TaskKind.Workflow, backlog: 3, pollers: 1, waiting: 1, sinceLastPoll: TimeSpan.FromSeconds(90))));
    }

    [Fact]
    public void A_growing_backlog_and_a_full_write_queue_are_warnings()
    {
        Assert.Equal(["task_queue.falling_behind"], Codes(Part(TaskKind.Activity, backlog: 500, pollers: 4, sinceLastPoll: TimeSpan.FromSeconds(1), add: 50, dispatch: 20)));
        Assert.Empty(Codes(Part(TaskKind.Activity, backlog: 5, pollers: 4, sinceLastPoll: TimeSpan.FromSeconds(1), add: 50, dispatch: 20)));
        Assert.Equal(["task_queue.lane_busy"], Codes(Part(TaskKind.Workflow, pollers: 1, waiting: 1, busy: 2.5)));
        Assert.Equal(["task_queue.idle_pollers"], Codes(Part(TaskKind.Workflow, pollers: 60, waiting: 60)));
    }

    [Fact]
    public void Partitions_of_a_kind_are_merged_and_unobserved_ones_are_reported()
    {
        // Bir bölümde worker yok ama öbüründe var: tür olarak worker var.
        Assert.Empty(Codes(Part(TaskKind.Workflow, backlog: 2), Part(TaskKind.Workflow, pollers: 1, waiting: 1)));
        var unobserved = new LanePart { Kind = TaskKind.Activity, Partition = 0, Observed = false, Error = "Unavailable: kapalı", Owner = "n2:7234" };
        var findings = TaskQueueRules.Evaluate([Part(TaskKind.Workflow, backlog: 1), unobserved]);
        Assert.Equal(["task_queue.no_worker", "task_queue.partition_unobserved"], findings.Select(f => f.Code)); // kritik önce
    }

    [Fact]
    public async Task The_admin_service_diagnoses_a_task_queue_without_workers()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = server.OpenChannel();
        var admin = new AdminService.AdminServiceClient(channel);
        var client = await TemporalClient.ConnectAsync(new TemporalClientConnectOptions($"localhost:{server.Port}"));
        string queue = $"diag-{Guid.NewGuid():N}";
        await Within(async () =>
        {
            var healthy = await admin.DiagnoseTaskQueueAsync(new DiagnoseTaskQueueRequest { Namespace = "default", TaskQueue = queue }, cancellationToken: Ct);
            Assert.Empty(healthy.Findings);
            Assert.Equal([TaskKind.Workflow, TaskKind.Activity], healthy.Parts.Select(p => p.Kind));
            Assert.All(healthy.Parts, p => Assert.True(p.Observed, p.Error));

            await client.StartWorkflowAsync("DiagNoWorker", [], new WorkflowOptions($"diag-wf-{Guid.NewGuid():N}", queue));
            DiagnoseTaskQueueResponse diagnosed;
            do
            {
                await Task.Delay(100, Ct);
                diagnosed = await admin.DiagnoseTaskQueueAsync(new DiagnoseTaskQueueRequest { Namespace = "default", TaskQueue = queue }, cancellationToken: Ct);
            }
            while (diagnosed.Findings.Count == 0);
            var finding = Assert.Single(diagnosed.Findings);
            Assert.Equal(("task_queue.no_worker", "Workflow görevleri"), (finding.Code, finding.Scope));
            Assert.Equal(1, diagnosed.Parts.Single(p => p.Kind == TaskKind.Workflow).Stats.BacklogCount);

            var missing = await Assert.ThrowsAsync<Grpc.Core.RpcException>(async () =>
                await admin.DiagnoseTaskQueueAsync(new DiagnoseTaskQueueRequest { Namespace = "yok-boyle-namespace", TaskQueue = queue }, cancellationToken: Ct));
            Assert.Equal(Grpc.Core.StatusCode.NotFound, missing.StatusCode);
            var invalid = await Assert.ThrowsAsync<Grpc.Core.RpcException>(async () =>
                await admin.DiagnoseTaskQueueAsync(new DiagnoseTaskQueueRequest { Namespace = "default", TaskQueue = "" }, cancellationToken: Ct));
            Assert.Equal(Grpc.Core.StatusCode.InvalidArgument, invalid.StatusCode);
        });
    }
}
