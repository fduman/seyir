extern alias protocol;
using Google.Protobuf.WellKnownTypes;
using protocol::Temporalio.Api.Enums.V1;
using protocol::Temporalio.Api.History.V1;
using protocol::Temporalio.Api.Workflow.V1;
using protocol::Temporalio.Api.WorkflowService.V1;
using Seyir.Features.Diagnostics;
using Seyir.Protocol.Admin;
using Temporalio.Client;
using Temporalio.Worker;
using Temporalio.Workflows;
using Failure = protocol::Temporalio.Api.Failure.V1.Failure;

namespace Seyir.Sdk.Tests;

/// <summary>Workflow teşhisi ("neden takıldı?"): kurallar (saf) ve yönetim servisinin DiagnoseWorkflow'u gerçek bir sunucuya karşı.</summary>
public sealed class WorkflowDiagnosticsTests
{
    private static readonly DateTimeOffset Now = new(2026, 12, 3, 12, 0, 0, TimeSpan.Zero);

    private static Timestamp Ago(double seconds) => Timestamp.FromDateTimeOffset(Now.AddSeconds(-seconds));

    private static DescribeWorkflowExecutionResponse Running(Action<DescribeWorkflowExecutionResponse>? set = null)
    {
        var d = new DescribeWorkflowExecutionResponse
        {
            WorkflowExecutionInfo = new WorkflowExecutionInfo
            {
                Execution = new() { WorkflowId = "wf", RunId = "r1" }, Status = WorkflowExecutionStatus.Running, TaskQueue = "orders", HistoryLength = 12,
            },
        };
        set?.Invoke(d);
        return d;
    }

    private static HistoryEvent E(long id, EventType type, double secondsAgo, Action<HistoryEvent>? set = null)
    {
        var e = new HistoryEvent { EventId = id, EventType = type, EventTime = Ago(secondsAgo) };
        set?.Invoke(e);
        return e;
    }

    private static string[] Codes(DescribeWorkflowExecutionResponse d, params HistoryEvent[] newestFirst) =>
        [.. WorkflowRules.Evaluate(d, newestFirst, Now).Findings.Select(f => f.Code)];

    [Fact]
    public void Nondeterminism_is_named_and_points_to_the_failed_event()
    {
        var d = Running(x => x.PendingWorkflowTask = new PendingWorkflowTaskInfo { Attempt = 4, State = PendingWorkflowTaskState.Started, ScheduledTime = Ago(1) });
        var failed = E(9, EventType.WorkflowTaskFailed, 2, e => e.WorkflowTaskFailedEventAttributes = new()
        {
            Cause = WorkflowTaskFailedCause.NonDeterministicError, Failure = new Failure { Message = "[TMPRL1100] komut uyuşmadı" },
        });
        var finding = Assert.Single(WorkflowRules.Evaluate(d, [failed], Now).Findings);
        Assert.Equal(("workflow.nondeterminism", FindingSeverity.Critical, 9L), (finding.Code, finding.Severity, finding.EventId));
        Assert.Contains("komut uyuşmadı", finding.Detail, StringComparison.Ordinal);
        Assert.Equal(["workflow.task_failing"], Codes(Running(x => x.PendingWorkflowTask = new() { Attempt = 2, State = PendingWorkflowTaskState.Started }),
            E(9, EventType.WorkflowTaskFailed, 2, e => e.WorkflowTaskFailedEventAttributes = new() { Cause = WorkflowTaskFailedCause.WorkflowWorkerUnhandledFailure })));
    }

    [Fact]
    public void Retrying_activities_warn_and_become_critical_when_they_keep_failing()
    {
        PendingActivityInfo Activity(int attempt) => new()
        {
            ActivityId = "1", ActivityType = new() { Name = "Charge" }, Attempt = attempt, State = PendingActivityState.Scheduled, ScheduledTime = Ago(60),
            LastFailure = new Failure { Message = "503", ApplicationFailureInfo = new() { Type = "BankUnavailable" } },
        };
        Assert.Empty(Codes(Running(x => x.PendingActivities.Add(Activity(2)))));
        var warning = Assert.Single(WorkflowRules.Evaluate(Running(x => x.PendingActivities.Add(Activity(3))), [], Now).Findings);
        Assert.Equal(("workflow.activity_retrying", FindingSeverity.Warning, "1"), (warning.Code, warning.Severity, warning.ActivityId));
        Assert.Contains(warning.Evidence, e => e.Signal == "hata tipi" && e.Value == "BankUnavailable");
        Assert.Equal(FindingSeverity.Critical, WorkflowRules.Evaluate(Running(x => x.PendingActivities.Add(Activity(12))), [], Now).Findings[0].Severity);
        // Sıradaki denemenin zamanı geçti ve kimse almadı: task queue'ya da bakılır.
        var due = Activity(5);
        due.NextAttemptScheduleTime = Ago(40);
        var check = Assert.Single(WorkflowRules.Evaluate(Running(x => x.PendingActivities.Add(due)), [], Now).Checks);
        Assert.Equal(("orders", TaskKind.Activity, "1"), (check.TaskQueue, check.Kind, check.ActivityId));
    }

    [Fact]
    public void Work_not_picked_up_asks_for_a_task_queue_check_on_the_right_queue()
    {
        var d = Running(x =>
        {
            x.PendingWorkflowTask = new PendingWorkflowTaskInfo { Attempt = 1, State = PendingWorkflowTaskState.Scheduled, ScheduledTime = Ago(30) };
            x.PendingActivities.Add(new PendingActivityInfo { ActivityId = "7", ActivityType = new() { Name = "Ship" }, Attempt = 1, State = PendingActivityState.Scheduled, ScheduledTime = Ago(20) });
            x.PendingActivities.Add(new PendingActivityInfo { ActivityId = "8", Attempt = 1, State = PendingActivityState.Scheduled, ScheduledTime = Ago(2) }); // henüz yeni
        });
        var scheduled = E(5, EventType.ActivityTaskScheduled, 20, e => e.ActivityTaskScheduledEventAttributes = new() { ActivityId = "7", TaskQueue = new() { Name = "kargo" } });
        var (findings, checks) = WorkflowRules.Evaluate(d, [scheduled], Now);
        Assert.Empty(findings);
        Assert.Equal([("orders", TaskKind.Workflow, null), ("kargo", TaskKind.Activity, "7")], checks.Select(c => (c.TaskQueue, c.Kind, c.ActivityId)));
        Assert.Equal("workflow.activity_not_picked", WorkflowRules.NotPickedUp(checks[1]).Code);
    }

    [Fact]
    public void An_idle_workflow_waits_for_a_timer_or_for_something_from_outside()
    {
        var started = E(5, EventType.TimerStarted, 60, e => e.TimerStartedEventAttributes = new() { TimerId = "bekle", StartToFireTimeout = Duration.FromTimeSpan(TimeSpan.FromHours(1)) });
        var fired = E(4, EventType.TimerFired, 70, e => e.TimerFiredEventAttributes = new() { StartedEventId = 3 });
        var old = E(3, EventType.TimerStarted, 80, e => e.TimerStartedEventAttributes = new() { TimerId = "eski" });
        var timer = Assert.Single(WorkflowRules.Evaluate(Running(), [started, fired, old], Now).Findings);
        Assert.Equal(("workflow.waiting_timer", 5L), (timer.Code, timer.EventId));
        Assert.Contains("59 dk sonra", timer.Detail, StringComparison.Ordinal);
        Assert.Equal(["workflow.waiting_external"], Codes(Running(), fired, old));
        Assert.StartsWith("Workflow büyük olasılıkla", WorkflowRules.Evaluate(Running(), [fired, old], Now).Findings[0].Title, StringComparison.Ordinal);
        Assert.Equal(["workflow.waiting_children"], Codes(Running(x => x.PendingChildren.Add(new PendingChildExecutionInfo { WorkflowId = "c1" }))));
    }

    [Fact]
    public void With_the_whole_history_in_view_an_idle_workflow_surely_waits_for_a_signal_or_update()
    {
        // Geçmişin başı da pencerede ve açık timer yok: workflow ancak dışarıdan gelecek bir şeyle ilerler.
        var completed = E(4, EventType.WorkflowTaskCompleted, 30);
        var started = E(3, EventType.WorkflowTaskStarted, 31);
        var scheduled = E(2, EventType.WorkflowTaskScheduled, 31);
        var first = E(1, EventType.WorkflowExecutionStarted, 31);
        var finding = Assert.Single(WorkflowRules.Evaluate(Running(), [completed, started, scheduled, first], Now).Findings);
        Assert.Equal(("workflow.waiting_external", "Workflow bir signal ya da update bekliyor", 4L), (finding.Code, finding.Title, finding.EventId));
        Assert.Contains(finding.Evidence, e => e.Signal == "son workflow task" && e.Value == "komutsuz bitti");
        // Son olay workflow task'ın tamamlanması değilse (ör. kayıtlı bir marker) yine kesindir ama "komutsuz" kanıtı yoktur.
        var marker = E(5, EventType.MarkerRecorded, 29);
        var withMarker = Assert.Single(WorkflowRules.Evaluate(Running(), [marker, completed, started, scheduled, first], Now).Findings);
        Assert.Equal((0L, false), (withMarker.EventId, withMarker.Evidence.Any(e => e.Signal == "son workflow task")));
    }

    [Fact]
    public void Cancel_requests_large_histories_and_closed_runs()
    {
        var cancel = Running(x => x.WorkflowExtendedInfo = new WorkflowExecutionExtendedInfo { CancelRequested = true });
        var requested = E(7, EventType.WorkflowExecutionCancelRequested, 120);
        var findings = WorkflowRules.Evaluate(cancel, [requested], Now).Findings;
        Assert.Contains(findings, f => f is { Code: "workflow.cancel_requested", Severity: FindingSeverity.Warning, EventId: 7 });

        var large = WorkflowRules.Evaluate(Running(x => x.WorkflowExecutionInfo.HistoryLength = 45_000), [], Now).Findings;
        Assert.Contains(large, f => f is { Code: "workflow.history_large", Severity: FindingSeverity.Critical });

        var closed = Running(x => x.WorkflowExecutionInfo.Status = WorkflowExecutionStatus.Failed);
        Assert.Empty(WorkflowRules.Evaluate(closed, [], Now).Findings);
    }

    [Workflow("DiagSleeper")]
    public sealed class Sleeper
    {
        [WorkflowRun]
        public async Task RunAsync() => await Workflow.DelayAsync(TimeSpan.FromHours(1));
    }

    [Fact]
    public async Task The_admin_service_diagnoses_a_running_workflow_through_the_api()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = server.OpenChannel();
        var admin = new AdminService.AdminServiceClient(channel);
        var client = await TemporalClient.ConnectAsync(new TemporalClientConnectOptions($"localhost:{server.Port}"));
        string queue = $"diag-wf-{Guid.NewGuid():N}";
        using var worker = new TemporalWorker(client, new TemporalWorkerOptions(queue).AddWorkflow<Sleeper>());
        await worker.ExecuteAsync(() => Within(async () =>
        {
            var handle = await client.StartWorkflowAsync((Sleeper w) => w.RunAsync(), new WorkflowOptions($"diag-{Guid.NewGuid():N}", queue));
            DiagnoseWorkflowResponse diagnosed;
            do
            {
                await Task.Delay(100, Ct);
                diagnosed = await admin.DiagnoseWorkflowAsync(new DiagnoseWorkflowRequest { Namespace = "default", WorkflowId = handle.Id }, cancellationToken: Ct);
            }
            while (diagnosed.Findings.All(f => f.Code != "workflow.waiting_timer"));
            Assert.Equal(handle.ResultRunId, diagnosed.RunId);

            await handle.TerminateAsync("bitti");
            // Run ID ile (güncel run'ın cevabı birkaç saniye paylaşılır; kapanmış run'ı sorunca hemen güncel sonuç gelir).
            var closed = await admin.DiagnoseWorkflowAsync(new DiagnoseWorkflowRequest { Namespace = "default", WorkflowId = handle.Id, RunId = handle.ResultRunId! },
                cancellationToken: Ct);
            Assert.Empty(closed.Findings);
            var missing = await Assert.ThrowsAsync<Grpc.Core.RpcException>(async () =>
                await admin.DiagnoseWorkflowAsync(new DiagnoseWorkflowRequest { Namespace = "default", WorkflowId = "yok-" + Guid.NewGuid() }, cancellationToken: Ct));
            Assert.Equal(Grpc.Core.StatusCode.NotFound, missing.StatusCode);
        }), Ct);
    }

    [Fact]
    public void Failing_and_blocked_nexus_operations_are_reported_and_waiting_ones_explained()
    {
        PendingNexusOperationInfo Operation(PendingNexusOperationState state, int attempt) => new()
        {
            Endpoint = "payments", Service = "Payments", Operation = "charge", ScheduledEventId = 5, State = state, Attempt = attempt,
            LastAttemptFailure = attempt == 0 ? null : new Failure { Message = "upstream timeout", NexusHandlerFailureInfo = new() { Type = "UPSTREAM_TIMEOUT" } },
        };
        Assert.Equal(["workflow.waiting_nexus"], Codes(Running(x => x.PendingNexusOperations.Add(Operation(PendingNexusOperationState.Started, 0)))));
        var retrying = WorkflowRules.Evaluate(Running(x => x.PendingNexusOperations.Add(Operation(PendingNexusOperationState.BackingOff, 3))), [], Now).Findings[0];
        Assert.Equal(("workflow.nexus_retrying", FindingSeverity.Warning, 5L), (retrying.Code, retrying.Severity, retrying.EventId));
        Assert.Contains("worker", retrying.Recommendation, StringComparison.Ordinal);
        var blocked = WorkflowRules.Evaluate(Running(x => x.PendingNexusOperations.Add(Operation(PendingNexusOperationState.Blocked, 1))), [], Now).Findings[0];
        Assert.Equal(("workflow.nexus_blocked", FindingSeverity.Critical), (blocked.Code, blocked.Severity));
    }
}
