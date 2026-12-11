using Google.Protobuf.WellKnownTypes;
using Seyir.Core.Flows;
using Seyir.Core.Queues;
using Seyir.Protocol.Node;
using Seyir.Protocol.Persistence;
using Temporalio.Api.Common.V1;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.History.V1;
using Temporalio.Api.Schedule.V1;
using Temporalio.Api.TaskQueue.V1;
using Temporalio.Api.Workflow.V1;

namespace Seyir.Core.Tests;

/// <summary>Schedule: turn'süz flow; alarmla takvim anlarını üretir, workflow'ları relay ile başlatır, kapanışlarını izler.</summary>
public sealed class FlowMachineScheduleTests
{
    private static readonly DateTimeOffset T0 = new(2026, 12, 1, 9, 0, 0, TimeSpan.Zero);
    private static readonly RealmId Realm = new(Guid.Parse("8c6b1e0e-3d1a-4b3f-9a52-0d8a2f1f7c11"));

    private static Schedule Every(TimeSpan interval, ScheduleOverlapPolicy overlap = ScheduleOverlapPolicy.Unspecified, bool paused = false) =>
        FlowMachine.NormalizeSchedule(new Schedule
        {
            Spec = new ScheduleSpec { Interval = { new IntervalSpec { Interval = Duration.FromTimeSpan(interval) } } },
            Action = new ScheduleAction
            {
                StartWorkflow = new NewWorkflowExecutionInfo
                {
                    WorkflowId = "report",
                    WorkflowType = new WorkflowType { Name = "Report" },
                    TaskQueue = new TaskQueue { Name = "reports" },
                },
            },
            Policies = new SchedulePolicies { OverlapPolicy = overlap },
            State = new Temporalio.Api.Schedule.V1.ScheduleState { Paused = paused },
        });

    private static FlowMachine Start(Schedule schedule, SchedulePatch? patch = null) =>
        FlowMachine.Start(new FlowStartRequest(Realm, FlowMachine.ScheduleFlowId("nightly"), "req", "temporal-sys-scheduler-workflow",
            "temporal-sys-scheduler", null, null, TimeSpan.Zero, "client") { Schedule = new ScheduleStart("nightly", schedule, patch) },
            Guid.NewGuid(), Guid.NewGuid(), T0);

    private static AlarmRecord Wake(FlowChanges c) =>
        c.Tasks.Where(t => t.Kind == CellQueueKind.Alarm).Select(t => (AlarmRecord)t.Record).Single(a => a.ScheduleWake is not null);

    private static KeyValuePair<long, LinkInfo> StartLink(FlowMachine m) => m.Links.Single(l => l.Value.Kind == LinkKind.ScheduledStart);

    private static HistoryEvent Completed(string result) => new()
    {
        EventType = EventType.WorkflowExecutionCompleted,
        WorkflowExecutionCompletedEventAttributes = new WorkflowExecutionCompletedEventAttributes
        {
            Result = new Payloads { Payloads_ = { new Payload { Data = Google.Protobuf.ByteString.CopyFromUtf8(result) } } },
        },
    };

    /// <summary>Takvim anına uyanır ve başlatılan workflow'u relay sonucuyla kaydeder.</summary>
    private static (long EventId, LinkInfo Link) FireAndStart(FlowMachine m, DateTimeOffset at)
    {
        Assert.Equal(FlowOpResult.Ok, m.FireAlarm(Wake(m.TakeChanges()), at));
        var (id, link) = StartLink(m);
        Assert.Equal(FlowOpResult.Ok, m.RecordScheduledStart(id, DeliverOutcome.Delivered, "run-" + id, at));
        return (id, link);
    }

    [Fact]
    public void Start_arms_a_wake_for_the_next_time_without_a_turn()
    {
        var m = Start(Every(TimeSpan.FromMinutes(1)));
        var c = m.TakeChanges();
        Assert.True(m.IsSchedule);
        Assert.False(m.HasTurns);
        Assert.Null(m.Info.Turn);
        Assert.Equal(T0.AddMinutes(1), Wake(c).ScheduleWake.FireTime.ToDateTimeOffset());
        Assert.Empty(m.Links);
    }

    [Fact]
    public void Wake_starts_the_workflow_with_the_nominal_time_suffix_and_scheduled_attributes()
    {
        var m = Start(Every(TimeSpan.FromMinutes(1)));
        Assert.Equal(FlowOpResult.Ok, m.FireAlarm(Wake(m.TakeChanges()), T0.AddMinutes(1)));
        var (id, _) = StartLink(m);
        Assert.Empty(m.TakeChanges().Events); // schedule geçmişe olay yazmaz (Temporal V2)
        Assert.True(id < 0);
        var initiated = m.ScheduleLinkEvent(id)!.StartChildWorkflowExecutionInitiatedEventAttributes;
        Assert.Equal(WorkflowIdReusePolicy.RejectDuplicate, initiated.WorkflowIdReusePolicy);
        Assert.Equal("report-2026-12-01T09:01:00Z", initiated.WorkflowId);
        Assert.Contains("TemporalScheduledStartTime", initiated.SearchAttributes.IndexedFields.Keys);
        Assert.Equal("\"nightly\"", initiated.SearchAttributes.IndexedFields["TemporalScheduledById"].Data.ToStringUtf8());
        // Sayaç ve son çalışma başlatma sonucuyla birlikte yazılır (Temporal).
        Assert.Equal(0, m.Info.Schedule.Info.ActionCount);
        Assert.Equal(FlowOpResult.Ok, m.RecordScheduledStart(id, DeliverOutcome.Delivered, "run-1", T0.AddMinutes(1)));
        Assert.Equal(1, m.Info.Schedule.Info.ActionCount);
        var recent = Assert.Single(m.Info.Schedule.Info.RecentActions);
        Assert.Equal("run-1", recent.StartWorkflowResult.RunId);
        Assert.Equal(WorkflowExecutionStatus.Running, recent.StartWorkflowStatus);
        Assert.True(Assert.Single(m.Info.Schedule.Running).Started);
    }

    [Fact]
    public void A_start_blocked_by_a_workflow_rule_is_skipped_and_counted()
    {
        var m = Start(Every(TimeSpan.FromMinutes(1)));
        Assert.Equal(FlowOpResult.Ok, m.FireAlarm(Wake(m.TakeChanges()), T0.AddMinutes(1)));
        var (id, _) = StartLink(m);
        Assert.Equal(FlowOpResult.Ok, m.RecordScheduledStart(id, DeliverOutcome.Blocked, "", T0.AddMinutes(1), "stop-reports"));
        Assert.Empty(m.Info.Schedule.Running);
        Assert.Equal(0, m.Info.Schedule.Info.ActionCount);
        Assert.Equal(1, m.Info.Schedule.RuleBlockedCount);
        Assert.Equal("stop-reports", m.Info.Schedule.LastBlockingRule);
    }

    [Fact]
    public void Skip_overlap_counts_the_missed_time_and_close_records_the_completion_result()
    {
        var m = Start(Every(TimeSpan.FromMinutes(1)));
        var (_, link) = FireAndStart(m, T0.AddMinutes(1));
        Assert.Equal(FlowOpResult.Ok, m.FireAlarm(Wake(m.TakeChanges()), T0.AddMinutes(2)));
        Assert.Equal(1, m.Info.Schedule.Info.OverlapSkipped);
        Assert.Single(m.Info.Schedule.Running);

        Assert.Equal(FlowOpResult.Ok, m.RecordWatchedClosed(link.RequestId, new WorkflowExecution(), "run", Completed("42"), T0.AddMinutes(2.5)));
        Assert.Empty(m.Info.Schedule.Running);
        Assert.Equal("42", m.Info.Schedule.LastCompletionResult.Payloads_[0].Data.ToStringUtf8());
        Assert.Equal(WorkflowExecutionStatus.Completed, m.Info.Schedule.Info.RecentActions[0].StartWorkflowStatus);
    }

    [Fact]
    public void Buffer_one_starts_the_buffered_time_when_the_running_workflow_closes()
    {
        var m = Start(Every(TimeSpan.FromMinutes(1), ScheduleOverlapPolicy.BufferOne));
        var (_, link) = FireAndStart(m, T0.AddMinutes(1));
        m.FireAlarm(Wake(m.TakeChanges()), T0.AddMinutes(2));
        Assert.Single(m.Info.Schedule.Buffered);
        m.RecordWatchedClosed(link.RequestId, new WorkflowExecution(), "run", Completed("1"), T0.AddMinutes(2.5));
        Assert.Empty(m.Info.Schedule.Buffered);
        var running = Assert.Single(m.Info.Schedule.Running);
        Assert.Equal("report-2026-12-01T09:02:00Z", running.Execution.WorkflowId);
    }

    [Fact]
    public void Pause_and_unpause_set_notes_bump_the_token_and_future_times_stay_visible()
    {
        var m = Start(Every(TimeSpan.FromHours(1)));
        long token = m.Info.Schedule.ConflictToken;
        Assert.Equal(FlowOpResult.Ok, m.PatchSchedule(new SchedulePatch { Pause = "maintenance" }, T0));
        Assert.True(m.Info.Schedule.Schedule.State.Paused);
        Assert.Equal("maintenance", m.Info.Schedule.Schedule.State.Notes);
        Assert.Equal(token + 1, m.Info.Schedule.ConflictToken);
        // Temporal: duraklatılmışken de gelecek zamanlar hesaplanır; ikinci duraklatma notu yine yazar.
        Assert.Equal(10, m.FutureActionTimes(T0).Count);
        m.PatchSchedule(new SchedulePatch { Pause = "again" }, T0);
        Assert.Equal("again", m.Info.Schedule.Schedule.State.Notes);
        m.PatchSchedule(new SchedulePatch { Unpause = "back" }, T0.AddHours(3));
        Assert.False(m.Info.Schedule.Schedule.State.Paused);
        Assert.Equal("back", m.Info.Schedule.Schedule.State.Notes);
        Assert.Empty(m.Links); // duraklatılmışken geçen anlar telafi edilmez
    }

    [Fact]
    public void Trigger_immediately_starts_even_when_paused()
    {
        var m = Start(Every(TimeSpan.FromHours(1), paused: true), new SchedulePatch { TriggerImmediately = new TriggerImmediatelyRequest() });
        Assert.Single(m.Info.Schedule.Running);
        Assert.Equal("report-2026-12-01T09:00:00Z", m.Info.Schedule.Running[0].Execution.WorkflowId);
    }

    [Fact]
    public void Backfill_includes_both_ends_and_allow_all_starts_every_time()
    {
        var m = Start(Every(TimeSpan.FromMinutes(1), paused: true));
        m.PatchSchedule(new SchedulePatch
        {
            BackfillRequest =
            {
                new BackfillRequest
                {
                    StartTime = Timestamp.FromDateTimeOffset(T0.AddMinutes(-3)),
                    EndTime = Timestamp.FromDateTimeOffset(T0.AddMinutes(-1)),
                    OverlapPolicy = ScheduleOverlapPolicy.AllowAll,
                },
            },
        }, T0);
        Assert.Equal(
            ["report-2026-12-01T08:57:00Z", "report-2026-12-01T08:58:00Z", "report-2026-12-01T08:59:00Z"],
            m.Info.Schedule.Running.Select(r => r.Execution.WorkflowId).ToArray());
    }

    [Fact]
    public void Update_with_a_stale_conflict_token_is_rejected()
    {
        var m = Start(Every(TimeSpan.FromMinutes(1)));
        long token = m.Info.Schedule.ConflictToken;
        Assert.Equal(FlowOpResult.Rejected, m.UpdateSchedule(Every(TimeSpan.FromMinutes(5)), token + 7, null, null, T0));
        Assert.Equal(FlowOpResult.Ok, m.UpdateSchedule(Every(TimeSpan.FromMinutes(5)), token, null, null, T0));
        Assert.Equal(token + 1, m.Info.Schedule.ConflictToken);
        Assert.Equal(T0.AddMinutes(5), m.FutureActionTimes(T0)[0]);
    }

    [Fact]
    public void Limited_actions_stop_after_the_remaining_count()
    {
        var schedule = Every(TimeSpan.FromMinutes(1), ScheduleOverlapPolicy.AllowAll);
        schedule.State.LimitedActions = true;
        schedule.State.RemainingActions = 1;
        var m = Start(schedule);
        Assert.Single(m.FutureActionTimes(T0));
        FireAndStart(m, T0.AddMinutes(1));
        Assert.Equal(0, m.Info.Schedule.Schedule.State.RemainingActions);
        Assert.Empty(m.FutureActionTimes(T0.AddMinutes(1)));
    }

    private static HistoryEvent Failed(string message) => new()
    {
        EventType = EventType.WorkflowExecutionFailed,
        WorkflowExecutionFailedEventAttributes = new WorkflowExecutionFailedEventAttributes
        {
            Failure = new Temporalio.Api.Failure.V1.Failure { Message = message },
        },
    };

    [Fact]
    public void Allow_all_runs_neither_block_later_starts_nor_feed_the_completion_result()
    {
        var m = Start(Every(TimeSpan.FromMinutes(1)));
        m.PatchSchedule(new SchedulePatch { TriggerImmediately = new TriggerImmediatelyRequest { OverlapPolicy = ScheduleOverlapPolicy.AllowAll } }, T0);
        var (allowId, allowLink) = StartLink(m);
        m.RecordScheduledStart(allowId, DeliverOutcome.Delivered, "run-a", T0);
        Assert.Equal((null, null), m.ScheduledStartInputs(allowId));
        // Skip politikalı takvim anı AllowAll çalışmasına rağmen başlar.
        Assert.Equal(FlowOpResult.Ok, m.FireAlarm(Wake(m.TakeChanges()), T0.AddMinutes(1)));
        Assert.Equal(0, m.Info.Schedule.Info.OverlapSkipped);
        Assert.Single(m.Info.Schedule.Running); // AllowAll başladıktan sonra izlenmez
        Assert.Equal(FlowOpResult.Ok, m.RecordWatchedClosed(allowLink.RequestId, new WorkflowExecution(), "run-a", Completed("x"), T0.AddMinutes(1)));
        Assert.Null(m.Info.Schedule.LastCompletionResult);
        Assert.Equal(WorkflowExecutionStatus.Completed,
            m.Info.Schedule.Info.RecentActions.Single(r => r.StartWorkflowResult.RunId == "run-a").StartWorkflowStatus);
    }

    [Fact]
    public void Pausing_drops_a_buffered_scheduled_start()
    {
        var m = Start(Every(TimeSpan.FromMinutes(1), ScheduleOverlapPolicy.BufferOne));
        var (_, link) = FireAndStart(m, T0.AddMinutes(1));
        m.FireAlarm(Wake(m.TakeChanges()), T0.AddMinutes(2));
        Assert.Single(m.Info.Schedule.Buffered);
        m.PatchSchedule(new SchedulePatch { Pause = "stop" }, T0.AddMinutes(2.2));
        m.RecordWatchedClosed(link.RequestId, new WorkflowExecution(), "run", Completed("1"), T0.AddMinutes(2.5));
        Assert.Empty(m.Info.Schedule.Buffered);
        Assert.Empty(m.Info.Schedule.Running);
    }

    [Fact]
    public void Cancel_other_targets_the_current_run_of_the_started_chain()
    {
        var m = Start(Every(TimeSpan.FromMinutes(1), ScheduleOverlapPolicy.CancelOther));
        var (startId, _) = FireAndStart(m, T0.AddMinutes(1));
        m.FireAlarm(Wake(m.TakeChanges()), T0.AddMinutes(2));
        var cancel = m.Links.Values.Single(l => l.Kind == LinkKind.Cancel);
        Assert.Equal("", cancel.Execution.RunId);
        Assert.Equal("run-" + startId, cancel.StartedRunId);
        Assert.Single(m.Info.Schedule.Buffered);
    }

    [Fact]
    public void Close_before_the_start_outcome_still_records_the_action()
    {
        var m = Start(Every(TimeSpan.FromMinutes(1)));
        m.FireAlarm(Wake(m.TakeChanges()), T0.AddMinutes(1));
        var (id, link) = StartLink(m);
        Assert.Equal(FlowOpResult.Ok, m.RecordWatchedClosed(link.RequestId, new WorkflowExecution(), "first", Completed("1"), T0.AddMinutes(1)));
        Assert.Equal(FlowOpResult.Ok, m.RecordScheduledStart(id, DeliverOutcome.Delivered, "first", T0.AddMinutes(1)));
        Assert.Equal(1, m.Info.Schedule.Info.ActionCount);
        var recent = Assert.Single(m.Info.Schedule.Info.RecentActions);
        Assert.Equal("first", recent.StartWorkflowResult.RunId);
        Assert.Equal(WorkflowExecutionStatus.Completed, recent.StartWorkflowStatus);
    }

    [Fact]
    public void Pause_on_failure_writes_the_failure_message_and_bumps_the_token()
    {
        var schedule = Every(TimeSpan.FromMinutes(1));
        schedule.Policies.PauseOnFailure = true;
        var m = Start(schedule);
        var (_, link) = FireAndStart(m, T0.AddMinutes(1));
        long token = m.Info.Schedule.ConflictToken;
        m.RecordWatchedClosed(link.RequestId, new WorkflowExecution(), "run", Failed("boom"), T0.AddMinutes(1.5));
        Assert.True(m.Info.Schedule.Schedule.State.Paused);
        Assert.Equal("paused due to workflow failure: report-2026-12-01T09:01:00Z: boom", m.Info.Schedule.Schedule.State.Notes);
        Assert.Equal(token + 1, m.Info.Schedule.ConflictToken);
        Assert.Equal("boom", m.Info.Schedule.ContinuedFailure.Message);
    }

    [Fact]
    public void Cron_and_reuse_policy_in_the_action_are_rejected()
    {
        var cron = Every(TimeSpan.FromMinutes(1));
        cron.Action.StartWorkflow.CronSchedule = "* * * * *";
        Assert.Throws<Seyir.Core.Schedules.ScheduleSpecException>(() => FlowMachine.NormalizeSchedule(cron));
        var reuse = Every(TimeSpan.FromMinutes(1));
        reuse.Action.StartWorkflow.WorkflowIdReusePolicy = WorkflowIdReusePolicy.RejectDuplicate;
        Assert.Throws<Seyir.Core.Schedules.ScheduleSpecException>(() => FlowMachine.NormalizeSchedule(reuse));
    }

    [Fact]
    public void Many_actions_and_stops_do_not_grow_the_history()
    {
        var m = Start(Every(TimeSpan.FromMinutes(1), ScheduleOverlapPolicy.TerminateOther));
        long events = m.NextEventId;
        var at = T0;
        for (int i = 0; i < 50; i++)
        {
            at = at.AddMinutes(1);
            m.FireAlarm(Wake(m.TakeChanges()), at);
            foreach (var (id, link) in m.Links.ToArray())
            {
                if (link.Kind == LinkKind.ScheduledStart)
                {
                    m.RecordScheduledStart(id, DeliverOutcome.Delivered, "run-" + id, at);
                }
                else
                {
                    Assert.Equal(FlowMachine.TerminateMarker, m.ScheduleLinkEvent(id)!.RequestCancelExternalWorkflowExecutionInitiatedEventAttributes.Reason);
                    Assert.Equal(FlowOpResult.Ok, m.RecordLinkOutcome(id, DeliverOutcome.Delivered, at));
                }
            }
        }
        Assert.Equal(events, m.NextEventId);
        Assert.True(m.Info.Schedule.Info.ActionCount >= 1);
    }

    [Fact]
    public void A_start_link_whose_running_entry_is_gone_can_be_dropped()
    {
        var m = Start(Every(TimeSpan.FromMinutes(1)));
        m.FireAlarm(Wake(m.TakeChanges()), T0.AddMinutes(1));
        var (id, link) = StartLink(m);
        m.RecordWatchedClosed(link.RequestId, new WorkflowExecution(), "r", Completed("1"), T0.AddMinutes(1));
        Assert.Null(m.ScheduleLinkEvent(id));
        Assert.Equal(FlowOpResult.Ok, m.DropScheduleLink(id));
        Assert.Empty(m.Links);
    }

    [Fact]
    public void Delivery_uses_the_current_action_and_does_not_share_its_objects()
    {
        var m = Start(Every(TimeSpan.FromMinutes(1)));
        m.FireAlarm(Wake(m.TakeChanges()), T0.AddMinutes(1));
        var (id, _) = StartLink(m);
        var updated = Every(TimeSpan.FromMinutes(1));
        updated.Action.StartWorkflow.WorkflowType = new WorkflowType { Name = "Report2" };
        updated.Action.StartWorkflow.Memo = new Memo { Fields = { ["k"] = new Payload() } };
        Assert.Equal(FlowOpResult.Ok, m.UpdateSchedule(updated, null, null, null, T0.AddMinutes(1)));
        var attributes = m.ScheduleLinkEvent(id)!.StartChildWorkflowExecutionInitiatedEventAttributes;
        Assert.Equal("Report2", attributes.WorkflowType.Name);
        Assert.Equal("report-2026-12-01T09:01:00Z", attributes.WorkflowId); // kimlik başlatma anında sabitlenir
        attributes.Memo.Fields["upserted"] = new Payload();
        Assert.Single(m.Info.Schedule.Schedule.Action.StartWorkflow.Memo.Fields);
        Assert.False(m.Info.Schedule.Schedule.Action.StartWorkflow.SearchAttributes?.IndexedFields.ContainsKey("TemporalScheduledById") ?? false);
    }

    [Fact]
    public void A_wake_in_the_past_is_rearmed()
    {
        var m = Start(Every(TimeSpan.FromMinutes(1)));
        m.TakeChanges();
        // Alarm kayboldu: sonraki işlem (ör. yama) uyanmayı yeniden kurar.
        m.PatchSchedule(new SchedulePatch(), T0.AddMinutes(5));
        Assert.True(Wake(m.TakeChanges()).ScheduleWake.FireTime.ToDateTimeOffset() > T0.AddMinutes(5));
    }
}
