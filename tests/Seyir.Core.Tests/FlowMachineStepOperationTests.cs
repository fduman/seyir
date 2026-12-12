using Google.Protobuf.WellKnownTypes;
using Seyir.Core.Flows;
using Seyir.Core.Queues;
using Seyir.Protocol.Persistence;
using Temporalio.Api.Activity.V1;
using Temporalio.Api.Command.V1;
using Temporalio.Api.Common.V1;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.Failure.V1;

namespace Seyir.Core.Tests;

/// <summary>
/// Activity operatör komutları (Temporal: PauseActivity, UnpauseActivity, ResetActivity, UpdateActivityOptions): olay
/// yazılmaz; çalışan deneme sürer ve heartbeat'le bilgilendirilir, bekleyen deneme dağıtılmaz ya da yeniden dağıtılır.
/// </summary>
public sealed class FlowMachineStepOperationTests
{
    private static readonly DateTimeOffset T0 = new(2026, 12, 1, 9, 0, 0, TimeSpan.Zero);
    private static readonly RealmId Realm = new(Guid.Parse("8c6b1e0e-3d1a-4b3f-9a52-0d8a2f1f7c11"));
    private static readonly StepSelector A1 = new(ActivityId: "a1");

    private static Failure AppFailure() => new() { Message = "boom", ApplicationFailureInfo = new ApplicationFailureInfo { Type = "Oops" } };

    private static (FlowMachine Machine, long Step) WithActivity(Action<ScheduleActivityTaskCommandAttributes>? configure = null)
    {
        var (m, id, _) = WithActivityChanges(configure);
        return (m, id);
    }

    private static (FlowMachine Machine, long Step, FlowChanges Scheduled) WithActivityChanges(Action<ScheduleActivityTaskCommandAttributes>? configure = null)
    {
        var m = FlowMachine.Start(new FlowStartRequest(Realm, "order-1", "req-1", "OrderFlow", "orders", null, null,
            TimeSpan.FromSeconds(10), "client"), Guid.NewGuid(), Guid.NewGuid(), T0);
        Assert.Equal(FlowOpResult.Ok, m.RecordTurnStarted(m.Info.Turn.ScheduledEventId, "poll-1", "worker", T0));
        var attrs = new ScheduleActivityTaskCommandAttributes
        {
            ActivityId = "a1",
            ActivityType = new ActivityType { Name = "Charge" },
            StartToCloseTimeout = Duration.FromTimeSpan(TimeSpan.FromMinutes(1)),
            RetryPolicy = new RetryPolicy { InitialInterval = Duration.FromTimeSpan(TimeSpan.FromSeconds(2)), BackoffCoefficient = 1 },
        };
        configure?.Invoke(attrs);
        var command = new Command { CommandType = CommandType.ScheduleActivityTask, ScheduleActivityTaskCommandAttributes = attrs };
        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(m.Info.Turn.StartedEventId, new TurnCompletion([command], "worker"), T0));
        return (m, m.Steps.Keys.Single(), m.TakeChanges());
    }

    private static IEnumerable<DispatchRecord> Dispatches(FlowChanges c) =>
        c.Tasks.Where(t => t.Kind == CellQueueKind.Dispatch).Select(t => (DispatchRecord)t.Record).Where(d => d.Step is not null);

    private static AlarmRecord SingleAlarm(FlowChanges c, Func<AlarmRecord, bool> match) =>
        c.Tasks.Where(t => t.Kind == CellQueueKind.Alarm).Select(t => (AlarmRecord)t.Record).Single(match);

    [Fact]
    public void Paused_scheduled_step_cannot_start_until_unpaused()
    {
        var (m, id) = WithActivity();
        Assert.Equal(FlowOpResult.Ok, m.PauseSteps(A1, "op", "maintenance", T0));
        var paused = m.TakeChanges();
        Assert.Empty(paused.Events);
        var step = m.Steps[id];
        Assert.True(step.Paused);
        Assert.Equal("maintenance", step.PauseInfo.Manual.Reason);
        Assert.Equal("op", step.PauseInfo.Manual.Identity);
        Assert.Equal(FlowOpResult.Stale, m.RecordStepStarted(id, "p1", "w", T0, attempt: 1));

        // İkinci duraklatma işlemsiz: ilk bilgi kalır.
        Assert.Equal(FlowOpResult.Ok, m.PauseSteps(A1, "other", "again", T0.AddSeconds(1)));
        Assert.Equal("maintenance", m.Steps[id].PauseInfo.Manual.Reason);

        Assert.Equal(FlowOpResult.Ok, m.UnpauseSteps(A1, resetAttempts: false, resetHeartbeat: false, TimeSpan.Zero, T0.AddSeconds(2)));
        var unpaused = m.TakeChanges();
        Assert.False(m.Steps[id].Paused);
        Assert.Null(m.Steps[id].PauseInfo);
        Assert.Single(Dispatches(unpaused), d => d.Step.ScheduledEventId == id && d.Step.Attempt == 1);
        Assert.Equal(FlowOpResult.Ok, m.RecordStepStarted(id, "p2", "w", T0.AddSeconds(2), attempt: 1));
    }

    [Fact]
    public void Running_attempt_continues_and_heartbeat_reports_pause()
    {
        var (m, id) = WithActivity();
        m.RecordStepStarted(id, "p1", "w", T0, attempt: 1);
        m.PauseSteps(A1, "op", "", T0.AddSeconds(1));
        Assert.Equal(FlowOpResult.Ok, m.RecordStepHeartbeat(id, null, T0.AddSeconds(2), out var signal, attempt: 1));
        Assert.Equal(new StepHeartbeatSignal(CancelRequested: false, Paused: true, Reset: false), signal);
        // Çalışan deneme yine tamamlanabilir.
        Assert.Equal(FlowOpResult.Ok, m.CompleteStep(id, null, "w", T0.AddSeconds(3), attempt: 1));
        Assert.Contains(m.TakeChanges().Events, e => e.EventType == EventType.ActivityTaskCompleted);
    }

    [Fact]
    public void Failed_attempt_of_paused_step_waits_and_unpause_dispatches_it()
    {
        var (m, id) = WithActivity();
        m.RecordStepStarted(id, "p1", "w", T0, attempt: 1);
        m.PauseSteps(A1, "op", "", T0.AddSeconds(1));
        var details = new Payloads { Payloads_ = { new Payload { Data = Google.Protobuf.ByteString.CopyFromUtf8("d") } } };
        Assert.Equal(FlowOpResult.Ok, m.FailStep(id, AppFailure(), "w", T0.AddSeconds(2), attempt: 1, lastHeartbeatDetails: details));
        var retry = SingleAlarm(m.TakeChanges(), a => a.StepRetry is not null);

        // Geri çekilme biter ama step duraklatılmış: dağıtılmaz.
        Assert.Equal(FlowOpResult.Ok, m.FireAlarm(retry, T0.AddSeconds(4)));
        var fired = m.TakeChanges();
        Assert.Empty(Dispatches(fired));
        Assert.Null(m.Steps[id].RetryAt);
        Assert.Equal(2, m.Steps[id].Attempt);
        Assert.Equal(details, m.Steps[id].HeartbeatDetails);

        m.UnpauseSteps(A1, resetAttempts: false, resetHeartbeat: false, TimeSpan.Zero, T0.AddSeconds(10));
        Assert.Single(Dispatches(m.TakeChanges()), d => d.Step.Attempt == 2);
        Assert.Equal(FlowOpResult.Ok, m.RecordStepStarted(id, "p2", "w", T0.AddSeconds(10), attempt: 2));
    }

    [Fact]
    public void Unpause_with_jitter_delays_dispatch_and_reset_attempts_restarts_count()
    {
        var (m, id) = WithActivity();
        m.RecordStepStarted(id, "p1", "w", T0, attempt: 1);
        m.FailStep(id, AppFailure(), "w", T0, attempt: 1);
        m.PauseSteps(A1, "op", "", T0);
        m.TakeChanges();
        Assert.Equal(2, m.Steps[id].Attempt);

        m.UnpauseSteps(A1, resetAttempts: true, resetHeartbeat: false, TimeSpan.FromSeconds(5), T0.AddSeconds(1));
        var c = m.TakeChanges();
        Assert.Equal(1, m.Steps[id].Attempt);
        var retry = SingleAlarm(c, a => a.StepRetry is not null);
        Assert.Equal(1, retry.StepRetry.Attempt);
        var fireAt = c.Tasks.Single(t => t.Kind == CellQueueKind.Alarm && ((AlarmRecord)t.Record).StepRetry is not null).FireAt;
        Assert.InRange(fireAt, T0.AddSeconds(1), T0.AddSeconds(6));
        Assert.Equal(FlowOpResult.Ok, m.FireAlarm(retry, fireAt));
        Assert.Single(Dispatches(m.TakeChanges()), d => d.Step.Attempt == 1);
    }

    [Fact]
    public void Reset_of_running_attempt_is_reported_and_applied_when_it_fails()
    {
        var (m, id) = WithActivity(a => a.RetryPolicy.MaximumAttempts = 3);
        m.RecordStepStarted(id, "p1", "w", T0, attempt: 1);
        m.FailStep(id, AppFailure(), "w", T0, attempt: 1);
        var retry = SingleAlarm(m.TakeChanges(), a => a.StepRetry is not null);
        m.FireAlarm(retry, T0.AddSeconds(2));
        m.RecordStepStarted(id, "p2", "w", T0.AddSeconds(2), attempt: 2);
        m.RecordStepHeartbeat(id, new Payloads(), T0.AddSeconds(3), out _, attempt: 2);
        m.TakeChanges();

        Assert.Equal(FlowOpResult.Ok, m.ResetSteps(A1, resetHeartbeat: true, keepPaused: false, TimeSpan.Zero, restoreOriginal: false, T0.AddSeconds(4)));
        Assert.Equal(2, m.Steps[id].Attempt); // görev jetonu geçerli kalsın
        m.RecordStepHeartbeat(id, new Payloads(), T0.AddSeconds(5), out var signal, attempt: 2);
        Assert.True(signal.Reset);

        m.FailStep(id, AppFailure(), "w", T0.AddSeconds(6), attempt: 2);
        Assert.Empty(m.TakeChanges().Events);
        Assert.Equal(2, m.Steps[id].Attempt); // 1'e döndü, sonraki deneme 2
        Assert.Null(m.Steps[id].HeartbeatDetails);
        Assert.False(m.Steps[id].ResetRequested);
    }

    [Fact]
    public void Reset_of_running_attempt_with_single_attempt_policy_fails_the_activity()
    {
        var (m, id) = WithActivity(a => a.RetryPolicy.MaximumAttempts = 1);
        m.RecordStepStarted(id, "p1", "w", T0, attempt: 1);
        m.ResetSteps(A1, false, false, TimeSpan.Zero, false, T0);
        m.FailStep(id, AppFailure(), "w", T0.AddSeconds(1), attempt: 1);
        var failed = m.TakeChanges().Events.Single(e => e.EventType == EventType.ActivityTaskFailed);
        Assert.Equal(RetryState.MaximumAttemptsReached, failed.ActivityTaskFailedEventAttributes.RetryState);
    }

    [Fact]
    public void Reset_of_backoff_step_dispatches_first_attempt_now()
    {
        var (m, id) = WithActivity(a => a.RetryPolicy.InitialInterval = Duration.FromTimeSpan(TimeSpan.FromMinutes(10)));
        m.RecordStepStarted(id, "p1", "w", T0, attempt: 1);
        m.FailStep(id, AppFailure(), "w", T0, attempt: 1);
        var oldRetry = SingleAlarm(m.TakeChanges(), a => a.StepRetry is not null);

        m.ResetSteps(new StepSelector(ActivityType: "Charge"), false, false, TimeSpan.Zero, false, T0.AddSeconds(1));
        Assert.Single(Dispatches(m.TakeChanges()), d => d.Step.Attempt == 1);
        Assert.Null(m.Steps[id].RetryAt);
        Assert.Equal(FlowOpResult.Stale, m.FireAlarm(oldRetry, T0.AddMinutes(10)));
        Assert.Equal(FlowOpResult.Ok, m.RecordStepStarted(id, "p2", "w", T0.AddSeconds(1), attempt: 1));
    }

    [Fact]
    public void Reset_keep_paused_does_not_dispatch()
    {
        var (m, id) = WithActivity();
        m.PauseSteps(A1, "op", "", T0);
        m.TakeChanges();
        m.ResetSteps(new StepSelector(All: true), false, keepPaused: true, TimeSpan.Zero, false, T0);
        Assert.Empty(Dispatches(m.TakeChanges()));
        Assert.True(m.Steps[id].Paused);
        m.ResetSteps(A1, false, keepPaused: false, TimeSpan.Zero, false, T0);
        Assert.False(m.Steps[id].Paused);
        Assert.Single(Dispatches(m.TakeChanges()));
    }

    [Fact]
    public void Unknown_activity_is_stale_and_empty_selector_invalid()
    {
        var (m, _) = WithActivity();
        Assert.Equal(FlowOpResult.Stale, m.PauseSteps(new StepSelector(ActivityId: "nope"), "op", "", T0));
        Assert.Equal(FlowOpResult.Invalid, m.PauseSteps(default, "op", "", T0));
    }

    [Fact]
    public void Update_options_changes_timeouts_and_restore_brings_them_back()
    {
        var (m, id) = WithActivity();
        m.RecordStepStarted(id, "p1", "w", T0, attempt: 1);
        var oldTimeout = SingleAlarm(m.TakeChanges(), a => a.StepTimeout is { TimeoutType: (int)TimeoutType.StartToClose });

        var options = new ActivityOptions
        {
            StartToCloseTimeout = Duration.FromTimeSpan(TimeSpan.FromMinutes(5)),
            RetryPolicy = new RetryPolicy { MaximumAttempts = 7 },
        };
        Assert.Equal(FlowOpResult.Ok, m.UpdateStepOptions(A1, options, ["start_to_close_timeout", "retry_policy.maximum_attempts"], false,
            T0.AddSeconds(1), out var updated));
        Assert.Equal(TimeSpan.FromMinutes(5), updated!.StartToCloseTimeout.ToTimeSpan());
        Assert.Equal(7, updated.RetryPolicy.MaximumAttempts);
        Assert.Equal(TimeSpan.FromSeconds(2), updated.RetryPolicy.InitialInterval.ToTimeSpan());
        var c = m.TakeChanges();
        Assert.Empty(c.Events);
        Assert.Equal(T0.AddMinutes(5), c.Tasks.Single(t => t.Kind == CellQueueKind.Alarm).FireAt);

        // Eski (1 dk) alarm artık süreyi doldurmaz: yeni son tarihe ertelenir.
        Assert.Equal(FlowOpResult.Ok, m.FireAlarm(oldTimeout, T0.AddMinutes(1)));
        var postponed = m.TakeChanges();
        Assert.Empty(postponed.Events);
        Assert.Equal(T0.AddMinutes(5), postponed.Tasks.Single(t => t.Kind == CellQueueKind.Alarm).FireAt);

        Assert.Equal(FlowOpResult.Ok, m.UpdateStepOptions(A1, null, [], restoreOriginal: true, T0.AddMinutes(2), out var restored));
        Assert.Equal(TimeSpan.FromMinutes(1), restored!.StartToCloseTimeout.ToTimeSpan());
        m.TakeChanges();
        // Özgün süre (1 dk) çoktan doldu: alarm denemeyi zaman aşımına uğratır, sonraki deneme kurulur.
        Assert.Equal(FlowOpResult.Ok, m.FireAlarm(oldTimeout, T0.AddMinutes(2)));
        Assert.Equal(2, m.Steps[id].Attempt);
    }

    [Fact]
    public void Update_options_rejects_unknown_path_and_changes_nothing()
    {
        var (m, id) = WithActivity();
        Assert.Equal(FlowOpResult.Invalid, m.UpdateStepOptions(A1, new ActivityOptions(), ["bogus"], false, T0, out _));
        Assert.Equal(FlowOpResult.Invalid, m.UpdateStepOptions(A1, new ActivityOptions(), ["start_to_close_timeout"], false, T0, out _));
        Assert.Null(m.Steps[id].OriginalScheduled);
    }

    [Fact]
    public void Update_task_queue_applies_to_next_dispatch()
    {
        var (m, id) = WithActivity();
        m.PauseSteps(A1, "op", "", T0);
        m.UpdateStepOptions(A1, new ActivityOptions { TaskQueue = new Temporalio.Api.TaskQueue.V1.TaskQueue { Name = "other" } }, ["task_queue.name"],
            false, T0, out _);
        m.TakeChanges();
        m.UnpauseSteps(A1, false, false, TimeSpan.Zero, T0);
        Assert.Single(Dispatches(m.TakeChanges()), d => d.TaskQueue == "other" && d.Step.ScheduledEventId == id);
    }
    [Fact]
    public void Step_dispatch_merges_run_and_activity_priority_and_priority_change_redispatches()
    {
        var (m, id, scheduled) = WithActivityChanges(a => a.Priority = new Priority { FairnessKey = "kiracı-1" });
        // Run'ın önceliği yok: activity'ninki aynen.
        Assert.Single(Dispatches(scheduled), d => d.Priority.FairnessKey == "kiracı-1" && d.Priority.PriorityKey == 0);

        Assert.Equal(FlowOpResult.Ok, m.UpdateStepOptions(A1, new ActivityOptions { Priority = new Priority { PriorityKey = 1 } }, ["priority"],
            false, T0, out _));
        // Bekleyen deneme yeni öncelikle yeniden dağıtılır (Temporal: seçenek değişince görev yeniden üretilir).
        Assert.Single(Dispatches(m.TakeChanges()), d => d.Step.ScheduledEventId == id && d.Priority.PriorityKey == 1);

        // Aynı öncelik yeniden yazılınca dağıtım yok.
        Assert.Equal(FlowOpResult.Ok, m.UpdateStepOptions(A1, new ActivityOptions { Priority = new Priority { PriorityKey = 1 } }, ["priority"],
            false, T0, out _));
        Assert.Empty(Dispatches(m.TakeChanges()));
    }

    [Fact]
    public void Priority_fields_are_updated_one_by_one_with_sub_paths()
    {
        var (m, id, _) = WithActivityChanges(a => a.Priority = new Priority { FairnessKey = "kiracı-1", PriorityKey = 4 });
        Assert.Equal(FlowOpResult.Ok, m.UpdateStepOptions(A1, new ActivityOptions { Priority = new Priority { PriorityKey = 1, FairnessKey = "yok-sayılır" } },
            ["priority.priority_key"], false, T0, out var updated));
        Assert.Equal((1, "kiracı-1"), (updated!.Priority.PriorityKey, updated.Priority.FairnessKey));
        Assert.Single(Dispatches(m.TakeChanges()), d => d.Step.ScheduledEventId == id && d.Priority.PriorityKey == 1);

        Assert.Equal(FlowOpResult.Ok, m.UpdateStepOptions(A1, new ActivityOptions { Priority = new Priority { FairnessKey = "kiracı-2", FairnessWeight = 3 } },
            ["priority.fairnessKey", "priority.fairnessWeight"], false, T0, out updated));
        Assert.Equal((1, "kiracı-2", 3f), (updated!.Priority.PriorityKey, updated.Priority.FairnessKey, updated.Priority.FairnessWeight));

        // Alt yol öncelik ister (Temporal: "Priority is not provided").
        Assert.Equal(FlowOpResult.Invalid, m.UpdateStepOptions(A1, new ActivityOptions(), ["priority.priorityKey"], false, T0, out _));
    }

    [Fact]
    public void Invalid_activity_priority_fails_the_turn()
    {
        var m = FlowMachine.Start(new FlowStartRequest(Realm, "order-2", "req-1", "OrderFlow", "orders", null, null,
            TimeSpan.FromSeconds(10), "client"), Guid.NewGuid(), Guid.NewGuid(), T0);
        Assert.Equal(FlowOpResult.Ok, m.RecordTurnStarted(m.Info.Turn.ScheduledEventId, "poll-1", "worker", T0));
        var command = new Command
        {
            CommandType = CommandType.ScheduleActivityTask,
            ScheduleActivityTaskCommandAttributes = new ScheduleActivityTaskCommandAttributes
            {
                ActivityId = "a1", ActivityType = new ActivityType { Name = "Charge" },
                StartToCloseTimeout = Duration.FromTimeSpan(TimeSpan.FromMinutes(1)),
                Priority = new Priority { PriorityKey = -1 },
            },
        };
        Assert.Equal(FlowOpResult.Rejected, m.CompleteTurn(m.Info.Turn.StartedEventId, new TurnCompletion([command], "worker"), T0));
        Assert.Equal(WorkflowTaskFailedCause.BadScheduleActivityAttributes, m.LastRejection!.Value.Cause);
        Assert.Equal("invalid priorities: priority key can't be negative", m.LastRejection.Value.Message);
    }

    [Fact]
    public void Previous_attempts_start_to_close_alarm_does_not_end_the_reset_attempt()
    {
        var (m, id) = WithActivity(a => a.RetryPolicy.MaximumAttempts = 5);
        m.RecordStepStarted(id, "p1", "w", T0, attempt: 1);
        m.FailStep(id, AppFailure(), "w", T0, attempt: 1);
        m.FireAlarm(SingleAlarm(m.TakeChanges(), a => a.StepRetry is not null), T0.AddSeconds(2));
        m.RecordStepStarted(id, "p2", "w", T0.AddSeconds(2), attempt: 2);
        var oldTimeout = SingleAlarm(m.TakeChanges(), a => a.StepTimeout is { TimeoutType: (int)TimeoutType.StartToClose }); // 62. sn

        // Sıfırlanan deneme başarısız: sayaç 1'e döner, sonraki deneme yine 2 (aynı numara).
        m.ResetSteps(A1, false, false, TimeSpan.Zero, false, T0.AddSeconds(10));
        m.FailStep(id, AppFailure(), "w", T0.AddSeconds(50), attempt: 2);
        m.FireAlarm(SingleAlarm(m.TakeChanges(), a => a.StepRetry is not null), T0.AddSeconds(52));
        m.RecordStepStarted(id, "p3", "w", T0.AddSeconds(55), attempt: 2);
        m.TakeChanges();

        // Önceki 2. denemenin alarmı yeni 2. denemeyi bitirmez: son tarih güncel başlangıçtan (115. sn).
        Assert.Equal(FlowOpResult.Ok, m.FireAlarm(oldTimeout, T0.AddSeconds(62)));
        var c = m.TakeChanges();
        Assert.Empty(c.Events);
        Assert.NotNull(m.Steps[id].StartedTime);
        Assert.Equal(T0.AddSeconds(115), c.Tasks.Single(t => t.Kind == CellQueueKind.Alarm).FireAt);
    }

    [Fact]
    public void Schedule_to_start_restarts_after_unpause()
    {
        var (m, id, scheduled) = WithActivityChanges(a => a.ScheduleToStartTimeout = Duration.FromTimeSpan(TimeSpan.FromSeconds(10)));
        var oldTimeout = SingleAlarm(scheduled, a => a.StepTimeout is { TimeoutType: (int)TimeoutType.ScheduleToStart });
        m.PauseSteps(A1, "op", "", T0.AddSeconds(2));
        Assert.Equal(FlowOpResult.Stale, m.FireAlarm(oldTimeout, T0.AddSeconds(3)));
        m.UnpauseSteps(A1, false, false, TimeSpan.Zero, T0.AddSeconds(5));
        m.TakeChanges();
        Assert.Equal(FlowOpResult.Ok, m.FireAlarm(oldTimeout, T0.AddSeconds(10))); // son tarih artık 15. saniye
        Assert.Empty(m.TakeChanges().Events);
        Assert.True(m.Steps.ContainsKey(id));
    }

    [Fact]
    public void Removing_the_heartbeat_timeout_disarms_the_pending_alarm()
    {
        var (m, id) = WithActivity(a => a.HeartbeatTimeout = Duration.FromTimeSpan(TimeSpan.FromSeconds(10)));
        m.RecordStepStarted(id, "p1", "w", T0, attempt: 1);
        var heartbeat = SingleAlarm(m.TakeChanges(), a => a.StepTimeout is { TimeoutType: (int)TimeoutType.Heartbeat });
        m.UpdateStepOptions(A1, new ActivityOptions(), ["heartbeat_timeout"], false, T0.AddSeconds(1), out _);
        m.TakeChanges();
        Assert.Equal(FlowOpResult.Stale, m.FireAlarm(heartbeat, T0.AddSeconds(10)));
        Assert.NotNull(m.Steps[id].StartedTime);
    }

    [Fact]
    public void Task_queue_change_redispatches_a_waiting_attempt()
    {
        var (m, id) = WithActivity();
        m.UpdateStepOptions(A1, new ActivityOptions { TaskQueue = new Temporalio.Api.TaskQueue.V1.TaskQueue { Name = "other" } }, ["task_queue.name"],
            false, T0, out _);
        Assert.Single(Dispatches(m.TakeChanges()), d => d.TaskQueue == "other" && d.Step.ScheduledEventId == id);
    }

    [Fact]
    public void Shorter_retry_policy_brings_a_waiting_retry_forward_and_stale_retry_alarm_is_ignored()
    {
        var (m, id) = WithActivity(a => a.RetryPolicy.InitialInterval = Duration.FromTimeSpan(TimeSpan.FromMinutes(10)));
        m.RecordStepStarted(id, "p1", "w", T0, attempt: 1);
        m.FailStep(id, AppFailure(), "w", T0, attempt: 1);
        var longRetry = SingleAlarm(m.TakeChanges(), a => a.StepRetry is not null);
        m.UpdateStepOptions(A1, new ActivityOptions { RetryPolicy = new RetryPolicy { InitialInterval = Duration.FromTimeSpan(TimeSpan.FromSeconds(1)) } },
            ["retry_policy.initial_interval"], false, T0.AddSeconds(1), out _);
        var shortRetry = SingleAlarm(m.TakeChanges(), a => a.StepRetry is not null);
        Assert.Equal(T0.AddSeconds(2), m.Steps[id].RetryAt.ToDateTimeOffset());
        Assert.Equal(FlowOpResult.Stale, m.FireAlarm(longRetry, T0.AddMinutes(10)));
        Assert.Equal(FlowOpResult.Ok, m.FireAlarm(shortRetry, T0.AddSeconds(2)));
        Assert.Single(Dispatches(m.TakeChanges()), d => d.Step.Attempt == 2);
    }

    [Fact]
    public void Terminal_outcome_after_reset_keeps_the_real_attempt_in_history()
    {
        var (m, id) = WithActivity(a => a.RetryPolicy.MaximumAttempts = 2);
        m.RecordStepStarted(id, "p1", "w", T0, attempt: 1);
        m.FailStep(id, AppFailure(), "w", T0, attempt: 1);
        m.FireAlarm(SingleAlarm(m.TakeChanges(), a => a.StepRetry is not null), T0.AddSeconds(2));
        m.RecordStepStarted(id, "p2", "w", T0.AddSeconds(2), attempt: 2);
        m.ResetSteps(A1, false, false, TimeSpan.Zero, false, T0.AddSeconds(3));
        m.FailStep(id, new Failure { Message = "x", ApplicationFailureInfo = new ApplicationFailureInfo { NonRetryable = true } }, "w",
            T0.AddSeconds(4), attempt: 2);
        var started = m.TakeChanges().Events.Single(e => e.EventType == EventType.ActivityTaskStarted);
        Assert.Equal(2, started.ActivityTaskStartedEventAttributes.Attempt);
    }

    [Fact]
    public void Completion_by_id_starts_an_unstarted_step_on_the_servers_behalf()
    {
        var (m, id) = WithActivity();
        var result = new Payloads { Payloads_ = { new Payload { Data = Google.Protobuf.ByteString.CopyFromUtf8("dışarıdan") } } };
        Assert.Equal(FlowOpResult.Stale, m.CompleteStep(id, result, "client", T0.AddSeconds(1), attempt: 1)); // jetonla: başlamadı
        Assert.Equal(FlowOpResult.Ok, m.CompleteStep(id, result, "client", T0.AddSeconds(1), attempt: 1, forceStart: true));
        var events = m.TakeChanges().Events;
        var started = events.Single(e => e.EventType == EventType.ActivityTaskStarted).ActivityTaskStartedEventAttributes;
        var completed = events.Single(e => e.EventType == EventType.ActivityTaskCompleted).ActivityTaskCompletedEventAttributes;
        Assert.Equal(("client", "", 1), (started.Identity, started.RequestId, started.Attempt));
        Assert.Equal(result, completed.Result);
        Assert.Empty(m.Steps);
        Assert.Equal(FlowOpResult.Stale, m.RecordStepStarted(id, "p1", "w", T0.AddSeconds(2), attempt: 1)); // bekleyen dağıtım bayat
    }

    [Fact]
    public void Completion_by_id_completes_a_step_waiting_for_its_retry()
    {
        var (m, id) = WithActivity();
        m.RecordStepStarted(id, "p1", "w", T0, attempt: 1);
        Assert.Equal(FlowOpResult.Ok, m.FailStep(id, AppFailure(), "w", T0.AddSeconds(1), attempt: 1));
        var retry = SingleAlarm(m.TakeChanges(), a => a.StepRetry is not null);
        Assert.NotNull(m.Steps[id].RetryAt);

        Assert.Equal(FlowOpResult.Ok, m.CompleteStep(id, null, "client", T0.AddSeconds(2), attempt: m.Steps[id].Attempt, forceStart: true));
        var events = m.TakeChanges().Events;
        Assert.Equal([EventType.ActivityTaskStarted, EventType.ActivityTaskCompleted], events.Take(2).Select(e => e.EventType));
        Assert.Equal(2, events[0].ActivityTaskStartedEventAttributes.Attempt);
        Assert.Equal(0, m.Info.WaitReasons & (int)WaitReason.RetryBackoff); // geri çekilme sayacı da bırakıldı
        Assert.Equal(FlowOpResult.Stale, m.FireAlarm(retry, T0.AddSeconds(3))); // geri çekilme alarmı bayat: iş yok
        Assert.Empty(Dispatches(m.TakeChanges()));
    }
}
