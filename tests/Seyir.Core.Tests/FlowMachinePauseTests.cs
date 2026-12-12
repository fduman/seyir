using Google.Protobuf.WellKnownTypes;
using Microsoft.Extensions.Time.Testing;
using Seyir.Core.Flows;
using Seyir.Core.Queues;
using Seyir.Core.Rules;
using Seyir.Core.Visibility;
using Seyir.Protocol.Persistence;
using Temporalio.Api.Command.V1;
using Temporalio.Api.Common.V1;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.Failure.V1;

namespace Seyir.Core.Tests;

/// <summary>
/// Workflow duraklatma (Temporal: PauseWorkflowExecution, UnpauseWorkflowExecution) ve activity kuralları (Temporal workflow
/// rule'u: activity_start + activity_pause) makine düzeyinde.
/// </summary>
public sealed class FlowMachinePauseTests
{
    private static readonly DateTimeOffset T0 = new(2026, 12, 12, 9, 0, 0, TimeSpan.Zero);
    private static readonly RealmId Realm = new(Guid.Parse("4b1d2c3e-5f60-4718-92a3-b4c5d6e7f809"));

    private static FlowMachine Start(FlowMachineLimits? limits = null)
    {
        var m = FlowMachine.Start(new FlowStartRequest(Realm, "order-1", "req-1", "OrderFlow", "orders", null, null,
            TimeSpan.FromSeconds(10), "client"), Guid.NewGuid(), Guid.NewGuid(), T0, limits);
        m.TakeChanges();
        return m;
    }

    private static long StartTurn(FlowMachine m, DateTimeOffset at, string poll = "poll-1")
    {
        Assert.Equal(FlowOpResult.Ok, m.RecordTurnStarted(m.Info.Turn.ScheduledEventId, poll, "worker", at));
        return m.Info.Turn.StartedEventId;
    }

    private static Command Activity(string id = "a1", string type = "Charge") => new()
    {
        CommandType = CommandType.ScheduleActivityTask,
        ScheduleActivityTaskCommandAttributes = new()
        {
            ActivityId = id,
            ActivityType = new ActivityType { Name = type },
            TaskQueue = new Temporalio.Api.TaskQueue.V1.TaskQueue { Name = "orders" },
            StartToCloseTimeout = Duration.FromTimeSpan(TimeSpan.FromMinutes(1)),
            ScheduleToStartTimeout = Duration.FromTimeSpan(TimeSpan.FromSeconds(30)),
            RetryPolicy = new RetryPolicy { InitialInterval = Duration.FromTimeSpan(TimeSpan.FromSeconds(2)), BackoffCoefficient = 1 },
        },
    };

    private static Command Timer() => new()
    {
        CommandType = CommandType.StartTimer,
        StartTimerCommandAttributes = new() { TimerId = "t1", StartToFireTimeout = Duration.FromTimeSpan(TimeSpan.FromSeconds(5)) },
    };

    private static IEnumerable<DispatchRecord> Dispatches(FlowChanges c) =>
        c.Tasks.Where(t => t.Kind == CellQueueKind.Dispatch).Select(t => (DispatchRecord)t.Record);

    private static IEnumerable<AlarmRecord> Alarms(FlowChanges c) =>
        c.Tasks.Where(t => t.Kind == CellQueueKind.Alarm).Select(t => (AlarmRecord)t.Record);

    /// <summary>İlk turn'ü verilen komutlarla bitirir; değişiklikleri döner.</summary>
    private static FlowChanges Complete(FlowMachine m, DateTimeOffset at, params Command[] commands)
    {
        long started = StartTurn(m, at);
        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(started, new TurnCompletion(commands, "worker"), at));
        return m.TakeChanges();
    }

    [Fact]
    public void Unpause_dispatches_an_unstarted_turn_left_by_a_run_paused_with_the_previous_version()
    {
        var m = Start();
        long scheduled = m.Info.Turn.ScheduledEventId;
        // Önceki sürüm duraklatmada başlamamış turn'ü bırakıp yalnızca dağıtımı durduruyordu.
        m.Info.Pause = new FlowPause { PausedTime = Timestamp.FromDateTimeOffset(T0), Identity = "op", Reason = "", RequestId = "p-0" };

        Assert.Equal(FlowOpResult.Ok, m.UnpauseWorkflow("op", "", "u-1", T0.AddSeconds(1)));
        var changes = m.TakeChanges();
        Assert.Equal([EventType.WorkflowExecutionUnpaused], changes.Events.Select(e => e.EventType));
        Assert.Contains(Dispatches(changes), d => d.Turn is { } t && t.ScheduledEventId == scheduled);
        Assert.Equal(scheduled, m.Info.Turn.ScheduledEventId);
    }

    [Fact]
    public void Pause_writes_an_event_and_no_new_turn_is_scheduled_until_unpause()
    {
        var m = Start();
        Complete(m, T0, Timer());

        Assert.Equal(FlowOpResult.Ok, m.PauseWorkflow("op", "bakım", "p-1", T0.AddSeconds(1)));
        var paused = m.TakeChanges();
        var e = Assert.Single(paused.Events);
        Assert.Equal(EventType.WorkflowExecutionPaused, e.EventType);
        Assert.True(e.WorkerMayIgnore);
        Assert.Equal(("op", "bakım", "p-1"), (e.WorkflowExecutionPausedEventAttributes.Identity, e.WorkflowExecutionPausedEventAttributes.Reason,
            e.WorkflowExecutionPausedEventAttributes.RequestId));
        Assert.True(m.IsPaused);
        Assert.True(m.IsRunning); // iç durum çalışıyor
        Assert.Equal(WorkflowExecutionStatus.Paused, FlowExecutionInfo.Of(m).Status);
        Assert.Equal("bakım", FlowMachine.PauseInfoOf(m.Info)!.Reason);
        Assert.True(m.CurrentWaitReasons.HasFlag(WaitReason.Paused));

        // Aynı istek işlemsiz, başka istek reddedilir (Temporal: "workflow is already paused.").
        Assert.Equal(FlowOpResult.Ok, m.PauseWorkflow("op", "bakım", "p-1", T0.AddSeconds(2)));
        Assert.Equal(FlowOpResult.Stale, m.PauseWorkflow("op", "bakım", "p-2", T0.AddSeconds(2)));
        Assert.Empty(m.TakeChanges().Events);

        // Signal ve timer geçmişe yazılır, turn açılmaz.
        Assert.Equal(FlowOpResult.Ok, m.Signal("go", null, null, "client", "s-1", T0.AddSeconds(3)));
        var signaled = m.TakeChanges();
        Assert.Contains(signaled.Events, x => x.EventType == EventType.WorkflowExecutionSignaled);
        Assert.Empty(Dispatches(signaled));
        Assert.Null(m.Info.Turn);
        Assert.Equal(FlowOpResult.Ok, m.FireAlarm(new AlarmRecord
        {
            RealmId = m.Info.RealmId, FlowId = m.Info.FlowId, RunId = m.Info.RunId,
            Timer = new UserTimer { TimerId = "t1", StartedEventId = m.Alarms["t1"].StartedEventId },
        }, T0.AddSeconds(6)));
        var fired = m.TakeChanges();
        Assert.Contains(fired.Events, x => x.EventType == EventType.TimerFired);
        Assert.DoesNotContain(fired.Events, x => x.EventType == EventType.WorkflowTaskScheduled);
        Assert.Empty(Dispatches(fired));
        Assert.Null(m.Info.Turn);

        Assert.Equal(FlowOpResult.Ok, m.UnpauseWorkflow("op", "bitti", "u-1", T0.AddSeconds(7)));
        var unpaused = m.TakeChanges();
        Assert.Equal([EventType.WorkflowExecutionUnpaused, EventType.WorkflowTaskScheduled], unpaused.Events.Select(x => x.EventType));
        Assert.Single(Dispatches(unpaused), d => d.Turn is not null);
        Assert.False(m.IsPaused);
        Assert.Equal(WorkflowExecutionStatus.Running, FlowExecutionInfo.Of(m).Status);
        Assert.Equal(FlowOpResult.Stale, m.UnpauseWorkflow("op", "", "u-2", T0.AddSeconds(8))); // "workflow is not paused."
    }

    [Fact]
    public void A_turn_in_flight_completes_but_no_follow_up_turn_or_activity_dispatch_happens_while_paused()
    {
        var m = Start();
        long started = StartTurn(m, T0);
        Assert.Equal(FlowOpResult.Ok, m.PauseWorkflow("op", "", "", T0.AddSeconds(1)));
        var paused = m.TakeChanges();
        Assert.DoesNotContain(paused.Events, x => x.EventType == EventType.WorkflowExecutionPaused); // turn çalışırken gelen kutusunda (Temporal: bufferable)

        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(started, new TurnCompletion([Activity()], "worker") { EagerActivities = true }, T0.AddSeconds(2)));
        var completed = m.TakeChanges();
        Assert.Contains(completed.Events, x => x.EventType == EventType.WorkflowExecutionPaused);
        Assert.Contains(completed.Events, x => x.EventType == EventType.ActivityTaskScheduled);
        Assert.Null(m.Info.Turn); // gelen kutusundaki olay yeni turn açmadı
        Assert.Empty(Dispatches(completed));
        Assert.Empty(m.LastEagerSteps);
        long step = m.Steps.Keys.Single();
        Assert.Equal(FlowOpResult.Stale, m.RecordStepStarted(step, "p", "w", T0.AddSeconds(3), attempt: 1));

        Assert.Equal(FlowOpResult.Ok, m.UnpauseWorkflow("op", "", "", T0.AddSeconds(4)));
        var unpaused = m.TakeChanges();
        Assert.Single(Dispatches(unpaused), d => d.Step?.ScheduledEventId == step);
        Assert.Single(Dispatches(unpaused), d => d.Turn is not null);
        Assert.Equal(FlowOpResult.Ok, m.RecordStepStarted(step, "p", "w", T0.AddSeconds(5), attempt: 1));
    }

    [Fact]
    public void A_scheduled_turn_fails_with_cause_39_before_the_paused_event_and_unpause_schedules_a_fresh_turn()
    {
        var m = Start();
        long scheduled = m.Info.Turn.ScheduledEventId;
        Assert.Equal(FlowOpResult.Ok, m.PauseWorkflow("op", "", "", T0.AddSeconds(1)));
        var paused = m.TakeChanges();
        // Temporal 1.32: 2 Scheduled, 3 WorkflowTaskFailed (neden 39, history-service), 4 Paused.
        Assert.Equal([EventType.WorkflowTaskFailed, EventType.WorkflowExecutionPaused], paused.Events.Select(x => x.EventType));
        var failed = paused.Events[0].WorkflowTaskFailedEventAttributes;
        Assert.Equal((scheduled, 0L, WorkflowTaskFailedCause.WorkflowPauseRequestedBeforeTaskStarted, "history-service"),
            (failed.ScheduledEventId, failed.StartedEventId, failed.Cause, failed.Identity));
        Assert.Null(m.Info.Turn);
        Assert.Empty(Dispatches(paused));
        Assert.Equal(FlowOpResult.Stale, m.RecordTurnStarted(scheduled, "poll", "worker", T0.AddSeconds(2))); // kuyruktaki görev bayat

        Assert.Equal(FlowOpResult.Ok, m.UnpauseWorkflow("op", "", "", T0.AddSeconds(3)));
        var unpaused = m.TakeChanges();
        Assert.Equal([EventType.WorkflowExecutionUnpaused, EventType.WorkflowTaskScheduled], unpaused.Events.Select(x => x.EventType));
        Assert.Equal(1, unpaused.Events[1].WorkflowTaskScheduledEventAttributes.Attempt);
        Assert.Single(Dispatches(unpaused), d => d.Turn?.ScheduledEventId == m.Info.Turn!.ScheduledEventId);
        StartTurn(m, T0.AddSeconds(4));
    }

    [Fact]
    public void A_retrying_sticky_turn_fails_on_pause_clears_sticky_and_restarts_at_attempt_one()
    {
        var m = Start();
        long started = StartTurn(m, T0);
        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(started, new TurnCompletion([Timer()], "worker") { StickyQueue = "sticky-1",
            StickyScheduleToStart = TimeSpan.FromSeconds(5) }, T0));
        m.TakeChanges();
        Assert.Equal(FlowOpResult.Ok, m.Signal("go", null, null, "client", "s-1", T0.AddSeconds(1)));
        m.TakeChanges();
        Assert.True(m.Info.Turn.Sticky);
        long scheduled = m.Info.Turn.ScheduledEventId;

        Assert.Equal(FlowOpResult.Ok, m.PauseWorkflow("op", "neden", "", T0.AddSeconds(2)));
        var paused = m.TakeChanges();
        Assert.Equal([EventType.WorkflowTaskFailed, EventType.WorkflowExecutionPaused], paused.Events.Select(x => x.EventType));
        Assert.Equal(scheduled, paused.Events[0].WorkflowTaskFailedEventAttributes.ScheduledEventId);
        Assert.Equal("", m.Info.StickyTaskQueue); // Temporal: failWorkflowTask sticky'yi kapatır
        // Sticky ScheduleToStart alarmı turn'ü bulamaz.
        Assert.Equal(FlowOpResult.Stale, m.FireAlarm(new AlarmRecord
        {
            RealmId = m.Info.RealmId, FlowId = m.Info.FlowId, RunId = m.Info.RunId,
            TurnTimeout = new TurnTimeout { ScheduledEventId = scheduled, Attempt = 1, TimeoutType = (int)TimeoutType.ScheduleToStart },
        }, T0.AddSeconds(8)));

        m.UnpauseWorkflow("op", "", "", T0.AddSeconds(9));
        var unpaused = m.TakeChanges();
        var next = unpaused.Events.Single(x => x.EventType == EventType.WorkflowTaskScheduled).WorkflowTaskScheduledEventAttributes;
        Assert.Equal((1, "orders", TaskQueueKind.Normal), (next.Attempt, next.TaskQueue.Name, next.TaskQueue.Kind));
    }

    [Fact]
    public void A_turn_waiting_in_retry_backoff_fails_on_pause_and_its_retry_alarm_goes_stale()
    {
        var m = Start();
        for (int i = 0; i < 2; i++)
        {
            long started = StartTurn(m, T0, "poll-" + i);
            Assert.Equal(FlowOpResult.Ok, m.FailTurnByRunner(started, WorkflowTaskFailedCause.WorkflowWorkerUnhandledFailure,
                new Failure { Message = "boom" }, "worker", T0));
        }
        var retry = Alarms(m.TakeChanges()).Single(a => a.TurnRetry is not null);
        Assert.NotNull(m.Info.Turn.RetryAt);
        Assert.Equal(3, m.Info.Turn.Attempt);

        m.PauseWorkflow("op", "", "", T0.AddSeconds(1));
        var paused = m.TakeChanges();
        Assert.Equal([EventType.WorkflowTaskFailed, EventType.WorkflowExecutionPaused], paused.Events.Select(x => x.EventType));
        Assert.Equal(FlowOpResult.Stale, m.FireAlarm(retry, T0.AddSeconds(5)));

        m.UnpauseWorkflow("op", "", "", T0.AddSeconds(6));
        var unpaused = m.TakeChanges();
        Assert.Equal(1, unpaused.Events.Single(x => x.EventType == EventType.WorkflowTaskScheduled).WorkflowTaskScheduledEventAttributes.Attempt);
        Assert.Single(Dispatches(unpaused), d => d.Turn is not null); // geri çekilmesiz
    }

    [Fact]
    public void A_speculative_turn_that_has_not_started_is_written_with_a_synthesized_start_and_failed()
    {
        var m = Start();
        Complete(m, T0);
        Assert.Equal(FlowOpResult.Ok, m.RequestTurnForUpdate(T0.AddSeconds(1)));
        Assert.True(m.HasSpeculativeTurn);
        long scheduled = m.Info.Turn.ScheduledEventId;

        Assert.Equal(FlowOpResult.Ok, m.PauseWorkflow("op", "", "", T0.AddSeconds(2)));
        var paused = m.TakeChanges();
        // Temporal 1.32: 5 Scheduled, 6 Started (zaman 0, history-service, emptyUuid), 7 Failed (39), 8 Paused.
        Assert.Equal([EventType.WorkflowTaskScheduled, EventType.WorkflowTaskStarted, EventType.WorkflowTaskFailed, EventType.WorkflowExecutionPaused],
            paused.Events.Select(x => x.EventType));
        Assert.Equal(scheduled, paused.Events[0].EventId);
        var started = paused.Events[1];
        Assert.Equal((DateTimeOffset.UnixEpoch, scheduled, "history-service", "emptyUuid"),
            (started.EventTime.ToDateTimeOffset(), started.WorkflowTaskStartedEventAttributes.ScheduledEventId,
                started.WorkflowTaskStartedEventAttributes.Identity, started.WorkflowTaskStartedEventAttributes.RequestId));
        var failed = paused.Events[2].WorkflowTaskFailedEventAttributes;
        Assert.Equal((scheduled, started.EventId, WorkflowTaskFailedCause.WorkflowPauseRequestedBeforeTaskStarted),
            (failed.ScheduledEventId, failed.StartedEventId, failed.Cause));
        Assert.False(m.HasSpeculativeTurn);
        Assert.Null(m.Info.Turn);
        Assert.Empty(Dispatches(paused));
        Assert.Equal(FlowOpResult.Stale, m.RecordTurnStarted(scheduled, "poll", "worker", T0.AddSeconds(3)));

        m.UnpauseWorkflow("op", "", "", T0.AddSeconds(4));
        Assert.Equal([EventType.WorkflowExecutionUnpaused, EventType.WorkflowTaskScheduled], m.TakeChanges().Events.Select(x => x.EventType));
    }

    private static bool CatalogTouched(FlowChanges c) => c.Tasks.Any(t => t.Kind == CellQueueKind.Catalog);

    private static List<string>? PauseInfo(FlowMachine m) =>
        m.Info.SearchAttributes?.IndexedFields.TryGetValue("TemporalPauseInfo", out var p) == true
            ? System.Text.Json.JsonSerializer.Deserialize<List<string>>(p.Data.ToStringUtf8())
            : null;

    [Fact]
    public void TemporalPauseInfo_lists_the_paused_workflow_its_reason_and_paused_activity_types()
    {
        var m = Start();
        Complete(m, T0, Activity("a1", "Charge"), Activity("a2", "Ship"), Activity("a3", "Charge"));
        Assert.Null(PauseInfo(m));

        Assert.Equal(FlowOpResult.Ok, m.PauseSteps(new StepSelector(ActivityType: "Ship"), "op", "", T0.AddSeconds(1)));
        var stepPaused = m.TakeChanges();
        Assert.Equal(["property:activityType=Ship"], PauseInfo(m));
        Assert.True(CatalogTouched(stepPaused));
        var payload = m.Info.SearchAttributes.IndexedFields["TemporalPauseInfo"];
        Assert.Equal(("json/plain", "KeywordList"), (payload.Metadata["encoding"].ToStringUtf8(), payload.Metadata["type"].ToStringUtf8()));

        m.PauseSteps(new StepSelector(ActivityType: "Charge"), "op", "", T0.AddSeconds(2));
        m.PauseWorkflow("op", "bakım", "", T0.AddSeconds(3));
        var paused = m.TakeChanges();
        Assert.Equal(["Workflow:order-1", "Reason:bakım", "property:activityType=Charge", "property:activityType=Ship"], PauseInfo(m));
        Assert.True(CatalogTouched(paused));
        using (var json = System.Text.Json.JsonDocument.Parse(CatalogEntries.Of(m, 1, SearchAttributeSchema.Empty).SearchAttributes!))
        {
            Assert.Equal(PauseInfo(m), json.RootElement.GetProperty("TemporalPauseInfo").EnumerateArray().Select(e => e.GetString()));
        }

        m.UnpauseWorkflow("op", "", "", T0.AddSeconds(4));
        m.TakeChanges();
        Assert.Equal(["property:activityType=Charge", "property:activityType=Ship"], PauseInfo(m));

        m.UnpauseSteps(new StepSelector(ActivityType: "Charge"), false, false, TimeSpan.Zero, T0.AddSeconds(5));
        Assert.Equal(["property:activityType=Ship"], PauseInfo(m));
        m.UnpauseSteps(new StepSelector(All: true), false, false, TimeSpan.Zero, T0.AddSeconds(6));
        Assert.Null(m.Info.SearchAttributes); // boş liste: attribute kaldırılır
        Assert.True(CatalogTouched(m.TakeChanges()));

        // Değişmeyen değer görünürlüğü yeniden yazmaz.
        m.PauseWorkflow("op", "", "", T0.AddSeconds(7));
        Assert.Equal(["Workflow:order-1"], PauseInfo(m)); // boş gerekçe yazılmaz
        m.TakeChanges();
        m.PauseSteps(new StepSelector(ActivityType: "Nothing"), "op", "", T0.AddSeconds(8));
        Assert.False(CatalogTouched(m.TakeChanges()));
    }

    [Fact]
    public void TemporalPauseInfo_drops_an_activity_type_when_its_paused_activity_leaves()
    {
        var m = Start();
        Complete(m, T0, Activity("a1", "Charge"));
        long step = m.Steps.Keys.Single();
        Assert.Equal(FlowOpResult.Ok, m.RecordStepStarted(step, "p1", "w", T0.AddSeconds(1), attempt: 1));
        m.PauseSteps(new StepSelector(ActivityType: "Charge"), "op", "", T0.AddSeconds(2));
        Assert.Equal(["property:activityType=Charge"], PauseInfo(m));
        m.TakeChanges();
        // Duraklatılmış ama çalışan deneme biter (Temporal'da değer bayat kalır, burada düşer).
        Assert.Equal(FlowOpResult.Ok, m.CompleteStep(step, null, "w", T0.AddSeconds(3), attempt: 1));
        Assert.Null(PauseInfo(m));
        Assert.True(CatalogTouched(m.TakeChanges()));
    }

    [Fact]
    public void Activity_rule_pause_is_reflected_in_TemporalPauseInfo()
    {
        var (limits, _) = WithActivityRule("ActivityType = 'Charge'");
        var m = Start(limits);
        Complete(m, T0, Activity("a1", "Charge"));
        Assert.Null(PauseInfo(m));
        Assert.Equal(FlowOpResult.Ok, m.RecordStepStarted(m.Steps.Keys.Single(), "p1", "w", T0.AddSeconds(1), attempt: 1));
        Assert.Equal(["property:activityType=Charge"], PauseInfo(m));
        Assert.True(CatalogTouched(m.TakeChanges()));
    }

    [Fact]
    public void Closed_workflow_cannot_be_paused_or_unpaused()
    {
        var m = Start();
        Complete(m, T0);
        m.PauseWorkflow("op", "", "", T0.AddSeconds(1));
        Assert.Equal(FlowOpResult.Ok, m.Terminate("bitti", null, "op", T0.AddSeconds(2))); // duraklatılmış workflow sonlandırılabilir
        Assert.Equal(FlowOpResult.Closed, m.PauseWorkflow("op", "", "", T0.AddSeconds(3)));
        Assert.Equal(FlowOpResult.Closed, m.UnpauseWorkflow("op", "", "", T0.AddSeconds(3)));
        Assert.Equal(WorkflowExecutionStatus.Terminated, FlowExecutionInfo.Of(m).Status);
    }

    [Fact]
    public void Activity_failing_while_paused_is_not_dispatched_until_unpause()
    {
        var m = Start();
        Complete(m, T0, Activity());
        long step = m.Steps.Keys.Single();
        Assert.Equal(FlowOpResult.Ok, m.RecordStepStarted(step, "p1", "w", T0.AddSeconds(1), attempt: 1));
        m.PauseWorkflow("op", "", "", T0.AddSeconds(2));
        m.TakeChanges();
        // Çalışan deneme sürer; heartbeat duraklatma bildirmez (Temporal: activity_paused yalnızca activity düzeyinde).
        Assert.Equal(FlowOpResult.Ok, m.RecordStepHeartbeat(step, null, T0.AddSeconds(3), out var signal, attempt: 1));
        Assert.False(signal.Paused);
        Assert.Equal(FlowOpResult.Ok, m.FailStep(step, new Failure { Message = "boom", ApplicationFailureInfo = new() }, "w", T0.AddSeconds(4), attempt: 1));
        var retry = Alarms(m.TakeChanges()).Single(a => a.StepRetry is not null);
        Assert.Equal(FlowOpResult.Ok, m.FireAlarm(retry, T0.AddSeconds(6)));
        Assert.Empty(Dispatches(m.TakeChanges()));

        m.UnpauseWorkflow("op", "", "", T0.AddSeconds(7));
        Assert.Single(Dispatches(m.TakeChanges()), d => d.Step?.ScheduledEventId == step && d.Step.Attempt == 2);
    }

    [Fact]
    public void Only_a_running_run_is_shown_as_paused()
    {
        var info = new FlowInfo { Pause = new FlowPause { Identity = "op" }, Status = (int)WorkflowExecutionStatus.Running };
        Assert.Equal(WorkflowExecutionStatus.Paused, FlowExecutionInfo.Of(info, 1).Status);
        info.Status = (int)WorkflowExecutionStatus.Terminated;
        Assert.Equal(WorkflowExecutionStatus.Terminated, FlowExecutionInfo.Of(info, 1).Status); // kapanmış run duraklatılmış görünmez
    }

    // ------------------------------------------------------------------ activity kuralları

    private static (FlowMachineLimits Limits, FakeTimeProvider Time) WithActivityRule(string predicate, string query = "WorkflowType = 'OrderFlow'")
    {
        var time = new FakeTimeProvider(T0);
        var book = new WorkflowRuleBook(time);
        book.Apply(new WorkflowRuleSet
        {
            Version = 1,
            Rules =
            {
                new WorkflowRule
                {
                    Id = "pause-charges", RealmId = Realm.ToString(), Query = query, ActivityPause = true, ActivityPredicate = predicate,
                    CreatedAt = Timestamp.FromDateTimeOffset(T0), CreatedBy = "ops", Reason = "ödeme sağlayıcısı arızalı",
                },
            },
        });
        return (FlowMachineLimits.Default with { Rules = book }, time);
    }

    [Fact]
    public void Activity_rule_pauses_a_matching_activity_when_it_is_about_to_start()
    {
        var (limits, _) = WithActivityRule("ActivityType = 'Charge'");
        var m = Start(limits);
        Complete(m, T0, Activity("a1", "Charge"), Activity("a2", "Ship"));
        var charge = m.Steps.Values.Single(s => s.ActivityId == "a1");
        var ship = m.Steps.Values.Single(s => s.ActivityId == "a2");

        // Duraklatma yazılsın diye Ok döner; step başlamaz (lane'in görevi düşer).
        Assert.Equal(FlowOpResult.Ok, m.RecordStepStarted(charge.ScheduledEventId, "p1", "w", T0.AddSeconds(1), attempt: 1));
        Assert.Null(charge.StartedTime);
        Assert.True(charge.Paused);
        Assert.Equal(("pause-charges", "ops", "ödeme sağlayıcısı arızalı"),
            (charge.PauseInfo.Rule.RuleId, charge.PauseInfo.Rule.Identity, charge.PauseInfo.Rule.Reason));
        Assert.Empty(m.TakeChanges().Events); // olay yazılmaz (Temporal ile aynı)
        Assert.Equal(FlowOpResult.Ok, m.RecordStepStarted(ship.ScheduledEventId, "p2", "w", T0.AddSeconds(1), attempt: 1));
        Assert.False(ship.Paused);

        // Elle sürdürülse de (UnpauseActivity) kural durdukça ilk deneme her başlamada yeniden duraklatılır (Temporal:
        // RecordActivityTaskStarted attempt ≤ 1'de kuralı her seferinde değerlendirir); kural silinmelidir.
        Assert.Equal(FlowOpResult.Ok, m.UnpauseSteps(new StepSelector(ActivityId: "a1"), false, false, TimeSpan.Zero, T0.AddSeconds(2)));
        m.TakeChanges();
        Assert.Equal(FlowOpResult.Ok, m.RecordStepStarted(charge.ScheduledEventId, "p3", "w", T0.AddSeconds(3), attempt: 1));
        Assert.Null(charge.StartedTime);
        Assert.True(charge.Paused);
    }

    [Fact]
    public void Activity_rule_is_evaluated_when_a_failed_attempt_is_retried()
    {
        var (limits, _) = WithActivityRule("ActivityType = 'Charge' AND Attempts >= 2");
        var m = Start(limits);
        Complete(m, T0, Activity());
        long step = m.Steps.Keys.Single();
        Assert.Equal(FlowOpResult.Ok, m.RecordStepStarted(step, "p1", "w", T0.AddSeconds(1), attempt: 1)); // 1. denemeye uymaz
        Assert.Equal(FlowOpResult.Ok, m.FailStep(step, new Failure { Message = "boom", ApplicationFailureInfo = new() }, "w", T0.AddSeconds(2), attempt: 1));
        Assert.False(m.Steps[step].Paused); // başarısız deneme 1. denemeydi (Temporal: Attempts artmadan değerlendirilir)
        var retry = Alarms(m.TakeChanges()).Single(a => a.StepRetry is not null);
        Assert.Equal(FlowOpResult.Ok, m.FireAlarm(retry, T0.AddSeconds(4)));
        Assert.True(m.Steps[step].Paused); // geri çekilme bitti: 2. deneme kurala uydu
        Assert.Empty(Dispatches(m.TakeChanges()));
    }

    [Fact]
    public void Activity_rule_pauses_instead_of_failing_when_retries_are_exhausted()
    {
        // Temporal (RetryActivity): kural deneme hakkı denetiminden önce değerlendirilir; uyan activity başarısız olmaz.
        var (limits, _) = WithActivityRule("ActivityState = 'Started'");
        var m = Start(limits);
        var last = Activity();
        last.ScheduleActivityTaskCommandAttributes.RetryPolicy.MaximumAttempts = 1;
        Complete(m, T0, last);
        long step = m.Steps.Keys.Single();
        Assert.Equal(FlowOpResult.Ok, m.RecordStepStarted(step, "p1", "w", T0.AddSeconds(1), attempt: 1));
        Assert.Equal(FlowOpResult.Ok, m.FailStep(step, new Failure { Message = "boom", ApplicationFailureInfo = new() }, "w", T0.AddSeconds(2), attempt: 1));
        var changes = m.TakeChanges();
        Assert.DoesNotContain(changes.Events, e => e.EventType == EventType.ActivityTaskFailed);
        Assert.True(m.Steps[step].Paused);
        Assert.Equal(2, m.Steps[step].Attempt); // Temporal: Attempt++
        Assert.Equal("pause-charges", m.Steps[step].PauseInfo.Rule.RuleId);
        foreach (var alarm in Alarms(changes).Where(a => a.StepRetry is not null))
        {
            m.FireAlarm(alarm, T0.AddSeconds(3));
        }
        Assert.Empty(Dispatches(m.TakeChanges())); // duraklatma kalkana kadar dağıtılmaz
    }

    [Fact]
    public void Backoff_interval_is_the_wait_before_the_retried_attempt()
    {
        // Temporal: BackoffInterval = denemenin zamanlandığı an − önceki denemenin bittiği an; geri çekilme zamanlayıcısında
        // 2. deneme dağıtılmadan önce uyar.
        var (limits, _) = WithActivityRule("BackoffInterval >= 2");
        var m = Start(limits);
        Complete(m, T0, Activity()); // ilk aralık 2 sn
        long step = m.Steps.Keys.Single();
        Assert.Equal(FlowOpResult.Ok, m.RecordStepStarted(step, "p1", "w", T0.AddSeconds(1), attempt: 1));
        Assert.Equal(FlowOpResult.Ok, m.FailStep(step, new Failure { Message = "boom", ApplicationFailureInfo = new() }, "w", T0.AddSeconds(2), attempt: 1));
        Assert.False(m.Steps[step].Paused); // 1. denemenin geri çekilmesi yok
        var retry = Alarms(m.TakeChanges()).Single(a => a.StepRetry is not null);
        Assert.Equal(FlowOpResult.Ok, m.FireAlarm(retry, T0.AddSeconds(4)));
        Assert.True(m.Steps[step].Paused);
        Assert.Empty(Dispatches(m.TakeChanges()));
    }

    [Fact]
    public void A_workflow_task_heartbeat_is_rejected_while_paused()
    {
        var m = Start();
        long started = StartTurn(m, T0);
        Assert.Equal(FlowOpResult.Ok, m.PauseWorkflow("op", "", "", T0.AddSeconds(1)));
        m.TakeChanges();
        // Temporal: "Workflow is paused and force create new workflow task is not allowed." (durum değişmez)
        Assert.Equal(FlowOpResult.Paused, m.CompleteTurn(started, new TurnCompletion([], "worker") { ForceNewTurn = true }, T0.AddSeconds(2)));
        Assert.Equal(started, m.Info.Turn.StartedEventId);
        Assert.True(m.TakeChanges().IsEmpty);
    }

    [Fact]
    public void Activity_schedule_to_start_keeps_running_while_the_workflow_is_paused()
    {
        var m = Start();
        long started = StartTurn(m, T0);
        Assert.Equal(FlowOpResult.Ok, m.PauseWorkflow("op", "", "", T0.AddSeconds(1)));
        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(started, new TurnCompletion([Activity()], "worker"), T0.AddSeconds(2)));
        var changes = m.TakeChanges();
        Assert.Empty(Dispatches(changes)); // görev verilmez
        var timeout = Alarms(changes).Single(a => a.StepTimeout is { TimeoutType: (int)TimeoutType.ScheduleToStart });
        Assert.Equal(FlowOpResult.Ok, m.FireAlarm(timeout, T0.AddSeconds(32))); // Temporal: workflow duraklatması zaman aşımını durdurmaz
        Assert.Contains(m.TakeChanges().Events, e => e.EventType == EventType.ActivityTaskTimedOut);
    }

    [Fact]
    public void Activity_rule_respects_the_workflow_query()
    {
        var (limits, _) = WithActivityRule("ActivityState = 'Scheduled'", "WorkflowType = 'Other'");
        var m = Start(limits);
        Complete(m, T0, Activity());
        Assert.Equal(FlowOpResult.Ok, m.RecordStepStarted(m.Steps.Keys.Single(), "p1", "w", T0, attempt: 1));
        Assert.NotNull(m.Steps.Values.Single().StartedTime);
    }

    [Fact]
    public void Expired_activity_rule_does_not_pause()
    {
        var time = new FakeTimeProvider(T0);
        var book = new WorkflowRuleBook(time);
        book.Apply(new WorkflowRuleSet
        {
            Version = 1,
            Rules =
            {
                new WorkflowRule
                {
                    Id = "short", RealmId = Realm.ToString(), ActivityPause = true, ActivityPredicate = "ActivityState = 'Scheduled'", CreatedAt = Timestamp.FromDateTimeOffset(T0),
                    ExpiresAt = Timestamp.FromDateTimeOffset(T0.AddMinutes(1)),
                },
            },
        });
        var m = Start(FlowMachineLimits.Default with { Rules = book });
        Complete(m, T0, Activity("a1"), Activity("a2"));
        var steps = m.Steps.Keys.Order().ToArray();
        Assert.Equal(FlowOpResult.Ok, m.RecordStepStarted(steps[0], "p1", "w", T0, attempt: 1));
        Assert.True(m.Steps[steps[0]].Paused); // boş sorgu: bütün workflow'lar
        time.Advance(TimeSpan.FromMinutes(2));
        Assert.Equal(FlowOpResult.Ok, m.RecordStepStarted(steps[1], "p2", "w", time.GetUtcNow(), attempt: 1));
        Assert.NotNull(m.Steps[steps[1]].StartedTime);
    }

    [Fact]
    public void Trigger_pauses_the_pending_activities_that_match()
    {
        var m = Start();
        Complete(m, T0, Activity("a1", "Charge"), Activity("a2", "Ship"));
        var a1 = m.Steps.Values.Single(s => s.ActivityId == "a1").ScheduledEventId;
        Assert.Equal(FlowOpResult.Ok, m.RecordStepStarted(a1, "p1", "w", T0, attempt: 1));
        var rule = WorkflowRuleBook.ToActivityRule(new WorkflowRule
        {
            Id = "once", RealmId = Realm.ToString(), ActivityPause = true, ActivityPredicate = "ActivityState = 'Started'",
            CreatedAt = Timestamp.FromDateTimeOffset(T0), CreatedBy = "ops",
        });
        Assert.Equal(FlowOpResult.Ok, m.TriggerActivityRule(rule, T0.AddSeconds(1), out bool applied));
        Assert.True(applied);
        Assert.True(m.Steps[a1].Paused);
        Assert.False(m.Steps.Values.Single(s => s.ActivityId == "a2").Paused);
        Assert.Equal(FlowOpResult.Ok, m.RecordStepHeartbeat(a1, null, T0.AddSeconds(2), out var signal, attempt: 1));
        Assert.True(signal.Paused); // çalışan denemeye bildirilir

        Assert.Equal(FlowOpResult.Ok, m.TriggerActivityRule(rule, T0.AddSeconds(3), out applied));
        Assert.False(applied); // zaten duraklatılmış
    }

    [Theory]
    [InlineData("ActivityType = 'Charge'", true)]
    [InlineData("ActivityType != 'Charge'", false)]
    [InlineData("ActivityId STARTS_WITH 'pay-'", true)]
    [InlineData("ActivityId NOT STARTS_WITH 'pay-'", false)]
    [InlineData("TaskQueue = 'orders' AND (Attempts > 2 OR ActivityState = 'Started')", true)]
    [InlineData("ActivityAttempt BETWEEN 3 AND 5", true)]
    [InlineData("ActivityStatus = 'Scheduled'", false)]
    [InlineData("BackoffInterval >= 10", true)]
    [InlineData("BackoffInterval < 10", false)]
    [InlineData("", false)] // Temporal: boş koşul hiçbir activity'ye uymaz
    [InlineData("  ", false)]
    public void Activity_predicates_follow_Temporal_fields(string predicate, bool expected)
    {
        var subject = new ActivitySubject("pay-1", "Charge", "orders", "Started", 3, TimeSpan.FromSeconds(12));
        Assert.Equal(expected, ActivityRuleMatcher.Compile(predicate)(subject));
    }

    [Theory]
    [InlineData("LastFailure = 'x'")]
    [InlineData("ActivityState = 'Running'")]
    [InlineData("Attempts = 'many'")]
    [InlineData("ActivityType > 'a'")]
    [InlineData("ActivityType = ")]
    public void Unsupported_activity_predicates_are_rejected(string predicate) =>
        Assert.Throws<VisibilityQueryException>(() => ActivityRuleMatcher.Compile(predicate));

    [Fact]
    public void Backoff_interval_does_not_match_the_first_attempt() =>
        Assert.False(ActivityRuleMatcher.Compile("BackoffInterval >= 0")(new ActivitySubject("a", "T", "q", "Scheduled", 1, TimeSpan.FromSeconds(5))));
}
