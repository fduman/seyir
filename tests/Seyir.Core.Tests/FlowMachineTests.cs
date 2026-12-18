using Google.Protobuf;
using Google.Protobuf.WellKnownTypes;
using Seyir.Core.Cells;
using Seyir.Core.Flows;
using Seyir.Core.Ports;
using Seyir.Core.Queues;
using Seyir.Protocol.Persistence;
using Temporalio.Api.Command.V1;
using Temporalio.Api.Common.V1;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.Failure.V1;
using Temporalio.Api.History.V1;
using Temporalio.Api.Sdk.V1;

namespace Seyir.Core.Tests;

/// <summary>Durum makinesinin olay ve task üretimi. Saf: I/O yok, saat dışarıdan verilir.</summary>
public sealed class FlowMachineTests
{
    private static readonly DateTimeOffset T0 = new(2026, 11, 28, 9, 0, 0, TimeSpan.Zero);
    private static readonly RealmId Realm = new(Guid.Parse("8c6b1e0e-3d1a-4b3f-9a52-0d8a2f1f7c11"));

    private static FlowStartRequest Request(TimeSpan? runTimeout = null) =>
        new(Realm, "order-1", "req-1", "OrderFlow", "orders", Input: null, runTimeout, TurnTimeout: TimeSpan.FromSeconds(10), Identity: "client");

    private static FlowMachine Started(TimeSpan? runTimeout = null)
    {
        var m = FlowMachine.Start(Request(runTimeout), Guid.NewGuid(), Guid.NewGuid(), T0);
        m.TakeChanges();
        return m;
    }

    /// <summary>İlk turn'ü başlatır; started event ID'sini döner.</summary>
    private static long StartTurn(FlowMachine m, string requestId = "poll-1")
    {
        Assert.Equal(FlowOpResult.Ok, m.RecordTurnStarted(m.Info.Turn.ScheduledEventId, requestId, "worker", T0));
        return m.Info.Turn.StartedEventId;
    }

    private static Command ScheduleActivity(string id) => new()
    {
        CommandType = CommandType.ScheduleActivityTask,
        ScheduleActivityTaskCommandAttributes = new ScheduleActivityTaskCommandAttributes
        {
            ActivityId = id,
            ActivityType = new ActivityType { Name = "Charge" },
            StartToCloseTimeout = Duration.FromTimeSpan(TimeSpan.FromMinutes(1)),
        },
    };

    private static Command StartTimer(string id, int seconds = 30) => new()
    {
        CommandType = CommandType.StartTimer,
        StartTimerCommandAttributes = new StartTimerCommandAttributes { TimerId = id, StartToFireTimeout = Duration.FromTimeSpan(TimeSpan.FromSeconds(seconds)) },
    };

    private static Command CancelTimer(string id) => new()
    {
        CommandType = CommandType.CancelTimer,
        CancelTimerCommandAttributes = new CancelTimerCommandAttributes { TimerId = id },
    };

    private static Command CancelActivity(long scheduledEventId) => new()
    {
        CommandType = CommandType.RequestCancelActivityTask,
        RequestCancelActivityTaskCommandAttributes = new RequestCancelActivityTaskCommandAttributes { ScheduledEventId = scheduledEventId },
    };

    private static Command Complete() => new()
    {
        CommandType = CommandType.CompleteWorkflowExecution,
        CompleteWorkflowExecutionCommandAttributes = new CompleteWorkflowExecutionCommandAttributes(),
    };

    private static TurnCompletion Turn(params Command[] commands) => new(commands, "worker");

    private static EventType[] Types(FlowChanges c) => [.. c.Events.Select(e => e.EventType)];

    [Fact]
    public void Start_records_started_and_schedules_the_first_turn()
    {
        var m = FlowMachine.Start(Request(TimeSpan.FromHours(1)), Guid.NewGuid(), Guid.NewGuid(), T0);
        var c = m.TakeChanges();

        Assert.Equal(new[] { EventType.WorkflowExecutionStarted, EventType.WorkflowTaskScheduled }, Types(c));
        Assert.Equal(new long[] { 1, 2 }, c.Events.Select(e => e.EventId));
        Assert.Equal(3, m.NextEventId);
        Assert.Equal(2, m.Info.Turn.ScheduledEventId);
        Assert.True(m.IsRunning);

        // Run timeout alarmı + turn dispatch'i.
        Assert.Contains(c.Tasks, t => t.Kind == CellQueueKind.Alarm && t.FireAt == T0.AddHours(1) && ((AlarmRecord)t.Record).RunTimeout is not null);
        Assert.Contains(c.Tasks, t => t.Kind == CellQueueKind.Dispatch && ((DispatchRecord)t.Record).Turn.ScheduledEventId == 2);
        Assert.Equal((int)WaitReason.WorkflowTaskInLane, m.Info.WaitReasons);
    }

    [Fact]
    public void Each_persisted_change_counts_as_one_state_transition()
    {
        var m = FlowMachine.Start(Request(), Guid.NewGuid(), Guid.NewGuid(), T0);
        m.TakeChanges();
        Assert.Equal(1, m.Info.StateTransitionCount);
        Assert.Same(FlowChanges.None, m.TakeChanges()); // değişiklik yoksa sayılmaz
        Assert.Equal(1, m.Info.StateTransitionCount);
        StartTurn(m);
        m.TakeChanges();
        Assert.Equal(2, m.Info.StateTransitionCount);
        Assert.Equal(2, FlowExecutionInfo.Of(m.Info, m.NextEventId).StateTransitionCount);
    }

    [Fact]
    public void Turn_start_is_idempotent_for_the_same_poll_and_stale_for_another()
    {
        var m = Started();
        long scheduled = m.Info.Turn.ScheduledEventId;
        StartTurn(m);
        var first = m.TakeChanges();
        Assert.Equal(new[] { EventType.WorkflowTaskStarted }, Types(first));
        Assert.Contains(first.Tasks, t => t.Kind == CellQueueKind.Alarm && ((AlarmRecord)t.Record).TurnTimeout is not null);

        Assert.Equal(FlowOpResult.Ok, m.RecordTurnStarted(scheduled, "poll-1", "worker", T0));
        Assert.Equal(FlowOpResult.Stale, m.RecordTurnStarted(scheduled, "poll-2", "worker", T0));
        Assert.Equal(FlowOpResult.Stale, m.RecordTurnStarted(scheduled + 10, "poll-1", "worker", T0));
        Assert.True(m.TakeChanges().IsEmpty);
    }

    [Fact]
    public void Completing_a_turn_applies_commands_in_order()
    {
        var m = Started();
        long started = StartTurn(m);
        m.TakeChanges();

        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(started, Turn(ScheduleActivity("a1"), StartTimer("t1")), T0));
        var c = m.TakeChanges();

        Assert.Equal(new[] { EventType.WorkflowTaskCompleted, EventType.ActivityTaskScheduled, EventType.TimerStarted }, Types(c));
        long completedId = c.Events[0].EventId;
        Assert.Equal(completedId, c.Events[1].ActivityTaskScheduledEventAttributes.WorkflowTaskCompletedEventId);
        Assert.Null(m.Info.Turn);
        Assert.Single(m.Steps);
        Assert.Single(m.Alarms);
        Assert.Contains(c.Tasks, t => t.Kind == CellQueueKind.Dispatch && ((DispatchRecord)t.Record).Step is not null);
        Assert.Contains(c.Tasks, t => t.Kind == CellQueueKind.Alarm && t.FireAt == T0.AddSeconds(30));
        Assert.Equal((int)(WaitReason.ActivityInLane | WaitReason.Timer), m.Info.WaitReasons);
    }

    [Fact]
    public void Events_during_a_running_turn_are_buffered_and_flushed_after_the_commands()
    {
        var m = Started();
        long started = StartTurn(m);
        m.TakeChanges();

        Assert.Equal(FlowOpResult.Ok, m.Signal("pay", null, null, "client", "sig-1", T0));
        var buffered = m.TakeChanges();
        Assert.Empty(buffered.Events);
        Assert.Single(buffered.InboxAppend);
        Assert.Equal(0, buffered.InboxAppend[0].EventId); // ID flush sırasında verilir

        // Kayıttan yeniden yüklenmiş gibi: gelen kutusu artık kalıcı kayıtta.
        var reloaded = FlowMachine.Load(m.Info, m.NextEventId, m.Steps.Values, m.Alarms.Values, buffered.InboxAppend);
        Assert.Equal(FlowOpResult.Ok, reloaded.CompleteTurn(started, Turn(StartTimer("t1")), T0));
        var c = reloaded.TakeChanges();

        Assert.Equal(
            new[] { EventType.WorkflowTaskCompleted, EventType.TimerStarted, EventType.WorkflowExecutionSignaled, EventType.WorkflowTaskScheduled },
            Types(c));
        Assert.True(c.ClearInbox);
        Assert.Equal(Enumerable.Range((int)c.Events[0].EventId, 4).Select(i => (long)i), c.Events.Select(e => e.EventId));
        Assert.NotNull(reloaded.Info.Turn); // sinyal için yeni turn
    }

    [Fact]
    public void Step_result_writes_started_and_completed_together_with_linked_ids()
    {
        var m = Started();
        long turn = StartTurn(m);
        m.CompleteTurn(turn, Turn(ScheduleActivity("a1")), T0);
        m.TakeChanges();
        long scheduled = m.Steps.Keys.Single();

        Assert.Equal(FlowOpResult.Ok, m.RecordStepStarted(scheduled, "poll-a", "worker", T0.AddSeconds(1)));
        var startedChanges = m.TakeChanges();
        Assert.Empty(startedChanges.Events); // Temporal gibi: started, sonuçla birlikte yazılır
        Assert.Contains(scheduled, startedChanges.UpsertSteps);

        Assert.Equal(FlowOpResult.Ok, m.CompleteStep(scheduled, null, "worker", T0.AddSeconds(2)));
        var c = m.TakeChanges();

        Assert.Equal(new[] { EventType.ActivityTaskStarted, EventType.ActivityTaskCompleted, EventType.WorkflowTaskScheduled }, Types(c));
        Assert.Equal(c.Events[0].EventId, c.Events[1].ActivityTaskCompletedEventAttributes.StartedEventId);
        Assert.Equal(scheduled, c.Events[1].ActivityTaskCompletedEventAttributes.ScheduledEventId);
        Assert.Contains(scheduled, c.DeleteSteps);
        Assert.Empty(m.Steps);

        Assert.Equal(FlowOpResult.Stale, m.CompleteStep(scheduled, null, "worker", T0)); // tekrar
    }

    [Fact]
    public void Flow_with_unhandled_events_cannot_close()
    {
        var m = Started();
        long started = StartTurn(m);
        m.Signal("late", null, null, "client", "sig-1", T0);

        Assert.Equal(FlowOpResult.Rejected, m.CompleteTurn(started, Turn(Complete()), T0));
        var c = m.TakeChanges();

        Assert.True(m.IsRunning);
        Assert.Equal(WorkflowTaskFailedCause.UnhandledCommand, m.LastRejection!.Value.Cause);
        Assert.Contains(c.Events, e => e.EventType == EventType.WorkflowTaskFailed
            && e.WorkflowTaskFailedEventAttributes.Cause == WorkflowTaskFailedCause.UnhandledCommand);
        Assert.Contains(c.Events, e => e.EventType == EventType.WorkflowExecutionSignaled);
        Assert.Equal(2, m.Info.Turn.Attempt);
    }

    [Fact]
    public void Unsupported_command_is_rejected_as_feature_disabled_with_a_clear_message()
    {
        var m = Started();
        long started = StartTurn(m);
        var child = new Command { CommandType = CommandType.Unspecified };

        Assert.Equal(FlowOpResult.Rejected, m.CompleteTurn(started, Turn(child), T0));
        m.TakeChanges();

        Assert.True(m.IsRunning);
        Assert.Equal(WorkflowTaskFailedCause.FeatureDisabled, m.LastRejection!.Value.Cause);
        Assert.Contains("Unspecified", m.LastRejection!.Value.Message, StringComparison.Ordinal);
    }

    private static FlowMachine StartedWith(FlowMachineLimits limits)
    {
        var m = FlowMachine.Start(Request(), Guid.NewGuid(), Guid.NewGuid(), T0, limits);
        m.TakeChanges();
        return m;
    }

    private static Payloads PayloadOf(int bytes) => new() { Payloads_ = { new Payload { Data = ByteString.CopyFrom(new byte[bytes]) } } };

    [Fact]
    public void Exceeding_the_history_event_limit_terminates_the_run()
    {
        var m = StartedWith(new FlowMachineLimits { MaxHistoryEvents = 6 });
        long started = StartTurn(m);                       // 1 Started, 2 Scheduled, 3 TurnStarted
        m.TakeChanges();
        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(started, Turn(StartTimer("t1"), StartTimer("t2"), StartTimer("t3")), T0));
        var c = m.TakeChanges();                           // 4 Completed, 5-7 TimerStarted: 7 > 6

        Assert.False(m.IsRunning);
        Assert.Equal((int)WorkflowExecutionStatus.Terminated, m.Info.Status);
        Assert.Equal(EventType.WorkflowExecutionTerminated, c.Events[^1].EventType);
        Assert.Equal("Workflow history count exceeds limit.", c.Events[^1].WorkflowExecutionTerminatedEventAttributes.Reason);
    }

    [Fact]
    public void Exceeding_the_history_limit_during_a_turn_fails_that_turn_first()
    {
        var m = StartedWith(new FlowMachineLimits { MaxHistoryEvents = 2 }); // Started + Scheduled: tam sınırda
        Assert.Equal(FlowOpResult.Ok, m.RecordTurnStarted(m.Info.Turn.ScheduledEventId, "poll-1", "worker", T0));
        var c = m.TakeChanges();

        Assert.False(m.IsRunning);
        Assert.Equal(new[] { EventType.WorkflowTaskStarted, EventType.WorkflowTaskFailed, EventType.WorkflowExecutionTerminated }, Types(c));
        Assert.Equal(WorkflowTaskFailedCause.ForceCloseCommand, c.Events[1].WorkflowTaskFailedEventAttributes.Cause);
        Assert.Null(m.Info.Turn);
    }

    [Fact]
    public void Turn_started_suggests_continue_as_new_past_the_thresholds()
    {
        var m = StartedWith(new FlowMachineLimits { SuggestContinueAsNewEvents = 2 });
        StartTurn(m);
        var attrs = m.TakeChanges().Events.Single(e => e.EventType == EventType.WorkflowTaskStarted).WorkflowTaskStartedEventAttributes;

        Assert.True(attrs.SuggestContinueAsNew);
        Assert.Contains(SuggestContinueAsNewReason.TooManyHistoryEvents, attrs.SuggestContinueAsNewReasons);
        Assert.True(attrs.HistorySizeBytes > 0);
    }

    [Fact]
    public void Oversized_activity_input_terminates_instead_of_retrying_forever()
    {
        var m = StartedWith(new FlowMachineLimits { MaxPayloadBytes = 100 });
        long started = StartTurn(m);
        m.TakeChanges();
        var schedule = ScheduleActivity("a1");
        schedule.ScheduleActivityTaskCommandAttributes.Input = PayloadOf(200);

        Assert.Equal(FlowOpResult.Rejected, m.CompleteTurn(started, Turn(schedule), T0));
        var c = m.TakeChanges();

        Assert.False(m.IsRunning);
        Assert.True(m.LastRejection!.Value.Terminates);
        Assert.Equal(new[] { EventType.WorkflowTaskFailed, EventType.WorkflowExecutionTerminated }, Types(c));
        Assert.Equal(WorkflowTaskFailedCause.BadScheduleActivityAttributes, c.Events[0].WorkflowTaskFailedEventAttributes.Cause);
        Assert.Empty(m.Steps);
    }

    [Fact]
    public void Step_input_is_written_once_and_an_old_format_step_moves_it_to_its_own_part_on_the_first_write()
    {
        var m = Started();
        long started = StartTurn(m);
        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(started, Turn(ScheduleActivity("a1")), T0));
        long id = m.Steps.Keys.Single();
        var scheduled = m.TakeChanges();
        Assert.Equal([id], scheduled.UpsertStepInputs);
        var mutation = FlowCodec.ToMutation(m, scheduled, 1, []);
        Assert.Null(FlowCodec.Decode(mutation.UpsertSteps[id], StepInfo.Parser).Scheduled);
        Assert.Equal(m.Steps[id].Scheduled, FlowCodec.Decode(mutation.UpsertStepInputs[id], ActivityTaskScheduledEventAttributes.Parser));

        Assert.Equal(FlowOpResult.Ok, m.RecordStepStarted(id, "p", "worker", T0));
        Assert.Empty(m.TakeChanges().UpsertStepInputs);

        // Eski biçim: öznitelikler step kaydının içinde, ayrı parça yok. Yüklenir; ilk yazı input'u ayrı parçaya taşır.
        var snapshot = FlowCodec.ToSnapshot(m, []);
        var legacy = snapshot with
        {
            Steps = new Dictionary<long, Blob> { [id] = FlowCodec.Encode(m.Steps[id]) },
            StepInputs = new Dictionary<long, Blob>(),
        };
        var loaded = FlowCodec.Load(new FlowRecord(legacy, []));
        Assert.Equal(m.Steps[id].Scheduled, loaded.Steps[id].Scheduled);
        Assert.Equal(FlowOpResult.Ok, loaded.RecordStepHeartbeat(id, null, T0, out _));
        Assert.Equal([id], loaded.TakeChanges().UpsertStepInputs);

        // Yeni biçimden yüklenen makine heartbeat'te input yazmaz.
        var current = FlowCodec.Load(new FlowRecord(snapshot, []));
        Assert.Equal(m.Steps[id].Scheduled, current.Steps[id].Scheduled);
        Assert.Equal(FlowOpResult.Ok, current.RecordStepHeartbeat(id, null, T0, out _));
        Assert.Empty(current.TakeChanges().UpsertStepInputs);
    }

    [Fact]
    public void Oversized_activity_result_is_recorded_as_a_non_retryable_failure()
    {
        var m = StartedWith(new FlowMachineLimits { MaxPayloadBytes = 100 });
        long started = StartTurn(m);
        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(started, Turn(ScheduleActivity("a1")), T0));
        long scheduled = m.Steps.Keys.Single();
        Assert.Equal(FlowOpResult.Ok, m.RecordStepStarted(scheduled, "p", "worker", T0));
        m.TakeChanges();

        Assert.Equal(FlowOpResult.Ok, m.CompleteStep(scheduled, PayloadOf(200), "worker", T0));
        var failed = m.TakeChanges().Events.Single(e => e.EventType == EventType.ActivityTaskFailed).ActivityTaskFailedEventAttributes;
        Assert.Equal("Complete result exceeds size limit.", failed.Failure.Message);
        Assert.True(failed.Failure.ServerFailureInfo.NonRetryable);
    }

    [Fact]
    public void Signals_past_the_per_run_limit_or_with_oversized_input_are_invalid()
    {
        var m = StartedWith(new FlowMachineLimits { MaxSignalsPerRun = 2, MaxPayloadBytes = 100 });
        Assert.Equal(FlowOpResult.Invalid, m.Signal("s", PayloadOf(200), null, "client", "r0", T0));
        Assert.Equal(FlowOpResult.Ok, m.Signal("s", null, null, "client", "r1", T0));
        Assert.Equal(FlowOpResult.Ok, m.Signal("s", null, null, "client", "r2", T0));
        Assert.Equal(FlowOpResult.Invalid, m.Signal("s", null, null, "client", "r3", T0)); // kalıcı: yeniden deneme yok
        Assert.Equal(2, m.Info.SignalCount);
    }

    [Fact]
    public void Completing_closes_the_run_and_later_operations_report_closed()
    {
        var m = Started();
        long started = StartTurn(m);

        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(started, Turn(Complete()), T0));
        var c = m.TakeChanges();

        Assert.Equal(new[] { EventType.WorkflowTaskStarted, EventType.WorkflowTaskCompleted, EventType.WorkflowExecutionCompleted }, Types(c));
        Assert.False(m.IsRunning);
        Assert.Equal((int)WorkflowExecutionStatus.Completed, m.Info.Status);
        Assert.Equal(FlowOpResult.Closed, m.Signal("x", null, null, "client", "sig", T0));
        Assert.Equal(0, m.Info.WaitReasons);
    }

    [Fact]
    public void Close_must_be_the_last_command()
    {
        var m = Started();
        long started = StartTurn(m);
        Assert.Equal(FlowOpResult.Rejected, m.CompleteTurn(started, Turn(Complete(), StartTimer("t1")), T0));
        Assert.Equal(WorkflowTaskFailedCause.BadCompleteWorkflowExecutionAttributes, m.LastRejection!.Value.Cause);
        Assert.True(m.IsRunning);
        Assert.Empty(m.Alarms);
    }

    [Fact]
    public void Commands_are_validated_against_earlier_commands_in_the_same_turn()
    {
        var m = Started();
        long started = StartTurn(m);
        m.TakeChanges();

        // Aynı turn'de kurulan bir timer'ın iptali geçerli.
        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(started, Turn(StartTimer("t1"), CancelTimer("t1")), T0));
        var ok = m.TakeChanges();
        Assert.Equal(new[] { EventType.WorkflowTaskCompleted, EventType.TimerStarted, EventType.TimerCanceled }, Types(ok));
        Assert.Empty(m.Alarms);
        Assert.Contains("t1", ok.DeleteAlarms);
        Assert.DoesNotContain("t1", ok.UpsertAlarms);
    }

    [Theory]
    [InlineData("duplicate-activity")]
    [InlineData("duplicate-timer")]
    [InlineData("unknown-cancel")]
    public void Invalid_commands_fail_the_turn_without_applying_any(string scenario)
    {
        var m = Started();
        long started = StartTurn(m);
        m.TakeChanges();

        Command[] commands = scenario switch
        {
            "duplicate-activity" => [ScheduleActivity("a1"), ScheduleActivity("a1")], // ScheduleActivityDuplicateId
            "duplicate-timer" => [StartTimer("t1"), StartTimer("t1")],
            _ => [CancelTimer("nope")],
        };
        Assert.Equal(FlowOpResult.Rejected, m.CompleteTurn(started, new TurnCompletion(commands, "worker"), T0));
        var c = m.TakeChanges();

        Assert.Equal(new[] { EventType.WorkflowTaskFailed, EventType.WorkflowTaskScheduled }, Types(c));
        Assert.Equal(c.Events[0].WorkflowTaskFailedEventAttributes.Cause, m.LastRejection!.Value.Cause);
        Assert.Empty(m.Steps);
        Assert.Empty(m.Alarms);
        Assert.Equal(2, m.Info.Turn.Attempt);
    }

    [Fact]
    public void Canceled_timer_alarm_is_stale_when_it_fires()
    {
        var m = Started();
        long started = StartTurn(m);
        m.CompleteTurn(started, Turn(StartTimer("t1")), T0);
        var scheduled = m.TakeChanges();
        var alarm = (AlarmRecord)scheduled.Tasks.Single(t => t.Kind == CellQueueKind.Alarm && ((AlarmRecord)t.Record).Timer is not null).Record;

        long next = StartTurn(m.Info.Turn is null ? ScheduleBySignal(m) : m);
        m.CompleteTurn(next, Turn(CancelTimer("t1")), T0);
        m.TakeChanges();

        Assert.Equal(FlowOpResult.Stale, m.FireAlarm(alarm, T0.AddSeconds(30)));
        Assert.True(m.TakeChanges().IsEmpty);
    }

    [Fact]
    public void Timer_fires_and_schedules_a_turn()
    {
        var m = Started();
        long started = StartTurn(m);
        m.CompleteTurn(started, Turn(StartTimer("t1")), T0);
        var alarm = (AlarmRecord)m.TakeChanges().Tasks.Single(t => t.Record is AlarmRecord { Timer: not null }).Record;

        Assert.Equal(FlowOpResult.Ok, m.FireAlarm(alarm, T0.AddSeconds(30)));
        var c = m.TakeChanges();
        Assert.Equal(new[] { EventType.TimerFired, EventType.WorkflowTaskScheduled }, Types(c));
        Assert.Contains("t1", c.DeleteAlarms);
        Assert.Equal(FlowOpResult.Stale, m.FireAlarm(alarm, T0.AddSeconds(31))); // ikinci kez
    }

    [Fact]
    public void Turn_timeout_retries_the_turn_and_old_timeouts_are_stale()
    {
        var m = Started();
        StartTurn(m);
        var alarm = (AlarmRecord)m.TakeChanges().Tasks.Single(t => t.Kind == CellQueueKind.Alarm).Record;

        Assert.Equal(FlowOpResult.Ok, m.FireAlarm(alarm, T0.AddSeconds(10)));
        var c = m.TakeChanges();
        Assert.Equal(new[] { EventType.WorkflowTaskTimedOut, EventType.WorkflowTaskScheduled }, Types(c));
        Assert.Equal(2, m.Info.Turn.Attempt);
        Assert.Equal(FlowOpResult.Stale, m.FireAlarm(alarm, T0.AddSeconds(11)));
    }

    [Fact]
    public void Run_timeout_closes_the_flow()
    {
        var m = Started(TimeSpan.FromMinutes(5));
        var record = new AlarmRecord { RunTimeout = new RunTimeout() };
        Assert.Equal(FlowOpResult.Ok, m.FireAlarm(record, T0.AddMinutes(5)));
        Assert.Equal(new[] { EventType.WorkflowExecutionTimedOut }, Types(m.TakeChanges()));
        Assert.Equal((int)WorkflowExecutionStatus.TimedOut, m.Info.Status);
        Assert.Null(m.Info.Turn);
    }

    [Fact]
    public void Runner_failure_records_the_failure_and_retries()
    {
        var m = Started();
        long started = StartTurn(m);
        m.TakeChanges();
        var failure = new Failure { Message = "nondeterminism" };

        Assert.Equal(FlowOpResult.Ok, m.FailTurnByRunner(started, WorkflowTaskFailedCause.NonDeterministicError, failure, "worker", T0));
        var c = m.TakeChanges();
        Assert.Equal(new[] { EventType.WorkflowTaskFailed, EventType.WorkflowTaskScheduled }, Types(c));
        Assert.Equal("nondeterminism", c.Events[0].WorkflowTaskFailedEventAttributes.Failure.Message);
        Assert.Equal(FlowOpResult.Stale, m.FailTurnByRunner(started, WorkflowTaskFailedCause.Unspecified, null, "worker", T0));
    }

    [Fact]
    public void Buffered_events_survive_take_changes_in_a_cached_machine()
    {
        // Fable 1b-1 K1: önbellekteki makine, kaydedilmiş gelen kutusunu unutmamalı.
        var m = Started();
        long started = StartTurn(m);
        m.Signal("pay", null, null, "client", "sig-1", T0);
        m.TakeChanges(); // kaydedildi
        Assert.Single(m.Inbox);

        Assert.Equal(FlowOpResult.Rejected, m.CompleteTurn(started, Turn(Complete()), T0)); // işlenmemiş olay var
        var c = m.TakeChanges();
        Assert.True(c.ClearInbox);
        Assert.Contains(c.Events, e => e.EventType == EventType.WorkflowExecutionSignaled);
        Assert.Empty(m.Inbox);
    }

    [Fact]
    public void Two_steps_finishing_during_a_turn_keep_their_started_links()
    {
        var m = Started();
        long turn = StartTurn(m);
        m.CompleteTurn(turn, Turn(ScheduleActivity("a1"), ScheduleActivity("a2")), T0);
        var ids = m.Steps.Keys.Order().ToArray();
        foreach (var id in ids)
        {
            m.RecordStepStarted(id, $"poll-{id}", "worker", T0);
        }
        long second = StartTurn(m.Info.Turn is null ? ScheduleBySignal(m) : m, "poll-t2");
        m.TakeChanges();

        m.CompleteStep(ids[0], null, "worker", T0);
        m.FailStep(ids[1], new Failure { Message = "x", ApplicationFailureInfo = new ApplicationFailureInfo { NonRetryable = true } }, "worker", T0);
        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(second, Turn(), T0));
        var c = m.TakeChanges();

        var byType = c.Events.ToLookup(e => e.EventType);
        var started = byType[EventType.ActivityTaskStarted].ToArray();
        Assert.Equal(2, started.Length);
        Assert.Equal(started[0].EventId, byType[EventType.ActivityTaskCompleted].Single().ActivityTaskCompletedEventAttributes.StartedEventId);
        Assert.Equal(started[1].EventId, byType[EventType.ActivityTaskFailed].Single().ActivityTaskFailedEventAttributes.StartedEventId);
    }

    [Fact]
    public void Zero_durations_are_treated_as_unset_and_normalized()
    {
        // Fable 1b-1 K2: Go SDK ayarsız süreyi 0 gönderir; 0 saniyelik StartToClose anında timeout demek değildir.
        var m = Started(TimeSpan.Zero);
        Assert.Null(m.Info.RunTimeout);
        long turn = StartTurn(m);
        m.TakeChanges();

        var command = ScheduleActivity("a1");
        command.ScheduleActivityTaskCommandAttributes.StartToCloseTimeout = Duration.FromTimeSpan(TimeSpan.Zero);
        command.ScheduleActivityTaskCommandAttributes.ScheduleToCloseTimeout = Duration.FromTimeSpan(TimeSpan.FromMinutes(5));
        command.ScheduleActivityTaskCommandAttributes.ScheduleToStartTimeout = Duration.FromTimeSpan(TimeSpan.Zero);
        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(turn, Turn(command), T0));
        var scheduled = m.TakeChanges().Events.Single(e => e.EventType == EventType.ActivityTaskScheduled).ActivityTaskScheduledEventAttributes;
        Assert.Equal(TimeSpan.FromMinutes(5), scheduled.StartToCloseTimeout.ToTimeSpan());
        Assert.Equal(TimeSpan.FromMinutes(5), scheduled.ScheduleToStartTimeout.ToTimeSpan());

        long id = m.Steps.Keys.Single();
        m.RecordStepStarted(id, "p", "worker", T0.AddSeconds(1));
        var alarm = m.TakeChanges().Tasks.Single();
        Assert.Equal(T0.AddSeconds(1).AddMinutes(5), alarm.FireAt);
    }

    [Fact]
    public void Activity_without_any_close_timeout_is_rejected()
    {
        var m = Started();
        long turn = StartTurn(m);
        var command = ScheduleActivity("a1");
        command.ScheduleActivityTaskCommandAttributes.StartToCloseTimeout = Duration.FromTimeSpan(TimeSpan.Zero);
        Assert.Equal(FlowOpResult.Rejected, m.CompleteTurn(turn, Turn(command), T0));
        Assert.Equal(WorkflowTaskFailedCause.BadScheduleActivityAttributes, m.LastRejection!.Value.Cause);
    }

    [Fact]
    public void Timer_that_fired_during_the_turn_can_still_be_canceled_by_it()
    {
        // Fable 1b-1 Y3: timer ile koşul yarışı; ateşleme olayı atılır, iptal yazılır.
        var m = Started();
        long first = StartTurn(m);
        m.CompleteTurn(first, Turn(StartTimer("t1")), T0);
        var alarm = (AlarmRecord)m.TakeChanges().Tasks.Single(t => (t.Record as AlarmRecord)?.Timer is not null).Record;

        long second = StartTurn(ScheduleBySignal(m), "poll-2");
        m.FireAlarm(alarm, T0.AddSeconds(30)); // turn çalışırken ateşlendi: gelen kutusunda
        m.TakeChanges();                       // kalıcı gelen kutusuna yazıldı

        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(second, Turn(CancelTimer("t1")), T0.AddSeconds(31)));
        var c = m.TakeChanges();
        Assert.Contains(c.Events, e => e.EventType == EventType.TimerCanceled && e.TimerCanceledEventAttributes.TimerId == "t1");
        Assert.DoesNotContain(c.Events, e => e.EventType == EventType.TimerFired);
        Assert.True(c.ClearInbox);
    }

    [Fact]
    public void Repeated_turn_failures_back_off_instead_of_dispatching_immediately()
    {
        // Fable 1b-1 Y4: bozuk bir worker sıcak döngüye girmemeli.
        var m = Started();
        for (int attempt = 1; attempt < FlowMachine.TurnBackoffFromAttempt; attempt++)
        {
            long started = StartTurn(m, $"poll-{attempt}");
            m.FailTurnByRunner(started, WorkflowTaskFailedCause.NonDeterministicError, null, "worker", T0);
        }
        var c = m.TakeChanges();
        Assert.Equal(FlowMachine.TurnBackoffFromAttempt, m.Info.Turn.Attempt);
        Assert.Equal((int)WaitReason.RetryBackoff, m.Info.WaitReasons);
        var retry = c.Tasks[^1];
        Assert.Equal(CellQueueKind.Alarm, retry.Kind);
        Assert.Equal(T0 + FlowMachine.TurnBackoff(FlowMachine.TurnBackoffFromAttempt), retry.FireAt);

        Assert.Equal(FlowOpResult.Stale, m.RecordTurnStarted(m.Info.Turn.ScheduledEventId, "early", "worker", T0)); // süre dolmadı
        Assert.Equal(FlowOpResult.Ok, m.FireAlarm((AlarmRecord)retry.Record, retry.FireAt));
        var dispatch = m.TakeChanges().Tasks.Single();
        Assert.Equal(CellQueueKind.Dispatch, dispatch.Kind);
        Assert.Equal((int)WaitReason.WorkflowTaskInLane, m.Info.WaitReasons);
        Assert.Equal(FlowOpResult.Ok, m.RecordTurnStarted(m.Info.Turn.ScheduledEventId, "late", "worker", retry.FireAt));
    }

    [Fact]
    public void Markers_and_sdk_metadata_are_recorded()
    {
        var m = Started();
        long turn = StartTurn(m);
        var marker = new Command
        {
            CommandType = CommandType.RecordMarker,
            RecordMarkerCommandAttributes = new RecordMarkerCommandAttributes { MarkerName = "SideEffect" },
        };
        marker.RecordMarkerCommandAttributes.Details.Add("data", new Payloads());
        var completion = new TurnCompletion([marker], "worker") { SdkMetadata = new() { LangUsedFlags = { 1, 3 } } };

        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(turn, completion, T0));
        var c = m.TakeChanges();
        var completed = c.Events.Single(e => e.EventType == EventType.WorkflowTaskCompleted).WorkflowTaskCompletedEventAttributes;
        Assert.Equal(new uint[] { 1, 3 }, completed.SdkMetadata.LangUsedFlags);
        var recorded = c.Events.Single(e => e.EventType == EventType.MarkerRecorded).MarkerRecordedEventAttributes;
        Assert.Equal("SideEffect", recorded.MarkerName);
        Assert.True(recorded.Details.ContainsKey("data"));
    }

    [Fact]
    public void Canceling_an_unstarted_step_cancels_it_immediately()
    {
        var m = Started();
        long first = StartTurn(m);
        m.CompleteTurn(first, Turn(ScheduleActivity("a1")), T0);
        long id = m.Steps.Keys.Single();
        long second = StartTurn(ScheduleBySignal(m), "poll-2");
        m.TakeChanges();

        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(second, Turn(CancelActivity(id)), T0));
        var c = m.TakeChanges();
        // Workflow iptal sonucunu görmeli: yeni turn (Temporal ile aynı).
        Assert.Equal(new[] { EventType.WorkflowTaskCompleted, EventType.ActivityTaskCancelRequested, EventType.ActivityTaskCanceled, EventType.WorkflowTaskScheduled }, Types(c));
        Assert.Equal(c.Events[1].EventId, c.Events[2].ActivityTaskCanceledEventAttributes.LatestCancelRequestedEventId);
        Assert.Empty(m.Steps);
    }

    [Fact]
    public void Step_scheduled_and_canceled_in_the_same_turn_is_canceled()
    {
        // Go SDK aynı turn'de zamanlayıp iptal edince iki komutu birlikte gönderir; iptal, kimliği tahmin edilen olayı gösterir.
        var m = Started();
        long turn = StartTurn(m);
        m.TakeChanges();
        long scheduledId = turn + 2; // WorkflowTaskCompleted'dan sonraki ilk komut olayı
        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(turn, Turn(ScheduleActivity("a1"), CancelActivity(scheduledId)), T0));
        var c = m.TakeChanges();
        Assert.Equal(new[] { EventType.WorkflowTaskCompleted, EventType.ActivityTaskScheduled, EventType.ActivityTaskCancelRequested,
            EventType.ActivityTaskCanceled, EventType.WorkflowTaskScheduled }, Types(c));
        Assert.Equal(scheduledId, c.Events[1].EventId);
        Assert.Empty(m.Steps);
    }

    [Fact]
    public void Cancel_of_a_step_not_scheduled_before_it_in_the_turn_is_rejected()
    {
        var m = Started();
        long turn = StartTurn(m);
        // İptal, zamanlamadan önce geliyor: Temporal da reddeder.
        Assert.Equal(FlowOpResult.Rejected, m.CompleteTurn(turn, Turn(CancelActivity(turn + 3), ScheduleActivity("a1")), T0));
    }

    [Fact]
    public void Cancellation_of_an_unstarted_step_comes_after_the_turns_commands()
    {
        // Komut olaylarının kimlikleri ardışık kalmalı: worker sonraki komutların kimliğini önceden hesaplar.
        var m = Started();
        long first = StartTurn(m);
        m.CompleteTurn(first, Turn(ScheduleActivity("a1")), T0);
        long id = m.Steps.Keys.Single();
        long second = StartTurn(ScheduleBySignal(m), "poll-2");
        m.TakeChanges();

        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(second, Turn(CancelActivity(id), StartTimer("t1")), T0));
        var c = m.TakeChanges();
        Assert.Equal(new[] { EventType.WorkflowTaskCompleted, EventType.ActivityTaskCancelRequested, EventType.TimerStarted,
            EventType.ActivityTaskCanceled, EventType.WorkflowTaskScheduled }, Types(c));
        Assert.Equal(second + 3, c.Events[2].EventId);
    }

    [Fact]
    public void Canceling_a_started_step_waits_for_the_runner()
    {
        var m = Started();
        long first = StartTurn(m);
        m.CompleteTurn(first, Turn(ScheduleActivity("a1")), T0);
        long id = m.Steps.Keys.Single();
        m.RecordStepStarted(id, "p", "worker", T0);
        long second = StartTurn(ScheduleBySignal(m), "poll-2");
        m.TakeChanges();

        m.CompleteTurn(second, Turn(CancelActivity(id)), T0);
        var requested = m.TakeChanges().Events.Single(e => e.EventType == EventType.ActivityTaskCancelRequested);
        Assert.Equal(requested.EventId, m.Steps[id].CancelRequestedEventId);

        Assert.Equal(FlowOpResult.Ok, m.CancelStep(id, null, "worker", T0));
        var c = m.TakeChanges();
        Assert.Equal(new[] { EventType.ActivityTaskStarted, EventType.ActivityTaskCanceled, EventType.WorkflowTaskScheduled }, Types(c));
        Assert.Equal(c.Events[0].EventId, c.Events[1].ActivityTaskCanceledEventAttributes.StartedEventId);
        Assert.Equal(requested.EventId, c.Events[1].ActivityTaskCanceledEventAttributes.LatestCancelRequestedEventId);
    }

    [Fact]
    public void Canceling_a_step_whose_result_is_buffered_still_records_the_request()
    {
        // Fable Y-2: komutun karşılığı olan olay her durumda yazılır; sonuç ondan sonra gelir.
        var m = Started();
        long first = StartTurn(m);
        m.CompleteTurn(first, Turn(ScheduleActivity("a1")), T0);
        long id = m.Steps.Keys.Single();
        m.RecordStepStarted(id, "p", "worker", T0);
        long second = StartTurn(ScheduleBySignal(m), "poll-2");
        m.CompleteStep(id, null, "worker", T0); // turn çalışırken: gelen kutusunda
        m.TakeChanges();

        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(second, Turn(CancelActivity(id)), T0));
        Assert.Equal(
            new[] { EventType.WorkflowTaskCompleted, EventType.ActivityTaskCancelRequested, EventType.ActivityTaskStarted, EventType.ActivityTaskCompleted, EventType.WorkflowTaskScheduled },
            Types(m.TakeChanges()));
    }

    [Fact]
    public void Canceling_a_buffered_timer_does_not_block_closing()
    {
        var m = Started();
        long first = StartTurn(m);
        m.CompleteTurn(first, Turn(StartTimer("t1")), T0);
        var alarm = (AlarmRecord)m.TakeChanges().Tasks.Single(t => (t.Record as AlarmRecord)?.Timer is not null).Record;
        long second = StartTurn(ScheduleBySignal(m), "poll-2");
        m.FireAlarm(alarm, T0.AddSeconds(30));

        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(second, Turn(CancelTimer("t1"), Complete()), T0.AddSeconds(31)));
        Assert.False(m.IsRunning);
    }

    [Fact]
    public void Signals_beyond_the_buffer_limit_are_refused_while_a_turn_runs()
    {
        var m = FlowMachine.Start(Request(), Guid.NewGuid(), Guid.NewGuid(), T0, new FlowMachineLimits { MaxBufferedSignals = 1 });
        m.TakeChanges();
        StartTurn(m);
        Assert.Equal(FlowOpResult.Ok, m.Signal("a", null, null, "c", "1", T0));
        Assert.Equal(FlowOpResult.LimitExceeded, m.Signal("b", null, null, "c", "2", T0));
    }

    [Fact]
    public void Durations_beyond_the_maximum_are_rejected()
    {
        var m = Started();
        long turn = StartTurn(m);
        var timer = StartTimer("t1");
        timer.StartTimerCommandAttributes.StartToFireTimeout = Duration.FromTimeSpan(TimeSpan.FromDays(40_000));
        Assert.Equal(FlowOpResult.Rejected, m.CompleteTurn(turn, Turn(timer), T0));
        Assert.Equal(WorkflowTaskFailedCause.BadStartTimerAttributes, m.LastRejection!.Value.Cause);
    }

    [Fact]
    public void A_zero_timer_is_accepted_and_negative_ones_are_rejected()
    {
        var m = Started();
        long turn = StartTurn(m);
        var zero = StartTimer("zero");
        zero.StartTimerCommandAttributes.StartToFireTimeout = Duration.FromTimeSpan(TimeSpan.Zero); // SDK'ların sleep(0)'ı
        zero.UserMetadata = new UserMetadata { Summary = new Payload { Data = ByteString.CopyFromUtf8("\"z\"") } };
        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(turn, Turn(zero), T0));
        var started = m.TakeChanges().Events.Single(e => e.EventType == EventType.TimerStarted);
        Assert.Equal(zero.UserMetadata, started.UserMetadata); // komutun özeti olaya

        var other = Started();
        long next = StartTurn(other);
        var negative = StartTimer("neg");
        negative.StartTimerCommandAttributes.StartToFireTimeout = Duration.FromTimeSpan(TimeSpan.FromSeconds(-1));
        Assert.Equal(FlowOpResult.Rejected, other.CompleteTurn(next, Turn(negative), T0));
        Assert.Equal(WorkflowTaskFailedCause.BadStartTimerAttributes, other.LastRejection!.Value.Cause);
    }

    [Fact]
    public void Runner_cannot_report_cancellation_that_was_not_requested()
    {
        var m = Started();
        long first = StartTurn(m);
        m.CompleteTurn(first, Turn(ScheduleActivity("a1")), T0);
        long id = m.Steps.Keys.Single();
        m.RecordStepStarted(id, "p", "worker", T0);
        Assert.Equal(FlowOpResult.Rejected, m.CancelStep(id, null, "worker", T0));
    }

    [Fact]
    public void Run_timeout_during_a_turn_fails_it_and_writes_the_buffered_events()
    {
        var m = Started(TimeSpan.FromMinutes(1));
        StartTurn(m);
        m.Signal("late", null, null, "client", "sig", T0);
        m.TakeChanges();

        m.FireAlarm(new AlarmRecord { RunTimeout = new RunTimeout() }, T0.AddMinutes(1));
        var c = m.TakeChanges();
        Assert.True(c.ClearInbox);
        // Temporal: TimeoutWorkflow. Reset bekleyen olayları geçmişte bulur.
        Assert.Equal(new[] { EventType.WorkflowTaskFailed, EventType.WorkflowExecutionSignaled, EventType.WorkflowExecutionTimedOut }, Types(c));
        Assert.Equal(WorkflowTaskFailedCause.ForceCloseCommand, c.Events[0].WorkflowTaskFailedEventAttributes.Cause);
        Assert.Empty(m.Inbox);
    }

    [Fact]
    public void Alarm_of_another_run_is_stale()
    {
        var m = Started();
        var record = new AlarmRecord { RunId = Guid.NewGuid().ToString(), RunTimeout = new RunTimeout() };
        Assert.Equal(FlowOpResult.Stale, m.FireAlarm(record, T0));
        Assert.True(m.IsRunning);
    }

    // ------------------------------------------------------------------ codec

    [Fact]
    public void Snapshot_round_trips_through_the_codec()
    {
        var m = Started(TimeSpan.FromHours(1));
        long started = StartTurn(m);
        m.CompleteTurn(started, Turn(ScheduleActivity("a1"), StartTimer("t1")), T0);
        m.TakeChanges();

        var snapshot = FlowCodec.ToSnapshot(m, []);
        Assert.Equal(FlowRunStatus.Running, snapshot.Status);
        Assert.Equal((int)WorkflowExecutionStatus.Running, snapshot.ExecutionStatus);
        Assert.Equal(T0, snapshot.StartTime);
        Assert.Equal(m.NextEventId, snapshot.NextEntryId);

        var loaded = FlowCodec.Load(new FlowRecord(snapshot, []));
        Assert.Equal(m.Info, loaded.Info);
        Assert.Equal(m.NextEventId, loaded.NextEventId);
        Assert.Equal(m.Steps.Keys, loaded.Steps.Keys);
        Assert.Equal(m.Alarms.Keys, loaded.Alarms.Keys);
        Assert.Equal(m.Steps.Values.Single(), loaded.Steps.Values.Single());
    }

    [Fact]
    public void Mutation_carries_the_inbox_and_the_changed_parts()
    {
        var m = Started();
        StartTurn(m);
        m.TakeChanges();
        m.Signal("pay", null, null, "client", "sig-1", T0);
        var changes = m.TakeChanges();

        var mutation = FlowCodec.ToMutation(m, changes, expectedStateVersion: 3, []);
        Assert.Equal(3, mutation.ExpectedStateVersion);
        Assert.NotNull(mutation.AppendInbox);
        Assert.False(mutation.ClearInbox);

        // Gelen kutusu kaydı geri okunduğunda aynı olayı verir.
        var reloaded = FlowCodec.Load(new FlowRecord(FlowCodec.ToSnapshot(m, []), [mutation.AppendInbox!.Value]));
        Assert.Equal("pay", reloaded.Inbox.Single().WorkflowExecutionSignaledEventAttributes.SignalName);
    }

    [Fact]
    public void Task_keys_come_from_the_ticket_after_the_journal_txn()
    {
        var m = FlowMachine.Start(Request(TimeSpan.FromHours(1)), Guid.NewGuid(), Guid.NewGuid(), T0);
        var pending = m.TakeChanges().Tasks;
        var ticket = new WriteTicket(new Epoch(1), Start: 100, End: 100 + FlowCodec.IdsNeeded(pending), new QueueKey(0, 100));

        var queued = FlowCodec.AssignKeys(pending, ticket);
        Assert.Equal(100, FlowCodec.TxnIdOf(ticket));
        Assert.Equal(Enumerable.Range(101, pending.Count).Select(i => (long)i), queued.Select(q => q.Key.TaskId));
        Assert.All(queued.Where(q => q.Kind == CellQueueKind.Dispatch), q => Assert.Equal(0, q.Key.FireAtTicks));
        Assert.All(queued.Where(q => q.Kind == CellQueueKind.Alarm), q => Assert.Equal(T0.AddHours(1).UtcTicks, q.Key.FireAtTicks));
        Assert.Equal(T0.AddHours(1), FlowCodec.EarliestAlarm(pending));

        Assert.Throws<ArgumentException>(() => FlowCodec.AssignKeys(pending, ticket with { End = ticket.Start + 1 }));
    }

    [Fact]
    public void Alarms_behind_the_reader_are_moved_to_the_floor()
    {
        var m = FlowMachine.Start(Request(TimeSpan.FromHours(1)), Guid.NewGuid(), Guid.NewGuid(), T0);
        var pending = m.TakeChanges().Tasks;
        long floor = T0.AddHours(2).UtcTicks; // okuyucu run timeout zamanını çoktan geçmiş
        var ticket = new WriteTicket(new Epoch(1), 100, 100 + FlowCodec.IdsNeeded(pending), new QueueKey(0, 100), floor);

        var alarm = FlowCodec.AssignKeys(pending, ticket).Single(q => q.Kind == CellQueueKind.Alarm);
        Assert.Equal(floor, alarm.Key.FireAtTicks);
    }

    [Fact]
    public void Events_are_split_into_nodes_within_the_size_limit()
    {
        var m = Started();
        long turn = StartTurn(m);
        for (int i = 0; i < 10; i++)
        {
            m.Signal($"signal-{i}", null, null, "client", $"r{i}", T0);
        }
        m.CompleteTurn(turn, Turn(), T0);
        var events = m.TakeChanges().Events;

        var nodes = FlowCodec.SplitEvents(events, maxNodeBytes: 200)!;
        Assert.True(nodes.Count > 1);
        var decoded = nodes.SelectMany(n => FlowCodec.DecodeEvents(n.Events)).ToList();
        Assert.Equal(events, decoded);
        Assert.All(nodes, n => Assert.Equal(n.NodeId, FlowCodec.DecodeEvents(n.Events)[0].EventId));
        Assert.Null(FlowCodec.SplitEvents(events, maxNodeBytes: 5)); // tek olay bile sığmıyor
    }

    [Fact]
    public void Turn_closing_events_start_a_new_journal_node()
    {
        var m = Started();
        long turn = StartTurn(m);
        m.FailTurnByRunner(turn, WorkflowTaskFailedCause.Unspecified, null, "worker", T0); // Failed + yeni Scheduled
        var events = new List<HistoryEvent>(m.TakeChanges().Events);
        events.InsertRange(0, [new HistoryEvent { EventId = 1, EventType = EventType.WorkflowExecutionSignaled }]); // önünde başka olay
        for (int i = 0; i < events.Count; i++)
        {
            events[i] = events[i].Clone();
            events[i].EventId = 100 + i;
        }
        var nodes = FlowCodec.SplitEvents(events, maxNodeBytes: 1 << 20)!;
        Assert.Equal(2, nodes.Count);
        Assert.Equal(EventType.WorkflowTaskFailed, FlowCodec.DecodeEvents(nodes[1].Events)[0].EventType); // çatal noktası düğüm başı
    }

    [Fact]
    public void Unknown_blob_format_is_refused()
    {
        var blob = new Blob(ReadOnlyMemory<byte>.Empty, new BlobFormat(BlobFormat.Protobuf, 99));
        Assert.Throws<UnsupportedBlobFormatException>(() => FlowCodec.Decode(blob, FlowInfo.Parser));
    }

    [Fact]
    public void Journal_events_round_trip_as_temporal_history()
    {
        var m = FlowMachine.Start(Request(), Guid.NewGuid(), Guid.NewGuid(), T0);
        var events = m.TakeChanges().Events;
        var decoded = FlowCodec.DecodeEvents(FlowCodec.EncodeEvents(events));
        Assert.Equal(events, decoded);
    }

    /// <summary>Turn yoksa bir sinyalle yeni turn zamanlar (test yardımcısı).</summary>
    private static FlowMachine ScheduleBySignal(FlowMachine m)
    {
        m.Signal("wake", null, null, "client", "sig-wake", T0);
        return m;
    }
}
