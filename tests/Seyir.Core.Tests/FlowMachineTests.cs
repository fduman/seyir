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

    private static Command Complete() => new()
    {
        CommandType = CommandType.CompleteWorkflowExecution,
        CompleteWorkflowExecutionCommandAttributes = new CompleteWorkflowExecutionCommandAttributes(),
    };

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
    public void Turn_start_is_idempotent_for_the_same_poll_and_stale_for_another()
    {
        var m = Started();
        long scheduled = m.Info.Turn.ScheduledEventId;
        StartTurn(m, "poll-1");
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

        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(started, [ScheduleActivity("a1"), StartTimer("t1")], "worker", T0));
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
        Assert.Equal(FlowOpResult.Ok, reloaded.CompleteTurn(started, [StartTimer("t1")], "worker", T0));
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
        m.CompleteTurn(turn, [ScheduleActivity("a1")], "worker", T0);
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

        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(started, [Complete()], "worker", T0));
        var c = m.TakeChanges();

        Assert.True(m.IsRunning);
        Assert.Contains(c.Events, e => e.EventType == EventType.WorkflowTaskFailed
            && e.WorkflowTaskFailedEventAttributes.Cause == WorkflowTaskFailedCause.UnhandledCommand);
        Assert.Contains(c.Events, e => e.EventType == EventType.WorkflowExecutionSignaled);
        Assert.Equal(2, m.Info.Turn.Attempt);
    }

    [Fact]
    public void Completing_closes_the_run_and_later_operations_report_closed()
    {
        var m = Started();
        long started = StartTurn(m);

        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(started, [Complete(), StartTimer("ignored")], "worker", T0));
        var c = m.TakeChanges();

        Assert.Equal(new[] { EventType.WorkflowTaskStarted, EventType.WorkflowTaskCompleted, EventType.WorkflowExecutionCompleted }, Types(c));
        Assert.False(m.IsRunning);
        Assert.Equal((int)WorkflowExecutionStatus.Completed, m.Info.Status);
        Assert.Empty(m.Alarms); // kapatmadan sonraki komut uygulanmadı
        Assert.Equal(FlowOpResult.Closed, m.Signal("x", null, null, "client", "sig", T0));
        Assert.Equal(0, m.Info.WaitReasons);
    }

    [Fact]
    public void Commands_are_validated_against_earlier_commands_in_the_same_turn()
    {
        var m = Started();
        long started = StartTurn(m);
        m.TakeChanges();

        // Aynı turn'de kurulan bir timer'ın iptali geçerli.
        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(started, [StartTimer("t1"), CancelTimer("t1")], "worker", T0));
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
            "duplicate-activity" => [ScheduleActivity("a1"), ScheduleActivity("a1")],
            "duplicate-timer" => [StartTimer("t1"), StartTimer("t1")],
            _ => [CancelTimer("nope")],
        };
        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(started, commands, "worker", T0));
        var c = m.TakeChanges();

        Assert.Equal(new[] { EventType.WorkflowTaskFailed, EventType.WorkflowTaskScheduled }, Types(c));
        Assert.Empty(m.Steps);
        Assert.Empty(m.Alarms);
        Assert.Equal(2, m.Info.Turn.Attempt);
    }

    [Fact]
    public void Canceled_timer_alarm_is_stale_when_it_fires()
    {
        var m = Started();
        long started = StartTurn(m);
        m.CompleteTurn(started, [StartTimer("t1")], "worker", T0);
        var scheduled = m.TakeChanges();
        var alarm = (AlarmRecord)scheduled.Tasks.Single(t => t.Kind == CellQueueKind.Alarm && ((AlarmRecord)t.Record).Timer is not null).Record;

        long next = StartTurn(m.Info.Turn is null ? ScheduleBySignal(m) : m);
        m.CompleteTurn(next, [CancelTimer("t1")], "worker", T0);
        m.TakeChanges();

        Assert.Equal(FlowOpResult.Stale, m.FireAlarm(alarm, T0.AddSeconds(30)));
        Assert.True(m.TakeChanges().IsEmpty);
    }

    [Fact]
    public void Timer_fires_and_schedules_a_turn()
    {
        var m = Started();
        long started = StartTurn(m);
        m.CompleteTurn(started, [StartTimer("t1")], "worker", T0);
        var alarm = (AlarmRecord)m.TakeChanges().Tasks.Single(t => ((AlarmRecord?)(t.Record as AlarmRecord))?.Timer is not null).Record;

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

    // ------------------------------------------------------------------ codec

    [Fact]
    public void Snapshot_round_trips_through_the_codec()
    {
        var m = Started(TimeSpan.FromHours(1));
        long started = StartTurn(m);
        m.CompleteTurn(started, [ScheduleActivity("a1"), StartTimer("t1")], "worker", T0);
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
    public void Task_keys_come_from_the_ticket_and_alarms_are_ordered_by_fire_time()
    {
        var m = FlowMachine.Start(Request(TimeSpan.FromHours(1)), Guid.NewGuid(), Guid.NewGuid(), T0);
        var pending = m.TakeChanges().Tasks;
        var ticket = new WriteTicket(new Epoch(1), Start: 100, End: 100 + pending.Count, new QueueKey(0, 100));

        var queued = FlowCodec.AssignKeys(pending, ticket);
        Assert.Equal(Enumerable.Range(100, pending.Count).Select(i => (long)i), queued.Select(q => q.Key.TaskId));
        Assert.All(queued.Where(q => q.Kind == CellQueueKind.Dispatch), q => Assert.Equal(0, q.Key.FireAtTicks));
        Assert.All(queued.Where(q => q.Kind == CellQueueKind.Alarm), q => Assert.Equal(T0.AddHours(1).UtcTicks, q.Key.FireAtTicks));

        Assert.Throws<ArgumentException>(() => FlowCodec.AssignKeys(pending, ticket with { End = ticket.Start + 1 }));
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
