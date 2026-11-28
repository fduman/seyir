using Google.Protobuf.WellKnownTypes;
using Seyir.Core.Flows;
using Seyir.Core.Queues;
using Seyir.Protocol.Persistence;
using Temporalio.Api.Common.V1;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.Failure.V1;
using Temporalio.Api.Protocol.V1;
using Temporalio.Api.Update.V1;

namespace Seyir.Core.Tests;

/// <summary>Spekülatif turn: yalnızca bellekte açılır, retle atılır, yazı gerekince normal turn'e çevrilir (Temporal semantiği).</summary>
public sealed class FlowMachineSpeculativeTests
{
    private static readonly DateTimeOffset T0 = new(2026, 11, 28, 9, 0, 0, TimeSpan.Zero);
    private static readonly RealmId Realm = RealmNames.IdOf("default");

    /// <summary>İlk turn'ü tamamlanmış, açık turn'ü olmayan run (1 Started, 2 Scheduled, 3 Started, 4 Completed).</summary>
    private static FlowMachine Idle()
    {
        var request = new FlowStartRequest(Realm, "order-1", "req-1", "OrderFlow", "orders", null, null, TimeSpan.FromSeconds(10), "client");
        var m = FlowMachine.Start(request, Guid.NewGuid(), Guid.NewGuid(), T0);
        Assert.Equal(FlowOpResult.Ok, m.RecordTurnStarted(m.Info.Turn.ScheduledEventId, "poll-1", "worker", T0));
        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(m.Info.Turn.StartedEventId, new TurnCompletion([], "worker"), T0));
        m.TakeChanges();
        return m;
    }

    private static Request UpdateRequest(string id) => new()
    {
        Meta = new Meta { UpdateId = id, Identity = "client" },
        Input = new Input { Name = "SetName", Args = new Payloads() },
    };

    private static Message Reject(string id) => new()
    {
        Id = $"{id}/reject",
        ProtocolInstanceId = id,
        Body = Any.Pack(new Rejection { RejectedRequestMessageId = FlowMachine.UpdateRequestMessageId(id), Failure = new Failure { Message = "olmaz" } }),
    };

    private static Message Accept(string id) => new()
    {
        Id = $"{id}/accept",
        ProtocolInstanceId = id,
        Body = Any.Pack(new Acceptance { AcceptedRequestMessageId = FlowMachine.UpdateRequestMessageId(id), AcceptedRequestSequencingEventId = 5 }),
    };

    private static TurnCompletion Completion(params Message[] messages) =>
        new([], "worker") { Messages = messages, InFlightUpdates = messages.Select(x => x.ProtocolInstanceId).Distinct().ToDictionary(id => id, UpdateRequest) };

    private static FlowMachine StartedSpeculative()
    {
        var m = Idle();
        Assert.Equal(FlowOpResult.Ok, m.RequestTurnForUpdate(T0));
        Assert.Equal(FlowOpResult.Ok, m.RecordTurnStarted(m.Info.Turn.ScheduledEventId, "poll-2", "worker", T0));
        return m;
    }

    [Fact]
    public void Update_on_an_idle_run_opens_a_speculative_turn_without_writing()
    {
        var m = Idle();
        Assert.Equal(FlowOpResult.Ok, m.RequestTurnForUpdate(T0));
        Assert.True(m.HasSpeculativeTurn);
        Assert.Same(FlowChanges.None, m.TakeChanges());
        Assert.Equal(5, m.NextEventId); // olay kimliği ayrıldı ama yazılmadı
        Assert.Equal(5, m.Info.Turn.ScheduledEventId);

        var dispatch = m.TakeSpeculativeDispatch();
        Assert.Equal(("orders", 5L), (dispatch!.TaskQueue, dispatch.Turn.ScheduledEventId));
        Assert.Null(m.TakeSpeculativeDispatch()); // bir kez
        var timeout = Assert.Single(m.TakeSpeculativeTimeouts());
        Assert.Equal((TimeoutType.ScheduleToStart, T0 + FlowMachine.SpeculativeScheduleToStart), (timeout.Type, timeout.FireAt));
    }

    [Fact]
    public void Started_speculative_turn_synthesizes_its_events_and_writes_nothing()
    {
        var m = Idle();
        m.RequestTurnForUpdate(T0);
        m.TakeSpeculativeTimeouts();
        Assert.Equal(FlowOpResult.Ok, m.RecordTurnStarted(5, "poll-2", "worker", T0));
        Assert.Same(FlowChanges.None, m.TakeChanges());
        Assert.Equal(6, m.Info.Turn.StartedEventId);
        var events = m.SpeculativeEvents();
        Assert.Equal(new[] { (5L, EventType.WorkflowTaskScheduled), (6L, EventType.WorkflowTaskStarted) }, events.Select(e => (e.EventId, e.EventType)));
        Assert.Equal(TimeoutType.StartToClose, Assert.Single(m.TakeSpeculativeTimeouts()).Type);
        Assert.Equal(FlowOpResult.Ok, m.RecordTurnStarted(5, "poll-2", "worker", T0)); // aynı poll: idempotent
    }

    [Fact]
    public void Rejection_only_completion_discards_the_speculative_turn()
    {
        var m = StartedSpeculative();
        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(6, Completion(Reject("u1")), T0));
        Assert.Same(FlowChanges.None, m.TakeChanges()); // history'de iz yok
        Assert.Null(m.Info.Turn);
        Assert.Equal(5, m.NextEventId);
        Assert.Equal(3, m.Info.LastCompletedTurnStartedId);
        Assert.Equal(UpdateMessageKind.Rejected, Assert.Single(m.LastUpdateOutcomes).Kind);
    }

    [Fact]
    public void Rejection_with_pending_updates_opens_another_speculative_turn_after_commit()
    {
        var m = StartedSpeculative();
        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(6, Completion(Reject("u1")) with { HasPendingUpdates = true }, T0));
        Assert.Null(m.Info.Turn);
        m.OpenSpeculativeAfterCommit(T0);
        Assert.True(m.HasSpeculativeTurn);
        Assert.Equal(5, m.Info.Turn!.ScheduledEventId);
    }

    [Fact]
    public void Accepted_update_writes_the_speculative_events_before_the_completion()
    {
        var m = StartedSpeculative();
        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(6, Completion(Accept("u1")), T0));
        var events = m.TakeChanges().Events;
        Assert.Equal(new[]
        {
            (5L, EventType.WorkflowTaskScheduled), (6L, EventType.WorkflowTaskStarted), (7L, EventType.WorkflowTaskCompleted),
            (8L, EventType.WorkflowExecutionUpdateAccepted),
        }, events.Select(e => (e.EventId, e.EventType)));
        Assert.Equal(6, m.Info.LastCompletedTurnStartedId);
    }

    [Fact]
    public void Signal_converts_an_unstarted_speculative_turn_to_a_normal_one()
    {
        var m = Idle();
        m.RequestTurnForUpdate(T0);
        Assert.Equal(FlowOpResult.Ok, m.Signal("dürt", null, null, "client", "sig-1", T0));
        var c = m.TakeChanges();
        Assert.Equal(new[] { (5L, EventType.WorkflowTaskScheduled), (6L, EventType.WorkflowExecutionSignaled) },
            c.Events.Select(e => (e.EventId, e.EventType)));
        Assert.False(m.HasSpeculativeTurn);
        Assert.Equal(5, m.Info.Turn.ScheduledEventId);
        // Doğrudan teslim kaybolmuş olabilir: kalıcı dispatch kaydı.
        Assert.Contains(c.Tasks, t => t.Kind == CellQueueKind.Dispatch && ((DispatchRecord)t.Record).Turn.ScheduledEventId == 5);
    }

    [Fact]
    public void Signal_during_a_started_speculative_turn_writes_its_events_and_buffers_the_signal()
    {
        var m = StartedSpeculative();
        Assert.Equal(FlowOpResult.Ok, m.Signal("dürt", null, null, "client", "sig-1", T0));
        var c = m.TakeChanges();
        Assert.Equal(new[] { (5L, EventType.WorkflowTaskScheduled), (6L, EventType.WorkflowTaskStarted) },
            c.Events.Select(e => (e.EventId, e.EventType)));
        Assert.Single(c.InboxAppend);
        Assert.Contains(c.Tasks, t => t.Record is AlarmRecord { TurnTimeout.TimeoutType: (int)TimeoutType.StartToClose });

        // Artık normal turn: retle bile tamamlanır ve yazılır.
        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(6, Completion(Reject("u1")), T0));
        Assert.Contains(m.TakeChanges().Events, e => e.EventType == EventType.WorkflowTaskCompleted);
    }

    [Fact]
    public void Schedule_to_start_timeout_writes_the_speculative_turn_and_reschedules_normally()
    {
        var m = Idle();
        m.RequestTurnForUpdate(T0);
        var timeout = Assert.Single(m.TakeSpeculativeTimeouts());
        Assert.Equal(FlowOpResult.Ok, m.TimeOutSpeculativeTurn(timeout, T0.AddSeconds(5)));
        var c = m.TakeChanges();
        Assert.Equal(new[] { EventType.WorkflowTaskScheduled, EventType.WorkflowTaskTimedOut, EventType.WorkflowTaskScheduled },
            c.Events.Select(e => e.EventType));
        Assert.False(m.HasSpeculativeTurn);
        Assert.Equal((7L, 1), (m.Info.Turn.ScheduledEventId, m.Info.Turn.Attempt));
        Assert.Equal(FlowOpResult.Stale, m.TimeOutSpeculativeTurn(timeout, T0.AddSeconds(6)));
    }

    [Fact]
    public void Start_to_close_timeout_of_a_speculative_turn_counts_an_attempt()
    {
        var m = Idle();
        m.RequestTurnForUpdate(T0);
        m.TakeSpeculativeTimeouts();
        m.RecordTurnStarted(5, "poll-2", "worker", T0);
        var timeout = Assert.Single(m.TakeSpeculativeTimeouts());
        Assert.Equal(FlowOpResult.Ok, m.TimeOutSpeculativeTurn(timeout, T0.AddSeconds(10)));
        Assert.Equal(new[] { EventType.WorkflowTaskScheduled, EventType.WorkflowTaskStarted, EventType.WorkflowTaskTimedOut, EventType.WorkflowTaskScheduled },
            m.TakeChanges().Events.Select(e => e.EventType));
        Assert.Equal(2, m.Info.Turn.Attempt);
    }

    [Fact]
    public void Runner_failure_of_a_speculative_turn_writes_its_events()
    {
        var m = StartedSpeculative();
        Assert.Equal(FlowOpResult.Ok, m.FailTurnByRunner(6, WorkflowTaskFailedCause.NonDeterministicError, null, "worker", T0));
        Assert.Equal(new[] { EventType.WorkflowTaskScheduled, EventType.WorkflowTaskStarted, EventType.WorkflowTaskFailed, EventType.WorkflowTaskScheduled },
            m.TakeChanges().Events.Select(e => e.EventType));
    }

    [Fact]
    public void First_turn_or_unprocessed_events_get_a_normal_turn()
    {
        var request = new FlowStartRequest(Realm, "order-1", "req-1", "OrderFlow", "orders", null, null, TimeSpan.FromSeconds(10), "client")
        {
            FirstTurnDelay = null,
        };
        var fresh = FlowMachine.Start(request, Guid.NewGuid(), Guid.NewGuid(), T0);
        Assert.Equal(FlowOpResult.Stale, fresh.RequestTurnForUpdate(T0)); // ilk turn zaten bekliyor

        var m = Idle();
        Assert.Equal(FlowOpResult.Ok, m.RequestTurnForUpdate(T0));
        Assert.True(m.HasSpeculativeTurn);
    }

    [Fact]
    public void Completing_a_normal_turn_with_pending_updates_defers_a_speculative_turn()
    {
        var request = new FlowStartRequest(Realm, "order-1", "req-1", "OrderFlow", "orders", null, null, TimeSpan.FromSeconds(10), "client");
        var m = FlowMachine.Start(request, Guid.NewGuid(), Guid.NewGuid(), T0);
        m.RecordTurnStarted(2, "poll-1", "worker", T0);
        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(3, new TurnCompletion([], "worker") { HasPendingUpdates = true }, T0));
        Assert.Null(m.Info.Turn);
        var c = m.TakeChanges();
        Assert.DoesNotContain(c.Events.SkipWhile(e => e.EventType != EventType.WorkflowTaskCompleted),
            e => e.EventType == EventType.WorkflowTaskScheduled); // yeni turn yazıya girmez
        m.OpenSpeculativeAfterCommit(T0);
        Assert.True(m.HasSpeculativeTurn);
        Assert.NotNull(m.TakeSpeculativeDispatch());
    }

    [Fact]
    public void Speculative_turn_that_shipped_events_is_kept_unless_the_worker_can_take_them_again()
    {
        static FlowMachine AfterTimerTurn()
        {
            var request = new FlowStartRequest(Realm, "order-1", "req-1", "OrderFlow", "orders", null, null, TimeSpan.FromSeconds(10), "client");
            var m = FlowMachine.Start(request, Guid.NewGuid(), Guid.NewGuid(), T0);
            m.RecordTurnStarted(2, "poll-1", "worker", T0);
            var timer = new Temporalio.Api.Command.V1.Command
            {
                CommandType = CommandType.StartTimer,
                StartTimerCommandAttributes = new Temporalio.Api.Command.V1.StartTimerCommandAttributes
                {
                    TimerId = "t1",
                    StartToFireTimeout = Duration.FromTimeSpan(TimeSpan.FromHours(1)),
                },
            };
            m.CompleteTurn(3, new TurnCompletion([timer], "worker"), T0); // 4 Completed, 5 TimerStarted
            m.TakeChanges();
            m.RequestTurnForUpdate(T0);
            m.RecordTurnStarted(6, "poll-2", "worker", T0);
            return m;
        }

        var kept = AfterTimerTurn();
        Assert.Equal(FlowOpResult.Ok, kept.CompleteTurn(7, Completion(Reject("u1")), T0));
        Assert.Contains(kept.TakeChanges().Events, e => e.EventType == EventType.WorkflowTaskCompleted); // eski SDK: yazılır

        var discarded = AfterTimerTurn();
        Assert.Equal(FlowOpResult.Ok, discarded.CompleteTurn(7, Completion(Reject("u1")) with { DiscardSpeculativeWithEvents = true }, T0));
        Assert.Same(FlowChanges.None, discarded.TakeChanges());
    }

    [Fact]
    public void Timer_of_a_discarded_speculative_turn_does_not_time_out_the_next_one_with_the_same_ids()
    {
        var m = Idle();
        m.RequestTurnForUpdate(T0);
        var oldStart = Assert.Single(m.TakeSpeculativeTimeouts());
        m.RecordTurnStarted(5, "poll-2", "worker", T0);
        var oldClose = Assert.Single(m.TakeSpeculativeTimeouts());
        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(6, Completion(Reject("u1")) with { HasPendingUpdates = true }, T0));
        Assert.True(m.LastTurnDiscarded);
        m.OpenSpeculativeAfterCommit(T0); // aynı kimlikler: 5 ve 6
        m.RecordTurnStarted(5, "poll-3", "worker", T0.AddSeconds(1));
        Assert.Equal((5L, 6L), (m.Info.Turn.ScheduledEventId, m.Info.Turn.StartedEventId));

        Assert.Equal(FlowOpResult.Stale, m.TimeOutSpeculativeTurn(oldStart, T0.AddSeconds(5)));
        Assert.Equal(FlowOpResult.Stale, m.TimeOutSpeculativeTurn(oldClose, T0.AddSeconds(10)));
        Assert.True(m.HasSpeculativeTurn);
    }

    [Fact]
    public void Late_completion_for_an_earlier_turn_with_the_same_ids_is_stale()
    {
        var m = StartedSpeculative();
        var firstStart = m.Info.Turn.StartedTime.ToDateTimeOffset();
        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(6, Completion(Reject("u1")) with { HasPendingUpdates = true }, T0));
        m.OpenSpeculativeAfterCommit(T0);
        m.RecordTurnStarted(5, "poll-3", "worker-2", T0.AddSeconds(1));

        Assert.Equal(FlowOpResult.Stale, m.CompleteTurn(6, Completion(Reject("u2")) with { StartedTime = firstStart }, T0));
        Assert.Equal(FlowOpResult.Stale, m.FailTurnByRunner(6, WorkflowTaskFailedCause.Unspecified, null, "worker", T0, firstStart));
        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(6, Completion(Reject("u2")) with { StartedTime = T0.AddSeconds(1) }, T0));
    }

    [Fact]
    public void Heartbeat_completion_of_a_speculative_turn_is_written_and_opens_a_new_turn()
    {
        var m = StartedSpeculative();
        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(6, Completion() with { ForceNewTurn = true }, T0));
        Assert.False(m.LastTurnDiscarded);
        var events = m.TakeChanges().Events;
        Assert.Equal(new[] { EventType.WorkflowTaskScheduled, EventType.WorkflowTaskStarted, EventType.WorkflowTaskCompleted, EventType.WorkflowTaskScheduled },
            events.Select(e => e.EventType));
        Assert.False(m.HasSpeculativeTurn);
    }

    [Fact]
    public void Terminating_drops_an_unstarted_speculative_turn_and_writes_a_started_one()
    {
        var unstarted = Idle();
        Assert.Equal(FlowOpResult.Ok, unstarted.RequestTurnForUpdate(T0));
        Assert.Equal(FlowOpResult.Ok, unstarted.Terminate("elle", null, "client", T0));
        Assert.Equal([EventType.WorkflowExecutionTerminated], unstarted.TakeChanges().Events.Select(e => e.EventType));
        Assert.False(unstarted.HasSpeculativeTurn);

        var started = StartedSpeculative();
        Assert.Equal(FlowOpResult.Ok, started.Terminate("elle", null, "client", T0));
        // Runner turn'ü gördü: olayları yazılır, ForceCloseCommand ile kapanır.
        Assert.Equal([EventType.WorkflowTaskScheduled, EventType.WorkflowTaskStarted, EventType.WorkflowTaskFailed, EventType.WorkflowExecutionTerminated],
            started.TakeChanges().Events.Select(e => e.EventType));
        Assert.False(started.HasSpeculativeTurn);
    }

    [Fact]
    public void Run_timeout_during_a_started_speculative_turn_closes_the_run()
    {
        var m = StartedSpeculative();
        Assert.Equal(FlowOpResult.Ok, m.FireAlarm(new AlarmRecord { RunId = m.Info.RunId, RunTimeout = new RunTimeout() }, T0.AddMinutes(1)));
        Assert.False(m.IsRunning);
        Assert.False(m.HasSpeculativeTurn);
        Assert.Equal(EventType.WorkflowExecutionTimedOut, m.TakeChanges().Events[^1].EventType);
    }

    [Fact]
    public void Continue_as_new_from_a_speculative_turn_writes_its_events_and_the_successor()
    {
        var m = StartedSpeculative();
        var command = new Temporalio.Api.Command.V1.Command
        {
            CommandType = CommandType.ContinueAsNewWorkflowExecution,
            ContinueAsNewWorkflowExecutionCommandAttributes = new Temporalio.Api.Command.V1.ContinueAsNewWorkflowExecutionCommandAttributes(),
        };
        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(6, Completion() with { Commands = [command] }, T0));
        Assert.Equal([EventType.WorkflowTaskScheduled, EventType.WorkflowTaskStarted, EventType.WorkflowTaskCompleted, EventType.WorkflowExecutionContinuedAsNew],
            m.TakeChanges().Events.Select(e => e.EventType));
        Assert.NotNull(m.TakeSuccessor());
        Assert.False(m.HasSpeculativeTurn);
    }

    [Fact]
    public void Extending_a_speculative_turn_returns_the_new_turn_inline()
    {
        var m = StartedSpeculative();
        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(6, Completion() with { ForceNewTurn = true, ReturnNewTurn = true }, T0));
        Assert.True(m.LastTurnStartedInline);
        var changes = m.TakeChanges();
        Assert.Equal([EventType.WorkflowTaskScheduled, EventType.WorkflowTaskStarted, EventType.WorkflowTaskCompleted,
            EventType.WorkflowTaskScheduled, EventType.WorkflowTaskStarted], changes.Events.Select(e => e.EventType));
        Assert.DoesNotContain(changes.Tasks, t => t.Kind == CellQueueKind.Dispatch);
    }

    [Fact]
    public void A_speculative_turn_can_never_be_written()
    {
        var m = Idle();
        m.RequestTurnForUpdate(T0);
        Assert.Throws<InvalidOperationException>(() => FlowCodec.ToSnapshot(m, []));
    }
}
