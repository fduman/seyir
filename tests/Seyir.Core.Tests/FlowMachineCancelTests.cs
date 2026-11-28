using Google.Protobuf.WellKnownTypes;
using Seyir.Core.Flows;
using Temporalio.Api.Command.V1;
using Temporalio.Api.Common.V1;
using Temporalio.Api.Enums.V1;

namespace Seyir.Core.Tests;

/// <summary>Workflow iptali ve sonlandırma (Temporal semantiği).</summary>
public sealed class FlowMachineCancelTests
{
    private static readonly DateTimeOffset T0 = new(2026, 11, 28, 9, 0, 0, TimeSpan.Zero);
    private static readonly RealmId Realm = new(Guid.Parse("8c6b1e0e-3d1a-4b3f-9a52-0d8a2f1f7c11"));

    /// <summary>İlk turn'ü komutsuz bitmiş, boşta bekleyen bir flow.</summary>
    private static FlowMachine Idle()
    {
        var m = FlowMachine.Start(new FlowStartRequest(Realm, "order-1", "req-1", "OrderFlow", "orders", null, null,
            TimeSpan.FromSeconds(10), "client"), Guid.NewGuid(), Guid.NewGuid(), T0);
        Assert.Equal(FlowOpResult.Ok, m.RecordTurnStarted(m.Info.Turn.ScheduledEventId, "poll-1", "worker", T0));
        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(m.Info.Turn.StartedEventId, new TurnCompletion([], "worker"), T0));
        m.TakeChanges();
        return m;
    }

    private static Command CancelCommand() => new()
    {
        CommandType = CommandType.CancelWorkflowExecution,
        CancelWorkflowExecutionCommandAttributes = new CancelWorkflowExecutionCommandAttributes(),
    };

    [Fact]
    public void Cancel_request_schedules_a_turn_and_the_workflow_closes_itself_as_canceled()
    {
        var m = Idle();
        Assert.Equal(FlowOpResult.Ok, m.RequestCancel("artık gerekmiyor", "client", T0));
        var requested = m.TakeChanges().Events;
        Assert.Equal([EventType.WorkflowExecutionCancelRequested, EventType.WorkflowTaskScheduled], requested.Select(e => e.EventType));
        Assert.Equal("artık gerekmiyor", requested[0].WorkflowExecutionCancelRequestedEventAttributes.Cause);
        Assert.True(m.Info.CancelRequested);

        // İkinci istek idempotent: olay yazılmaz.
        Assert.Equal(FlowOpResult.Ok, m.RequestCancel("tekrar", "client", T0));
        Assert.Empty(m.TakeChanges().Events);

        m.RecordTurnStarted(m.Info.Turn.ScheduledEventId, "poll-2", "worker", T0);
        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(m.Info.Turn.StartedEventId, new TurnCompletion([CancelCommand()], "worker"), T0));
        Assert.Equal(EventType.WorkflowExecutionCanceled, m.TakeChanges().Events[^1].EventType);
        Assert.Equal((int)WorkflowExecutionStatus.Canceled, m.Info.Status);
        Assert.Equal(FlowOpResult.Closed, m.RequestCancel("geç", "client", T0));
    }

    [Fact]
    public void Cancel_request_during_a_running_turn_is_buffered()
    {
        var m = Idle();
        m.Signal("wake", null, null, "client", "s-1", T0);
        m.RecordTurnStarted(m.Info.Turn.ScheduledEventId, "poll-2", "worker", T0);
        m.TakeChanges();

        m.RequestCancel("dur", "client", T0);
        Assert.Empty(m.TakeChanges().Events); // gelen kutusunda
        Assert.Single(m.Inbox);

        // Gelen kutusunda iptal isteği varken kapanış reddedilir (UnhandledCommand); turn sonrası yeniden zamanlanır.
        Assert.Equal(FlowOpResult.Rejected, m.CompleteTurn(m.Info.Turn.StartedEventId, new TurnCompletion([CancelCommand()], "worker"), T0));
        Assert.Equal(WorkflowTaskFailedCause.UnhandledCommand, m.LastRejection!.Value.Cause);
        var flushed = m.TakeChanges();
        Assert.True(flushed.ClearInbox);
        Assert.Equal([EventType.WorkflowTaskFailed, EventType.WorkflowExecutionCancelRequested, EventType.WorkflowTaskScheduled],
            flushed.Events.Select(e => e.EventType));

        // Yeni denemede workflow iptal isteğini görür ve kapanır.
        Assert.Equal(2, m.Info.Turn.Attempt);
        m.RecordTurnStarted(m.Info.Turn.ScheduledEventId, "poll-3", "worker", T0);
        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(m.Info.Turn.StartedEventId, new TurnCompletion([CancelCommand()], "worker"), T0));
        Assert.Equal((int)WorkflowExecutionStatus.Canceled, m.Info.Status);
    }

    [Fact]
    public void Cancel_with_pending_timer_closes_in_the_same_turn()
    {
        var m = Idle();
        m.Signal("wake", null, null, "client", "s-1", T0);
        m.RecordTurnStarted(m.Info.Turn.ScheduledEventId, "poll-2", "worker", T0);
        var timer = new Command
        {
            CommandType = CommandType.StartTimer,
            StartTimerCommandAttributes = new StartTimerCommandAttributes { TimerId = "t", StartToFireTimeout = Duration.FromTimeSpan(TimeSpan.FromHours(1)) },
        };
        m.CompleteTurn(m.Info.Turn.StartedEventId, new TurnCompletion([timer], "worker"), T0);
        m.RequestCancel("dur", "client", T0);
        m.RecordTurnStarted(m.Info.Turn.ScheduledEventId, "poll-3", "worker", T0);
        m.TakeChanges();

        var cancelTimer = new Command { CommandType = CommandType.CancelTimer, CancelTimerCommandAttributes = new CancelTimerCommandAttributes { TimerId = "t" } };
        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(m.Info.Turn.StartedEventId, new TurnCompletion([cancelTimer, CancelCommand()], "worker"), T0));
        var events = m.TakeChanges().Events;
        Assert.Equal([EventType.WorkflowTaskCompleted, EventType.TimerCanceled, EventType.WorkflowExecutionCanceled], events.Select(e => e.EventType));
        Assert.Null(m.Info.Turn);
    }

    [Fact]
    public void Oversized_reason_is_rejected()
    {
        var m = Idle();
        string huge = new('x', FlowMachineLimits.Default.MaxReasonBytes + 1);
        Assert.Equal(FlowOpResult.Invalid, m.RequestCancel(huge, "client", T0));
        Assert.Equal(FlowOpResult.Invalid, m.Terminate(huge, null, "client", T0));
        Assert.True(m.IsRunning);
    }

    [Fact]
    public void Cancel_command_must_be_last()
    {
        var m = Idle();
        m.Signal("wake", null, null, "client", "s-1", T0);
        m.RecordTurnStarted(m.Info.Turn.ScheduledEventId, "poll-2", "worker", T0);
        var timer = new Command
        {
            CommandType = CommandType.StartTimer,
            StartTimerCommandAttributes = new StartTimerCommandAttributes { TimerId = "t", StartToFireTimeout = Duration.FromTimeSpan(TimeSpan.FromSeconds(1)) },
        };
        Assert.Equal(FlowOpResult.Rejected, m.CompleteTurn(m.Info.Turn.StartedEventId, new TurnCompletion([CancelCommand(), timer], "worker"), T0));
        Assert.Equal(WorkflowTaskFailedCause.BadCancelWorkflowExecutionAttributes, m.LastRejection!.Value.Cause);
    }

    [Fact]
    public void Terminate_fails_the_running_turn_and_closes_the_run()
    {
        var m = Idle();
        m.Signal("wake", null, null, "client", "s-1", T0);
        m.RecordTurnStarted(m.Info.Turn.ScheduledEventId, "poll-2", "worker", T0);
        m.TakeChanges();

        var details = new Payloads { Payloads_ = { new Payload { Data = Google.Protobuf.ByteString.CopyFromUtf8("x") } } };
        Assert.Equal(FlowOpResult.Ok, m.Terminate("elle", details, "operator", T0.AddSeconds(1)));
        var events = m.TakeChanges().Events;
        Assert.Equal([EventType.WorkflowTaskFailed, EventType.WorkflowExecutionTerminated], events.Select(e => e.EventType));
        Assert.Equal(WorkflowTaskFailedCause.ForceCloseCommand, events[0].WorkflowTaskFailedEventAttributes.Cause);
        Assert.Equal("operator", events[0].WorkflowTaskFailedEventAttributes.Identity);
        Assert.Null(events[0].WorkflowTaskFailedEventAttributes.Failure); // reason yalnızca Terminated'da
        var terminated = events[1].WorkflowExecutionTerminatedEventAttributes;
        Assert.Equal("elle", terminated.Reason);
        Assert.Equal("operator", terminated.Identity);
        Assert.Equal(details, terminated.Details);
        Assert.Equal((int)WorkflowExecutionStatus.Terminated, m.Info.Status);

        Assert.Equal(FlowOpResult.Closed, m.Terminate("yine", null, "operator", T0));
        // Sonlandırılan turn'ün geç gelen tamamlanması reddedilir.
        Assert.Equal(FlowOpResult.Closed, m.CompleteTurn(3, new TurnCompletion([], "worker"), T0));
    }

    [Fact]
    public void Terminate_flushes_buffered_events_between_the_failed_turn_and_terminated()
    {
        var m = Idle();
        m.Signal("wake", null, null, "client", "s-1", T0);
        m.RecordTurnStarted(m.Info.Turn.ScheduledEventId, "poll-2", "worker", T0);
        m.Signal("later", null, null, "client", "s-2", T0);
        m.TakeChanges();

        m.Terminate("elle", null, "operator", T0);
        var changes = m.TakeChanges();
        Assert.True(changes.ClearInbox);
        Assert.Equal([EventType.WorkflowTaskFailed, EventType.WorkflowExecutionSignaled, EventType.WorkflowExecutionTerminated],
            changes.Events.Select(e => e.EventType));
    }

    [Fact]
    public void Terminate_with_a_scheduled_but_unstarted_turn_writes_no_turn_failure()
    {
        var m = Idle();
        m.Signal("wake", null, null, "client", "s-1", T0); // turn zamanlandı, başlamadı
        m.TakeChanges();
        m.Terminate("elle", null, "operator", T0);
        Assert.Equal([EventType.WorkflowExecutionTerminated], m.TakeChanges().Events.Select(e => e.EventType));
        Assert.Equal(FlowOpResult.Closed, m.RecordTurnStarted(3, "poll-late", "worker", T0));
    }

    [Fact]
    public void Terminate_of_an_idle_run_writes_only_the_terminated_event()
    {
        var m = Idle();
        Assert.Equal(FlowOpResult.Ok, m.Terminate("bitti", null, "operator", T0));
        Assert.Equal([EventType.WorkflowExecutionTerminated], m.TakeChanges().Events.Select(e => e.EventType));
    }
}
