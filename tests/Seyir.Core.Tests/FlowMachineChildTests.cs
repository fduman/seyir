using Google.Protobuf.WellKnownTypes;
using Seyir.Core.Flows;
using Seyir.Core.Queues;
using Seyir.Protocol.Node;
using Seyir.Protocol.Persistence;
using Temporalio.Api.Command.V1;
using Temporalio.Api.Common.V1;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.History.V1;

namespace Seyir.Core.Tests;

/// <summary>Child workflow: başlatma, başlama ve kapanış sonuçları, ebeveyn bilgisi ve kapanış işleri (Temporal semantiği).</summary>
public sealed class FlowMachineChildTests
{
    private static readonly DateTimeOffset T0 = new(2026, 11, 28, 9, 0, 0, TimeSpan.Zero);
    private static readonly RealmId Realm = RealmNames.IdOf("orders-ns");

    private static FlowStartRequest Request(string flowId = "parent", FlowParent? parent = null) =>
        new(Realm, flowId, "req-1", "OrderFlow", "orders", null, null, TimeSpan.FromSeconds(10), "client")
        {
            RealmName = "orders-ns",
            Parent = parent,
        };

    private static FlowMachine Running(FlowStartRequest? request = null, FlowMachineLimits? limits = null)
    {
        var m = FlowMachine.Start(request ?? Request(), Guid.NewGuid(), Guid.NewGuid(), T0, limits);
        StartTurn(m);
        m.TakeChanges();
        return m;
    }

    private static void StartTurn(FlowMachine m) =>
        Assert.Equal(FlowOpResult.Ok, m.RecordTurnStarted(m.Info.Turn.ScheduledEventId, $"poll-{m.Info.Turn.ScheduledEventId}", "worker", T0));

    private static FlowOpResult Complete(FlowMachine m, params Command[] commands) =>
        m.CompleteTurn(m.Info.Turn.StartedEventId, new TurnCompletion(commands, "worker"), T0);

    private static Command StartChild(string workflowId = "child-1", ParentClosePolicy policy = ParentClosePolicy.Unspecified, string taskQueue = "") => new()
    {
        CommandType = CommandType.StartChildWorkflowExecution,
        StartChildWorkflowExecutionCommandAttributes = new StartChildWorkflowExecutionCommandAttributes
        {
            WorkflowId = workflowId,
            WorkflowType = new WorkflowType { Name = "ChildFlow" },
            TaskQueue = taskQueue.Length > 0 ? new Temporalio.Api.TaskQueue.V1.TaskQueue { Name = taskQueue } : null,
            ParentClosePolicy = policy,
            WorkflowExecutionTimeout = Duration.FromTimeSpan(TimeSpan.FromMinutes(5)),
        },
    };

    private static Command CompleteCommand() => new()
    {
        CommandType = CommandType.CompleteWorkflowExecution,
        CompleteWorkflowExecutionCommandAttributes = new CompleteWorkflowExecutionCommandAttributes(),
    };

    private static HistoryEvent CompletedEvent(string result) => new()
    {
        EventType = EventType.WorkflowExecutionCompleted,
        WorkflowExecutionCompletedEventAttributes = new WorkflowExecutionCompletedEventAttributes
        {
            Result = new Payloads { Payloads_ = { new Payload { Data = Google.Protobuf.ByteString.CopyFromUtf8(result) } } },
        },
    };

    [Fact]
    public void Start_child_writes_the_initiated_event_with_Temporal_defaults_and_a_pending_child()
    {
        var m = Running();
        Assert.Equal(FlowOpResult.Ok, Complete(m, StartChild()));
        var changes = m.TakeChanges();
        var initiated = changes.Events.Single(e => e.EventType == EventType.StartChildWorkflowExecutionInitiated);
        var attrs = initiated.StartChildWorkflowExecutionInitiatedEventAttributes;
        Assert.Equal(("orders", ParentClosePolicy.Terminate), (attrs.TaskQueue.Name, attrs.ParentClosePolicy)); // ebeveynin task queue'su
        Assert.Equal(TimeSpan.FromMinutes(5), attrs.WorkflowRunTimeout.ToTimeSpan()); // zincir süresine eşitlendi
        Assert.Equal(TimeSpan.FromSeconds(10), attrs.WorkflowTaskTimeout.ToTimeSpan());
        Assert.Equal(("orders-ns", Realm.ToString()), (attrs.Namespace, attrs.NamespaceId));

        var link = m.Links[initiated.EventId];
        Assert.Equal((LinkKind.Child, "ChildFlow", "child-1", ""), (link.Kind, link.WorkflowType, link.Execution.WorkflowId, link.StartedRunId));
        Assert.Contains(changes.Tasks, t => t.Kind == CellQueueKind.Relay && ((RelayRecord)t.Record).InitiatedEventId == initiated.EventId);
        Assert.True(((WaitReason)m.Info.WaitReasons).HasFlag(WaitReason.ChildWorkflow));
    }

    [Fact]
    public void Started_and_completed_child_are_recorded_and_linked()
    {
        var m = Running();
        Complete(m, StartChild());
        long id = m.Links.Keys.Single();
        m.TakeChanges();
        string runId = Guid.NewGuid().ToString();

        Assert.Equal(FlowOpResult.Ok, m.RecordChildStarted(id, runId, null, T0));
        var started = m.TakeChanges().Events[0];
        Assert.Equal(EventType.ChildWorkflowExecutionStarted, started.EventType);
        Assert.Equal((id, runId), (started.ChildWorkflowExecutionStartedEventAttributes.InitiatedEventId,
            started.ChildWorkflowExecutionStartedEventAttributes.WorkflowExecution.RunId));
        Assert.Equal(started.EventId, m.Links[id].StartedEventId);
        Assert.Equal(FlowOpResult.Stale, m.RecordChildStarted(id, runId, null, T0)); // tekrar
        Assert.Equal(FlowOpResult.Stale, m.RecordLinkOutcome(id, DeliverOutcome.AlreadyStarted, T0)); // başladıktan sonra her sonuç tekrardır

        var child = new WorkflowExecution { WorkflowId = "child-1", RunId = runId };
        Assert.Equal(FlowOpResult.Stale, m.RecordChildClosed(id, child, Guid.NewGuid().ToString(), CompletedEvent("x"), T0)); // başka zincir
        Assert.Equal(FlowOpResult.Ok, m.RecordChildClosed(id, child, runId, CompletedEvent("\"bitti\""), T0));
        var closed = m.TakeChanges().Events.Single(e => e.EventType == EventType.ChildWorkflowExecutionCompleted).ChildWorkflowExecutionCompletedEventAttributes;
        Assert.Equal((id, started.EventId, "\"bitti\"", "ChildFlow"), (closed.InitiatedEventId, closed.StartedEventId,
            closed.Result.Payloads_[0].Data.ToStringUtf8(), closed.WorkflowType.Name));
        Assert.Empty(m.Links);
    }

    [Fact]
    public void Child_that_cannot_start_fails_with_workflow_already_exists()
    {
        var m = Running();
        Complete(m, StartChild());
        long id = m.Links.Keys.Single();
        m.TakeChanges();
        Assert.Equal(FlowOpResult.Ok, m.RecordLinkOutcome(id, DeliverOutcome.AlreadyStarted, T0));
        var failed = m.TakeChanges().Events[0].StartChildWorkflowExecutionFailedEventAttributes;
        Assert.Equal((StartChildWorkflowExecutionFailedCause.WorkflowAlreadyExists, "child-1", id), (failed.Cause, failed.WorkflowId, failed.InitiatedEventId));
        Assert.Empty(m.Links);
    }

    [Fact]
    public void Buffered_started_and_closed_events_get_linked_ids_when_flushed()
    {
        var m = Running();
        Complete(m, StartChild());
        long id = m.Links.Keys.Single();
        m.Signal("wake", null, null, "client", "s-1", T0);
        StartTurn(m);
        m.TakeChanges();

        string runId = Guid.NewGuid().ToString();
        m.RecordChildStarted(id, runId, null, T0);
        m.RecordChildClosed(id, new WorkflowExecution { WorkflowId = "child-1", RunId = runId }, runId, CompletedEvent("1"), T0);
        Assert.Equal(2, m.TakeChanges().InboxAppend.Count);

        Complete(m);
        var events = m.TakeChanges().Events;
        var started = events.Single(e => e.EventType == EventType.ChildWorkflowExecutionStarted);
        var closed = events.Single(e => e.EventType == EventType.ChildWorkflowExecutionCompleted);
        Assert.Equal(started.EventId, closed.ChildWorkflowExecutionCompletedEventAttributes.StartedEventId);
    }

    [Fact]
    public void Close_reported_before_the_start_outcome_writes_started_first()
    {
        var m = Running();
        Complete(m, StartChild());
        long id = m.Links.Keys.Single();
        m.TakeChanges();
        string runId = Guid.NewGuid().ToString();
        var failed = new HistoryEvent
        {
            EventType = EventType.WorkflowExecutionFailed,
            WorkflowExecutionFailedEventAttributes = new() { Failure = new Temporalio.Api.Failure.V1.Failure { Message = "boom" }, RetryState = RetryState.RetryPolicyNotSet },
        };
        Assert.Equal(FlowOpResult.Ok, m.RecordChildClosed(id, new WorkflowExecution { WorkflowId = "child-1", RunId = runId }, runId, failed, T0));
        var events = m.TakeChanges().Events;
        Assert.Equal([EventType.ChildWorkflowExecutionStarted, EventType.ChildWorkflowExecutionFailed, EventType.WorkflowTaskScheduled],
            events.Select(e => e.EventType));
        var attrs = events[1].ChildWorkflowExecutionFailedEventAttributes;
        Assert.Equal((events[0].EventId, "boom", RetryState.RetryPolicyNotSet), (attrs.StartedEventId, attrs.Failure.Message, attrs.RetryState));
        Assert.Equal(FlowOpResult.Stale, m.RecordChildStarted(id, runId, null, T0)); // geç gelen başlatma sonucu
    }

    [Fact]
    public void Invalid_start_child_commands_fail_the_turn()
    {
        var missingType = StartChild();
        missingType.StartChildWorkflowExecutionCommandAttributes.WorkflowType = null;
        var crossRealm = StartChild();
#pragma warning disable CS0612
        crossRealm.StartChildWorkflowExecutionCommandAttributes.Namespace = "payments";
#pragma warning restore CS0612
        foreach (var (command, message) in new[] { (StartChild(""), "WorkflowId"), (missingType, "WorkflowType"), (crossRealm, "cross namespace"),
                     (StartChild(taskQueue: "/_sys/x"), "TaskQueue") })
        {
            var m = Running();
            Assert.Equal(FlowOpResult.Rejected, Complete(m, command));
            Assert.Equal(WorkflowTaskFailedCause.BadStartChildExecutionAttributes, m.LastRejection!.Value.Cause);
            Assert.Contains(message, m.LastRejection.Value.Message, StringComparison.Ordinal);
        }

        var n = Running();
        var cancelSameChild = new Command
        {
            CommandType = CommandType.RequestCancelExternalWorkflowExecution,
            RequestCancelExternalWorkflowExecutionCommandAttributes = new() { WorkflowId = "child-1" },
        };
        Assert.Equal(FlowOpResult.Rejected, Complete(n, StartChild(), cancelSameChild));
        Assert.Equal(WorkflowTaskFailedCause.BadRequestCancelExternalWorkflowExecutionAttributes, n.LastRejection!.Value.Cause);

        var o = Running(limits: FlowMachineLimits.Default with { MaxPendingChildren = 1 });
        Assert.Equal(FlowOpResult.Rejected, Complete(o, StartChild("a"), StartChild("b")));
        Assert.Equal(WorkflowTaskFailedCause.PendingChildWorkflowsLimitExceeded, o.LastRejection!.Value.Cause);
    }

    [Fact]
    public void Child_run_knows_its_parent_and_reports_its_close_once_the_chain_ends()
    {
        var parent = new FlowParent(Realm.ToString(), "orders-ns", "parent", Guid.NewGuid().ToString(), InitiatedEventId: 5);
        var m = FlowMachine.Start(Request("child-1", parent), Guid.NewGuid(), Guid.NewGuid(), T0);
        var started = m.TakeChanges().Events[0].WorkflowExecutionStartedEventAttributes;
        Assert.Equal(("orders-ns", "parent", parent.RunId, 5L), (started.ParentWorkflowNamespace, started.ParentWorkflowExecution.WorkflowId,
            started.ParentWorkflowExecution.RunId, started.ParentInitiatedEventId));
        Assert.True(m.IsChildOf(new WorkflowExecution { WorkflowId = "parent", RunId = parent.RunId }));

        // Continue-as-new: ardıl ebeveyni devralır, bildirim zincirin sonunda yapılır.
        StartTurn(m);
        var cont = new Command { CommandType = CommandType.ContinueAsNewWorkflowExecution, ContinueAsNewWorkflowExecutionCommandAttributes = new() };
        Complete(m, cont);
        var continued = m.TakeChanges();
        Assert.DoesNotContain(continued.Tasks, t => t.Kind == CellQueueKind.Relay);
        Assert.Equal(parent, m.TakeSuccessor()!.Request.Parent);

        var n = FlowMachine.Start(Request("child-1", parent), Guid.NewGuid(), Guid.NewGuid(), T0);
        StartTurn(n);
        n.TakeChanges();
        Complete(n, CompleteCommand());
        var closing = n.TakeChanges();
        long closeId = closing.Events[^1].EventId;
        Assert.Equal(LinkKind.Close, n.Links[closeId].Kind);
        Assert.Equal(closeId, ((RelayRecord)closing.Tasks.Single(t => t.Kind == CellQueueKind.Relay).Record).InitiatedEventId);

        // Kapanış işleri kapanmış run'da da ertelenip yeniden kuyruğa girer, sonunda silinir.
        Assert.Equal(FlowOpResult.Ok, n.DeferLink(closeId, T0));
        var retry = (AlarmRecord)n.TakeChanges().Tasks.Single(t => t.Kind == CellQueueKind.Alarm).Record;
        Assert.Equal(FlowOpResult.Ok, n.FireAlarm(retry, T0.AddSeconds(1)));
        Assert.Contains(n.TakeChanges().Tasks, t => t.Kind == CellQueueKind.Relay);
        Assert.Equal(FlowOpResult.Ok, n.RecordLinkOutcome(closeId, DeliverOutcome.Delivered, T0));
        Assert.Empty(n.Links);
    }

    [Fact]
    public void Parent_close_keeps_work_for_children_whose_policy_is_not_abandon()
    {
        var m = Running();
        Complete(m, StartChild("t", ParentClosePolicy.Terminate), StartChild("a", ParentClosePolicy.Abandon), StartChild("n"));
        var ids = m.Links.Values.OrderBy(l => l.InitiatedEventId).Select(l => l.InitiatedEventId).ToArray();
        m.RecordChildStarted(ids[0], Guid.NewGuid().ToString(), null, T0);
        m.RecordChildStarted(ids[1], Guid.NewGuid().ToString(), null, T0);
        StartTurn(m);
        m.TakeChanges();

        Complete(m, CompleteCommand());
        var closing = m.TakeChanges();
        Assert.Single(m.Links.Values, l => l.Kind == LinkKind.Close);

        var abandonOnly = Running();
        Complete(abandonOnly, StartChild("a", ParentClosePolicy.Abandon));
        abandonOnly.RecordChildStarted(abandonOnly.Links.Keys.Single(), Guid.NewGuid().ToString(), null, T0);
        StartTurn(abandonOnly);
        abandonOnly.TakeChanges();
        Complete(abandonOnly, CompleteCommand());
        Assert.DoesNotContain(abandonOnly.TakeChanges().Tasks, t => t.Kind == CellQueueKind.Relay);
        Assert.NotEmpty(closing.Tasks);
    }

    [Fact]
    public void Retrying_child_does_not_report_its_close_but_still_applies_the_close_policy()
    {
        var parent = new FlowParent(Realm.ToString(), "orders-ns", "parent", Guid.NewGuid().ToString(), InitiatedEventId: 5);
        var request = Request("child-1", parent) with { RetryPolicy = new RetryPolicy { MaximumAttempts = 3 } };
        var m = Running(request);
        Complete(m, StartChild("grandchild"));
        m.RecordChildStarted(m.Links.Keys.Single(), Guid.NewGuid().ToString(), null, T0);
        StartTurn(m);
        m.TakeChanges();

        var fail = new Command
        {
            CommandType = CommandType.FailWorkflowExecution,
            FailWorkflowExecutionCommandAttributes = new() { Failure = new Temporalio.Api.Failure.V1.Failure { Message = "tekrar dene" } },
        };
        Complete(m, fail);
        m.TakeChanges();
        Assert.NotNull(m.TakeSuccessor()); // zincir sürüyor
        var close = m.Links.Values.Single(l => l.Kind == LinkKind.Close);
        Assert.False(close.NotifyParent); // ebeveyne ardılın kapanışı bildirilir
    }
}
