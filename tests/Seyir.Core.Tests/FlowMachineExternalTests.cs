using Seyir.Core.Flows;
using Seyir.Core.Ports;
using Seyir.Core.Queues;
using Seyir.Protocol.Node;
using Seyir.Protocol.Persistence;
using Temporalio.Api.Command.V1;
using Temporalio.Api.Common.V1;
using Temporalio.Api.Enums.V1;

namespace Seyir.Core.Tests;

/// <summary>Başka bir workflow'a signal ve iptal isteği: başlatma, bekleyen kayıt, relay task'ı ve sonuç (Temporal semantiği).</summary>
public sealed class FlowMachineExternalTests
{
    private static readonly DateTimeOffset T0 = new(2026, 11, 28, 9, 0, 0, TimeSpan.Zero);
    private static readonly RealmId Realm = RealmNames.IdOf("orders-ns");

    private static FlowMachine Running(FlowMachineLimits? limits = null)
    {
        var request = new FlowStartRequest(Realm, "sender", "req-1", "SenderFlow", "orders", null, null, TimeSpan.FromSeconds(10), "client")
        {
            RealmName = "orders-ns",
        };
        var m = FlowMachine.Start(request, Guid.NewGuid(), Guid.NewGuid(), T0, limits);
        Assert.Equal(FlowOpResult.Ok, m.RecordTurnStarted(m.Info.Turn.ScheduledEventId, "poll-1", "worker", T0));
        m.TakeChanges();
        return m;
    }

    private static Command SignalCommand(string workflowId = "receiver", string runId = "", string signal = "go", string ns = "",
        Payloads? input = null) => new()
    {
        CommandType = CommandType.SignalExternalWorkflowExecution,
        SignalExternalWorkflowExecutionCommandAttributes = new SignalExternalWorkflowExecutionCommandAttributes
        {
#pragma warning disable CS0612 // namespace kullanımdan kalktı; SDK'lar gönderir
            Namespace = ns,
#pragma warning restore CS0612
            Execution = new WorkflowExecution { WorkflowId = workflowId, RunId = runId },
            SignalName = signal,
            Input = input,
        },
    };

    private static Command CancelCommand(string workflowId = "receiver", string reason = "artık gerekmiyor") => new()
    {
        CommandType = CommandType.RequestCancelExternalWorkflowExecution,
        RequestCancelExternalWorkflowExecutionCommandAttributes = new RequestCancelExternalWorkflowExecutionCommandAttributes
        {
            WorkflowId = workflowId,
            Reason = reason,
        },
    };

    private static FlowOpResult Complete(FlowMachine m, params Command[] commands) =>
        m.CompleteTurn(m.Info.Turn.StartedEventId, new TurnCompletion(commands, "worker"), T0);

    [Fact]
    public void Signal_external_writes_the_initiated_event_a_pending_link_and_a_relay_task()
    {
        var m = Running();
        Assert.Equal(FlowOpResult.Ok, Complete(m, SignalCommand()));
        var changes = m.TakeChanges();

        var initiated = changes.Events.Single(e => e.EventType == EventType.SignalExternalWorkflowExecutionInitiated);
        var attrs = initiated.SignalExternalWorkflowExecutionInitiatedEventAttributes;
        Assert.Equal("orders-ns", attrs.Namespace); // komutta yok: çalıştırmanın realm'i
        Assert.Equal(Realm.ToString(), attrs.NamespaceId);
        Assert.Equal("receiver", attrs.WorkflowExecution.WorkflowId);
        Assert.Equal("go", attrs.SignalName);
        Assert.Equal(changes.Events.Single(e => e.EventType == EventType.WorkflowTaskCompleted).EventId, attrs.WorkflowTaskCompletedEventId);

        var link = m.Links[initiated.EventId];
        Assert.Equal(LinkKind.Signal, link.Kind);
        Assert.Equal($"{m.Info.RunId}:{initiated.EventId}", link.RequestId); // her teslim denemesinde aynı
        Assert.Equal(changes.Events[0].EventId, link.InitiatedEventBatchId); // yazının (journal düğümünün) ilk olayı
        Assert.Equal([initiated.EventId], changes.UpsertLinks);
        var relay = (RelayRecord)changes.Tasks.Single(t => t.Kind == CellQueueKind.Relay).Record;
        Assert.Equal((m.Info.FlowId, m.Info.RunId, initiated.EventId), (relay.FlowId, relay.RunId, relay.InitiatedEventId));
        Assert.True(((WaitReason)m.Info.WaitReasons).HasFlag(WaitReason.ExternalCall));
    }

    [Fact]
    public void Delivered_signal_records_the_outcome_and_schedules_a_turn()
    {
        var m = Running();
        Complete(m, SignalCommand(runId: "6f1c2b3a-0d4e-4f5a-9b8c-7d6e5f4a3b2c"));
        long id = m.Links.Keys.Single();
        m.TakeChanges();

        Assert.Equal(FlowOpResult.Ok, m.RecordLinkOutcome(id, DeliverOutcome.Delivered, T0.AddSeconds(1)));
        var changes = m.TakeChanges();
        Assert.Equal([EventType.ExternalWorkflowExecutionSignaled, EventType.WorkflowTaskScheduled], changes.Events.Select(e => e.EventType));
        var signaled = changes.Events[0].ExternalWorkflowExecutionSignaledEventAttributes;
        Assert.Equal(id, signaled.InitiatedEventId);
        Assert.Equal("6f1c2b3a-0d4e-4f5a-9b8c-7d6e5f4a3b2c", signaled.WorkflowExecution.RunId);
        Assert.Empty(m.Links);
        Assert.Equal([id], changes.DeleteLinks);
        Assert.False(((WaitReason)m.Info.WaitReasons).HasFlag(WaitReason.ExternalCall));

        // Tekrarlanan sonuç (kuyruk aynı işi yeniden işledi) yazılmaz.
        Assert.Equal(FlowOpResult.Stale, m.RecordLinkOutcome(id, DeliverOutcome.Delivered, T0.AddSeconds(2)));
    }

    [Theory]
    [InlineData(DeliverOutcome.NotFound, SignalExternalWorkflowExecutionFailedCause.ExternalWorkflowExecutionNotFound)]
    [InlineData(DeliverOutcome.SignalLimitExceeded, SignalExternalWorkflowExecutionFailedCause.SignalCountLimitExceeded)]
    public void Failed_signal_records_the_cause(DeliverOutcome outcome, SignalExternalWorkflowExecutionFailedCause cause)
    {
        var m = Running();
        Complete(m, SignalCommand());
        long id = m.Links.Keys.Single();
        m.TakeChanges();

        m.RecordLinkOutcome(id, outcome, T0);
        var failed = m.TakeChanges().Events[0].SignalExternalWorkflowExecutionFailedEventAttributes;
        Assert.Equal(cause, failed.Cause);
        // Temporal: workflow_task_completed_event_id boş yazılır.
        Assert.Equal((id, 0L, "receiver"), (failed.InitiatedEventId, failed.WorkflowTaskCompletedEventId, failed.WorkflowExecution.WorkflowId));
    }

    [Fact]
    public void Cancel_external_records_the_request_and_its_outcome()
    {
        var m = Running();
        Assert.Equal(FlowOpResult.Ok, Complete(m, CancelCommand(), CancelCommand("other")));
        var initiated = m.TakeChanges().Events.Where(e => e.EventType == EventType.RequestCancelExternalWorkflowExecutionInitiated).ToList();
        Assert.Equal(2, initiated.Count);
        Assert.Equal("artık gerekmiyor", initiated[0].RequestCancelExternalWorkflowExecutionInitiatedEventAttributes.Reason);
        Assert.All(m.Links.Values, l => Assert.Equal(LinkKind.Cancel, l.Kind));

        m.RecordLinkOutcome(initiated[0].EventId, DeliverOutcome.Delivered, T0);
        m.RecordLinkOutcome(initiated[1].EventId, DeliverOutcome.NotFound, T0);
        var events = m.TakeChanges().Events;
        Assert.Equal([EventType.ExternalWorkflowExecutionCancelRequested, EventType.WorkflowTaskScheduled, EventType.RequestCancelExternalWorkflowExecutionFailed],
            events.Select(e => e.EventType));
        Assert.Equal(CancelExternalWorkflowExecutionFailedCause.ExternalWorkflowExecutionNotFound,
            events[2].RequestCancelExternalWorkflowExecutionFailedEventAttributes.Cause);
    }

    [Fact]
    public void Outcome_during_a_running_turn_is_buffered_until_the_turn_ends()
    {
        var m = Running();
        Complete(m, SignalCommand());
        long id = m.Links.Keys.Single();
        m.Signal("wake", null, null, "client", "s-1", T0); // yeni turn
        m.RecordTurnStarted(m.Info.Turn.ScheduledEventId, "poll-2", "worker", T0);
        m.TakeChanges();

        m.RecordLinkOutcome(id, DeliverOutcome.Delivered, T0);
        var buffered = m.TakeChanges();
        Assert.Empty(buffered.Events);
        Assert.Equal(EventType.ExternalWorkflowExecutionSignaled, buffered.InboxAppend.Single().EventType);

        // Sonuç gelen kutusundayken workflow kapanamaz (Temporal: UnhandledCommand).
        var close = new Command { CommandType = CommandType.CompleteWorkflowExecution, CompleteWorkflowExecutionCommandAttributes = new() };
        Assert.Equal(FlowOpResult.Rejected, Complete(m, close));
        Assert.Equal(WorkflowTaskFailedCause.UnhandledCommand, m.LastRejection!.Value.Cause);
    }

    [Fact]
    public void Explicit_namespace_targets_that_realm_only_when_cross_realm_commands_are_allowed()
    {
        var m = Running(FlowMachineLimits.Default with { AllowCrossRealmCommands = true });
        Complete(m, SignalCommand(ns: "payments"));
        var link = m.Links.Values.Single();
        Assert.Equal(("payments", RealmNames.IdOf("payments").ToString()), (link.Namespace, link.NamespaceId));

        // Varsayılan: kapalı (Temporal: system.enableCrossNamespaceCommands). Kendi realm'inin adı başka realm sayılmaz.
        var n = Running();
        Assert.Equal(FlowOpResult.Rejected, Complete(n, SignalCommand(ns: "payments")));
        Assert.Equal("cross namespace commands are not allowed", n.LastRejection!.Value.Message);
        var o = Running();
        Assert.Equal(FlowOpResult.Ok, Complete(o, SignalCommand(ns: "orders-ns")));
    }

    [Fact]
    public void Unreachable_target_defers_the_delivery_with_backoff()
    {
        var m = Running();
        Complete(m, SignalCommand());
        long id = m.Links.Keys.Single();
        m.TakeChanges();

        Assert.Equal(FlowOpResult.Ok, m.DeferLink(id, T0));
        var first = m.TakeChanges();
        var alarm = first.Tasks.Single(t => t.Kind == CellQueueKind.Alarm);
        Assert.Equal(T0 + FlowMachine.RelayBackoff(1), alarm.FireAt);
        Assert.Empty(first.Events);

        m.DeferLink(id, T0.AddSeconds(1));
        var second = (AlarmRecord)m.TakeChanges().Tasks.Single(t => t.Kind == CellQueueKind.Alarm).Record;
        Assert.Equal(FlowOpResult.Stale, m.FireAlarm((AlarmRecord)alarm.Record, T0.AddSeconds(1))); // eski deneme
        Assert.Equal(FlowOpResult.Ok, m.FireAlarm(second, T0.AddSeconds(3)));
        var relay = (RelayRecord)m.TakeChanges().Tasks.Single(t => t.Kind == CellQueueKind.Relay).Record;
        Assert.Equal(id, relay.InitiatedEventId);

        Assert.Equal(TimeSpan.FromSeconds(60), FlowMachine.RelayBackoff(30));
        m.RecordLinkOutcome(id, DeliverOutcome.Delivered, T0);
        Assert.Equal(FlowOpResult.Stale, m.DeferLink(id, T0));
    }

    [Fact]
    public void Outcome_after_the_run_closed_is_ignored()
    {
        var m = Running();
        Complete(m, SignalCommand());
        long id = m.Links.Keys.Single();
        m.Terminate("bitti", null, "operator", T0);
        m.TakeChanges();
        Assert.Equal(FlowOpResult.Closed, m.RecordLinkOutcome(id, DeliverOutcome.Delivered, T0));
        Assert.Empty(m.TakeChanges().Events);
    }

    [Theory]
    [InlineData("", "", "go", "WorkflowId is not set")]
    [InlineData("receiver", "not-a-uuid", "go", "Invalid RunId")]
    [InlineData("receiver", "", "", "SignalName is not set")]
    public void Invalid_signal_external_fails_the_turn(string workflowId, string runId, string signal, string message)
    {
        var m = Running();
        Assert.Equal(FlowOpResult.Rejected, Complete(m, SignalCommand(workflowId, runId, signal)));
        Assert.Equal(WorkflowTaskFailedCause.BadSignalWorkflowExecutionAttributes, m.LastRejection!.Value.Cause);
        Assert.Contains(message, m.LastRejection.Value.Message, StringComparison.Ordinal);
        Assert.Empty(m.Links);
    }

    [Fact]
    public void Invalid_cancel_external_fails_the_turn()
    {
        var m = Running();
        Assert.Equal(FlowOpResult.Rejected, Complete(m, CancelCommand(workflowId: "")));
        Assert.Equal(WorkflowTaskFailedCause.BadRequestCancelExternalWorkflowExecutionAttributes, m.LastRejection!.Value.Cause);

        var n = Running();
        Assert.Equal(FlowOpResult.Rejected, Complete(n, CancelCommand(reason: new string('x', FlowMachineLimits.Default.MaxReasonBytes + 1))));
        Assert.Equal(WorkflowTaskFailedCause.BadRequestCancelExternalWorkflowExecutionAttributes, n.LastRejection!.Value.Cause);

        var o = Running();
        Assert.Equal(FlowOpResult.Rejected, Complete(o, CancelCommand(workflowId: new string('w', FlowMachineLimits.Default.MaxIdBytes + 1))));
        Assert.Contains("exceeds length limit", o.LastRejection!.Value.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void Oversized_signal_input_terminates_the_run()
    {
        var m = Running();
        var input = new Payloads { Payloads_ = { new Payload { Data = Google.Protobuf.ByteString.CopyFrom(new byte[FlowMachineLimits.Default.MaxPayloadBytes + 1]) } } };
        Assert.Equal(FlowOpResult.Rejected, Complete(m, SignalCommand(input: input)));
        Assert.Equal((int)WorkflowExecutionStatus.Terminated, m.Info.Status);
    }

    [Fact]
    public void Pending_external_limits_fail_the_turn()
    {
        var limits = FlowMachineLimits.Default with { MaxPendingExternalSignals = 1, MaxPendingExternalCancels = 1 };
        var m = Running(limits);
        Assert.Equal(FlowOpResult.Rejected, Complete(m, SignalCommand(), SignalCommand("second")));
        Assert.Equal(WorkflowTaskFailedCause.PendingSignalsLimitExceeded, m.LastRejection!.Value.Cause);

        var n = Running(limits);
        Assert.Equal(FlowOpResult.Rejected, Complete(n, CancelCommand(), CancelCommand("second")));
        Assert.Equal(WorkflowTaskFailedCause.PendingRequestCancelLimitExceeded, n.LastRejection!.Value.Cause);
    }

    [Fact]
    public void Pending_links_survive_a_reload()
    {
        var m = Running();
        Complete(m, SignalCommand());
        var changes = m.TakeChanges();
        var snapshot = FlowCodec.ToSnapshot(m, []);
        var reloaded = FlowCodec.Load(new FlowRecord(snapshot, []));
        Assert.Equal(m.Links, reloaded.Links);
        Assert.True(((WaitReason)reloaded.Info.WaitReasons).HasFlag(WaitReason.ExternalCall));

        var mutation = FlowCodec.ToMutation(m, changes, 1, []);
        Assert.Equal(m.Links.Keys, mutation.UpsertLinks.Keys);
    }

    [Fact]
    public void Signal_from_another_workflow_carries_the_sender_and_is_deduplicated_after_close()
    {
        var m = Running();
        var sender = new WorkflowExecution { WorkflowId = "other", RunId = Guid.NewGuid().ToString() };
        Assert.Equal(FlowOpResult.Ok, m.Signal("go", null, null, "history-service", "other-run:5", T0, sender));
        var signaled = m.TakeChanges().InboxAppend.Single().WorkflowExecutionSignaledEventAttributes;
        Assert.Equal(sender, signaled.ExternalWorkflowExecution);

        m.Terminate("bitti", null, "operator", T0);
        // Temporal: teslim edilmiş signal'ın tekrarı, hedef kapandıktan sonra da başarılıdır.
        Assert.Equal(FlowOpResult.Ok, m.Signal("go", null, null, "history-service", "other-run:5", T0, sender));
        Assert.Equal(FlowOpResult.Closed, m.Signal("go", null, null, "history-service", "other-run:6", T0, sender));
        Assert.False(m.IsChildOf(sender));
    }

    [Fact]
    public void Cancel_request_from_another_workflow_carries_the_sender()
    {
        var m = Running();
        Complete(m);
        m.TakeChanges();
        var sender = new WorkflowExecution { WorkflowId = "other", RunId = Guid.NewGuid().ToString() };
        Assert.Equal(FlowOpResult.Ok, m.RequestCancel("dur", "history-service", T0, externalInitiatedEventId: 7, sender));
        var requested = m.TakeChanges().Events[0].WorkflowExecutionCancelRequestedEventAttributes;
        Assert.Equal((7L, sender), (requested.ExternalInitiatedEventId, requested.ExternalWorkflowExecution));
    }
}
