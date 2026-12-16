using Google.Protobuf.WellKnownTypes;
using Seyir.Core.Flows;
using Seyir.Core.Nexus;
using Seyir.Core.Ports;
using Seyir.Core.Queues;
using Seyir.Protocol.Node;
using Seyir.Protocol.Persistence;
using Temporalio.Api.Command.V1;
using Temporalio.Api.Common.V1;
using Temporalio.Api.Enums.V1;

namespace Seyir.Core.Tests;

/// <summary>
/// Reset'in yeniden kurması: geçmişten katlanan durum, her turn başladığı anda canlı makinenin durumuyla aynı olmalı
/// (bilinçli kayıplar dışında). Yazılar journal'a yazılır gibi düğümlere bölünür.
/// </summary>
public sealed class FlowMachineRebuildTests
{
    private static readonly DateTimeOffset T0 = new(2026, 11, 28, 9, 0, 0, TimeSpan.Zero);
    private static readonly RealmId Realm = RealmNames.IdOf("default");

    /// <summary>Canlı makine ve yazdığı journal düğümleri.</summary>
    private sealed class Recorder
    {
        public FlowMachine Machine { get; }
        public List<JournalNode> Nodes { get; } = [];

        public Recorder()
        {
            var request = new FlowStartRequest(Realm, "order-1", "req-1", "OrderFlow", "orders", null, TimeSpan.FromHours(1), TimeSpan.FromSeconds(10), "client");
            Machine = FlowMachine.Start(request, Guid.NewGuid(), Guid.NewGuid(), T0);
            Commit();
        }

        /// <summary>Bir yazı: olaylar journal'daki gibi düğümlere bölünür.</summary>
        private void Commit()
        {
            var events = Machine.TakeChanges().Events;
            foreach (var node in FlowCodec.SplitEvents(events, 1 << 20)!)
            {
                Nodes.Add(new JournalNode(node.NodeId, FlowCodec.DecodeEvents(node.Events)));
            }
        }

        public void Do(Func<FlowMachine, FlowOpResult> op)
        {
            Assert.Equal(FlowOpResult.Ok, op(Machine));
            Commit();
        }

        public void StartTurn(DateTimeOffset at) => Do(m => m.RecordTurnStarted(m.Info.Turn.ScheduledEventId, $"poll-{m.Info.Turn.ScheduledEventId}", "worker", at));

        public void CompleteTurn(DateTimeOffset at, params Command[] commands) =>
            Do(m => m.CompleteTurn(m.Info.Turn.StartedEventId, new TurnCompletion(commands, "worker")
            {
                NexusEndpoints = new Dictionary<string, Guid> { ["payments"] = Guid.Parse("0197a000-0000-7000-8000-000000000001") },
            }, at));

        /// <summary>Turn başlamışken: geçmişten kurulan durum canlıyla aynı mı.</summary>
        public FlowMachine RebuildHere(DateTimeOffset now)
        {
            var rebuilt = FlowMachine.Rebuild(Machine.Info, Nodes, Machine.NextEventId, anchorTxnId: 42, Guid.NewGuid(), Guid.NewGuid(), "reset-1", now);
            AssertSameState(Machine, rebuilt);
            return rebuilt;
        }
    }

    private static void AssertSameState(FlowMachine live, FlowMachine rebuilt)
    {
        Assert.Equal(live.NextEventId, rebuilt.NextEventId);
        Assert.Equal(live.Info.LastCompletedTurnStartedId, rebuilt.Info.LastCompletedTurnStartedId);
        Assert.Equal(live.Info.SignalCount, rebuilt.Info.SignalCount);
        Assert.Equal(live.Info.SignalRequestIds, rebuilt.Info.SignalRequestIds);
        // 1. olayı gösteren, workflow'u başlatan istektir: run'ın oluşturma kimliği artık reset'inkidir.
        Assert.Equal(new AttachedRequest { RequestId = live.Info.CreateRequestId, EventId = 1 }, rebuilt.Info.AttachedRequests[0]);
        Assert.Equal(live.Info.AttachedRequests, rebuilt.Info.AttachedRequests.Skip(1));
        Assert.Equal(live.Callbacks.OrderBy(c => c.Key).Select(c => (c.Key, c.Value.Callback, c.Value.RequestId, c.Value.State)),
            rebuilt.Callbacks.OrderBy(c => c.Key).Select(c => (c.Key, c.Value.Callback, c.Value.RequestId, c.Value.State)));
        Assert.Equal(live.Info.CancelRequested, rebuilt.Info.CancelRequested);
        Assert.Equal(live.Info.HistorySizeBytes, rebuilt.Info.HistorySizeBytes);
        Assert.Equal((live.Info.Turn.ScheduledEventId, live.Info.Turn.StartedEventId, live.Info.Turn.Attempt),
            (rebuilt.Info.Turn.ScheduledEventId, rebuilt.Info.Turn.StartedEventId, rebuilt.Info.Turn.Attempt));
        Assert.Equal(live.Info.Updates, rebuilt.Info.Updates);
        // Step'ler: zamanlama ve olay aynı; deneme ve zaman bilinçli olarak yeniden başlar.
        Assert.Equal(live.Steps.Keys.Order(), rebuilt.Steps.Keys.Order());
        foreach (var (id, step) in live.Steps)
        {
            Assert.Equal((step.ActivityId, step.Scheduled, step.CancelRequestedEventId),
                (rebuilt.Steps[id].ActivityId, rebuilt.Steps[id].Scheduled, rebuilt.Steps[id].CancelRequestedEventId));
        }
        Assert.Equal(live.Alarms.OrderBy(a => a.Key, StringComparer.Ordinal).Select(a => a.Value),
            rebuilt.Alarms.OrderBy(a => a.Key, StringComparer.Ordinal).Select(a => a.Value));
        Assert.Equal(live.Links.Keys.Order(), rebuilt.Links.Keys.Order());
        foreach (var (id, link) in live.Links)
        {
            var r = rebuilt.Links[id];
            Assert.Equal((link.Kind, link.Namespace, link.NamespaceId, link.Execution, link.Control, link.InitiatedEventBatchId),
                (r.Kind, r.Namespace, r.NamespaceId, r.Execution, r.Control, r.InitiatedEventBatchId));
        }
        // Nexus işlemleri: istek kimliği aynı (handler tanısın); deneme ve süreler yeniden başlar.
        Assert.Equal(live.NexusOperations.Keys.Order(), rebuilt.NexusOperations.Keys.Order());
        foreach (var (id, operation) in live.NexusOperations)
        {
            var r = rebuilt.NexusOperations[id];
            Assert.Equal((operation.RequestId, operation.EndpointId, operation.ScheduledEventBatchId, operation.InputBytes, operation.OperationToken,
                    operation.State == NexusOperationState.Started),
                (r.RequestId, r.EndpointId, r.ScheduledEventBatchId, r.InputBytes, r.OperationToken, r.State == NexusOperationState.Started));
        }
    }

    private static Command Activity(string id) => new()
    {
        CommandType = CommandType.ScheduleActivityTask,
        ScheduleActivityTaskCommandAttributes = new ScheduleActivityTaskCommandAttributes
        {
            ActivityId = id,
            ActivityType = new ActivityType { Name = "Charge" },
            StartToCloseTimeout = Duration.FromTimeSpan(TimeSpan.FromMinutes(1)),
            ScheduleToCloseTimeout = Duration.FromTimeSpan(TimeSpan.FromMinutes(10)),
        },
    };

    private static Command Timer(string id, int seconds) => new()
    {
        CommandType = CommandType.StartTimer,
        StartTimerCommandAttributes = new StartTimerCommandAttributes { TimerId = id, StartToFireTimeout = Duration.FromTimeSpan(TimeSpan.FromSeconds(seconds)) },
    };

    private static Command CancelTimer(string id) => new()
    {
        CommandType = CommandType.CancelTimer,
        CancelTimerCommandAttributes = new CancelTimerCommandAttributes { TimerId = id },
    };

    private static Command SignalExternal(string workflowId) => new()
    {
        CommandType = CommandType.SignalExternalWorkflowExecution,
        SignalExternalWorkflowExecutionCommandAttributes = new SignalExternalWorkflowExecutionCommandAttributes
        {
            Execution = new WorkflowExecution { WorkflowId = workflowId },
            SignalName = "go",
        },
    };

    private static Command Marker() => new()
    {
        CommandType = CommandType.RecordMarker,
        RecordMarkerCommandAttributes = new RecordMarkerCommandAttributes { MarkerName = "side-effect" },
    };

    [Fact]
    public void Nexus_operations_are_rebuilt_and_called_again()
    {
        static Command Nexus(string operation) => new()
        {
            CommandType = CommandType.ScheduleNexusOperation,
            ScheduleNexusOperationCommandAttributes = new() { Endpoint = "payments", Service = "Payments", Operation = operation },
        };
        var r = new Recorder();
        r.StartTurn(T0);
        r.CompleteTurn(T0.AddSeconds(1), Nexus("done"), Nexus("running"), Nexus("waiting"));
        long[] ids = [.. r.Machine.NexusOperations.Keys.Order()];
        void Outcome(long id, NexusCallOutcome outcome)
        {
            var operation = r.Machine.NexusOperations[id];
            var call = new OutboundRecord { Start = new NexusCall { ScheduledEventId = id, Attempt = 1 } };
            r.Do(m => m.RecordNexusOutcome(call, operation.RequestId, outcome, T0.AddSeconds(2)));
        }
        Outcome(ids[0], new NexusCallOutcome.Completed(null, []));
        Outcome(ids[1], new NexusCallOutcome.Started("tok", []));
        r.StartTurn(T0.AddSeconds(3));
        var rebuilt = r.RebuildHere(T0.AddSeconds(4));
        // Süreler yeniden başlar: iptal çağrısının kalan süresi alarmla aynı andan sayılmalı.
        Assert.Equal(T0.AddSeconds(4), rebuilt.NexusOperations[ids[1]].StartedTime.ToDateTimeOffset());
        var changes = rebuilt.TakeChanges();
        Assert.Equal([ids[1], ids[2]], changes.UpsertNexusOperations.Order());
        Assert.Equal(ids[2], ((OutboundRecord)changes.Tasks.Single(t => t.Kind == CellQueueKind.Outbound).Record).Start.ScheduledEventId);
    }

    [Fact]
    public void Nexus_cancellations_are_rebuilt_and_only_the_undelivered_one_is_sent_again()
    {
        var r = new Recorder();
        r.StartTurn(T0);
        Command Nexus() => new()
        {
            CommandType = CommandType.ScheduleNexusOperation,
            ScheduleNexusOperationCommandAttributes = new() { Endpoint = "payments", Service = "Payments", Operation = "charge" },
        };
        Command Cancel(long id) => new()
        {
            CommandType = CommandType.RequestCancelNexusOperation,
            RequestCancelNexusOperationCommandAttributes = new() { ScheduledEventId = id },
        };
        r.CompleteTurn(T0.AddSeconds(1), Nexus(), Nexus());
        long[] ids = [.. r.Machine.NexusOperations.Keys.Order()];
        string RequestId(long id) => r.Machine.NexusOperations[id].RequestId;
        foreach (long id in ids)
        {
            string requestId = RequestId(id);
            r.Do(m => m.RecordNexusOutcome(new OutboundRecord { Start = new NexusCall { ScheduledEventId = id, Attempt = 1 } }, requestId,
                new NexusCallOutcome.Started("tok", []), T0.AddSeconds(2)));
        }
        r.StartTurn(T0.AddSeconds(3));
        r.CompleteTurn(T0.AddSeconds(3), Cancel(ids[0]), Cancel(ids[1]));
        string first = RequestId(ids[0]);
        r.Do(m => m.RecordNexusCancellation(new OutboundRecord { Cancel = new NexusCall { ScheduledEventId = ids[0], Attempt = 1 } }, first, null, null, T0.AddSeconds(4)));
        r.StartTurn(T0.AddSeconds(5));
        var changes = r.RebuildHere(T0.AddSeconds(6)).TakeChanges();
        Assert.Equal(ids[1], ((OutboundRecord)changes.Tasks.Single(t => t.Kind == CellQueueKind.Outbound).Record).Cancel.ScheduledEventId);
    }

    [Fact]
    public void Attached_start_requests_are_rebuilt_from_history()
    {
        var r = new Recorder();
        r.Do(m => m.AttachToRun("start-2", [], T0, [new Callback { Nexus = new() { Url = "temporal://system" } }])); // turn zamanlanmış, başlamamış: doğrudan geçmişe
        r.StartTurn(T0);
        r.RebuildHere(T0.AddSeconds(1));
        r.Do(m => m.AttachToRun("start-3", [], T0.AddSeconds(1))); // turn sürüyor: gelen kutusunda
        Assert.Equal([3L, 0L], r.Machine.Info.AttachedRequests.Select(a => a.EventId));
        r.CompleteTurn(T0.AddSeconds(2));
        Assert.Equal([3L, 6L], r.Machine.Info.AttachedRequests.Select(a => a.EventId)); // yazılınca kimliği belli oldu
        r.StartTurn(T0.AddSeconds(3));
        r.RebuildHere(T0.AddSeconds(4));
    }

    [Fact]
    public void Rebuilt_state_matches_the_live_state_at_every_started_turn()
    {
        var r = new Recorder();
        r.StartTurn(T0);
        r.RebuildHere(T0.AddSeconds(1));

        r.CompleteTurn(T0.AddSeconds(1), Activity("a"), Timer("t1", 30), SignalExternal("receiver"), Marker());
        long a = r.Machine.Steps.Keys.Single();
        r.Do(m => m.Signal("dürt", null, null, "client", "sig-1", T0.AddSeconds(2)));
        r.Do(m => m.RecordStepStarted(a, "step-poll", "worker", T0.AddSeconds(3)));
        r.Do(m => m.CompleteStep(a, null, "worker", T0.AddSeconds(4)));
        r.StartTurn(T0.AddSeconds(5));
        r.RebuildHere(T0.AddSeconds(6)); // step a bitti, timer ve dış signal bekliyor

        r.CompleteTurn(T0.AddSeconds(6), Activity("b"), CancelTimer("t1"), Timer("t2", 5));
        long link = r.Machine.Links.Keys.Single();
        r.Do(m => m.RecordLinkOutcome(link, DeliverOutcome.Delivered, T0.AddSeconds(7)));
        r.Do(m => m.FireAlarm(new AlarmRecord { RunId = m.Info.RunId, Timer = new UserTimer { TimerId = "t2", StartedEventId = m.Alarms["t2"].StartedEventId } },
            T0.AddSeconds(11)));
        r.StartTurn(T0.AddSeconds(12));
        var rebuilt = r.RebuildHere(T0.AddSeconds(13)); // b bekliyor, timer'lar ve dış iş bitti

        Assert.Single(rebuilt.Steps);
        Assert.Empty(rebuilt.Alarms);
        Assert.Empty(rebuilt.Links);
    }

    [Fact]
    public void Rebuilt_state_matches_after_failures_cancels_and_a_retried_turn()
    {
        var r = new Recorder();
        r.StartTurn(T0);
        r.CompleteTurn(T0.AddSeconds(1), Activity("fails"), Activity("canceled"), Timer("t1", 30));
        var ids = r.Machine.Steps.Keys.Order().ToArray();
        long fails = ids[0], canceled = ids[1];
        // Yeniden denenmeyen hata: ActivityTaskFailed yazılır.
        r.Do(m => m.RecordStepStarted(fails, "p1", "worker", T0.AddSeconds(2)));
        r.Do(m => m.FailStep(fails, new Temporalio.Api.Failure.V1.Failure
        {
            Message = "kart reddedildi",
            ApplicationFailureInfo = new Temporalio.Api.Failure.V1.ApplicationFailureInfo { NonRetryable = true },
        }, "worker", T0.AddSeconds(3)));
        r.Do(m => m.RecordStepStarted(canceled, "p2", "worker", T0.AddSeconds(3)));
        r.Do(m => m.RequestCancel("artık gerek yok", "client", T0.AddSeconds(4)));
        r.StartTurn(T0.AddSeconds(5));
        // Başlamış step'in iptali istenir (CancelRequested yazılır, step sürer).
        r.CompleteTurn(T0.AddSeconds(6), new Command
        {
            CommandType = CommandType.RequestCancelActivityTask,
            RequestCancelActivityTaskCommandAttributes = new RequestCancelActivityTaskCommandAttributes { ScheduledEventId = canceled },
        });
        r.Do(m => m.Signal("dürt", null, null, "client", "sig-2", T0.AddSeconds(7)));
        r.StartTurn(T0.AddSeconds(8));
        // Runner turn'ü başarısız bildirir: 2. denemeyle yeniden zamanlanır; R onun başlamasından sonra.
        r.Do(m => m.FailTurnByRunner(m.Info.Turn.StartedEventId, WorkflowTaskFailedCause.WorkflowWorkerUnhandledFailure,
            new Temporalio.Api.Failure.V1.Failure { Message = "panik" }, "worker", T0.AddSeconds(9)));
        r.StartTurn(T0.AddSeconds(10));
        var rebuilt = r.RebuildHere(T0.AddSeconds(11));

        Assert.Equal(2, rebuilt.Info.Turn!.Attempt);
        Assert.True(rebuilt.Info.CancelRequested);
        Assert.Equal([canceled], rebuilt.Steps.Keys);
        Assert.True(rebuilt.Steps[canceled].CancelRequestedEventId > 0);
        Assert.Single(rebuilt.Alarms);
    }

    [Fact]
    public void Rebuild_refreshes_tasks_from_now_and_keeps_the_history()
    {
        var r = new Recorder();
        r.StartTurn(T0);
        r.CompleteTurn(T0.AddSeconds(1), Activity("a"), Timer("t1", 30), SignalExternal("receiver"));
        r.Do(m => m.Signal("dürt", null, null, "client", "sig-1", T0.AddSeconds(2)));
        r.StartTurn(T0.AddSeconds(3));

        var now = T0.AddMinutes(5);
        var newRun = Guid.NewGuid();
        var branch = Guid.NewGuid();
        var rebuilt = FlowMachine.Rebuild(r.Machine.Info, r.Nodes, r.Machine.NextEventId, anchorTxnId: 42, newRun, branch, "reset-1", now);
        Assert.Equal(newRun.ToString(), rebuilt.Info.RunId);
        Assert.Equal((42L, "reset-1"), (rebuilt.Info.LastJournalTxnId, rebuilt.Info.CreateRequestId));
        var ancestor = Assert.Single(rebuilt.Info.JournalAncestors);
        Assert.Equal((r.Machine.Info.JournalBranchId, 1L, r.Machine.NextEventId), (ancestor.BranchId, ancestor.BeginNode, ancestor.EndNode));
        Assert.Equal(branch, new Guid(rebuilt.Info.JournalBranchId.Span));

        var changes = rebuilt.TakeChanges();
        Assert.Empty(changes.Events); // geçmiş yazılmaz: atadan okunur
        Assert.Equal(1, rebuilt.Info.StateTransitionCount); // yeni run'ın sayacı sıfırdan (tabanınki taşınmaz)
        var step = rebuilt.Steps.Values.Single();
        Assert.Equal((1, now), (step.Attempt, step.ScheduledTime.ToDateTimeOffset())); // ilk denemeden, şimdiden
        Assert.Contains(changes.Tasks, t => t.Kind == CellQueueKind.Dispatch && ((DispatchRecord)t.Record).Step?.ScheduledEventId == step.ScheduledEventId);
        Assert.Contains(changes.Tasks, t => t.Record is AlarmRecord { StepTimeout.TimeoutType: (int)TimeoutType.ScheduleToClose } && t.FireAt == now.AddMinutes(10));
        // Timer'ın zamanı geçti: alarmı geçmiş zamanlıdır, hemen ateşlenir.
        Assert.Contains(changes.Tasks, t => t.Record is AlarmRecord { Timer.TimerId: "t1" } && t.FireAt == T0.AddSeconds(31));
        // Dış signal yeni run'ın kimliğiyle yeniden teslim edilir.
        var link = rebuilt.Links.Values.Single();
        Assert.StartsWith(newRun.ToString(), link.RequestId, StringComparison.Ordinal);
        Assert.Contains(changes.Tasks, t => t.Kind == CellQueueKind.Relay);
        Assert.Contains(changes.Tasks, t => t.Record is AlarmRecord { RunTimeout: not null } && t.FireAt == now.AddHours(1));
        Assert.Equal(1, rebuilt.Info.SignalCount);
        Assert.Equal(["sig-1"], rebuilt.Info.SignalRequestIds);
    }

    [Fact]
    public void Reset_point_must_follow_a_turn_event_at_a_node_boundary()
    {
        var r = new Recorder();
        r.StartTurn(T0);
        r.CompleteTurn(T0.AddSeconds(1), Timer("t1", 30)); // ... Started(3), Completed(4), TimerStarted(5)
        Assert.Throws<ResetRefusedException>(() =>
            FlowMachine.Rebuild(r.Machine.Info, r.Nodes, 5, 42, Guid.NewGuid(), Guid.NewGuid(), "reset-1", T0)); // 5 düğüm ortasında
        // R, WorkflowTaskCompleted'dan sonra: açık turn yok.
        var error = Assert.Throws<ResetRefusedException>(() =>
            FlowMachine.Rebuild(r.Machine.Info, r.Nodes, r.Machine.NextEventId, 42, Guid.NewGuid(), Guid.NewGuid(), "reset-1", T0));
        Assert.Contains("scheduled or started", error.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void Reset_to_an_unstarted_turn_starts_and_fails_it()
    {
        var r = new Recorder(); // 1 Started, 2 Scheduled
        var rebuilt = FlowMachine.Rebuild(r.Machine.Info, r.Nodes, 3, 42, Guid.NewGuid(), Guid.NewGuid(), "reset-1", T0);
        rebuilt.CompleteReset(Guid.NewGuid(), "hatalı sürüm", [], T0);
        var events = rebuilt.TakeChanges().Events;
        Assert.Equal([EventType.WorkflowTaskStarted, EventType.WorkflowTaskFailed, EventType.WorkflowTaskScheduled], events.Select(e => e.EventType));
        Assert.Equal((2L, "history-service"), (events[0].WorkflowTaskStartedEventAttributes.ScheduledEventId, events[0].WorkflowTaskStartedEventAttributes.Identity));
        Assert.Equal((2L, 3L), (events[1].WorkflowTaskFailedEventAttributes.ScheduledEventId, events[1].WorkflowTaskFailedEventAttributes.StartedEventId));
    }

    [Fact]
    public void Chain_expiration_is_counted_again_from_the_reset()
    {
        var request = new FlowStartRequest(Realm, "order-1", "req-1", "OrderFlow", "orders", null, null, TimeSpan.FromSeconds(10), "client")
        {
            ExecutionTimeout = TimeSpan.FromHours(1),
        };
        var m = FlowMachine.Start(request, Guid.NewGuid(), Guid.NewGuid(), T0);
        var nodes = new List<JournalNode>();
        void Commit()
        {
            foreach (var node in FlowCodec.SplitEvents(m.TakeChanges().Events, 1 << 20)!)
            {
                nodes.Add(new JournalNode(node.NodeId, FlowCodec.DecodeEvents(node.Events)));
            }
        }
        Commit();
        m.RecordTurnStarted(2, "poll-1", "worker", T0);
        Commit();

        var now = T0.AddHours(5); // zincir süresi çoktan doldu
        var rebuilt = FlowMachine.Rebuild(m.Info, nodes, m.NextEventId, 42, Guid.NewGuid(), Guid.NewGuid(), "reset-1", now);
        Assert.Equal(now.AddHours(1), rebuilt.Info.ExecutionExpirationTime.ToDateTimeOffset());
        Assert.Contains(rebuilt.TakeChanges().Tasks, t => t.Record is AlarmRecord { RunTimeout: not null } && t.FireAt == now.AddHours(1));
    }

    [Fact]
    public void Reset_of_a_forked_run_truncates_its_ancestors()
    {
        var r = new Recorder();
        r.StartTurn(T0);
        var older = Guid.NewGuid();
        var info = r.Machine.Info.Clone();
        info.JournalAncestors.Add(new JournalAncestor { BranchId = Google.Protobuf.ByteString.CopyFrom(older.ToByteArray()), BeginNode = 1, EndNode = 3 });
        var rebuilt = FlowMachine.Rebuild(info, r.Nodes, r.Machine.NextEventId, 42, Guid.NewGuid(), Guid.NewGuid(), "reset-1", T0);
        Assert.Equal(new[] { (1L, 3L), (3L, 4L) }, rebuilt.Info.JournalAncestors.Select(a => (a.BeginNode, a.EndNode)));
    }

    [Fact]
    public void Run_terminated_for_reset_does_not_notify_its_parent()
    {
        var parentRun = Guid.NewGuid().ToString(); // yeni run aynı ebeveynin aynı child'ı
        FlowMachine Child() => FlowMachine.Start(new FlowStartRequest(Realm, "child-1", "req-1", "OrderFlow", "orders", null, null,
            TimeSpan.FromSeconds(10), "client") { Parent = new FlowParent(Realm.ToString(), "default", "parent", parentRun, 5) },
            Guid.NewGuid(), Guid.NewGuid(), T0);

        var terminated = Child();
        terminated.TakeChanges();
        Assert.Equal(FlowOpResult.Ok, terminated.Terminate("elle", null, "client", T0));
        Assert.Contains(terminated.TakeChanges().Tasks, t => t.Kind == CellQueueKind.Relay); // olağan sonlandırma bildirir

        var reset = Child();
        reset.TakeChanges();
        var next = Child();
        Assert.Equal(FlowOpResult.Ok, reset.TerminateForReset(next, "hatalı sürüm", T0));
        Assert.False(reset.IsRunning);
        Assert.DoesNotContain(reset.TakeChanges().Tasks, t => t.Kind == CellQueueKind.Relay);
        Assert.Same(next, reset.TakeResetSuccessor());
        Assert.Null(reset.TakeResetSuccessor());
    }

    [Fact]
    public void Reset_of_a_reused_id_notifies_the_other_parent()
    {
        FlowMachine Child(string parentRun) => FlowMachine.Start(new FlowStartRequest(Realm, "child-1", "req-1", "OrderFlow", "orders", null, null,
            TimeSpan.FromSeconds(10), "client") { Parent = new FlowParent(Realm.ToString(), "default", "parent", parentRun, 5) },
            Guid.NewGuid(), Guid.NewGuid(), T0);

        var running = Child("parent-run-b");
        running.TakeChanges();
        Assert.Equal(FlowOpResult.Ok, running.TerminateForReset(Child("parent-run-a"), "hatalı sürüm", T0)); // base başka ebeveynin
        Assert.Contains(running.TakeChanges().Tasks, t => t.Kind == CellQueueKind.Relay);
    }

    [Fact]
    public void Reapplying_signals_beyond_the_limit_is_refused()
    {
        var r = new Recorder(); // 1 Started, 2 Scheduled
        var limits = new FlowMachineLimits { MaxSignalsPerRun = 2 };
        var rebuilt = FlowMachine.Rebuild(r.Machine.Info, r.Nodes, 3, 42, Guid.NewGuid(), Guid.NewGuid(), "reset-1", T0, limits);
        Temporalio.Api.History.V1.HistoryEvent Signaled(string id) => new()
        {
            EventType = EventType.WorkflowExecutionSignaled,
            WorkflowExecutionSignaledEventAttributes = new() { SignalName = "dürt", RequestId = id },
        };
        Assert.Throws<ResetRefusedException>(() => rebuilt.CompleteReset(Guid.NewGuid(), "r", [Signaled("a"), Signaled("b"), Signaled("c")], T0));
    }
}
