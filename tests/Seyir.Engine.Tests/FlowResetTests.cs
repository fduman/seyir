using Microsoft.Extensions.Time.Testing;
using Seyir.Core;
using Seyir.Core.Cells;
using Seyir.Core.Flows;
using Seyir.Persistence;
using Seyir.Persistence.Sqlite;
using Seyir.Protocol.Persistence;
using Temporalio.Api.Command.V1;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.History.V1;
using Temporalio.Api.Protocol.V1;
using Temporalio.Api.Update.V1;
using Any = Google.Protobuf.WellKnownTypes.Any;

namespace Seyir.Engine.Tests;

/// <summary>Reset: dal çatalı, durumun yeniden kurulması, güncel run'ın sonlandırılması ve tek yazı, gerçek SQLite store'larıyla.</summary>
public sealed class FlowResetTests : IAsyncLifetime
{
    private static readonly CellId Cell = new(1);
    private static readonly RealmId Realm = new(Guid.Parse("7a2c4e6f-1b3d-4f5a-8c9e-0d1f2a3b4c5d"));

    private readonly FakeTimeProvider _time = new(new DateTimeOffset(2026, 11, 28, 9, 0, 0, TimeSpan.Zero));
    private SqliteDatabase _db = null!;
    private CellContext _cell = null!;
    private FlowEngine _engine = null!;

    public async ValueTask InitializeAsync()
    {
        _db = new SqliteDatabase($"Data Source=reset-{Guid.NewGuid():N};Mode=Memory;Cache=Shared");
        await using (var conn = await _db.OpenAsync(Ct))
        await using (var session = new SqliteSchemaSession(conn))
        {
            var runner = new MigrationRunner(SqliteSchema.Steps, TimeProvider.System);
            await runner.MigrateAsync(session, runner.LatestVersion, contractGateOpen: true, Ct);
        }
        _cell = (await CellContext.AcquireAsync(Cell, new SqliteCellLeaseStore(_db), () => FlowCodec.Encode(new CellState()), null, Ct))!;
        _engine = new FlowEngine(_cell, new SqliteFlowStore(_db), new SqliteJournalStore(_db), new FlowEngineOptions { Time = _time });
    }

    public async ValueTask DisposeAsync()
    {
        await _cell.DisposeAsync();
        await _db.DisposeAsync();
    }

    private async Task<FlowRef> StartAsync(string flowId)
    {
        var started = await _engine.StartAsync(new FlowStartRequest(Realm, flowId, $"req-{flowId}", "OrderFlow", "orders", null, null,
            TimeSpan.FromSeconds(10), "client"), Ct);
        Assert.Equal(FlowCallStatus.Ok, started.Status);
        return new FlowRef(Realm, flowId, started.RunId);
    }

    private async Task StartTurnAsync(FlowRef flow)
    {
        long scheduled = await _engine.ReadAsync(flow, m => m.Info.Turn.ScheduledEventId, Ct);
        Assert.Equal(FlowCallStatus.Ok, (await _engine.UpdateAsync(flow, (m, now) => m.RecordTurnStarted(scheduled, $"poll-{scheduled}", "worker", now), Ct)).Status);
    }

    private async Task CompleteTurnAsync(FlowRef flow, params Command[] commands)
    {
        await StartTurnAsync(flow);
        long started = await _engine.ReadAsync(flow, m => m.Info.Turn.StartedEventId, Ct);
        Assert.Equal(FlowCallStatus.Ok, (await _engine.UpdateAsync(flow, (m, now) => m.CompleteTurn(started, new TurnCompletion(commands, "worker"), now), Ct)).Status);
    }

    private async Task SignalAsync(FlowRef flow, string requestId) =>
        Assert.Equal(FlowCallStatus.Ok, (await _engine.UpdateAsync(flow, (m, now) => m.Signal("dürt", null, null, "client", requestId, now), Ct)).Status);

    private async Task<List<HistoryEvent>> HistoryAsync(FlowRef flow) => [.. (await _engine.ReadHistoryAsync(flow, 1, Ct))!];

    private static Command Close() => new() { CommandType = CommandType.CompleteWorkflowExecution, CompleteWorkflowExecutionCommandAttributes = new() };

    private ValueTask<FlowResetResult> ResetAsync(FlowRef flow, long finish, string requestId = "reset-1", bool reapply = true, bool toCurrent = false) =>
        _engine.ResetAsync(new FlowResetRequest(Realm, flow.FlowId, toCurrent ? null : flow.RunId, finish, "hatalı sürüm", requestId, reapply), Ct);

    /// <summary>1 Started, 2-4 turn, 5 Signaled, 6-8 turn, 9 Completed.</summary>
    private async Task<FlowRef> CompletedRunAsync(string flowId)
    {
        var flow = await StartAsync(flowId);
        await CompleteTurnAsync(flow);
        await SignalAsync(flow, "sig-1");
        await CompleteTurnAsync(flow, Close());
        return flow;
    }

    [Fact]
    public async Task Reset_of_a_completed_run_forks_its_history_and_reapplies_signals()
    {
        var flow = await CompletedRunAsync("order-1");
        var baseHistory = await HistoryAsync(flow);
        Assert.Equal(EventType.WorkflowExecutionCompleted, baseHistory[^1].EventType);

        var reset = await ResetAsync(flow, 4);
        Assert.Equal(FlowCallStatus.Ok, reset.Status);
        var current = await _engine.GetCurrentAsync(Realm, flow.FlowId, Ct);
        Assert.Equal(reset.RunId, current!.RunId);

        var newRun = flow with { RunId = reset.RunId };
        var history = await HistoryAsync(newRun);
        // Ortak kısım base'in dalından okunur; R'den sonrası yeni dalda.
        Assert.Equal(baseHistory.Take(3).Select(e => e.EventType), history.Take(3).Select(e => e.EventType));
        Assert.Equal(baseHistory[1].EventTime, history[1].EventTime);
        Assert.Equal([EventType.WorkflowTaskFailed, EventType.WorkflowExecutionSignaled, EventType.WorkflowTaskScheduled],
            history.Skip(3).Select(e => e.EventType));
        var failed = history[3].WorkflowTaskFailedEventAttributes;
        Assert.Equal((WorkflowTaskFailedCause.ResetWorkflow, flow.RunId.ToString(), reset.RunId.ToString(), "hatalı sürüm"),
            (failed.Cause, failed.BaseRunId, failed.NewRunId, failed.Failure.Message));
        Assert.NotNull(failed.Failure.ResetWorkflowFailureInfo);
        Assert.Equal(1, history[5].WorkflowTaskScheduledEventAttributes.Attempt);
        Assert.Equal((1L, true), await _engine.ReadAsync(newRun, m => (m.Info.SignalCount, m.IsSignalAccepted("sig-1")), Ct));

        Assert.Equal(baseHistory.Select(e => e.EventType), (await HistoryAsync(flow)).Select(e => e.EventType)); // base değişmedi

        // Yeni run çalışır: turn'ü tamamlanır, geçmiş yeni daldan uzar.
        await CompleteTurnAsync(newRun, Close());
        Assert.Equal(EventType.WorkflowExecutionCompleted, (await HistoryAsync(newRun))[^1].EventType);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Start_requests_attached_after_the_reset_point_move_to_the_new_run(bool reapplySignals)
    {
        var flow = await StartAsync("order-attach");
        async Task AttachAsync(string requestId) => Assert.Equal(FlowCallStatus.Ok,
            (await _engine.UpdateAsync(flow, (m, now) => m.AttachToRun(requestId, [], now), Ct)).Status);
        await AttachAsync("before"); // 3
        await CompleteTurnAsync(flow); // 4 Started, 5 Completed
        await AttachAsync("after"); // 6
        await SignalAsync(flow, "sig-1");
        await StartTurnAsync(flow);
        await AttachAsync("buffered"); // turn sürerken: gelen kutusunda

        var reset = await ResetAsync(flow, 5, reapply: reapplySignals);
        Assert.Equal(FlowCallStatus.Ok, reset.Status);
        var newRun = flow with { RunId = reset.RunId };
        Assert.Equal([(await _engine.ReadAsync(flow, m => m.Info.CreateRequestId, Ct))!, "before", "after", "buffered"], // ilki workflow'u başlatan istek
            await _engine.ReadAsync(newRun, m => m.Info.AttachedRequests.Select(a => a.RequestId).ToArray(), Ct) ?? []);
        var history = await HistoryAsync(newRun);
        Assert.Equal(await _engine.ReadAsync(newRun, m => m.Info.AttachedRequests.Select(a => a.EventId).ToArray(), Ct) ?? [],
            history.Where(e => e.EventType is EventType.WorkflowExecutionStarted or EventType.WorkflowExecutionOptionsUpdated).Select(e => e.EventId));
        Assert.Equal(reapplySignals ? 1 : 0, history.Count(e => e.EventType == EventType.WorkflowExecutionSignaled));
    }

    [Fact]
    public async Task Repeated_request_returns_the_same_run()
    {
        var flow = await CompletedRunAsync("order-2");
        var first = await ResetAsync(flow, 4);
        var again = await ResetAsync(flow, 4);
        Assert.Equal((FlowCallStatus.Ok, first.RunId), (again.Status, again.RunId));
        var other = await ResetAsync(flow, 4, requestId: "reset-2"); // base eski run; ilk reset'in run'ı çalışıyor
        Assert.NotEqual(first.RunId, other.RunId);
        Assert.Equal(other.RunId, (await _engine.GetCurrentAsync(Realm, flow.FlowId, Ct))!.RunId);
        var firstRun = flow with { RunId = first.RunId };
        var terminated = (await HistoryAsync(firstRun))[^1];
        Assert.Equal((EventType.WorkflowExecutionTerminated, "history-resetter"),
            (terminated.EventType, terminated.WorkflowExecutionTerminatedEventAttributes.Identity));
    }

    [Fact]
    public async Task Reset_terminates_the_running_current_run()
    {
        var flow = await StartAsync("order-3");
        await CompleteTurnAsync(flow);
        await SignalAsync(flow, "sig-1");
        await StartTurnAsync(flow);
        await SignalAsync(flow, "sig-2"); // turn sürerken: gelen kutusunda bekler

        var reset = await ResetAsync(flow, 4, toCurrent: true); // base verilmedi: güncel run
        Assert.Equal(FlowCallStatus.Ok, reset.Status);

        var old = await HistoryAsync(flow);
        Assert.Equal("history-service", old[^3].WorkflowTaskFailedEventAttributes.Identity); // başlamış turn ForceCloseCommand
        Assert.Equal(EventType.WorkflowExecutionTerminated, old[^1].EventType);
        Assert.Equal(("history-resetter", "hatalı sürüm"),
            (old[^1].WorkflowExecutionTerminatedEventAttributes.Identity, old[^1].WorkflowExecutionTerminatedEventAttributes.Reason));
        Assert.Equal((int)WorkflowExecutionStatus.Terminated, await _engine.ReadAsync(flow, m => m.Info.Status, Ct));

        var newRun = flow with { RunId = reset.RunId };
        var signals = (await HistoryAsync(newRun)).Where(e => e.EventType == EventType.WorkflowExecutionSignaled)
            .Select(e => e.WorkflowExecutionSignaledEventAttributes.RequestId);
        Assert.Equal(["sig-1", "sig-2"], signals);
        Assert.True(await _engine.ReadAsync(newRun, m => m.IsRunning, Ct));
    }

    [Fact]
    public async Task Signals_are_not_reapplied_when_excluded()
    {
        var flow = await CompletedRunAsync("order-4");
        var reset = await ResetAsync(flow, 4, reapply: false);
        var history = await HistoryAsync(flow with { RunId = reset.RunId });
        Assert.Equal([EventType.WorkflowTaskFailed, EventType.WorkflowTaskScheduled], history.Skip(3).Select(e => e.EventType));
    }

    [Fact]
    public async Task Reset_of_a_reset_run_reads_through_both_branches()
    {
        var flow = await CompletedRunAsync("order-5");
        var first = await ResetAsync(flow, 4);
        var middle = flow with { RunId = first.RunId };
        await CompleteTurnAsync(middle, Close()); // 4 Failed, 5 Signaled, 6-8 turn, 9 Completed
        var second = await ResetAsync(middle, 8, requestId: "reset-2");
        Assert.Equal(FlowCallStatus.Ok, second.Status);
        var history = await HistoryAsync(flow with { RunId = second.RunId });
        Assert.Equal(Enumerable.Range(1, history.Count).Select(i => (long)i), history.Select(e => e.EventId));
        Assert.Equal(EventType.WorkflowTaskFailed, history[3].EventType); // ilk reset'in olayı, ara daldan
        Assert.Equal(EventType.WorkflowTaskFailed, history[7].EventType);
        Assert.Equal(first.RunId.ToString(), history[7].WorkflowTaskFailedEventAttributes.BaseRunId);
    }

    [Fact]
    public async Task Reset_to_a_never_completed_turn_and_reload_from_the_store()
    {
        var flow = await StartAsync("order-6");
        await StartTurnAsync(flow); // 1 Started, 2 Scheduled, 3 Started
        var reset = await ResetAsync(flow, 3);
        Assert.Equal(FlowCallStatus.Ok, reset.Status);

        // Önbelleksiz ikinci motor: durum ve geçmiş kayıttan.
        var fresh = new FlowEngine(_cell, new SqliteFlowStore(_db), new SqliteJournalStore(_db), new FlowEngineOptions { Time = _time });
        var newRun = flow with { RunId = reset.RunId };
        var history = (await fresh.ReadHistoryAsync(newRun, 1, Ct))!;
        Assert.Equal([EventType.WorkflowExecutionStarted, EventType.WorkflowTaskScheduled, EventType.WorkflowTaskStarted,
            EventType.WorkflowTaskFailed, EventType.WorkflowTaskScheduled], history.Select(e => e.EventType));
        Assert.Equal((5L, 1), await fresh.ReadAsync(newRun, m => (m.Info.Turn!.ScheduledEventId, m.Info.Turn.Attempt), Ct));
    }

    [Fact]
    public async Task Pending_activity_and_timer_at_the_reset_point_are_queued_for_the_new_run()
    {
        var flow = await StartAsync("order-7");
        var activity = new Command
        {
            CommandType = CommandType.ScheduleActivityTask,
            ScheduleActivityTaskCommandAttributes = new ScheduleActivityTaskCommandAttributes
            {
                ActivityId = "a",
                ActivityType = new Temporalio.Api.Common.V1.ActivityType { Name = "Charge" },
                StartToCloseTimeout = Google.Protobuf.WellKnownTypes.Duration.FromTimeSpan(TimeSpan.FromMinutes(1)),
            },
        };
        var timer = new Command
        {
            CommandType = CommandType.StartTimer,
            StartTimerCommandAttributes = new StartTimerCommandAttributes
            {
                TimerId = "t1",
                StartToFireTimeout = Google.Protobuf.WellKnownTypes.Duration.FromTimeSpan(TimeSpan.FromHours(1)),
            },
        };
        await CompleteTurnAsync(flow, activity, timer); // 4 Completed, 5 ActivityScheduled, 6 TimerStarted
        await SignalAsync(flow, "sig-1");                // 7 Signaled, 8 Scheduled
        await CompleteTurnAsync(flow);                   // 9 Started, 10 Completed
        var reset = await ResetAsync(flow, 10);
        Assert.Equal(FlowCallStatus.Ok, reset.Status);

        var fresh = new FlowEngine(_cell, new SqliteFlowStore(_db), new SqliteJournalStore(_db), new FlowEngineOptions { Time = _time });
        var newRun = flow with { RunId = reset.RunId };
        Assert.Equal((5L, "t1"), await fresh.ReadAsync(newRun, m => (m.Steps.Keys.Single(), m.Alarms.Keys.Single()), Ct));
        var queue = new SqliteCellQueueStore(_db);
        var dispatches = (await queue.ReadAsync(Cell, Core.Queues.CellQueueKind.Dispatch, Core.Queues.QueueKey.Min,
            Core.Queues.QueueKey.Max, 100, Ct)).Tasks.Select(t => FlowCodec.Decode(t.Payload, DispatchRecord.Parser)).ToList();
        Assert.Contains(dispatches, d => d.RunId == reset.RunId.ToString() && d.Step?.ScheduledEventId == 5);
        Assert.Contains(dispatches, d => d.RunId == reset.RunId.ToString() && d.Turn?.ScheduledEventId == 11); // 10 Failed, 11 Scheduled
    }

    [Theory]
    [InlineData(1)]   // ilk olay
    [InlineData(2)]   // düğüm ortası (Started ile Scheduled aynı yazıda)
    [InlineData(5)]   // önünde WorkflowTaskCompleted: açık turn yok
    [InlineData(9)]   // kapanış olayı
    [InlineData(99)]  // geçmişin ötesi
    public async Task Invalid_reset_points_are_refused(long finish)
    {
        var flow = await CompletedRunAsync($"order-bad-{finish}");
        var reset = await ResetAsync(flow, finish);
        Assert.Equal(FlowCallStatus.Invalid, reset.Status);
        Assert.False(string.IsNullOrEmpty(reset.Error));
        Assert.Equal(flow.RunId, (await _engine.GetCurrentAsync(Realm, flow.FlowId, Ct))!.RunId);
    }

    private static Request UpdateRequest(string id) => new()
    {
        Meta = new Meta { UpdateId = id, Identity = "client" },
        Input = new Input { Name = "SetName", Args = new Temporalio.Api.Common.V1.Payloads() },
    };

    private static Message Accept(string id, long sequencing, Request? request = null) => new()
    {
        Id = $"{id}/accept", ProtocolInstanceId = id,
        Body = Any.Pack(new Acceptance { AcceptedRequestMessageId = FlowMachine.UpdateRequestMessageId(id), AcceptedRequestSequencingEventId = sequencing, AcceptedRequest = request }),
    };

    private static Message Respond(string id) => new()
    {
        Id = $"{id}/complete", ProtocolInstanceId = id,
        Body = Any.Pack(new Response { Meta = new Meta { UpdateId = id }, Outcome = new Outcome { Success = new Temporalio.Api.Common.V1.Payloads() } }),
    };

    /// <summary>1 Started, 2-4 turn, 5 Signaled, 6-8 turn (u1 kabul edilip tamamlanır: 9 Accepted, 10 Completed).</summary>
    private async Task<FlowRef> RunWithAnUpdateAsync(string flowId)
    {
        var flow = await StartAsync(flowId);
        await CompleteTurnAsync(flow);
        await SignalAsync(flow, "sig-1");
        await StartTurnAsync(flow);
        long started = await _engine.ReadAsync(flow, m => m.Info.Turn.StartedEventId, Ct);
        var completion = new TurnCompletion([], "worker") { Messages = [Accept("u1", 6, UpdateRequest("u1")), Respond("u1")] };
        Assert.Equal(FlowCallStatus.Ok, (await _engine.UpdateAsync(flow, (m, now) => m.CompleteTurn(started, completion, now), Ct)).Status);
        return flow;
    }

    [Fact]
    public async Task Updates_after_the_reset_point_are_admitted_into_the_new_run_and_its_worker_completes_them()
    {
        var flow = await RunWithAnUpdateAsync("order-u1");
        Assert.Equal(EventType.WorkflowExecutionUpdateAccepted, (await HistoryAsync(flow))[8].EventType);

        var reset = await ResetAsync(flow, 8);
        Assert.Equal(FlowCallStatus.Ok, reset.Status);
        var newRun = flow with { RunId = reset.RunId };
        var history = await HistoryAsync(newRun);
        Assert.Equal([EventType.WorkflowTaskFailed, EventType.WorkflowExecutionUpdateAdmitted, EventType.WorkflowTaskScheduled],
            history.Skip(7).Select(e => e.EventType));
        var admitted = history[8].WorkflowExecutionUpdateAdmittedEventAttributes;
        Assert.Equal(("u1", "SetName", UpdateAdmittedEventOrigin.Reapply), (admitted.Request.Meta.UpdateId, admitted.Request.Input.Name, admitted.Origin));

        // İstemci aynı update'i bekler: istek geçmişte, mesaj gönderilmez.
        var found = await _engine.FindUpdateAsync(newRun, "u1", Ct);
        Assert.Equal((UpdateAdmissionKind.Pending, FlowUpdateStage.InHistory), (found.Kind, found.Update!.Stage));

        // Runner isteği olaydan okuyup kabul eder: kabul olayı isteği yeniden taşımaz.
        await StartTurnAsync(newRun);
        long started = await _engine.ReadAsync(newRun, m => m.Info.Turn.StartedEventId, Ct);
        var completion = new TurnCompletion([], "worker") { Messages = [Accept("u1", 9), Respond("u1")] };
        Assert.Equal(FlowCallStatus.Ok, (await _engine.CompleteTurnAsync(newRun, started, completion, null, Ct)).Status);
        var accepted = (await HistoryAsync(newRun)).Single(e => e.EventType == EventType.WorkflowExecutionUpdateAccepted).WorkflowExecutionUpdateAcceptedEventAttributes;
        Assert.Null(accepted.AcceptedRequest);
        Assert.NotNull((await found.Update.Outcome.WaitAsync(TimeSpan.FromSeconds(5), Ct)).Success);
        Assert.Equal((9L, true), await _engine.ReadAsync(newRun, m => (m.Updates["u1"].AdmittedEventId, m.Updates["u1"].CompletedEventId > 0), Ct));
    }

    [Fact]
    public async Task Updates_are_not_reapplied_when_excluded_and_a_rejected_admitted_update_leaves_no_record()
    {
        var flow = await RunWithAnUpdateAsync("order-u2");
        var excluded = await _engine.ResetAsync(new FlowResetRequest(Realm, flow.FlowId, flow.RunId, 8, "r", "reset-x", ReapplyUpdates: false), Ct);
        Assert.DoesNotContain(await HistoryAsync(flow with { RunId = excluded.RunId }), e => e.EventType == EventType.WorkflowExecutionUpdateAdmitted);

        var reset = await ResetAsync(flow, 8, requestId: "reset-y");
        var newRun = flow with { RunId = reset.RunId };
        await StartTurnAsync(newRun);
        long started = await _engine.ReadAsync(newRun, m => m.Info.Turn.StartedEventId, Ct);
        var reject = new Message
        {
            Id = "u1/reject", ProtocolInstanceId = "u1",
            Body = Any.Pack(new Rejection { RejectedRequestMessageId = "u1/request", Failure = new Temporalio.Api.Failure.V1.Failure { Message = "hayır" } }),
        };
        Assert.Equal(FlowCallStatus.Ok, (await _engine.CompleteTurnAsync(newRun, started, new TurnCompletion([], "worker") { Messages = [reject] }, null, Ct)).Status);
        Assert.False(await _engine.ReadAsync(newRun, m => m.Updates.ContainsKey("u1"), Ct));
    }

    [Fact]
    public async Task Admitted_update_the_runner_ignores_is_rejected_as_unprocessed()
    {
        var flow = await RunWithAnUpdateAsync("order-u3");
        var newRun = flow with { RunId = (await ResetAsync(flow, 8)).RunId };
        var found = await _engine.FindUpdateAsync(newRun, "u1", Ct);
        Assert.Equal(UpdateAdmissionKind.Pending, found.Kind);

        // Olayı tanımayan runner turn'ü mesajsız tamamlar (Temporal: RejectUnprocessed).
        await StartTurnAsync(newRun);
        long started = await _engine.ReadAsync(newRun, m => m.Info.Turn.StartedEventId, Ct);
        Assert.Equal(FlowCallStatus.Ok, (await _engine.CompleteTurnAsync(newRun, started, new TurnCompletion([], "worker"), null, Ct)).Status);
        var rejection = await found.Update!.Accepted.WaitAsync(TimeSpan.FromSeconds(5), Ct);
        Assert.Equal("UnprocessedUpdate", rejection!.ApplicationFailureInfo.Type);
        Assert.Equal(UpdateAdmissionKind.NotFound, (await _engine.FindUpdateAsync(newRun, "u1", Ct)).Kind);
    }
}
