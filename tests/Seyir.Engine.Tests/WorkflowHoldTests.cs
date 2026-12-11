using Google.Protobuf.WellKnownTypes;
using Microsoft.Extensions.Time.Testing;
using Seyir.Core;
using Seyir.Core.Cells;
using Seyir.Core.Flows;
using Seyir.Core.Lanes;
using Seyir.Core.Ports;
using Seyir.Core.Queues;
using Seyir.Core.Rules;
using Seyir.Persistence;
using Seyir.Persistence.Sqlite;
using Seyir.Protocol.Persistence;
using Temporalio.Api.Command.V1;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.Query.V1;

namespace Seyir.Engine.Tests;

/// <summary>
/// Workflow kurallarının durdurması (Hold) uçtan uca: makine, alarm işleyicisi, lane ve başlatıcı, gerçek SQLite
/// store'larıyla. Kural kitabı testin saatiyle; kural eklemek ve kaldırmak run'lara hiçbir şey yazmaz.
/// </summary>
public sealed class WorkflowHoldTests : IAsyncLifetime
{
    private static readonly CellId Cell = new(1);
    private static readonly RealmId Realm = new(Guid.Parse("7c3e9a1b-5d2f-4a6e-8b0c-1d2e3f4a5b6c"));

    private readonly FakeTimeProvider _time = new(new DateTimeOffset(2026, 12, 11, 9, 0, 0, TimeSpan.Zero));
    private readonly WorkflowRuleBook _rules;
    private long _version;
    private SqliteDatabase _db = null!;
    private SqliteFlowStore _flows = null!;
    private SqliteJournalStore _journal = null!;
    private SqliteCellQueueStore _queue = null!;
    private SqliteLaneStore _laneStore = null!;
    private CellContext _cell = null!;

    public WorkflowHoldTests()
    {
        _rules = new WorkflowRuleBook(_time);
        _rules.Apply(new WorkflowRuleSet());
    }

    public async ValueTask InitializeAsync()
    {
        _db = new SqliteDatabase($"Data Source=hold-{Guid.NewGuid():N};Mode=Memory;Cache=Shared");
        await using (var conn = await _db.OpenAsync(Ct))
        await using (var session = new SqliteSchemaSession(conn))
        {
            var runner = new MigrationRunner(SqliteSchema.Steps, TimeProvider.System);
            await runner.MigrateAsync(session, runner.LatestVersion, contractGateOpen: true, Ct);
        }
        _flows = new SqliteFlowStore(_db);
        _journal = new SqliteJournalStore(_db);
        _queue = new SqliteCellQueueStore(_db);
        _laneStore = new SqliteLaneStore(_db);
        _cell = (await CellContext.AcquireAsync(Cell, new SqliteCellLeaseStore(_db), () => FlowCodec.Encode(new CellState()), null, Ct))!;
    }

    public async ValueTask DisposeAsync()
    {
        await _cell.DisposeAsync();
        await _db.DisposeAsync();
    }

    private FlowEngine NewEngine() => new(_cell, _flows, _journal,
        new FlowEngineOptions { Time = _time, MachineLimits = FlowMachineLimits.Default with { Rules = _rules } });

    private static FlowStartRequest Request(string flowId = "order-1", string type = "OrderFlow") =>
        new(Realm, flowId, $"req-{flowId}", type, "orders", Input: null, RunTimeout: null, TurnTimeout: TimeSpan.FromSeconds(10), Identity: "client");

    /// <summary>Kural ekler (varsayılan: OrderFlow tipindeki bütün workflow'lar).</summary>
    private void Hold(string query = "WorkflowType = 'OrderFlow'") => _rules.Apply(new WorkflowRuleSet
    {
        Version = ++_version,
        Rules =
        {
            new WorkflowRule
            {
                Id = "stop-orders",
                RealmId = Realm.ToString(),
                Query = query,
                Hold = true,
                CreatedAt = Timestamp.FromDateTimeOffset(_time.GetUtcNow()),
                ExpiresAt = Timestamp.FromDateTimeOffset(_time.GetUtcNow() + TimeSpan.FromDays(1)),
            },
        },
    });

    private void Release() => _rules.Apply(new WorkflowRuleSet { Version = ++_version });

    private static async Task<long> StartTurnAsync(FlowEngine engine, FlowRef flow, string requestId = "poll-1")
    {
        long scheduled = await engine.ReadAsync(flow, m => m.Info.Turn.ScheduledEventId, Ct);
        Assert.Equal(FlowCallStatus.Ok, (await engine.UpdateAsync(flow, (m, now) => m.RecordTurnStarted(scheduled, requestId, "worker", now), Ct)).Status);
        return await engine.ReadAsync(flow, m => m.Info.Turn.StartedEventId, Ct);
    }

    /// <summary>Workflow'u başlatır ve ilk turn'ünü verilen komutlarla bitirir (komut yoksa boşta bekler).</summary>
    private static async Task<FlowRef> StartIdleAsync(FlowEngine engine, FlowStartRequest request, params Command[] commands)
    {
        var flow = new FlowRef(Realm, request.FlowId, (await engine.StartAsync(request, Ct)).RunId);
        long started = await StartTurnAsync(engine, flow, "poll-" + request.FlowId);
        Assert.Equal(FlowCallStatus.Ok, (await engine.UpdateAsync(flow, (m, now) => m.CompleteTurn(started, new TurnCompletion(commands, "worker"), now), Ct)).Status);
        return flow;
    }

    private static Command Timer(TimeSpan after) => new()
    {
        CommandType = CommandType.StartTimer,
        StartTimerCommandAttributes = new() { TimerId = "t1", StartToFireTimeout = Duration.FromTimeSpan(after) },
    };

    private static Command Activity(TimeSpan? scheduleToStart = null) => new()
    {
        CommandType = CommandType.ScheduleActivityTask,
        ScheduleActivityTaskCommandAttributes = new()
        {
            ActivityId = "a1",
            ActivityType = new() { Name = "Charge" },
            TaskQueue = new() { Name = "orders" },
            StartToCloseTimeout = Duration.FromTimeSpan(TimeSpan.FromMinutes(1)),
            ScheduleToStartTimeout = scheduleToStart is { } s ? Duration.FromTimeSpan(s) : null,
        },
    };

    private async Task<List<AlarmRecord>> AlarmsAsync() =>
        [.. (await _queue.ReadAsync(Cell, CellQueueKind.Alarm, QueueKey.Min, QueueKey.Max, 100, Ct)).Tasks.Select(t => FlowCodec.Decode(t.Payload, AlarmRecord.Parser))];

    private async Task<List<DispatchRecord>> DispatchesAsync() =>
        [.. (await _queue.ReadAsync(Cell, CellQueueKind.Dispatch, QueueKey.Min, _cell.DispatchReadLimit, 100, Ct)).Tasks.Select(t => FlowCodec.Decode(t.Payload, DispatchRecord.Parser))];

    private static async Task WaitUntilAsync(Func<Task<bool>> condition)
    {
        var deadline = DateTime.UtcNow.AddSeconds(10);
        while (!await condition() && DateTime.UtcNow < deadline)
        {
            await Task.Delay(20, Ct);
        }
        Assert.True(await condition(), "condition not reached in time");
    }

    [Fact]
    public async Task Queue_records_of_workflows_carry_the_facts_rules_match_on()
    {
        var engine = NewEngine();
        var flow = await StartIdleAsync(engine, Request(), Timer(TimeSpan.FromMinutes(5)));

        var timer = Assert.Single(await AlarmsAsync(), a => a.WorkCase == AlarmRecord.WorkOneofCase.Timer);
        Assert.Equal("OrderFlow", timer.Facts.WorkflowType);
        Assert.Equal("orders", timer.Facts.TaskQueue);
        Assert.Equal(_time.GetUtcNow(), timer.Facts.ChainStartTime.ToDateTimeOffset());
        Assert.False(timer.Facts.Exempt);
        // Ertelenmeyen alarm türleri bilgi taşımaz (kayıt büyümesin).
        Assert.All(await AlarmsAsync(), a => Assert.Equal(HoldGate.Defers(a), a.Facts is not null));
        Assert.All(await DispatchesAsync(), d => Assert.Equal("OrderFlow", d.Facts.WorkflowType));
        Assert.Equal(_time.GetUtcNow(), await engine.ReadAsync(flow, m => m.ChainStart, Ct));
    }

    [Fact]
    public async Task A_held_workflow_records_signals_but_opens_no_turn_until_the_rule_goes()
    {
        var engine = NewEngine();
        var flow = await StartIdleAsync(engine, Request());
        Hold();
        Assert.Equal("stop-orders", await engine.ReadAsync(flow, m => m.HeldBy, Ct));
        Assert.True((await engine.ReadAsync(flow, m => m.CurrentWaitReasons, Ct)).HasFlag(WaitReason.Held));

        int alarmsBefore = (await AlarmsAsync()).Count;
        for (int i = 0; i < 3; i++)
        {
            Assert.Equal(FlowCallStatus.Ok, (await engine.UpdateAsync(flow, (m, now) => m.Signal("go", null, null, "client", $"s-{i}", now), Ct)).Status);
        }
        Assert.Null(await engine.ReadAsync(flow, m => m.Info.Turn, Ct)); // signal yazıldı, turn açılmadı
        var alarms = await AlarmsAsync();
        var first = Assert.Single(alarms, a => a.WorkCase == AlarmRecord.WorkOneofCase.FirstTurn); // üç signal, tek kayıt
        Assert.Equal(alarmsBefore + 1, alarms.Count);
        var handler = new FlowAlarmHandler(engine);
        Assert.True(handler.IsHeld(first));

        Release();
        Assert.False(handler.IsHeld(first));
        Assert.True(await handler.HandleAsync(first, Ct));
        Assert.NotNull(await engine.ReadAsync(flow, m => m.Info.Turn, Ct)); // kural kalkınca turn açıldı
        Assert.Null(await engine.ReadAsync(flow, m => m.HeldBy, Ct));
    }

    [Fact]
    public async Task Updates_and_queries_of_a_held_workflow_are_rejected()
    {
        var engine = NewEngine();
        var flow = await StartIdleAsync(engine, Request());
        Hold();

        var update = new Temporalio.Api.Update.V1.Request
        {
            Meta = new() { UpdateId = "u1" },
            Input = new() { Name = "approve" },
        };
        var admission = await engine.AdmitUpdateAsync(flow, update, firstRunId: null, Ct);
        Assert.Equal(UpdateAdmissionKind.Held, admission.Kind);
        Assert.Equal("stop-orders", admission.HeldBy);

        var plan = await engine.PlanQueryAsync(flow, new WorkflowQuery { QueryType = "state" }, QueryRejectCondition.None, null, direct: false, Ct);
        Assert.Equal(QueryPlanKind.NotReady, plan.Kind);
        Assert.Contains("stop-orders", plan.Message, StringComparison.Ordinal);

        Release();
        Assert.NotEqual(UpdateAdmissionKind.Held, (await engine.AdmitUpdateAsync(flow, update, firstRunId: null, Ct)).Kind);
    }

    [Fact]
    public async Task A_running_activity_of_a_held_workflow_is_told_it_is_paused()
    {
        var engine = NewEngine();
        var flow = await StartIdleAsync(engine, Request(), Activity());
        long step = await engine.ReadAsync(flow, m => m.Steps.Keys.Single(), Ct);
        Assert.Equal(FlowCallStatus.Ok, (await engine.UpdateAsync(flow, (m, now) => m.RecordStepStarted(step, "p-1", "w", now), Ct)).Status);
        Hold();

        StepHeartbeatSignal signal = default;
        Assert.Equal(FlowCallStatus.Ok, (await engine.UpdateAsync(flow, (m, now) => m.RecordStepHeartbeat(step, null, now, out signal), Ct)).Status);
        Assert.True(signal.Paused);
        Release();
        Assert.Equal(FlowCallStatus.Ok, (await engine.UpdateAsync(flow, (m, now) => m.RecordStepHeartbeat(step, null, now, out signal), Ct)).Status);
        Assert.False(signal.Paused);
    }

    [Fact]
    public async Task Cancel_pierces_the_hold_and_terminate_closes_a_held_workflow()
    {
        var engine = NewEngine();
        var flow = await StartIdleAsync(engine, Request(), Timer(TimeSpan.FromMinutes(5)));
        Hold();
        Assert.Equal(FlowCallStatus.Ok, (await engine.UpdateAsync(flow, (m, now) => m.Signal("go", null, null, "client", "s-1", now), Ct)).Status);
        Assert.Null(await engine.ReadAsync(flow, m => m.Info.Turn, Ct));

        Assert.Equal(FlowCallStatus.Ok, (await engine.UpdateAsync(flow, (m, now) => m.RequestCancel("stop", "client", now), Ct)).Status);
        Assert.Null(await engine.ReadAsync(flow, m => m.HeldBy, Ct)); // iptal istenen run durdurulmaz
        Assert.NotNull(await engine.ReadAsync(flow, m => m.Info.Turn, Ct)); // ertelenen turn hemen açıldı
        var dispatches = await DispatchesAsync();
        Assert.Contains(dispatches, d => d.WorkCase == DispatchRecord.WorkOneofCase.Turn && d.Facts.Exempt);
        // Timer iptal bilgisiyle yeniden kuruldu: iptal temizliği onu bekleyebilir.
        Assert.Contains(await AlarmsAsync(), a => a.WorkCase == AlarmRecord.WorkOneofCase.Timer && a.Facts.Exempt);
        Assert.False(new FlowAlarmHandler(engine).IsHeld((await AlarmsAsync()).Last(a => a.WorkCase == AlarmRecord.WorkOneofCase.Timer)));

        var other = await StartIdleAsync(engine, Request("order-2"));
        Assert.Equal(FlowCallStatus.Ok, (await engine.UpdateAsync(other, (m, now) => m.Terminate("cleanup", null, "admin", now), Ct)).Status);
        Assert.False(await engine.ReadAsync(other, m => m.IsRunning, Ct));
    }

    [Fact]
    public async Task Alarms_of_a_held_workflow_wait_in_the_queue_while_others_fire()
    {
        var engine = NewEngine();
        // Sırayla: serbest, durdurulan, serbest. Silinen aralıklar durdurulanı kapsamamalı.
        var early = await StartIdleAsync(engine, Request("invoice-0", "InvoiceFlow"), Timer(TimeSpan.FromSeconds(30)));
        var held = await StartIdleAsync(engine, Request(), Timer(TimeSpan.FromMinutes(1)));
        var free = await StartIdleAsync(engine, Request("invoice-1", "InvoiceFlow"), Timer(TimeSpan.FromMinutes(2)));
        Hold();
        var handler = new FlowAlarmHandler(engine);
        var alarms = new AlarmProcessor(_cell, _queue, handler, new QueueProcessorOptions { Time = _time, IdleDelay = TimeSpan.FromMilliseconds(50), CompleteDelay = TimeSpan.Zero });
        engine.AfterWrite = alarms.Notify;
        _rules.Released += alarms.Notify;
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var loop = Task.Run(() => alarms.RunAsync(stop.Token), Ct);
        try
        {
            _time.Advance(TimeSpan.FromMinutes(3));
            await WaitUntilAsync(async () => await engine.ReadAsync(free, m => m.Info.Turn is not null, Ct)); // arkadaki alarm işlendi
            Assert.True(await engine.ReadAsync(early, m => m.Info.Turn is not null, Ct));
            Assert.True(alarms.HasHeldAlarms);
            Assert.Null(await engine.ReadAsync(held, m => m.Info.Turn, Ct));
            Assert.Contains(await AlarmsAsync(), a => a.FlowId == "order-1" && a.WorkCase == AlarmRecord.WorkOneofCase.Timer); // silinmedi

            Release();
            await WaitUntilAsync(async () => await engine.ReadAsync(held, m => m.Info.Turn is not null, Ct));
            await WaitUntilAsync(async () => !(await AlarmsAsync()).Any(a => a.FlowId == "order-1" && a.WorkCase == AlarmRecord.WorkOneofCase.Timer));
        }
        finally
        {
            await stop.CancelAsync();
            await loop;
            _rules.Released -= alarms.Notify;
        }
    }

    [Fact]
    public async Task A_held_workflow_task_is_parked_in_the_lane_and_delivered_after_release()
    {
        var engine = NewEngine();
        using var lanes = new LaneRegistry(_laneStore, new FlowTaskStarter(_ => engine), new LaneOptions { Rules = _rules });
        var dispatch = new DispatchProcessor(_cell, _queue, new LaneDispatchSink(lanes),
            new QueueProcessorOptions { IdleDelay = TimeSpan.FromMilliseconds(20), ErrorDelay = TimeSpan.FromMilliseconds(20) });
        engine.AfterWrite = dispatch.Notify;
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var loop = dispatch.RunAsync(stop.Token);
        try
        {
            Hold();
            var held = new FlowRef(Realm, "order-1", (await engine.StartAsync(Request(), Ct)).RunId);
            await engine.StartAsync(Request("invoice-1", "InvoiceFlow"), Ct);
            var lane = lanes.Get(new LaneKey(Realm, "orders", LaneKind.Turn));

            var first = Assert.IsType<StartedTurn>(await lane.PollAsync(new PollRequest("w", "p-1"), TimeSpan.FromSeconds(10), Ct));
            Assert.Equal("invoice-1", first.Flow.FlowId);
            Assert.Null(await lane.PollAsync(new PollRequest("w", "p-2"), TimeSpan.FromMilliseconds(300), Ct));
            Assert.Equal(1, lane.ParkedCount);
            Assert.Equal(1, lanes.ParkedCount);
            Assert.Single(await _laneStore.ReadAsync(lane.Key, 0, 10, Ct)); // store'da duruyor

            Release();
            Assert.Equal(0, lane.ParkedCount);
            var second = Assert.IsType<StartedTurn>(await lane.PollAsync(new PollRequest("w", "p-3"), TimeSpan.FromSeconds(10), Ct));
            Assert.Equal(held, second.Flow);
        }
        finally
        {
            await stop.CancelAsync();
            await loop;
        }
    }

    [Fact]
    public async Task A_record_without_facts_is_refused_by_the_starter_while_its_workflow_is_held()
    {
        var engine = NewEngine();
        await engine.StartAsync(Request(), Ct);
        Hold();
        var legacy = Assert.Single(await DispatchesAsync()).Clone();
        legacy.Facts = null; // eski sürümün yazdığı kayıt
        Assert.False(_rules.IsHeld(legacy));

        var starter = new FlowTaskStarter(_ => engine);
        await Assert.ThrowsAsync<TaskHeldException>(async () => await starter.TryStartAsync(legacy, new PollRequest("w", "p-1"), Ct));
        Release();
        Assert.IsType<StartedTurn>(await starter.TryStartAsync(legacy, new PollRequest("w", "p-1"), Ct));
    }

    [Fact]
    public async Task A_legacy_alarm_of_a_held_workflow_is_rewritten_with_facts()
    {
        var engine = NewEngine();
        await StartIdleAsync(engine, Request(), Timer(TimeSpan.FromMinutes(1)));
        Hold();
        var legacy = Assert.Single(await AlarmsAsync(), a => a.WorkCase == AlarmRecord.WorkOneofCase.Timer).Clone();
        legacy.Facts = null;
        var handler = new FlowAlarmHandler(engine);
        Assert.False(handler.IsHeld(legacy)); // bilgi yok: işleyici flow'a bakar

        Assert.True(await handler.HandleAsync(legacy, Ct));
        var copies = (await AlarmsAsync()).Where(a => a.WorkCase == AlarmRecord.WorkOneofCase.Timer).ToList();
        Assert.Equal(2, copies.Count); // asıl kayıt (test onu silmedi) ve bilgiyle yazılan kopya
        Assert.All(copies, a => Assert.True(handler.IsHeld(a)));
    }

    [Fact]
    public async Task Continue_as_new_runs_keep_the_chain_start_rules_match_on()
    {
        var engine = NewEngine();
        var chainStart = _time.GetUtcNow();
        var first = new FlowRef(Realm, "order-1", (await engine.StartAsync(Request(), Ct)).RunId);
        long started = await StartTurnAsync(engine, first);
        _time.Advance(TimeSpan.FromHours(1));
        var command = new Command
        {
            CommandType = CommandType.ContinueAsNewWorkflowExecution,
            ContinueAsNewWorkflowExecutionCommandAttributes = new ContinueAsNewWorkflowExecutionCommandAttributes(),
        };
        Assert.Equal(FlowCallStatus.Ok, (await engine.UpdateAsync(first, (m, now) => m.CompleteTurn(started, new TurnCompletion([command], "worker"), now), Ct)).Status);
        var next = new FlowRef(Realm, "order-1", (await _flows.GetCurrentAsync(Cell, Realm, "order-1", Ct))!.RunId);
        Assert.NotEqual(first.RunId, next.RunId);
        Assert.Equal(chainStart, await engine.ReadAsync(next, m => m.ChainStart, Ct));

        // Kural zincirin başlangıcıyla eşleşir: ardıl run, kuraldan önce başlamış zincirin parçası sayılır.
        Hold($"WorkflowType = 'OrderFlow' AND StartTime < '{chainStart.AddMinutes(30):yyyy-MM-ddTHH:mm:ssZ}'");
        Assert.Equal("stop-orders", await engine.ReadAsync(next, m => m.HeldBy, Ct));
        Assert.Contains(await DispatchesAsync(), d => d.RunId == next.RunId.ToString() && _rules.IsHeld(d));
    }

    [Fact]
    public async Task The_queue_wait_of_an_activity_is_extended_by_the_time_its_workflow_was_held()
    {
        var engine = NewEngine();
        var flow = await StartIdleAsync(engine, Request(), Activity(scheduleToStart: TimeSpan.FromMinutes(1)));
        Hold();
        _time.Advance(TimeSpan.FromMinutes(5));
        Release(); // 5 dk durduruldu
        var timeout = Assert.Single(await AlarmsAsync(), a => a.WorkCase == AlarmRecord.WorkOneofCase.StepTimeout
            && (TimeoutType)a.StepTimeout.TimeoutType == TimeoutType.ScheduleToStart);

        Assert.True(await new FlowAlarmHandler(engine).HandleAsync(timeout, Ct));
        Assert.Single((await engine.ReadAsync(flow, m => m.Steps.Keys.ToList(), Ct))!); // zaman aşımı yazılmadı, step bekliyor
        Assert.Equal(2, (await AlarmsAsync()).Count(a => a.WorkCase == AlarmRecord.WorkOneofCase.StepTimeout
            && (TimeoutType)a.StepTimeout.TimeoutType == TimeoutType.ScheduleToStart)); // yeni son tarihle yeniden kuruldu
    }

    [Fact]
    public void Book_measures_how_long_ended_rules_held_a_workflow()
    {
        var subject = new RuleSubject(Realm, "OrderFlow", "order-1", "orders", _time.GetUtcNow());
        var start = _time.GetUtcNow();
        Hold();
        _time.Advance(TimeSpan.FromMinutes(10));
        Assert.Equal(TimeSpan.Zero, _rules.HeldDuring(subject, start, _time.GetUtcNow())); // kural sürüyor: sayılmaz
        Release();
        _time.Advance(TimeSpan.FromMinutes(5));

        Assert.Equal(TimeSpan.FromMinutes(10), _rules.HeldDuring(subject, start - TimeSpan.FromMinutes(1), _time.GetUtcNow()));
        Assert.Equal(TimeSpan.FromMinutes(4), _rules.HeldDuring(subject, start + TimeSpan.FromMinutes(6), _time.GetUtcNow()));
        Assert.Equal(TimeSpan.Zero, _rules.HeldDuring(subject with { WorkflowType = "InvoiceFlow" }, start, _time.GetUtcNow()));
    }
}
