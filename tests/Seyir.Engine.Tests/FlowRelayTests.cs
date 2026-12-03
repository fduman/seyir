using Microsoft.Extensions.Time.Testing;
using Seyir.Core;
using Seyir.Core.Cells;
using Seyir.Core.Flows;
using Seyir.Core.Queues;
using Seyir.Persistence;
using Seyir.Persistence.Sqlite;
using Seyir.Protocol.Node;
using Seyir.Protocol.Persistence;
using Temporalio.Api.Command.V1;
using Temporalio.Api.Common.V1;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.History.V1;

namespace Seyir.Engine.Tests;

/// <summary>
/// Dış signal ve dış iptal: relay kuyruğu, teslim ve sonucun kaynak run'a yazılması, gerçek SQLite store'larıyla. Hedef
/// aynı cell'de; taşıyıcı teslimi doğrudan hedef motorda uygular (düğümler arası yol SDK testlerinde).
/// </summary>
public sealed class FlowRelayTests : IAsyncLifetime
{
    private static readonly CellId Cell = new(1);
    private static readonly RealmId Realm = new(Guid.Parse("4d1c8f3e-2b7a-4e55-9c0d-6a1b2c3d4e5f"));

    private readonly FakeTimeProvider _time = new(new DateTimeOffset(2026, 11, 28, 9, 0, 0, TimeSpan.Zero));
    private SqliteDatabase _db = null!;
    private SqliteFlowStore _flows = null!;
    private SqliteJournalStore _journal = null!;
    private SqliteCellQueueStore _queue = null!;
    private CellContext _cell = null!;
    private FlowEngine _engine = null!;

    public async ValueTask InitializeAsync()
    {
        _db = new SqliteDatabase($"Data Source=relay-{Guid.NewGuid():N};Mode=Memory;Cache=Shared");
        await using (var conn = await _db.OpenAsync(Ct))
        await using (var session = new SqliteSchemaSession(conn))
        {
            var runner = new MigrationRunner(SqliteSchema.Steps, TimeProvider.System);
            await runner.MigrateAsync(session, runner.LatestVersion, contractGateOpen: true, Ct);
        }
        _flows = new SqliteFlowStore(_db);
        _journal = new SqliteJournalStore(_db);
        _queue = new SqliteCellQueueStore(_db);
        _cell = (await CellContext.AcquireAsync(Cell, new SqliteCellLeaseStore(_db), () => FlowCodec.Encode(new CellState()), null, Ct))!;
        _engine = new FlowEngine(_cell, _flows, _journal, new FlowEngineOptions { Time = _time });
    }

    public async ValueTask DisposeAsync()
    {
        await _cell.DisposeAsync();
        await _db.DisposeAsync();
    }

    /// <summary>Teslimi bu cell'in motorunda uygular ve teslimleri sayar.</summary>
    private sealed class LocalTransport(FlowEngine engine) : IRelayTransport
    {
        public int Deliveries { get; private set; }

        public ValueTask<DeliverResponse> DeliverAsync(Delivery delivery, CancellationToken ct)
        {
            Deliveries++;
            return RelayTarget.ApplyAsync(engine, delivery, ct);
        }
    }

    private async Task<FlowRef> StartAsync(string flowId)
    {
        var started = await _engine.StartAsync(new FlowStartRequest(Realm, flowId, $"req-{flowId}", "OrderFlow", "orders", null, null,
            TimeSpan.FromSeconds(10), "client"), Ct);
        Assert.Equal(FlowCallStatus.Ok, started.Status);
        return new FlowRef(Realm, flowId, started.RunId);
    }

    /// <summary>Bekleyen turn'ü başlatıp verilen komutlarla tamamlar.</summary>
    private async Task CompleteTurnAsync(FlowRef flow, params Command[] commands)
    {
        long scheduled = await _engine.ReadAsync(flow, m => m.Info.Turn.ScheduledEventId, Ct);
        Assert.Equal(FlowCallStatus.Ok, (await _engine.UpdateAsync(flow, (m, now) => m.RecordTurnStarted(scheduled, $"poll-{scheduled}", "worker", now), Ct)).Status);
        long started = await _engine.ReadAsync(flow, m => m.Info.Turn.StartedEventId, Ct);
        Assert.Equal(FlowCallStatus.Ok, (await _engine.UpdateAsync(flow, (m, now) => m.CompleteTurn(started, new TurnCompletion(commands, "worker"), now), Ct)).Status);
    }

    private async Task<List<HistoryEvent>> HistoryAsync(FlowRef flow) =>
        [.. (await _engine.ReadHistoryAsync(flow, 1, Ct))!];

    private async Task<IReadOnlyList<RelayRecord>> RelayQueueAsync() =>
        [.. (await _queue.ReadAsync(Cell, CellQueueKind.Relay, QueueKey.Min, QueueKey.Max, 100, Ct)).Tasks
            .Select(t => FlowCodec.Decode(t.Payload, RelayRecord.Parser))];

    private static Command Signal(string target, string runId = "", string input = "\"hızlı\"") => new()
    {
        CommandType = CommandType.SignalExternalWorkflowExecution,
        SignalExternalWorkflowExecutionCommandAttributes = new SignalExternalWorkflowExecutionCommandAttributes
        {
            Execution = new WorkflowExecution { WorkflowId = target, RunId = runId },
            SignalName = "go",
            Input = new Payloads { Payloads_ = { new Payload { Data = Google.Protobuf.ByteString.CopyFromUtf8(input) } } },
        },
    };

    private static Command Cancel(string target) => new()
    {
        CommandType = CommandType.RequestCancelExternalWorkflowExecution,
        RequestCancelExternalWorkflowExecutionCommandAttributes = new() { WorkflowId = target, Reason = "gerek kalmadı" },
    };

    private static Command Close() => new() { CommandType = CommandType.CompleteWorkflowExecution, CompleteWorkflowExecutionCommandAttributes = new() };

    [Fact]
    public async Task Signal_reaches_the_target_and_the_outcome_returns_to_the_sender()
    {
        var sender = await StartAsync("sender");
        var receiver = await StartAsync("receiver");
        await CompleteTurnAsync(receiver);
        await CompleteTurnAsync(sender, Signal("receiver"));
        var record = (await RelayQueueAsync()).Single();

        var transport = new LocalTransport(_engine);
        var handler = new FlowRelayHandler(_engine, transport);
        Assert.True(await handler.HandleAsync(record, Ct));

        var signaled = (await HistoryAsync(receiver)).Single(e => e.EventType == EventType.WorkflowExecutionSignaled).WorkflowExecutionSignaledEventAttributes;
        Assert.Equal(("go", "history-service", "sender", sender.RunId.ToString()),
            (signaled.SignalName, signaled.Identity, signaled.ExternalWorkflowExecution.WorkflowId, signaled.ExternalWorkflowExecution.RunId));
        Assert.Equal("\"hızlı\"", signaled.Input.Payloads_[0].Data.ToStringUtf8()); // girdi başlatan olaydan okundu

        var history = await HistoryAsync(sender);
        Assert.Equal([EventType.ExternalWorkflowExecutionSignaled, EventType.WorkflowTaskScheduled], history.TakeLast(2).Select(e => e.EventType));
        Assert.Empty((await _engine.ReadAsync(sender, m => m.Links, Ct))!);

        // Kuyruk aynı kaydı yeniden işlerse (silinmeden önce cell el değiştirdi) hiçbir şey ikinci kez yazılmaz.
        Assert.True(await handler.HandleAsync(record, Ct));
        Assert.Equal(1, transport.Deliveries); // yalnızca signal; tekilleştirme kimliği silinmez
        Assert.Single(await HistoryAsync(receiver), e => e.EventType == EventType.WorkflowExecutionSignaled);
        // Kimlik hedefte kalır (kalıcı: kayıt store'dan yeniden yüklenince de var).
        var fresh = new FlowEngine(_cell, _flows, _journal, new FlowEngineOptions { Time = _time });
        Assert.Single((await fresh.ReadAsync(receiver, m => m.Info.SignalRequestIds.ToList(), Ct))!);
    }

    [Fact]
    public async Task A_late_delivery_from_a_stale_owner_after_the_outcome_is_recorded_is_deduplicated()
    {
        // Eski sahip kaydı bayat önbellekten okuyup teslim eder; yeni sahip aynı kaydı teslim etmiş ve sonucu yazmıştır.
        // Eski sahibin teslimi sonradan ulaşır: hedefteki kimlik silinmediği için signal ikinci kez yazılmaz.
        var sender = await StartAsync("sender");
        var receiver = await StartAsync("receiver");
        await CompleteTurnAsync(receiver);
        await CompleteTurnAsync(sender, Signal("receiver"));
        var record = (await RelayQueueAsync()).Single();
        var transport = new CapturingTransport(_engine);
        Assert.True(await new FlowRelayHandler(_engine, transport).HandleAsync(record, Ct));
        Assert.Empty((await _engine.ReadAsync(sender, m => m.Links, Ct))!); // sonuç yazıldı

        var late = Assert.Single(transport.Sent);
        var response = await RelayTarget.ApplyAsync(_engine, late, Ct);
        Assert.Equal(DeliverOutcome.Delivered, response.Outcome); // tekrar zararsız: başarı döner, olay yazılmaz
        Assert.Single(await HistoryAsync(receiver), e => e.EventType == EventType.WorkflowExecutionSignaled);

        // Eski sürüm göndericinin kimlik silme isteği yok sayılır: kimlik kalır, sonraki geç teslim de tekilleşir.
        var forget = late.Clone();
        forget.ForgetSignal = new DeliverForgetSignal();
        Assert.Equal(DeliverOutcome.Delivered, (await RelayTarget.ApplyAsync(_engine, forget, Ct)).Outcome);
        Assert.Single((await _engine.ReadAsync(receiver, m => m.Info.SignalRequestIds.ToList(), Ct))!);
        await RelayTarget.ApplyAsync(_engine, late, Ct);
        Assert.Single(await HistoryAsync(receiver), e => e.EventType == EventType.WorkflowExecutionSignaled);
    }

    [Fact]
    public async Task A_late_delivery_after_the_target_continued_as_new_is_deduplicated_against_the_earlier_run()
    {
        // RunId'siz signal ilk run'a teslim edildi; hedef continue-as-new yaptı; geç teslim (eski sahip ya da yanıtı
        // kaybolan deneme) güncel run'a gider. Kimlik önceki run'da bulunur: yeni run'a signal yazılmaz.
        var sender = await StartAsync("sender");
        var receiver = await StartAsync("receiver");
        await CompleteTurnAsync(receiver);
        await CompleteTurnAsync(sender, Signal("receiver"));
        var record = (await RelayQueueAsync()).Single();
        var transport = new CapturingTransport(_engine);
        Assert.True(await new FlowRelayHandler(_engine, transport).HandleAsync(record, Ct));
        var late = Assert.Single(transport.Sent);
        Assert.NotNull(late.SourceEventTime);

        _time.Advance(TimeSpan.FromSeconds(1));
        var cont = new Command { CommandType = CommandType.ContinueAsNewWorkflowExecution, ContinueAsNewWorkflowExecutionCommandAttributes = new() };
        await CompleteTurnAsync(receiver, cont);
        var successor = receiver with { RunId = (await _engine.GetCurrentAsync(Realm, "receiver", Ct))!.RunId };
        Assert.NotEqual(receiver.RunId, successor.RunId);
        Assert.Equal(receiver.RunId.ToString(), await _engine.ReadAsync(successor, m => m.Info.PreviousRunId, Ct));

        Assert.Equal(DeliverOutcome.Delivered, (await RelayTarget.ApplyAsync(_engine, late, Ct)).Outcome);
        Assert.DoesNotContain(await HistoryAsync(successor), e => e.EventType == EventType.WorkflowExecutionSignaled);

        // Başka bir signal (yeni kimlik) yeni run'a yazılır.
        var fresh = late.Clone();
        fresh.RequestId += "-yeni";
        Assert.Equal(DeliverOutcome.Delivered, (await RelayTarget.ApplyAsync(_engine, fresh, Ct)).Outcome);
        Assert.Single(await HistoryAsync(successor), e => e.EventType == EventType.WorkflowExecutionSignaled);
    }

    [Fact]
    public async Task A_late_delivery_is_deduplicated_several_runs_back_and_when_the_current_run_is_closed()
    {
        var sender = await StartAsync("sender");
        var receiver = await StartAsync("receiver");
        await CompleteTurnAsync(receiver);
        await CompleteTurnAsync(sender, Signal("receiver"));
        var transport = new CapturingTransport(_engine);
        Assert.True(await new FlowRelayHandler(_engine, transport).HandleAsync((await RelayQueueAsync()).Single(), Ct));
        var late = Assert.Single(transport.Sent);

        // İki continue-as-new: kimlik iki run geride.
        var cont = new Command { CommandType = CommandType.ContinueAsNewWorkflowExecution, ContinueAsNewWorkflowExecutionCommandAttributes = new() };
        var run = receiver;
        for (int i = 0; i < 2; i++)
        {
            await CompleteTurnAsync(run, cont);
            run = run with { RunId = (await _engine.GetCurrentAsync(Realm, "receiver", Ct))!.RunId };
            await StartFirstTurnAsync(run);
        }
        Assert.Equal(DeliverOutcome.Delivered, (await RelayTarget.ApplyAsync(_engine, late, Ct)).Outcome);
        Assert.DoesNotContain(await HistoryAsync(run), e => e.EventType == EventType.WorkflowExecutionSignaled);

        // Güncel run kapalı: yine teslim edildi sayılır ("bulunamadı" değil), olay yazılmaz.
        Assert.Equal(FlowCallStatus.Ok, (await _engine.UpdateAsync(run, (m, now) => m.Terminate("bitti", null, "test", now), Ct)).Status);
        Assert.Equal(DeliverOutcome.Delivered, (await RelayTarget.ApplyAsync(_engine, late, Ct)).Outcome);
    }

    /// <summary>Ardılın ilk turn'ü ertelendiyse (sıkı döngü gecikmesi) saati ilerletip ilk turn alarmını çalıştırır.</summary>
    private async Task StartFirstTurnAsync(FlowRef run)
    {
        if (await _engine.ReadAsync(run, m => m.Info.Turn?.ScheduledEventId ?? 0, Ct) != 0)
        {
            return;
        }
        _time.Advance(TimeSpan.FromSeconds(2));
        var alarms = (await _queue.ReadAsync(Cell, CellQueueKind.Alarm, QueueKey.Min, QueueKey.Max, 100, Ct)).Tasks
            .Select(t => FlowCodec.Decode(t.Payload, AlarmRecord.Parser)).Where(a => a.FirstTurn is not null && a.RunId == run.RunId.ToString());
        foreach (var alarm in alarms)
        {
            Assert.True(await new FlowAlarmHandler(_engine).HandleAsync(alarm, Ct));
        }
        Assert.NotEqual(0, await _engine.ReadAsync(run, m => m.Info.Turn?.ScheduledEventId ?? 0, Ct));
    }

    [Fact]
    public async Task A_link_of_an_unknown_kind_is_postponed_instead_of_delivered_or_dropped()
    {
        // Daha yeni bir düğümün bağlantı türü: tür olaydan çıkarılsa eski anlamla teslim edilebilir, kapanmış run'da
        // düşürülürse iş kaybolur. RelayRetry alarmıyla ertelenir; alarm bu sürümde ateşlenince yine ertelenir.
        var sender = await StartAsync("sender");
        var receiver = await StartAsync("receiver");
        await CompleteTurnAsync(receiver);
        await CompleteTurnAsync(sender, Signal("receiver"));
        var record = (await RelayQueueAsync()).Single();
        // Bellekteki kaydın türünü bilinmeyen bir değere çevir (yeni sürümün yazdığı bağlantıyı taklit eder).
        await _engine.ReadAsync(sender, m => m.Links[record.InitiatedEventId].Kind = (LinkKind)99, Ct);

        var transport = new CapturingTransport(_engine);
        Assert.True(await new FlowRelayHandler(_engine, transport).HandleAsync(record, Ct));
        Assert.Empty(transport.Sent); // teslim edilmedi
        Assert.Single((await _engine.ReadAsync(sender, m => m.Links, Ct))!); // bağlantı duruyor
        var alarms = (await _queue.ReadAsync(Cell, CellQueueKind.Alarm, QueueKey.Min, QueueKey.Max, 100, Ct)).Tasks
            .Select(t => FlowCodec.Decode(t.Payload, AlarmRecord.Parser)).Where(a => a.RelayRetry is not null).ToList();
        var retry = Assert.Single(alarms);
        Assert.Equal(record.InitiatedEventId, retry.RelayRetry.InitiatedEventId);

        Assert.True(await new FlowAlarmHandler(_engine).HandleAsync(retry, Ct));
        Assert.Equal(2, (await _queue.ReadAsync(Cell, CellQueueKind.Alarm, QueueKey.Min, QueueKey.Max, 100, Ct)).Tasks
            .Count(t => FlowCodec.Decode(t.Payload, AlarmRecord.Parser).RelayRetry is not null)); // yeniden ertelendi
        Assert.Single(await RelayQueueAsync()); // relay kuyruğuna yeniden konmadı (yalnızca özgün kayıt, işleyici dışında silinir)

        // Yeni sürüm (türü tanıyan düğüm) aynı alarmı ateşler: deneme eşleşir, iş relay kuyruğuna yeniden girer.
        await _engine.ReadAsync(sender, m => m.Links[record.InitiatedEventId].Kind = LinkKind.Signal, Ct);
        Assert.True(await new FlowAlarmHandler(_engine).HandleAsync(retry, Ct));
        Assert.Equal(2, (await RelayQueueAsync()).Count(r => r.InitiatedEventId == record.InitiatedEventId));
    }

    private sealed class CapturingTransport(FlowEngine engine) : IRelayTransport
    {
        public List<Delivery> Sent { get; } = [];

        public ValueTask<DeliverResponse> DeliverAsync(Delivery delivery, CancellationToken ct)
        {
            Sent.Add(delivery.Clone());
            return RelayTarget.ApplyAsync(engine, delivery, ct);
        }
    }

    [Fact]
    public async Task Redelivery_after_a_lost_outcome_is_deduplicated_at_the_target_even_if_it_closed()
    {
        var sender = await StartAsync("sender");
        var receiver = await StartAsync("receiver");
        await CompleteTurnAsync(receiver);
        await CompleteTurnAsync(sender, Signal("receiver"));
        var record = (await RelayQueueAsync()).Single();
        var link = (await _engine.ReadAsync(sender, m => m.Links[record.InitiatedEventId], Ct))!;
        var delivery = new Delivery
        {
            RealmId = Realm.ToString(), FlowId = "receiver", RequestId = link.RequestId,
            Source = new WorkflowExecution { WorkflowId = "sender", RunId = sender.RunId.ToString() },
            Signal = new DeliverSignal { Name = "go" },
        };
        Assert.Equal(DeliverOutcome.Delivered, (await RelayTarget.ApplyAsync(_engine, delivery, Ct)).Outcome); // ilk teslim; sonuç "kayboldu"
        await CompleteTurnAsync(receiver, Close());

        Assert.True(await new FlowRelayHandler(_engine, new LocalTransport(_engine)).HandleAsync(record, Ct));
        Assert.Equal(EventType.ExternalWorkflowExecutionSignaled, (await HistoryAsync(sender)).TakeLast(2).First().EventType);
    }

    [Fact]
    public async Task Signal_to_a_closed_or_missing_workflow_and_to_itself_fails_with_not_found()
    {
        var sender = await StartAsync("sender");
        var closed = await StartAsync("closed");
        await CompleteTurnAsync(closed, Close());
        await CompleteTurnAsync(sender, Signal("closed"), Signal("missing"), Signal("sender", sender.RunId.ToString()));

        var transport = new LocalTransport(_engine);
        var handler = new FlowRelayHandler(_engine, transport);
        foreach (var record in await RelayQueueAsync())
        {
            Assert.True(await handler.HandleAsync(record, Ct));
        }
        Assert.Equal(2, transport.Deliveries); // kendine signal hedefe gitmeden reddedilir (Temporal)

        var failures = (await HistoryAsync(sender)).Where(e => e.EventType == EventType.SignalExternalWorkflowExecutionFailed)
            .Select(e => e.SignalExternalWorkflowExecutionFailedEventAttributes).ToList();
        Assert.Equal(["closed", "missing", "sender"], failures.Select(f => f.WorkflowExecution.WorkflowId));
        Assert.All(failures, f => Assert.Equal(SignalExternalWorkflowExecutionFailedCause.ExternalWorkflowExecutionNotFound, f.Cause));
    }

    [Fact]
    public async Task Cancel_request_reaches_the_target_and_succeeds_for_a_closed_one()
    {
        var sender = await StartAsync("sender");
        var receiver = await StartAsync("receiver");
        var closed = await StartAsync("closed");
        await CompleteTurnAsync(receiver);
        await CompleteTurnAsync(closed, Close());
        await CompleteTurnAsync(sender, Cancel("receiver"), Cancel("closed"), Cancel("missing"));

        var handler = new FlowRelayHandler(_engine, new LocalTransport(_engine));
        foreach (var record in await RelayQueueAsync())
        {
            Assert.True(await handler.HandleAsync(record, Ct));
        }

        var requested = (await HistoryAsync(receiver)).Single(e => e.EventType == EventType.WorkflowExecutionCancelRequested)
            .WorkflowExecutionCancelRequestedEventAttributes;
        Assert.Equal(("gerek kalmadı", "history-service", "sender"), (requested.Cause, requested.Identity, requested.ExternalWorkflowExecution.WorkflowId));
        Assert.True(requested.ExternalInitiatedEventId > 0);

        var outcomes = (await HistoryAsync(sender)).Where(e => e.EventType is EventType.ExternalWorkflowExecutionCancelRequested
            or EventType.RequestCancelExternalWorkflowExecutionFailed).Select(e => e.EventType).ToList();
        Assert.Equal([EventType.ExternalWorkflowExecutionCancelRequested, EventType.ExternalWorkflowExecutionCancelRequested,
            EventType.RequestCancelExternalWorkflowExecutionFailed], outcomes);
    }

    [Fact]
    public async Task Child_only_delivery_is_refused_for_a_workflow_that_is_not_a_child()
    {
        var receiver = await StartAsync("receiver");
        var delivery = new Delivery
        {
            RealmId = Realm.ToString(), FlowId = "receiver", RequestId = "x:1", ChildWorkflowOnly = true,
            Source = new WorkflowExecution { WorkflowId = "stranger", RunId = Guid.NewGuid().ToString() },
            Signal = new DeliverSignal { Name = "go" },
        };
        Assert.Equal(DeliverOutcome.NotFound, (await RelayTarget.ApplyAsync(_engine, delivery, Ct)).Outcome);
        Assert.DoesNotContain(await HistoryAsync(receiver), e => e.EventType == EventType.WorkflowExecutionSignaled);
    }

    [Fact]
    public async Task Work_of_a_closed_sender_is_dropped_without_delivery()
    {
        var sender = await StartAsync("sender");
        await StartAsync("receiver");
        await CompleteTurnAsync(sender, Signal("receiver"), Close());
        var transport = new LocalTransport(_engine);
        Assert.True(await new FlowRelayHandler(_engine, transport).HandleAsync((await RelayQueueAsync()).Single(), Ct));
        Assert.Equal(0, transport.Deliveries); // Temporal: kaynak kapandıysa iş atılır
    }

    [Fact]
    public async Task Relay_processor_delivers_from_the_queue()
    {
        var sender = await StartAsync("sender");
        var receiver = await StartAsync("receiver");
        await CompleteTurnAsync(receiver);
        await CompleteTurnAsync(sender, Signal("receiver"));

        var transport = new FlakyTransport(new LocalTransport(_engine), failures: 0);
        var processor = new RelayProcessor(_cell, _queue, new FlowRelayHandler(_engine, transport), new QueueProcessorOptions
        {
            // Gerçek saat ve küçük bekleme (bkz. FlowEngineTests'teki dispatch testi).
            IdleDelay = TimeSpan.FromMilliseconds(20), ErrorDelay = TimeSpan.FromMilliseconds(5), MaxErrorDelay = TimeSpan.FromMilliseconds(20),
        });
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var loop = Task.Run(() => processor.RunAsync(stop.Token), Ct);
        var deadline = DateTime.UtcNow.AddSeconds(10);
        while ((await RelayQueueAsync()).Count > 0 && DateTime.UtcNow < deadline)
        {
            await Task.Delay(20, Ct);
            processor.Notify();
        }
        await stop.CancelAsync();
        await loop;

        Assert.Empty(await RelayQueueAsync()); // işlendi ve silindi
        Assert.Equal(1, transport.Attempts); // yalnızca signal (tekilleştirme kimliği silinmez)
        Assert.Contains(await HistoryAsync(sender), e => e.EventType == EventType.ExternalWorkflowExecutionSignaled);
    }

    [Fact]
    public async Task Unreachable_target_is_deferred_and_does_not_block_the_next_delivery()
    {
        var sender = await StartAsync("sender");
        var receiver = await StartAsync("receiver");
        await CompleteTurnAsync(receiver);
        await CompleteTurnAsync(sender, Signal("down"), Signal("receiver"));
        var records = await RelayQueueAsync();

        var handler = new FlowRelayHandler(_engine, new UnreachableFor("down", new LocalTransport(_engine)));
        foreach (var record in records)
        {
            Assert.True(await handler.HandleAsync(record, Ct)); // ilki ertelendi, kuyruğu tutmadı
        }
        Assert.Contains(await HistoryAsync(receiver), e => e.EventType == EventType.WorkflowExecutionSignaled);
        var pending = (await _engine.ReadAsync(sender, m => m.Links.Values.Single().Clone(), Ct))!;
        Assert.Equal((records[0].InitiatedEventId, 1), (pending.InitiatedEventId, pending.Attempt));
        var retries = (await _queue.ReadAsync(Cell, CellQueueKind.Alarm, QueueKey.Min, QueueKey.Max, 100, Ct)).Tasks
            .Select(t => FlowCodec.Decode(t.Payload, AlarmRecord.Parser)).Where(a => a.RelayRetry is not null).ToList();
        Assert.Equal(records[0].InitiatedEventId, retries.Single().RelayRetry.InitiatedEventId);

        // Geri çekilme bitince iş yeniden kuyruğa girer.
        Assert.True(await new FlowAlarmHandler(_engine).HandleAsync(retries.Single(), Ct));
        Assert.Equal(2, (await RelayQueueAsync()).Count(r => r.InitiatedEventId == records[0].InitiatedEventId)); // ilk kayıt işleyici dışında silinir
    }

    [Fact]
    public async Task Initiated_events_spread_over_several_journal_nodes_are_found()
    {
        // Küçük düğüm boyu: aynı yazının başlatan olayları ayrı journal düğümlerine düşer.
        _engine = new FlowEngine(_cell, _flows, _journal, new FlowEngineOptions { Time = _time, MaxEventBatchBytes = 2048 });
        var sender = await StartAsync("sender");
        var receiver = await StartAsync("receiver");
        await CompleteTurnAsync(receiver);
        string big = "\"" + new string('x', 1500) + "\"";
        await CompleteTurnAsync(sender, Signal("receiver", input: big), Signal("receiver", input: big), Signal("receiver", input: big));

        var handler = new FlowRelayHandler(_engine, new LocalTransport(_engine));
        foreach (var record in await RelayQueueAsync())
        {
            Assert.True(await handler.HandleAsync(record, Ct));
        }
        var signals = (await HistoryAsync(receiver)).Where(e => e.EventType == EventType.WorkflowExecutionSignaled).ToList();
        Assert.Equal(3, signals.Count);
        Assert.All(signals, e => Assert.Equal(big, e.WorkflowExecutionSignaledEventAttributes.Input.Payloads_[0].Data.ToStringUtf8()));
        Assert.Equal(3, (await HistoryAsync(sender)).Count(e => e.EventType == EventType.ExternalWorkflowExecutionSignaled));
    }

    private static Command StartChild(string workflowId) => new()
    {
        CommandType = CommandType.StartChildWorkflowExecution,
        StartChildWorkflowExecutionCommandAttributes = new StartChildWorkflowExecutionCommandAttributes
        {
            WorkflowId = workflowId,
            WorkflowType = new WorkflowType { Name = "ChildFlow" },
            Input = new Payloads { Payloads_ = { new Payload { Data = Google.Protobuf.ByteString.CopyFromUtf8("\"girdi\"") } } },
        },
    };

    private async Task DrainRelayAsync(FlowRelayHandler handler)
    {
        // İşleyici kaydı silmez (işleyici döngüsü siler): eski kayıtların yeniden işlenmesi de idempotent olmalı.
        foreach (var record in await RelayQueueAsync())
        {
            Assert.True(await handler.HandleAsync(record, Ct));
        }
    }

    [Fact]
    public async Task Child_starts_reports_its_close_and_the_parent_close_terminates_the_running_child()
    {
        var parent = await StartAsync("parent");
        await CompleteTurnAsync(parent, StartChild("child-a"), StartChild("child-b"));
        var handler = new FlowRelayHandler(_engine, new LocalTransport(_engine));
        await DrainRelayAsync(handler);

        var started = (await HistoryAsync(parent)).Where(e => e.EventType == EventType.ChildWorkflowExecutionStarted)
            .Select(e => e.ChildWorkflowExecutionStartedEventAttributes).ToList();
        Assert.Equal(["child-a", "child-b"], started.Select(s => s.WorkflowExecution.WorkflowId));
        var childA = new FlowRef(Realm, "child-a", Guid.Parse(started[0].WorkflowExecution.RunId));
        var childB = new FlowRef(Realm, "child-b", Guid.Parse(started[1].WorkflowExecution.RunId));
        var childStart = (await HistoryAsync(childA))[0].WorkflowExecutionStartedEventAttributes;
        Assert.Equal(("parent", parent.RunId.ToString(), "\"girdi\"", "orders"), (childStart.ParentWorkflowExecution.WorkflowId,
            childStart.ParentWorkflowExecution.RunId, childStart.Input.Payloads_[0].Data.ToStringUtf8(), childStart.TaskQueue.Name));

        await CompleteTurnAsync(childA, Close());
        await DrainRelayAsync(handler);
        var completed = (await HistoryAsync(parent)).Single(e => e.EventType == EventType.ChildWorkflowExecutionCompleted).ChildWorkflowExecutionCompletedEventAttributes;
        Assert.Equal(("child-a", started[0].InitiatedEventId), (completed.WorkflowExecution.WorkflowId, completed.InitiatedEventId));
        Assert.True(completed.StartedEventId > completed.InitiatedEventId);
        Assert.Empty((await _engine.ReadAsync(childA, m => m.Links, Ct))!); // kapanış işi bitti

        // Ebeveyn kapanınca çalışan child, kapanış politikasıyla (varsayılan Terminate) sonlandırılır.
        await CompleteTurnAsync(parent, Close());
        await DrainRelayAsync(handler);
        var terminated = (await HistoryAsync(childB))[^1];
        Assert.Equal(EventType.WorkflowExecutionTerminated, terminated.EventType);
        Assert.Equal(("by parent close policy", "history-service"), (terminated.WorkflowExecutionTerminatedEventAttributes.Reason,
            terminated.WorkflowExecutionTerminatedEventAttributes.Identity));
    }

    [Fact]
    public async Task Child_with_the_id_of_a_running_workflow_fails_to_start()
    {
        await StartAsync("busy");
        var parent = await StartAsync("parent");
        await CompleteTurnAsync(parent, StartChild("busy"));
        await DrainRelayAsync(new FlowRelayHandler(_engine, new LocalTransport(_engine)));
        var failed = (await HistoryAsync(parent)).Single(e => e.EventType == EventType.StartChildWorkflowExecutionFailed).StartChildWorkflowExecutionFailedEventAttributes;
        Assert.Equal((StartChildWorkflowExecutionFailedCause.WorkflowAlreadyExists, "busy"), (failed.Cause, failed.WorkflowId));
    }

    [Fact]
    public async Task Parent_that_continues_as_new_terminates_its_child_from_the_closed_run()
    {
        var parent = await StartAsync("parent");
        await CompleteTurnAsync(parent, StartChild("child"));
        var handler = new FlowRelayHandler(_engine, new LocalTransport(_engine));
        await DrainRelayAsync(handler);
        var childRun = Guid.Parse((await HistoryAsync(parent)).Single(e => e.EventType == EventType.ChildWorkflowExecutionStarted)
            .ChildWorkflowExecutionStartedEventAttributes.WorkflowExecution.RunId);

        var cont = new Command { CommandType = CommandType.ContinueAsNewWorkflowExecution, ContinueAsNewWorkflowExecutionCommandAttributes = new() };
        await CompleteTurnAsync(parent, cont);
        await DrainRelayAsync(handler); // eski run artık current değil: yazı current'a dokunmadan yapılır
        await DrainRelayAsync(handler);

        Assert.Equal(EventType.WorkflowExecutionTerminated, (await HistoryAsync(new FlowRef(Realm, "child", childRun)))[^1].EventType);
        Assert.Empty((await _engine.ReadAsync(parent, m => m.Links.Values.Where(l => l.Kind == LinkKind.Close).ToList(), Ct))!);
    }

    [Fact]
    public async Task Repeated_child_start_after_the_child_continued_as_new_returns_the_same_chain()
    {
        var parent = await StartAsync("parent");
        await CompleteTurnAsync(parent, StartChild("child"));
        await DrainRelayAsync(new FlowRelayHandler(_engine, new LocalTransport(_engine)));
        var history = await HistoryAsync(parent);
        var initiated = history.Single(e => e.EventType == EventType.StartChildWorkflowExecutionInitiated);
        var firstRun = history.Single(e => e.EventType == EventType.ChildWorkflowExecutionStarted).ChildWorkflowExecutionStartedEventAttributes.WorkflowExecution.RunId;

        var child = new FlowRef(Realm, "child", Guid.Parse(firstRun));
        var cont = new Command { CommandType = CommandType.ContinueAsNewWorkflowExecution, ContinueAsNewWorkflowExecutionCommandAttributes = new() };
        await CompleteTurnAsync(child, cont);

        // Yanıtı kaybolmuş başlatmanın tekrarı (yeni run'ın istek kimliği farklı): yine aynı zincir, yeni bir child değil.
        var link = (await _engine.ReadAsync(parent, m => m.Links[initiated.EventId].Clone(), Ct))!;
        var again = await RelayTarget.ApplyAsync(_engine, new Delivery
        {
            RealmId = Realm.ToString(), FlowId = "child", RequestId = link.RequestId, SourceRealmId = Realm.ToString(),
            Source = new WorkflowExecution { WorkflowId = "parent", RunId = parent.RunId.ToString() }, SourceInitiatedEventId = initiated.EventId,
            Start = new DeliverStart { Attributes = initiated.StartChildWorkflowExecutionInitiatedEventAttributes },
        }, Ct);
        Assert.Equal((DeliverOutcome.Delivered, firstRun), (again.Outcome, again.RunId));
    }

    [Fact]
    public async Task Late_child_start_after_the_chain_closed_through_a_successor_does_not_start_a_second_child()
    {
        // Eski sahibin (ya da yanıtı kaybolan denemenin) geç başlatması, child zinciri ardıl run'la kapandıktan sonra
        // ulaşır: istek kimliği ardılınkiyle eşleşmez, varsayılan politika kapanmış ID'yi yeniden kullanmaya izin verir.
        // Yeni bir child başlamamalı; zincire bağlanılır.
        var parent = await StartAsync("parent");
        await CompleteTurnAsync(parent, StartChild("child"));
        await DrainRelayAsync(new FlowRelayHandler(_engine, new LocalTransport(_engine)));
        var history = await HistoryAsync(parent);
        var initiated = history.Single(e => e.EventType == EventType.StartChildWorkflowExecutionInitiated);
        var firstRun = history.Single(e => e.EventType == EventType.ChildWorkflowExecutionStarted).ChildWorkflowExecutionStartedEventAttributes.WorkflowExecution.RunId;

        var child = new FlowRef(Realm, "child", Guid.Parse(firstRun));
        var cont = new Command { CommandType = CommandType.ContinueAsNewWorkflowExecution, ContinueAsNewWorkflowExecutionCommandAttributes = new() };
        await CompleteTurnAsync(child, cont);
        var successor = (await _engine.GetCurrentAsync(Realm, "child", Ct))!.RunId;
        Assert.NotEqual(child.RunId, successor);
        Assert.Equal(FlowCallStatus.Ok, (await _engine.UpdateAsync(child with { RunId = successor },
            (m, now) => m.Terminate("bitti", null, "test", now), Ct)).Status);

        var link = (await _engine.ReadAsync(parent, m => m.Links.TryGetValue(initiated.EventId, out var l) ? l.Clone() : null, Ct));
        var late = await RelayTarget.ApplyAsync(_engine, new Delivery
        {
            RealmId = Realm.ToString(), FlowId = "child", RequestId = link?.RequestId ?? $"{parent.RunId}:{initiated.EventId}",
            SourceRealmId = Realm.ToString(),
            Source = new WorkflowExecution { WorkflowId = "parent", RunId = parent.RunId.ToString() }, SourceInitiatedEventId = initiated.EventId,
            Start = new DeliverStart { Attributes = initiated.StartChildWorkflowExecutionInitiatedEventAttributes },
        }, Ct);
        Assert.Equal((DeliverOutcome.Delivered, firstRun), (late.Outcome, late.RunId));
        Assert.Equal(successor, (await _engine.GetCurrentAsync(Realm, "child", Ct))!.RunId); // yeni run yok
    }

    private sealed class UnreachableFor(string flowId, IRelayTransport inner) : IRelayTransport
    {
        public ValueTask<DeliverResponse> DeliverAsync(Delivery delivery, CancellationToken ct) =>
            delivery.FlowId == flowId ? throw new RelayUnavailableException("owner is down") : inner.DeliverAsync(delivery, ct);
    }

    /// <summary>İlk denemelerde hedefe ulaşılamıyor (geçici).</summary>
    private sealed class FlakyTransport(IRelayTransport inner, int failures) : IRelayTransport
    {
        public int Attempts { get; private set; }

        public ValueTask<DeliverResponse> DeliverAsync(Delivery delivery, CancellationToken ct) =>
            ++Attempts <= failures ? throw new RelayUnavailableException("target cell is being acquired") : inner.DeliverAsync(delivery, ct);
    }

    private async Task<FlowRef> ResetAsync(FlowRef flow, long finish)
    {
        var reset = await _engine.ResetAsync(new FlowResetRequest(Realm, flow.FlowId, flow.RunId, finish, "hatalı sürüm", $"reset-{finish}"), Ct);
        Assert.Equal(FlowCallStatus.Ok, reset.Status);
        return flow with { RunId = reset.RunId };
    }

    private async Task<FlowRef> ChildOfAsync(FlowRef parent) => new(Realm, "child", Guid.Parse((await HistoryAsync(parent))
        .First(e => e.EventType == EventType.ChildWorkflowExecutionStarted).ChildWorkflowExecutionStartedEventAttributes.WorkflowExecution.RunId));

    [Fact]
    public async Task Reset_inherits_a_started_child_whose_close_reaches_the_new_run_and_the_old_runs_close_spares_it()
    {
        var parent = await StartAsync("parent");
        await CompleteTurnAsync(parent, StartChild("child")); // 4 Completed, 5 Initiated
        var handler = new FlowRelayHandler(_engine, new LocalTransport(_engine));
        await DrainRelayAsync(handler);                        // 6 ChildStarted, 7 Scheduled
        await CompleteTurnAsync(parent);                       // 8 Started, 9 Completed
        var child = await ChildOfAsync(parent);

        var newRun = await ResetAsync(parent, 9);
        Assert.Equal((child.RunId.ToString(), parent.RunId.ToString(), 9L), await _engine.ReadAsync(newRun,
            m => (m.Links[5].StartedRunId, m.OriginalRunId, m.Info.ResetPointEventId), Ct));
        Assert.Equal(newRun.RunId.ToString(), await _engine.ReadAsync(parent, m => m.Info.ResetRunId, Ct));

        // Sonlanan run'ın kapanış politikası (varsayılan Terminate) devralınan child'a uygulanmaz; doğrulama onu çalışır bulur.
        await DrainRelayAsync(handler);
        Assert.True(await _engine.ReadAsync(child, m => m.IsRunning, Ct));

        // Child'ın kapanışı kayıtlı ebeveyne (kapanmış eski run) gider, aynı soydan yeni run'a yönlenir.
        await CompleteTurnAsync(child, Close());
        await DrainRelayAsync(handler);
        var completed = (await HistoryAsync(newRun)).Single(e => e.EventType == EventType.ChildWorkflowExecutionCompleted).ChildWorkflowExecutionCompletedEventAttributes;
        Assert.Equal(("child", 5L, 6L), (completed.WorkflowExecution.WorkflowId, completed.InitiatedEventId, completed.StartedEventId));
        Assert.Empty((await _engine.ReadAsync(newRun, m => m.Links.Values.Where(l => l.Kind == LinkKind.Child).ToList(), Ct))!);
        Assert.DoesNotContain(await HistoryAsync(parent), e => e.EventType == EventType.ChildWorkflowExecutionCompleted);
    }

    [Fact]
    public async Task Reset_reapplies_the_child_events_written_after_the_reset_point()
    {
        var parent = await StartAsync("parent");
        await CompleteTurnAsync(parent, StartChild("child"));
        var handler = new FlowRelayHandler(_engine, new LocalTransport(_engine));
        await DrainRelayAsync(handler);
        await CompleteTurnAsync(parent);                       // 8 Started, 9 Completed
        await CompleteTurnAsync(await ChildOfAsync(parent), Close());
        await DrainRelayAsync(handler);                        // 10 ChildCompleted, 11 Scheduled

        var newRun = await ResetAsync(parent, 9);
        var history = await HistoryAsync(newRun);
        Assert.Equal([EventType.WorkflowTaskFailed, EventType.ChildWorkflowExecutionCompleted, EventType.WorkflowTaskScheduled],
            history.Skip(8).Select(e => e.EventType));
        Assert.Equal(5L, history[9].ChildWorkflowExecutionCompletedEventAttributes.InitiatedEventId);
        Assert.Empty((await _engine.ReadAsync(newRun, m => m.Links, Ct))!);
    }

    [Fact]
    public async Task Reset_run_reconnects_to_the_child_its_base_started_and_its_close_policy_reaches_it()
    {
        var parent = await StartAsync("parent");
        await CompleteTurnAsync(parent, StartChild("child")); // 5 Initiated
        await _engine.UpdateAsync(parent, (m, now) => m.Signal("dürt", null, null, "client", "sig-1", now), Ct); // 6 Signaled, 7 Scheduled
        await CompleteTurnAsync(parent);                       // 8 Started, 9 Completed
        // Child başlatıldı ama sonucu base'e yazılmadan reset geldi (Temporal: verifyChildWorkflow'un yolu).
        var initiated = (await HistoryAsync(parent)).Single(e => e.EventType == EventType.StartChildWorkflowExecutionInitiated);
        var link = (await _engine.ReadAsync(parent, m => m.Links[5].Clone(), Ct))!;
        var first = await RelayTarget.ApplyAsync(_engine, new Delivery
        {
            RealmId = Realm.ToString(), FlowId = "child", RequestId = link.RequestId, SourceRealmId = Realm.ToString(),
            Source = new WorkflowExecution { WorkflowId = "parent", RunId = parent.RunId.ToString() }, SourceInitiatedEventId = 5,
            SourceOriginalRunId = parent.RunId.ToString(),
            Start = new DeliverStart { Attributes = initiated.StartChildWorkflowExecutionInitiatedEventAttributes },
        }, Ct);
        Assert.Equal(DeliverOutcome.Delivered, first.Outcome);

        var newRun = await ResetAsync(parent, 9);
        var handler = new FlowRelayHandler(_engine, new LocalTransport(_engine));
        await DrainRelayAsync(handler);
        var started = (await HistoryAsync(newRun)).Single(e => e.EventType == EventType.ChildWorkflowExecutionStarted).ChildWorkflowExecutionStartedEventAttributes;
        Assert.Equal((first.RunId, 5L), (started.WorkflowExecution.RunId, started.InitiatedEventId)); // yeni child değil
        var child = new FlowRef(Realm, "child", Guid.Parse(first.RunId));
        Assert.True(await _engine.ReadAsync(child, m => m.IsRunning, Ct));

        // Yeni run kapanınca kapanış politikası devraldığı child'a ulaşır (child'ın kayıtlı ebeveyni eski run).
        await CompleteTurnAsync(newRun, Close());
        await DrainRelayAsync(handler);
        Assert.Equal(EventType.WorkflowExecutionTerminated, (await HistoryAsync(child))[^1].EventType);
    }

    [Fact]
    public async Task Child_initiated_after_the_reset_point_gets_the_close_policy_and_its_close_does_not_reach_the_new_run()
    {
        var parent = await StartAsync("parent");
        await CompleteTurnAsync(parent);                       // 4 Completed
        await _engine.UpdateAsync(parent, (m, now) => m.Signal("dürt", null, null, "client", "sig-1", now), Ct); // 5, 6
        await CompleteTurnAsync(parent, StartChild("child"));  // 7 Started, 8 Completed, 9 Initiated
        var handler = new FlowRelayHandler(_engine, new LocalTransport(_engine));
        await DrainRelayAsync(handler);
        var orphan = await ChildOfAsync(parent);

        // Yeni run R=8'den önceki child'ı devralmaz: eski run'ın kapanış politikası onu sonlandırır (yetim kalmaz).
        var newRun = await ResetAsync(parent, 8);
        await DrainRelayAsync(handler);
        await DrainRelayAsync(handler);                        // child'ın kapanış bildirimi: eski run kapalı, yeni run'a yönlenmez
        Assert.Equal(EventType.WorkflowExecutionTerminated, (await HistoryAsync(orphan))[^1].EventType);

        // Yeni run aynı ID'yi yeniden başlatır (10 Started, 11 Completed, 12 Initiated): eski child'ın sonucu ona yazılmadı.
        await CompleteTurnAsync(newRun, StartChild("child"));
        await DrainRelayAsync(handler);
        var history = await HistoryAsync(newRun);
        Assert.DoesNotContain(history, e => e.EventType == EventType.ChildWorkflowExecutionTerminated);
        var started = history.Single(e => e.EventType == EventType.ChildWorkflowExecutionStarted).ChildWorkflowExecutionStartedEventAttributes;
        Assert.NotEqual(orphan.RunId.ToString(), started.WorkflowExecution.RunId);
    }

    [Fact]
    public async Task Reset_of_a_closed_run_learns_that_its_inherited_child_was_already_terminated()
    {
        var parent = await StartAsync("parent");
        await CompleteTurnAsync(parent, StartChild("child"));
        var handler = new FlowRelayHandler(_engine, new LocalTransport(_engine));
        await DrainRelayAsync(handler);                        // 6 ChildStarted, 7 Scheduled
        await CompleteTurnAsync(parent);                       // 8 Started, 9 Completed
        var child = await ChildOfAsync(parent);
        // Ebeveyn kapanır, politika child'ı sonlandırır; kapanış bildirimi kapalı ebeveynde düşer.
        await _engine.UpdateAsync(parent, (m, now) => m.Signal("dürt", null, null, "client", "sig-1", now), Ct);
        await CompleteTurnAsync(parent, Close());
        await DrainRelayAsync(handler);
        await DrainRelayAsync(handler);
        Assert.Equal(EventType.WorkflowExecutionTerminated, (await HistoryAsync(child))[^1].EventType);

        var newRun = await ResetAsync(parent, 9);
        await DrainRelayAsync(handler);
        var terminated = (await HistoryAsync(newRun)).Single(e => e.EventType == EventType.ChildWorkflowExecutionTerminated)
            .ChildWorkflowExecutionTerminatedEventAttributes;
        Assert.Equal((5L, child.RunId.ToString()), (terminated.InitiatedEventId, terminated.WorkflowExecution.RunId));
        Assert.Empty((await _engine.ReadAsync(newRun, m => m.Links.Values.Where(l => l.Kind == LinkKind.Child).ToList(), Ct))!);
    }

    [Fact]
    public async Task Child_events_are_reapplied_even_when_signals_are_excluded()
    {
        var parent = await StartAsync("parent");
        await CompleteTurnAsync(parent, StartChild("child"));
        var handler = new FlowRelayHandler(_engine, new LocalTransport(_engine));
        await DrainRelayAsync(handler);
        await CompleteTurnAsync(parent);
        await CompleteTurnAsync(await ChildOfAsync(parent), Close());
        await DrainRelayAsync(handler);                        // 10 ChildCompleted

        var reset = await _engine.ResetAsync(new FlowResetRequest(Realm, "parent", parent.RunId, 9, "r", "reset-ns", ReapplySignals: false), Ct);
        Assert.Equal(FlowCallStatus.Ok, reset.Status);
        Assert.Contains(await HistoryAsync(parent with { RunId = reset.RunId }), e => e.EventType == EventType.ChildWorkflowExecutionCompleted);
    }
}
