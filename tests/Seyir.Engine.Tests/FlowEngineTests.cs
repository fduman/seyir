using Google.Protobuf;
using Microsoft.Extensions.Time.Testing;
using Seyir.Core;
using Seyir.Core.Cells;
using Seyir.Core.Flows;
using Seyir.Core.Lanes;
using Seyir.Core.Ports;
using Seyir.Core.Queues;
using Seyir.Persistence;
using Seyir.Persistence.Sqlite;
using Seyir.Protocol.Persistence;
using Temporalio.Api.Command.V1;
using Temporalio.Api.Common.V1;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.History.V1;

namespace Seyir.Engine.Tests;

/// <summary>
/// Yazma yolunun uçtan uca testleri: durum makinesi + journal + flow store + cell context, gerçek SQLite store'larıyla.
/// Her test kendi bellek içi veritabanını kullanır.
/// </summary>
public sealed class FlowEngineTests : IAsyncLifetime
{
    private static readonly CellId Cell = new(1);
    private static readonly RealmId Realm = new(Guid.Parse("4d1c8f3e-2b7a-4e55-9c0d-6a1b2c3d4e5f"));

    private readonly FakeTimeProvider _time = new(new DateTimeOffset(2026, 11, 28, 9, 0, 0, TimeSpan.Zero));
    private SqliteDatabase _db = null!;
    private SqliteCellLeaseStore _leases = null!;
    private SqliteFlowStore _flows = null!;
    private SqliteJournalStore _journal = null!;
    private SqliteCellQueueStore _queue = null!;
    private CellContext _cell = null!;

    public async ValueTask InitializeAsync()
    {
        _db = new SqliteDatabase($"Data Source=engine-{Guid.NewGuid():N};Mode=Memory;Cache=Shared");
        await using (var conn = await _db.OpenAsync(Ct))
        await using (var session = new SqliteSchemaSession(conn))
        {
            var runner = new MigrationRunner(SqliteSchema.Steps, TimeProvider.System);
            await runner.MigrateAsync(session, runner.LatestVersion, contractGateOpen: true, Ct);
        }
        _leases = new SqliteCellLeaseStore(_db);
        _flows = new SqliteFlowStore(_db);
        _journal = new SqliteJournalStore(_db);
        _queue = new SqliteCellQueueStore(_db);
        _cell = (await CellContext.AcquireAsync(Cell, _leases, () => FlowCodec.Encode(new CellState()), null, Ct))!;
    }

    public async ValueTask DisposeAsync()
    {
        await _cell.DisposeAsync();
        await _db.DisposeAsync();
    }

    private FlowEngine NewEngine(FlowEngineOptions? options = null) =>
        new(_cell, _flows, _journal, (options ?? new FlowEngineOptions()) with { Time = _time });

    private static FlowStartRequest Request(string flowId = "order-1", string requestId = "req-1") =>
        new(Realm, flowId, requestId, "OrderFlow", "orders", Input: null, RunTimeout: null, TurnTimeout: TimeSpan.FromSeconds(10), Identity: "client");

    private static TurnCompletion Complete() => new(
        [new Command { CommandType = CommandType.CompleteWorkflowExecution, CompleteWorkflowExecutionCommandAttributes = new() }], "worker");

    private async Task<List<HistoryEvent>> HistoryAsync(FlowEngine engine, FlowRef flow)
    {
        var info = (await engine.ReadAsync(flow, m => m.Info.Clone(), Ct))!;
        var read = new JournalRead(Cell, new Guid(info.JournalTreeId.Span), new Guid(info.JournalBranchId.Span), 1, long.MaxValue, PageSize: 100);
        var events = new List<HistoryEvent>();
        while (true)
        {
            var page = await _journal.ReadAsync(read, Ct);
            foreach (var node in page.Nodes)
            {
                events.AddRange(FlowCodec.DecodeEvents(node.Events));
            }
            if (page.Next is not { } next)
            {
                return events;
            }
            read = JournalPaging.NextRead(read, next);
        }
    }

    private static async Task<long> StartTurnAsync(FlowEngine engine, FlowRef flow, string requestId = "poll-1")
    {
        long scheduled = await engine.ReadAsync(flow, m => m.Info.Turn.ScheduledEventId, Ct);
        var result = await engine.UpdateAsync(flow, (m, now) => m.RecordTurnStarted(scheduled, requestId, "worker", now), Ct);
        Assert.Equal(FlowCallStatus.Ok, result.Status);
        return await engine.ReadAsync(flow, m => m.Info.Turn.StartedEventId, Ct);
    }

    [Fact]
    public async Task History_pages_skip_orphan_journal_nodes_left_by_failed_writes()
    {
        var engine = NewEngine();
        var flow = new FlowRef(Realm, "order-1", (await engine.StartAsync(Request(), Ct)).RunId); // düğüm 1: olay 1-2
        long started = await StartTurnAsync(engine, flow); // düğüm 3: olay 3
        Assert.Equal(FlowCallStatus.Ok, (await engine.UpdateAsync(flow, (m, now) => m.CompleteTurn(started, Complete(), now), Ct)).Status); // düğüm 4: olay 4-5
        var expected = await HistoryAsync(engine, flow);
        Assert.Equal(5, expected.Count);

        // Başarısız bir yazının sahipsiz düğümleri: 4'te daha yüksek txn'li, 5'te (geçerli zincirde düğüm başı değil) ona bağlı.
        var info = (await engine.ReadAsync(flow, m => m.Info.Clone(), Ct))!;
        var tree = new Guid(info.JournalTreeId.Span);
        var branch = new Guid(info.JournalBranchId.Span);
        HistoryEvent Fake(long id) => new() { EventId = id, EventType = EventType.MarkerRecorded };
        await _journal.AppendAsync(new JournalAppend(Cell, tree, branch, 4, 1_000_000, 999, info.LastWriteVersion, FlowCodec.EncodeEvents([Fake(4)])), Ct);
        await _journal.AppendAsync(new JournalAppend(Cell, tree, branch, 5, 1_000_001, 1_000_000, info.LastWriteVersion, FlowCodec.EncodeEvents([Fake(5)])), Ct);

        for (int size = 1; size <= 6; size++)
        {
            var forward = new List<HistoryEvent>();
            long? from = 1, txn = null;
            while (from is { } f)
            {
                var page = (await engine.ReadHistoryPageAsync(flow, f, txn, size, Ct))!;
                forward.AddRange(page.Events);
                (from, txn) = (page.Next, page.NextTxn);
            }
            Assert.Equal(expected, forward);

            var reverse = new List<HistoryEvent>();
            long? before = null;
            txn = null;
            do
            {
                var page = (await engine.ReadHistoryPageReverseAsync(flow, before, txn, size, Ct))!;
                reverse.AddRange(page.Events);
                (before, txn) = (page.Next, page.NextTxn);
            }
            while (before is not null);
            Assert.Equal(Enumerable.Reverse(expected), reverse);
        }

        // Jeton zincire bağlı değilse (txn yanlış) sayfa reddedilir.
        await Assert.ThrowsAsync<HistoryPageStartException>(async () => await engine.ReadHistoryPageAsync(flow, 4, 12_345, 10, Ct));
        await Assert.ThrowsAsync<HistoryPageStartException>(async () => await engine.ReadHistoryPageAsync(flow, 4, null, 10, Ct));
        await Assert.ThrowsAsync<HistoryPageStartException>(async () => await engine.ReadHistoryPageReverseAsync(flow, 4, 12_345, 10, Ct));
    }

    [Fact]
    public async Task A_bounded_history_page_keeps_the_node_that_straddles_the_bound()
    {
        var engine = NewEngine();
        var flow = new FlowRef(Realm, "order-1", (await engine.StartAsync(Request(), Ct)).RunId); // düğüm 1: olay 1-2
        long started = await StartTurnAsync(engine, flow); // düğüm 3: olay 3
        Assert.Equal(FlowCallStatus.Ok, (await engine.UpdateAsync(flow, (m, now) => m.CompleteTurn(started, Complete(), now), Ct)).Status); // düğüm 4: olay 4-5
        // Sınır düğüm 4'ün ortasında (spekülatif turn'ün çevrildiği yazı gibi): düğüm kırpılıp alınır, devam yok.
        var page = (await engine.ReadHistoryPageAsync(flow, 1, null, 1000, Ct, exclusiveMaxEventId: 5))!;
        Assert.Equal([1L, 2, 3, 4], page.Events.Select(e => e.EventId));
        Assert.Null(page.Next);
        // Sınırsız okumada sayfa yine bütün düğümlerden oluşur.
        var whole = (await engine.ReadHistoryPageAsync(flow, 1, null, 1000, Ct))!;
        Assert.Equal([1L, 2, 3, 4, 5], whole.Events.Select(e => e.EventId));
    }

    [Fact]
    public async Task Scavenger_deletes_only_unused_journal_trees_of_earlier_epochs()
    {
        var engine = NewEngine();
        var flow = new FlowRef(Realm, "order-1", (await engine.StartAsync(Request(), Ct)).RunId);
        var orphan = Guid.NewGuid();
        var inFlight = Guid.NewGuid();
        var events = FlowCodec.EncodeEvents([new HistoryEvent { EventId = 1, EventType = EventType.WorkflowExecutionStarted }]);
        // Düşmüş bir continue-as-new yazısının ağacı (önceki epoch) ve bu epoch'ta yazılmakta olan bir ağaç.
        await _journal.AppendAsync(new JournalAppend(Cell, orphan, orphan, 1, _cell.EpochFirstTaskId - 1, 0, 0, events), Ct);
        await _journal.AppendAsync(new JournalAppend(Cell, inFlight, inFlight, 1, _cell.EpochFirstTaskId + 5, 0, 0, events), Ct);

        Assert.Equal(1, await engine.ScavengeJournalAsync(Ct));
        Assert.Empty((await _journal.ReadAsync(new JournalRead(Cell, orphan, orphan, 1, 10, PageSize: 10), Ct)).Nodes);
        Assert.Single((await _journal.ReadAsync(new JournalRead(Cell, inFlight, inFlight, 1, 10, PageSize: 10), Ct)).Nodes);
        Assert.NotEmpty(await HistoryAsync(engine, flow)); // run'ın ağacı yerinde
        Assert.Equal(0, await engine.ScavengeJournalAsync(Ct));
    }

    [Fact]
    public async Task A_stale_answer_from_a_silently_replaced_owner_becomes_cell_lost()
    {
        var engine = NewEngine();
        var flow = new FlowRef(Realm, "order-1", (await engine.StartAsync(Request(), Ct)).RunId);
        long started = await StartTurnAsync(engine, flow);
        // Sahipken bayat cevap verilir (önbellekteki durum geçerli).
        Assert.Equal(FlowCallStatus.Stale, (await engine.UpdateAsync(flow, (m, now) => m.CompleteTurn(started + 100, Complete(), now), Ct)).Status);
        // Başka bir düğüm cell'i devraldı; bu düğüm henüz yazmadığı için farkında değil.
        await using var taker = (await CellContext.AcquireAsync(Cell, _leases, () => FlowCodec.Encode(new CellState()), null, Ct))!;
        await Assert.ThrowsAsync<CellLostException>(async () =>
            await engine.UpdateAsync(flow, (m, now) => m.CompleteTurn(started + 100, Complete(), now), Ct));
        Assert.False(_cell.IsOwned);
    }

    [Fact]
    public async Task Cache_eviction_keeps_recently_used_flows_and_drops_closed_ones_first()
    {
        var counting = new CountingFlowStore(_flows);
        var engine = new FlowEngine(_cell, counting, _journal, new FlowEngineOptions { MaxCachedFlows = 10, Time = _time });
        var hot = new FlowRef(Realm, "hot", (await engine.StartAsync(Request("hot", "req-hot"), Ct)).RunId);
        var closed = new FlowRef(Realm, "closed", (await engine.StartAsync(Request("closed", "req-closed"), Ct)).RunId);
        Assert.Equal(FlowCallStatus.Ok, (await engine.UpdateAsync(closed, (m, now) => m.Terminate("bitti", null, "test", now), Ct)).Status);

        for (int i = 0; i < 40; i++)
        {
            Assert.Equal(FlowCallStatus.Ok, (await engine.StartAsync(Request($"f{i}", $"req-f{i}"), Ct)).Status);
            Assert.True(await engine.ReadAsync(hot, m => m.IsRunning, Ct)); // her başlatmadan sonra kullanılır
        }

        Assert.Equal(0, counting.Loads(hot)); // sıcak flow hiç atılmadı
        Assert.True(engine.CachedFlows <= 10);
        Assert.False(await engine.ReadAsync(closed, m => m.IsRunning, Ct));
        Assert.Equal(1, counting.Loads(closed)); // kapanmış olan ilk atılanlardandı
    }

    private static Func<FlowMachine, DateTimeOffset, FlowOpResult> Signal(int bytes) => (m, now) => m.Signal(
        "s", new Payloads { Payloads_ = { new Payload { Data = ByteString.CopyFrom(new byte[bytes]) } } }, null, "client", Guid.NewGuid().ToString(), now);

    [Fact]
    public async Task Cache_evicts_by_size_and_keeps_the_flow_in_use()
    {
        var counting = new CountingFlowStore(_flows);
        var counters = new NodeCounters();
        var engine = new FlowEngine(_cell, counting, _journal, new FlowEngineOptions { MaxCachedBytes = 1 << 20, Counters = counters, Time = _time });
        var flows = new List<FlowRef>();
        for (int i = 0; i < 12; i++)
        {
            var flow = new FlowRef(Realm, $"big-{i}", (await engine.StartAsync(Request($"big-{i}", $"req-{i}"), Ct)).RunId);
            await StartTurnAsync(engine, flow); // turn çalışırken signal gelen kutusunda (bellekte) kalır
            Assert.Equal(FlowCallStatus.Ok, (await engine.UpdateAsync(flow, Signal(200_000), Ct)).Status);
            flows.Add(flow);
            Assert.True(engine.CachedBytes <= 1 << 20);
        }
        Assert.InRange(engine.CachedFlows, 2, 5);
        var read = counters.Read();
        Assert.True(read.FlowCacheByteEvictions > 0);
        Assert.Equal(read.FlowCacheEvictions, read.FlowCacheByteEvictions); // sayı sınırı hiç dolmadı
        Assert.Equal(0, counting.Loads(flows[^1]));
        Assert.Equal(1, await engine.ReadAsync(flows[0], m => m.Inbox.Count, Ct)); // atılan flow kayıttan eksiksiz gelir
        Assert.Equal(1, counting.Loads(flows[0]));

        // Tek başına sınırdan büyük flow: ardışık işlemlerde yeniden yüklenmez, başkası kullanılınca atılır.
        var huge = flows[0];
        for (int i = 0; i < 8; i++)
        {
            Assert.Equal(FlowCallStatus.Ok, (await engine.UpdateAsync(huge, Signal(200_000), Ct)).Status);
        }
        Assert.Equal(1, counting.Loads(huge));
        Assert.Equal(1, engine.CachedFlows);
        Assert.True(engine.CachedBytes > 1 << 20);
        Assert.Equal(FlowCallStatus.Ok, (await engine.StartAsync(Request("small", "req-small"), Ct)).Status);
        Assert.True(engine.CachedBytes < 100_000);
        Assert.Equal(1, engine.CachedFlows);
    }

    [Fact]
    public async Task Cached_size_follows_the_flow_and_returns_to_zero()
    {
        var engine = NewEngine();
        var flow = new FlowRef(Realm, "order-1", (await engine.StartAsync(Request(), Ct)).RunId);
        long small = engine.CachedBytes;
        Assert.InRange(small, 1, 20_000);
        long started = await StartTurnAsync(engine, flow);
        Assert.Equal(FlowCallStatus.Ok, (await engine.UpdateAsync(flow, Signal(500_000), Ct)).Status);
        Assert.InRange(engine.CachedBytes, 500_000, 530_000);
        Assert.Equal(FlowCallStatus.Ok, (await engine.UpdateAsync(flow,
            (m, now) => m.CompleteTurn(started, new TurnCompletion([], "worker"), now), Ct)).Status); // signal journal'a geçti
        Assert.InRange(engine.CachedBytes, 1, 20_000);
        Assert.True(await engine.CloseRealmAsync(Realm, Ct));
        Assert.Equal(0, engine.CachedBytes);
    }

    /// <summary>Store'dan flow yüklemelerini sayar (önbellekten atılan flow yeniden okunur).</summary>
    private sealed class CountingFlowStore(IFlowStore inner) : IFlowStore
    {
        private readonly System.Collections.Concurrent.ConcurrentDictionary<FlowRef, int> _loads = new();

        public int Loads(FlowRef flow) => _loads.GetValueOrDefault(flow);

        public int TotalLoads => _loads.Values.Sum();

        /// <summary>Varlık sorguları (her biri kaç run sordu).</summary>
        public System.Collections.Concurrent.ConcurrentQueue<int> Finds { get; } = new();

        public int CurrentReads;

        public Func<Task>? BeforeFind { get; set; }

        public ValueTask<CreateFlowResult> CreateAsync(CreateFlowRequest request, CancellationToken ct) => inner.CreateAsync(request, ct);

        public ValueTask<FlowWriteOutcome> UpdateAsync(UpdateFlowRequest request, CancellationToken ct) => inner.UpdateAsync(request, ct);

        public ValueTask<FlowRecord?> GetAsync(CellId cell, FlowRef flow, CancellationToken ct)
        {
            _loads.AddOrUpdate(flow, 1, (_, n) => n + 1);
            return inner.GetAsync(cell, flow, ct);
        }

        public async ValueTask<IReadOnlyList<FlowRef>> FindStoredAsync(CellId cell, IReadOnlyCollection<FlowRef> flows, CancellationToken ct)
        {
            Finds.Enqueue(flows.Count);
            if (BeforeFind is { } before)
            {
                await before();
            }
            return await inner.FindStoredAsync(cell, flows, ct);
        }

        public ValueTask<CurrentRun?> GetCurrentAsync(CellId cell, RealmId realm, string flowId, CancellationToken ct)
        {
            Interlocked.Increment(ref CurrentReads);
            return inner.GetCurrentAsync(cell, realm, flowId, ct);
        }

        public ValueTask<IReadOnlyList<FlowRunSummary>> ListRunsAsync(CellId cell, FlowRef? after, int limit, CancellationToken ct) =>
            inner.ListRunsAsync(cell, after, limit, ct);

        public ValueTask<(FlowWriteOutcome Outcome, int Deleted)> DeleteRealmRunsAsync(DeleteRealmRunsRequest request, CancellationToken ct) =>
            inner.DeleteRealmRunsAsync(request, ct);

        public ValueTask<FlowWriteOutcome> DeleteRunAsync(DeleteRunRequest request, CancellationToken ct) => inner.DeleteRunAsync(request, ct);

        public ValueTask<int> DeleteJournalTreeAsync(CellId cell, Guid tree, int limit, CancellationToken ct) =>
            inner.DeleteJournalTreeAsync(cell, tree, limit, ct);

        public ValueTask<FlowWriteOutcome> EnqueueAsync(CellId cell, Epoch epoch, IReadOnlyList<QueuedTask> tasks, CancellationToken ct) =>
            inner.EnqueueAsync(cell, epoch, tasks, ct);

        public ValueTask<JournalTreeScan> ScanOrphanJournalTreesAsync(CellId cell, Guid? after, long writtenBeforeTxn, int limit, CancellationToken ct) =>
            inner.ScanOrphanJournalTreesAsync(cell, after, writtenBeforeTxn, limit, ct);
    }

    [Fact]
    public async Task Close_watch_completes_when_the_run_closes_and_not_before()
    {
        var engine = NewEngine();
        var started = await engine.StartAsync(Request(), Ct);
        var flow = new FlowRef(Realm, "order-1", started.RunId);
        using var watch = engine.WatchClose(flow);
        using var second = engine.WatchClose(flow); // aynı run'ı bekleyen ikinci istek aynı sinyali paylaşır

        long turn = await StartTurnAsync(engine, flow); // kapanmayan bir yazı
        Assert.False(watch.Closed.IsCompleted);

        Assert.Equal(FlowCallStatus.Ok, (await engine.CompleteTurnAsync(flow, turn, Complete(), null, Ct)).Status);
        await watch.Closed.WaitAsync(TimeSpan.FromSeconds(5), Ct);
        await second.Closed.WaitAsync(TimeSpan.FromSeconds(5), Ct);

        // Kapanıştan sonra alınan izleyici yeni bir sinyaldir; çağıran durumu okuyup beklemez.
        using var late = engine.WatchClose(flow);
        Assert.False(late.Closed.IsCompleted);
        Assert.False(await engine.ReadAsync(flow, m => m.IsRunning, Ct));
    }

    [Fact]
    public async Task Close_watch_completes_when_the_run_is_deleted()
    {
        var engine = NewEngine();
        var started = await engine.StartAsync(Request(), Ct);
        var flow = new FlowRef(Realm, "order-1", started.RunId);
        Assert.Equal(FlowCallStatus.Ok, (await engine.UpdateAsync(flow, (m, now) => m.Terminate("bitti", null, "test", now), Ct)).Status);
        using var watch = engine.WatchClose(flow);
        Assert.False(watch.Closed.IsCompleted);

        Assert.Equal(FlowDeleteStatus.Deleted, (await engine.DeleteRunAsync(flow, requested: true, Ct)).Status);
        await watch.Closed.WaitAsync(TimeSpan.FromSeconds(5), Ct);
    }

    [Fact]
    public async Task Journal_trees_get_time_ordered_ids()
    {
        // journal_node anahtarı (cell, tree_id, ...): zamana göre sıralı kimlikle yeni ağaçlar indeksin sağ ucuna eklenir.
        var engine = NewEngine();
        var started = await engine.StartAsync(Request(), Ct);
        var tree = new Guid((await engine.ReadAsync(new FlowRef(Realm, "order-1", started.RunId), m => m.Info.JournalTreeId, Ct))!.Span);
        Assert.Equal(7, tree.Version);
    }

    [Fact]
    public async Task Closed_realms_refuse_starts_writes_and_reads_and_are_purged_with_their_journals()
    {
        var engine = NewEngine();
        var started = await engine.StartAsync(Request(), Ct);
        var flow = new FlowRef(Realm, "order-1", started.RunId);
        var tree = new Guid((await engine.ReadAsync(flow, m => m.Info.JournalTreeId, Ct))!.Span);
        var other = Request("other") with { Realm = new RealmId(Guid.NewGuid()) };
        var kept = await engine.StartAsync(other, Ct);
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await engine.PurgeRealmAsync(Realm, Ct)); // önce kapatılmalı

        Assert.True(await engine.CloseRealmAsync(Realm, Ct));
        Assert.Equal(FlowCallStatus.NotFound, (await engine.StartAsync(Request("order-2", "req-2"), Ct)).Status);
        Assert.Equal(FlowCallStatus.NotFound, (await engine.UpdateAsync(flow, (m, now) => m.Terminate("bitti", null, "test", now), Ct)).Status);
        Assert.Equal(0, await engine.ReadAsync(flow, m => m.NextEventId, Ct));

        Assert.True(await engine.PurgeRealmAsync(Realm, Ct));
        Assert.Null(await _flows.GetAsync(Cell, flow, Ct));
        Assert.Empty((await _journal.ReadAsync(new JournalRead(Cell, tree, tree, 1, long.MaxValue, PageSize: 10), Ct)).Nodes);
        Assert.NotNull(await _flows.GetAsync(Cell, new FlowRef(other.Realm, "other", kept.RunId), Ct)); // başka realm etkilenmez

        // Cell'in sonraki sahibi de kapanışı görür.
        await _cell.DisposeAsync();
        _cell = (await CellContext.AcquireAsync(Cell, _leases, () => FlowCodec.Encode(new CellState()), null, Ct))!;
        Assert.Equal(FlowCallStatus.NotFound, (await NewEngine().StartAsync(Request("order-3", "req-3"), Ct)).Status);
    }

    [Fact]
    public async Task Closed_runs_are_deleted_when_their_retention_expires_and_their_journal_follows()
    {
        var engine = NewEngine(new FlowEngineOptions { MachineLimits = FlowMachineLimits.Default with { Retention = _ => TimeSpan.FromHours(1) } });
        var handler = new FlowAlarmHandler(engine);
        var started = await engine.StartAsync(Request(), Ct);
        var flow = new FlowRef(Realm, "order-1", started.RunId);
        var tree = new Guid((await engine.ReadAsync(flow, m => m.Info.JournalTreeId, Ct))!.Span);
        var expiry = new AlarmRecord { RealmId = Realm.Value.ToString("N"), FlowId = "order-1", RunId = started.RunId.ToString(), Retention = new() };

        Assert.True(await handler.HandleAsync(expiry, Ct)); // çalışan run'da bayat
        Assert.NotNull(await _flows.GetAsync(Cell, flow, Ct));

        Assert.Equal(FlowCallStatus.Ok, (await engine.UpdateAsync(flow, (m, now) => m.Terminate("bitti", null, "test", now), Ct)).Status);
        var alarm = (await AlarmsAsync()).Single(a => a.Record.WorkCase == AlarmRecord.WorkOneofCase.Retention);
        var jitter = FlowMachine.RetentionJitterOf(started.RunId.ToString(), TimeSpan.FromHours(1));
        Assert.InRange(jitter, TimeSpan.Zero, TimeSpan.FromMinutes(6)); // saklama süresinin onda biri
        Assert.Equal((_time.GetUtcNow() + TimeSpan.FromHours(1) + jitter).UtcTicks, alarm.Key.FireAtTicks);

        _time.Advance(TimeSpan.FromHours(1) + jitter);
        Assert.True(await handler.HandleAsync(alarm.Record, Ct));
        Assert.Null(await _flows.GetAsync(Cell, flow, Ct));
        Assert.Null(await _flows.GetCurrentAsync(Cell, Realm, "order-1", Ct));
        var catalog = await _queue.ReadAsync(Cell, CellQueueKind.Catalog, QueueKey.Min, QueueKey.Max, 100, Ct);
        Assert.Contains(catalog.Tasks, t => FlowCodec.Decode(t.Payload, CatalogRecord.Parser) is { Deleted: true } r && Guid.Parse(r.RunId) == flow.RunId);

        var cleanup = (await AlarmsAsync()).Single(a => a.Record.WorkCase == AlarmRecord.WorkOneofCase.JournalCleanup);
        Assert.NotEmpty((await _journal.ReadAsync(new JournalRead(Cell, tree, tree, 1, long.MaxValue, PageSize: 10), Ct)).Nodes);
        Assert.True(await handler.HandleAsync(cleanup.Record, Ct));
        Assert.Empty((await _journal.ReadAsync(new JournalRead(Cell, tree, tree, 1, long.MaxValue, PageSize: 10), Ct)).Nodes);
        Assert.True(await handler.HandleAsync(alarm.Record, Ct)); // tekrar teslim: run yok
    }

    [Fact]
    public async Task Alarm_outcomes_are_counted_by_kind_outcome_and_whether_the_flow_was_cached()
    {
        var counters = new NodeCounters();
        var engine = NewEngine(new FlowEngineOptions { Counters = counters });
        var started = await engine.StartAsync(Request(), Ct);
        var flow = new FlowRef(Realm, "order-1", started.RunId);
        var timeout = new AlarmRecord
        {
            RealmId = Realm.Value.ToString("N"), FlowId = "order-1", RunId = started.RunId.ToString(),
            TurnTimeout = new TurnTimeout { ScheduledEventId = 999, StartedEventId = 1000, Attempt = 1 },
        };
        Assert.True(await new FlowAlarmHandler(engine).HandleAsync(timeout, Ct)); // çalışan run, olmayan turn: bayat
        Assert.Equal(FlowCallStatus.Ok, (await engine.UpdateAsync(flow, (m, now) => m.Terminate("bitti", null, "test", now), Ct)).Status);
        Assert.True(await new FlowAlarmHandler(engine).HandleAsync(timeout, Ct)); // kapanmış, önbellekte

        // Yeni motor (boş önbellek, aynı sayaçlar): flow veritabanından yüklenir.
        Assert.True(await new FlowAlarmHandler(NewEngine(new FlowEngineOptions { Counters = counters })).HandleAsync(timeout, Ct));

        var samples = counters.AlarmOutcomes.Read();
        Assert.All(samples, s => Assert.Equal(AlarmRecord.WorkOneofCase.TurnTimeout, s.Kind));
        Assert.Equal(1, samples.Single(s => s is { Outcome: AlarmOutcome.Stale, Source: AlarmSource.Cache }).Count);
        Assert.Equal(1, samples.Single(s => s is { Outcome: AlarmOutcome.Closed, Source: AlarmSource.Cache }).Count);
        Assert.Equal(1, samples.Single(s => s is { Outcome: AlarmOutcome.Closed, Source: AlarmSource.Store }).Count);
        Assert.Equal(3, samples.Sum(s => s.Count));
        Assert.Equal("WorkflowTaskTimeout", AlarmProcessor.TaskTypeOf(samples[0].Kind));
    }

    [Fact]
    public async Task Stale_alarms_of_closed_runs_evicted_from_the_cache_are_dropped_without_loading_the_run()
    {
        var counters = new NodeCounters();
        var engine = NewEngine(new FlowEngineOptions { Counters = counters, MaxCachedFlows = 10 });
        var handler = new FlowAlarmHandler(engine);
        var started = await engine.StartAsync(Request(), Ct);
        var flow = new FlowRef(Realm, "order-1", started.RunId);
        Assert.Equal(FlowCallStatus.Ok, (await engine.UpdateAsync(flow, (m, now) => m.Terminate("bitti", null, "test", now), Ct)).Status);
        for (int i = 0; i < 20; i++)
        {
            await engine.StartAsync(Request($"other-{i}", $"req-{i}"), Ct); // kapanmış run önce atılır
        }
        var before = counters.Read();
        var timeout = new AlarmRecord
        {
            RealmId = Realm.Value.ToString("N"), FlowId = "order-1", RunId = started.RunId.ToString(),
            TurnTimeout = new TurnTimeout { ScheduledEventId = 2, StartedEventId = 3, Attempt = 1 },
        };
        Assert.True(await handler.HandleAsync(timeout, Ct));

        Assert.Equal(0, (counters.Read() - before).FlowCacheMisses); // veritabanından yüklenmedi
        var sample = Assert.Single(counters.AlarmOutcomes.Read());
        Assert.Equal((AlarmOutcome.Closed, AlarmSource.ClosedRuns, 1L), (sample.Outcome, sample.Source, sample.Count));

        // Çalışan bir run'ın alarmı listede değildir: makineye gider.
        var running = new FlowRef(Realm, "other-19", (await engine.StartAsync(Request("other-19", "req-19"), Ct)).RunId);
        var live = timeout.Clone();
        live.FlowId = running.FlowId;
        live.RunId = running.RunId.ToString();
        Assert.True(await handler.HandleAsync(live, Ct));
        Assert.Equal(1, counters.AlarmOutcomes.Read().Single(s => s.Source == AlarmSource.ClosedRuns).Count);
        Assert.Contains(counters.AlarmOutcomes.Read(), s => s is { Outcome: AlarmOutcome.Stale, Source: AlarmSource.Cache });
    }

    /// <summary>Büyük ağacı taklit eder: ilk <c>fullBatches</c> silme adımı "dolu" döner.</summary>
    private sealed class SlowPurgeStore(IFlowStore inner, int fullBatches) : IFlowStore
    {
        public int Steps;

        public ValueTask<CreateFlowResult> CreateAsync(CreateFlowRequest request, CancellationToken ct) => inner.CreateAsync(request, ct);
        public ValueTask<FlowWriteOutcome> UpdateAsync(UpdateFlowRequest request, CancellationToken ct) => inner.UpdateAsync(request, ct);
        public ValueTask<FlowRecord?> GetAsync(CellId cell, FlowRef flow, CancellationToken ct) => inner.GetAsync(cell, flow, ct);
        public ValueTask<IReadOnlyList<FlowRef>> FindStoredAsync(CellId cell, IReadOnlyCollection<FlowRef> flows, CancellationToken ct) =>
            inner.FindStoredAsync(cell, flows, ct);
        public ValueTask<CurrentRun?> GetCurrentAsync(CellId cell, RealmId realm, string flowId, CancellationToken ct) => inner.GetCurrentAsync(cell, realm, flowId, ct);
        public ValueTask<IReadOnlyList<FlowRunSummary>> ListRunsAsync(CellId cell, FlowRef? after, int limit, CancellationToken ct) => inner.ListRunsAsync(cell, after, limit, ct);
        public ValueTask<(FlowWriteOutcome Outcome, int Deleted)> DeleteRealmRunsAsync(DeleteRealmRunsRequest request, CancellationToken ct) => inner.DeleteRealmRunsAsync(request, ct);
        public ValueTask<FlowWriteOutcome> DeleteRunAsync(DeleteRunRequest request, CancellationToken ct) => inner.DeleteRunAsync(request, ct);
        public ValueTask<JournalTreeScan> ScanOrphanJournalTreesAsync(CellId cell, Guid? after, long writtenBeforeTxn, int limit, CancellationToken ct) =>
            inner.ScanOrphanJournalTreesAsync(cell, after, writtenBeforeTxn, limit, ct);
        public ValueTask<FlowWriteOutcome> EnqueueAsync(CellId cell, Epoch epoch, IReadOnlyList<QueuedTask> tasks, CancellationToken ct) =>
            inner.EnqueueAsync(cell, epoch, tasks, ct);

        public ValueTask<int> DeleteJournalTreeAsync(CellId cell, Guid tree, int limit, CancellationToken ct) =>
            ++Steps <= fullBatches ? ValueTask.FromResult(limit) : inner.DeleteJournalTreeAsync(cell, tree, limit, ct);
    }

    [Fact]
    public async Task Large_journal_tree_is_purged_by_continuation_alarms_without_blocking_the_alarm_queue()
    {
        var store = new SlowPurgeStore(_flows, fullBatches: FlowAlarmHandler.JournalCleanupBatchesPerAlarm + 2);
        var engine = new FlowEngine(_cell, store, _journal, new FlowEngineOptions { Time = _time });
        var handler = new FlowAlarmHandler(engine);
        var started = await engine.StartAsync(Request(), Ct);
        var flow = new FlowRef(Realm, "order-1", started.RunId);
        var tree = new Guid((await engine.ReadAsync(flow, m => m.Info.JournalTreeId, Ct))!.Span);
        await engine.UpdateAsync(flow, (m, now) => m.Terminate("bitti", null, "test", now), Ct);
        Assert.Equal(FlowDeleteStatus.Deleted, (await engine.DeleteRunAsync(flow, requested: true, Ct)).Status);
        var cleanup = (await AlarmsAsync()).Single(a => a.Record.WorkCase == AlarmRecord.WorkOneofCase.JournalCleanup);

        // Alarm sınırlı sayıda transaction'dan sonra döner; kalanı yeni bir (kalıcı) alarmda.
        Assert.True(await handler.HandleAsync(cleanup.Record, Ct));
        Assert.Equal(FlowAlarmHandler.JournalCleanupBatchesPerAlarm, store.Steps);
        var continuation = (await AlarmsAsync()).Where(a => a.Record.WorkCase == AlarmRecord.WorkOneofCase.JournalCleanup)
            .Single(a => a.Key != cleanup.Key);
        Assert.Equal(cleanup.Record, continuation.Record);
        Assert.Equal(_time.GetUtcNow().UtcTicks, continuation.Key.FireAtTicks);
        Assert.NotEmpty((await _journal.ReadAsync(new JournalRead(Cell, tree, tree, 1, long.MaxValue, PageSize: 10), Ct)).Nodes);

        // Devam alarmı bitirir: bitiş "0 silindi" ile anlaşılır (yeni alarm yazılmaz).
        Assert.True(await handler.HandleAsync(continuation.Record, Ct));
        Assert.Empty((await _journal.ReadAsync(new JournalRead(Cell, tree, tree, 1, long.MaxValue, PageSize: 10), Ct)).Nodes);
        Assert.Equal(FlowAlarmHandler.JournalCleanupBatchesPerAlarm + 4, store.Steps); // 2 dolu + 1 gerçek + 1 boş
        Assert.Equal(2, (await AlarmsAsync()).Count(a => a.Record.WorkCase == AlarmRecord.WorkOneofCase.JournalCleanup));
    }

    [Fact]
    public async Task Deleting_a_running_run_terminates_it_and_deletes_it_at_once()
    {
        var engine = NewEngine();
        var started = await engine.StartAsync(Request(), Ct);
        var flow = new FlowRef(Realm, "order-1", started.RunId);

        Assert.Equal(FlowCallStatus.Ok, (await engine.UpdateAsync(flow, (m, now) => m.RequestDeletion(now), Ct)).Status);
        var terminated = (await HistoryAsync(engine, flow)).Last();
        Assert.Equal(EventType.WorkflowExecutionTerminated, terminated.EventType);
        Assert.Equal(("Delete workflow execution", "history-service"),
            (terminated.WorkflowExecutionTerminatedEventAttributes.Reason, terminated.WorkflowExecutionTerminatedEventAttributes.Identity));

        var alarm = (await AlarmsAsync()).Single(a => a.Record.WorkCase == AlarmRecord.WorkOneofCase.Retention);
        Assert.True(alarm.Key.FireAtTicks <= _time.GetUtcNow().UtcTicks);
        Assert.True(await new FlowAlarmHandler(engine).HandleAsync(alarm.Record, Ct));
        Assert.Null(await _flows.GetAsync(Cell, flow, Ct));
    }

    [Fact]
    public async Task Unknown_retention_is_checked_again_and_a_run_is_not_deleted_before_its_namespace_retention()
    {
        TimeSpan? retention = null; // kapanışta namespace listesi henüz yüklenmemiş
        var engine = NewEngine(new FlowEngineOptions { MachineLimits = FlowMachineLimits.Default with { Retention = _ => retention } });
        var handler = new FlowAlarmHandler(engine);
        var started = await engine.StartAsync(Request(), Ct);
        var flow = new FlowRef(Realm, "order-1", started.RunId);
        var closed = _time.GetUtcNow();
        await engine.UpdateAsync(flow, (m, now) => m.Terminate("bitti", null, "test", now), Ct);
        var check = (await AlarmsAsync()).Single(a => a.Record.WorkCase == AlarmRecord.WorkOneofCase.Retention);
        Assert.Equal((closed + FlowMachine.UnknownRetentionRecheck).UtcTicks, check.Key.FireAtTicks);

        // Ateşlenince süre bilinir (30 gün): silinmez, zamanına ertelenir.
        retention = TimeSpan.FromDays(30);
        _time.Advance(FlowMachine.UnknownRetentionRecheck);
        Assert.True(await handler.HandleAsync(check.Record, Ct));
        Assert.NotNull(await _flows.GetAsync(Cell, flow, Ct));
        var due = closed + TimeSpan.FromDays(30) + FlowMachine.RetentionJitterOf(started.RunId.ToString(), TimeSpan.FromDays(30));
        Assert.Contains(await AlarmsAsync(), a => a.Record.WorkCase == AlarmRecord.WorkOneofCase.Retention && a.Key.FireAtTicks == due.UtcTicks);

        _time.Advance(due - _time.GetUtcNow());
        Assert.True(await handler.HandleAsync(check.Record, Ct));
        Assert.Null(await _flows.GetAsync(Cell, flow, Ct));
    }

    [Fact]
    public void Retention_jitter_spreads_deletions_and_is_the_same_on_every_computation()
    {
        var retention = TimeSpan.FromDays(7);
        var jitters = Enumerable.Range(0, 1000).Select(_ => FlowMachine.RetentionJitterOf(Guid.NewGuid().ToString(), retention)).ToList();
        Assert.All(jitters, j => Assert.InRange(j, TimeSpan.Zero, FlowMachine.MaxRetentionJitter));
        Assert.True(jitters.Distinct().Count() > 900); // aynı anda kapananlar yayılır
        Assert.True(jitters.Max() > TimeSpan.FromMinutes(25) && jitters.Min() < TimeSpan.FromMinutes(5));
        Assert.Equal(FlowMachine.RetentionJitterOf("run-1", retention), FlowMachine.RetentionJitterOf("run-1", retention));
        Assert.InRange(FlowMachine.RetentionJitterOf("run-1", TimeSpan.FromSeconds(10)), TimeSpan.Zero, TimeSpan.FromSeconds(1)); // kısa saklamada onda biri
    }

    private async Task<List<(QueueKey Key, AlarmRecord Record)>> AlarmsAsync() =>
        [.. (await _queue.ReadAsync(Cell, CellQueueKind.Alarm, QueueKey.Min, QueueKey.Max, 100, Ct)).Tasks
            .Select(t => (t.Key, FlowCodec.Decode(t.Payload, AlarmRecord.Parser)))];

    [Fact]
    public async Task Start_writes_the_journal_the_run_and_the_first_dispatch()
    {
        var engine = NewEngine();
        var started = await engine.StartAsync(Request(), Ct);
        Assert.Equal(FlowCallStatus.Ok, started.Status);
        var flow = new FlowRef(Realm, "order-1", started.RunId);

        var current = await _flows.GetCurrentAsync(Cell, Realm, "order-1", Ct);
        Assert.Equal(started.RunId, current!.RunId);
        Assert.Equal(FlowRunStatus.Running, current.Status);

        var history = await HistoryAsync(engine, flow);
        Assert.Equal(new[] { EventType.WorkflowExecutionStarted, EventType.WorkflowTaskScheduled }, history.Select(e => e.EventType));

        var dispatch = await _queue.ReadAsync(Cell, CellQueueKind.Dispatch, QueueKey.Min, _cell.DispatchReadLimit, 10, Ct);
        var record = FlowCodec.Decode(dispatch.Tasks.Single().Payload, DispatchRecord.Parser);
        Assert.Equal(2, record.Turn.ScheduledEventId);
    }

    [Fact]
    public async Task Start_is_idempotent_per_request_and_exclusive_per_flow_id()
    {
        var engine = NewEngine();
        var first = await engine.StartAsync(Request(requestId: "req-1"), Ct);
        var again = await engine.StartAsync(Request(requestId: "req-1"), Ct);
        var other = await engine.StartAsync(Request(requestId: "req-2"), Ct);

        Assert.Equal(first.RunId, again.RunId);
        Assert.Equal(FlowCallStatus.Ok, again.Status);
        Assert.Equal(FlowCallStatus.AlreadyRunning, other.Status);
        Assert.Equal(first.RunId, other.RunId);
    }

    [Fact]
    public async Task A_closed_flow_id_can_be_started_again()
    {
        var engine = NewEngine();
        var first = await engine.StartAsync(Request(requestId: "req-1"), Ct);
        var flow = new FlowRef(Realm, "order-1", first.RunId);
        long started = await StartTurnAsync(engine, flow);
        Assert.Equal(FlowCallStatus.Ok, (await engine.UpdateAsync(flow, (m, now) => m.CompleteTurn(started, Complete(), now), Ct)).Status);

        var second = await engine.StartAsync(Request(requestId: "req-2"), Ct);
        Assert.Equal(FlowCallStatus.Ok, second.Status);
        Assert.NotEqual(first.RunId, second.RunId);
        Assert.Equal(second.RunId, (await _flows.GetCurrentAsync(Cell, Realm, "order-1", Ct))!.RunId);
    }

    [Fact]
    public async Task Continue_as_new_closes_the_run_and_creates_its_successor_in_the_same_write()
    {
        var engine = NewEngine();
        var first = await engine.StartAsync(Request(), Ct);
        var flow = new FlowRef(Realm, "order-1", first.RunId);
        long started = await StartTurnAsync(engine, flow);
        _time.Advance(TimeSpan.FromSeconds(2)); // run en kısa aralıktan (1 sn) uzun sürdü: ardılın ilk turn'ü beklemez
        var command = new Command
        {
            CommandType = CommandType.ContinueAsNewWorkflowExecution,
            ContinueAsNewWorkflowExecutionCommandAttributes = new ContinueAsNewWorkflowExecutionCommandAttributes(),
        };
        Assert.Equal(FlowCallStatus.Ok, (await engine.UpdateAsync(flow, (m, now) => m.CompleteTurn(started, new TurnCompletion([command], "worker"), now), Ct)).Status);

        var closing = (await HistoryAsync(engine, flow))[^1].WorkflowExecutionContinuedAsNewEventAttributes;
        var nextRun = Guid.Parse(closing.NewExecutionRunId, System.Globalization.CultureInfo.InvariantCulture);
        var current = (await _flows.GetCurrentAsync(Cell, Realm, "order-1", Ct))!;
        Assert.Equal(nextRun, current.RunId);
        Assert.Equal(FlowRunStatus.Running, current.Status);

        // Ardıl run kendi journal'ında başlar, zinciri devralır ve ilk turn'ü dağıtılır; soğuk motor da onu okur.
        var next = new FlowRef(Realm, "order-1", nextRun);
        var cold = NewEngine();
        var history = await HistoryAsync(cold, next);
        Assert.Equal(new[] { EventType.WorkflowExecutionStarted, EventType.WorkflowTaskScheduled }, history.Select(e => e.EventType));
        var startedAttrs = history[0].WorkflowExecutionStartedEventAttributes;
        Assert.Equal(first.RunId.ToString(), startedAttrs.ContinuedExecutionRunId);
        Assert.Equal(first.RunId.ToString(), startedAttrs.FirstExecutionRunId);
        Assert.Equal(ContinueAsNewInitiator.Workflow, startedAttrs.Initiator);
        Assert.Equal("OrderFlow", startedAttrs.WorkflowType.Name);
        Assert.True(await cold.ReadAsync(next, m => m.IsRunning, Ct));
        Assert.Equal(WorkflowExecutionStatus.ContinuedAsNew, (WorkflowExecutionStatus)(await cold.ReadAsync(flow, m => m.Info.Status, Ct)));

        var dispatch = await _queue.ReadAsync(Cell, CellQueueKind.Dispatch, QueueKey.Min, _cell.DispatchReadLimit, 10, Ct);
        Assert.Contains(dispatch.Tasks, t => FlowCodec.Decode(t.Payload, DispatchRecord.Parser).RunId == nextRun.ToString());
    }

    [Fact]
    public async Task Continue_as_new_of_a_short_run_delays_the_successors_first_turn()
    {
        // Temporal: ContinueAsNewMinBackoff (history.workflowIdReuseMinimalInterval, 1 sn): sıkı continue-as-new döngüsü olmasın.
        var engine = NewEngine();
        var first = await engine.StartAsync(Request(), Ct);
        var flow = new FlowRef(Realm, "order-1", first.RunId);
        long started = await StartTurnAsync(engine, flow);
        _time.Advance(TimeSpan.FromMilliseconds(300));
        var command = new Command
        {
            CommandType = CommandType.ContinueAsNewWorkflowExecution,
            ContinueAsNewWorkflowExecutionCommandAttributes = new ContinueAsNewWorkflowExecutionCommandAttributes(),
        };
        Assert.Equal(FlowCallStatus.Ok, (await engine.UpdateAsync(flow, (m, now) => m.CompleteTurn(started, new TurnCompletion([command], "worker"), now), Ct)).Status);
        var closing = (await HistoryAsync(engine, flow))[^1].WorkflowExecutionContinuedAsNewEventAttributes;
        Assert.Null(closing.BackoffStartInterval); // komuttaki gecikme olduğu gibi
        var next = new FlowRef(Realm, "order-1", Guid.Parse(closing.NewExecutionRunId, System.Globalization.CultureInfo.InvariantCulture));
        var history = await HistoryAsync(engine, next);
        Assert.Equal([EventType.WorkflowExecutionStarted], history.Select(e => e.EventType)); // ilk turn bekliyor
        Assert.Equal(TimeSpan.FromMilliseconds(700), history[0].WorkflowExecutionStartedEventAttributes.FirstWorkflowTaskBackoff.ToTimeSpan());
    }

    [Fact]
    public async Task Retried_run_starts_with_the_input_of_the_failed_run()
    {
        var engine = NewEngine();
        var input = new Payloads { Payloads_ = { new Payload { Data = ByteString.CopyFromUtf8("order-42") } } };
        var request = Request() with
        {
            Input = input,
            RetryPolicy = new RetryPolicy { InitialInterval = Google.Protobuf.WellKnownTypes.Duration.FromTimeSpan(TimeSpan.FromSeconds(1)), MaximumAttempts = 3 },
        };
        var first = await engine.StartAsync(request, Ct);
        var flow = new FlowRef(Realm, "order-1", first.RunId);
        long started = await StartTurnAsync(engine, flow);
        var fail = new Command
        {
            CommandType = CommandType.FailWorkflowExecution,
            FailWorkflowExecutionCommandAttributes = new FailWorkflowExecutionCommandAttributes { Failure = new Temporalio.Api.Failure.V1.Failure { Message = "boom" } },
        };
        Assert.Equal(FlowCallStatus.Ok, (await engine.UpdateAsync(flow, (m, now) => m.CompleteTurn(started, new TurnCompletion([fail], "worker"), now), Ct)).Status);

        var current = (await _flows.GetCurrentAsync(Cell, Realm, "order-1", Ct))!;
        Assert.NotEqual(first.RunId, current.RunId);
        var retried = (await HistoryAsync(NewEngine(), new FlowRef(Realm, "order-1", current.RunId)))[0].WorkflowExecutionStartedEventAttributes;
        Assert.Equal(input, retried.Input);
        Assert.Equal(2, retried.Attempt);
        Assert.Equal(ContinueAsNewInitiator.Retry, retried.Initiator);
        Assert.Equal("boom", retried.ContinuedFailure.Message);
        Assert.Equal(TimeSpan.FromSeconds(1), retried.FirstWorkflowTaskBackoff.ToTimeSpan());
    }

    private static async Task CompleteRunAsync(FlowEngine engine, FlowRef flow)
    {
        long started = await StartTurnAsync(engine, flow);
        Assert.Equal(FlowCallStatus.Ok, (await engine.UpdateAsync(flow, (m, now) => m.CompleteTurn(started, Complete(), now), Ct)).Status);
    }

    [Fact]
    public async Task Reuse_policy_decides_whether_a_closed_id_can_start_again()
    {
        var engine = NewEngine();
        var first = await engine.StartAsync(Request(requestId: "r1"), Ct);
        await CompleteRunAsync(engine, new FlowRef(Realm, "order-1", first.RunId));

        var rejected = await engine.StartAsync(Request(requestId: "r2") with { ReusePolicy = WorkflowIdReusePolicy.RejectDuplicate }, Ct);
        Assert.Equal((FlowCallStatus.ReuseRejected, first.RunId), (rejected.Status, rejected.RunId));
        var failedOnly = await engine.StartAsync(Request(requestId: "r3") with { ReusePolicy = WorkflowIdReusePolicy.AllowDuplicateFailedOnly }, Ct);
        Assert.Equal(FlowCallStatus.ReuseRejected, failedOnly.Status); // son run başarıyla bitti

        // Sonlandırılmış run'dan sonra "yalnızca başarısızsa" izin verir.
        var second = await engine.StartAsync(Request(requestId: "r4"), Ct);
        await engine.UpdateAsync(new FlowRef(Realm, "order-1", second.RunId), (m, now) => m.Terminate("dur", null, "op", now), Ct);
        var third = await engine.StartAsync(Request(requestId: "r5") with { ReusePolicy = WorkflowIdReusePolicy.AllowDuplicateFailedOnly }, Ct);
        Assert.Equal(FlowCallStatus.Ok, third.Status);
    }

    [Fact]
    public async Task Conflict_policy_uses_or_terminates_the_running_run()
    {
        var engine = NewEngine();
        var first = await engine.StartAsync(Request(requestId: "r1"), Ct);

        var existing = await engine.StartAsync(Request(requestId: "r2") with { ConflictPolicy = WorkflowIdConflictPolicy.UseExisting }, Ct);
        Assert.Equal((FlowCallStatus.Ok, first.RunId, false), (existing.Status, existing.RunId, existing.Started));

        long turn = await StartTurnAsync(engine, new FlowRef(Realm, "order-1", first.RunId)); // turn sürerken sonlandırılır
        var replaced = await engine.StartAsync(Request(requestId: "r3") with
        {
            ConflictPolicy = WorkflowIdConflictPolicy.TerminateExisting,
            InitialSignal = new FlowSignal("go", null, null, "client", "r3"),
        }, Ct);
        Assert.Equal((FlowCallStatus.Ok, true), (replaced.Status, replaced.Started));
        Assert.NotEqual(first.RunId, replaced.RunId);
        Assert.Equal(replaced.RunId, (await _flows.GetCurrentAsync(Cell, Realm, "order-1", Ct))!.RunId);

        var cold = NewEngine();
        var old = await HistoryAsync(cold, new FlowRef(Realm, "order-1", first.RunId));
        Assert.Equal(WorkflowTaskFailedCause.ForceCloseCommand, old[^2].WorkflowTaskFailedEventAttributes.Cause);
        var terminated = old[^1].WorkflowExecutionTerminatedEventAttributes;
        Assert.Equal("TerminateExisting WorkflowIdConflictPolicy", terminated.Reason); // Temporal ile aynı
        Assert.Equal("history-service", terminated.Identity);
        Assert.Contains(replaced.RunId.ToString(), terminated.Details.Payloads_[0].Data.ToStringUtf8());
        Assert.Equal(FlowCallStatus.Closed, (await cold.UpdateAsync(new FlowRef(Realm, "order-1", first.RunId),
            (m, now) => m.CompleteTurn(turn, Complete(), now), Ct)).Status); // eski turn'ün geç tamamlanması
        var newHistory = await HistoryAsync(cold, new FlowRef(Realm, "order-1", replaced.RunId));
        Assert.Equal(new[] { EventType.WorkflowExecutionStarted, EventType.WorkflowExecutionSignaled, EventType.WorkflowTaskScheduled },
            newHistory.Select(e => e.EventType));
        Assert.Equal(replaced.RunId, (await engine.StartAsync(Request(requestId: "r3") with { ConflictPolicy = WorkflowIdConflictPolicy.TerminateExisting }, Ct)).RunId); // tekrar
        var started = newHistory[0].WorkflowExecutionStartedEventAttributes;
        Assert.Equal(replaced.RunId.ToString(), started.FirstExecutionRunId); // yeni zincir
        Assert.Equal("", started.ContinuedExecutionRunId);
    }

    private static FlowStartRequest AttachRequest(string requestId) => Request(requestId: requestId) with
    {
        ConflictPolicy = WorkflowIdConflictPolicy.UseExisting,
        OnConflict = new FlowAttachOptions(RequestId: true, Links: true),
        Links = [new Link { BatchJob = new Link.Types.BatchJob { JobId = $"job-{requestId}" } }],
    };

    [Fact]
    public async Task Start_attaches_its_request_to_the_running_run_once()
    {
        var engine = NewEngine();
        var first = await engine.StartAsync(Request(requestId: "r1"), Ct);
        var flow = new FlowRef(Realm, "order-1", first.RunId);

        var attached = await engine.StartAsync(AttachRequest("r2"), Ct);
        Assert.Equal((FlowCallStatus.Ok, first.RunId, false, true), (attached.Status, attached.RunId, attached.Started, attached.Attached));
        var again = await NewEngine().StartAsync(AttachRequest("r2"), Ct); // önbelleksiz motor: kimlik kalıcı
        Assert.Equal((FlowCallStatus.Ok, first.RunId, false, true), (again.Status, again.RunId, again.Started, again.Attached));

        var history = await HistoryAsync(engine, flow);
        Assert.Equal([EventType.WorkflowExecutionStarted, EventType.WorkflowTaskScheduled, EventType.WorkflowExecutionOptionsUpdated],
            history.Select(e => e.EventType)); // tek olay, yeni turn yok
        Assert.Equal(("r2", true), (history[2].WorkflowExecutionOptionsUpdatedEventAttributes.AttachedRequestId, history[2].WorkerMayIgnore));
        Assert.Equal("job-r2", Assert.Single(history[2].Links).BatchJob.JobId);
    }

    [Fact]
    public async Task Update_with_start_of_an_attached_request_admits_the_update_to_that_run()
    {
        var engine = NewEngine();
        var first = await engine.StartAsync(Request(requestId: "r1"), Ct);
        await engine.StartAsync(AttachRequest("r2"), Ct);
        var update = new Temporalio.Api.Update.V1.Request { Meta = new() { UpdateId = "u1" }, Input = new() { Name = "set" } };
        var (start, admission) = await engine.StartWithUpdateAsync(AttachRequest("r2"), update, Ct);
        Assert.Equal((FlowCallStatus.Ok, first.RunId, false), (start.Status, start.RunId, start.Started));
        Assert.NotNull(admission!.Update);
    }

    [Fact]
    public async Task An_attached_request_still_finds_its_run_after_the_run_closed()
    {
        var engine = NewEngine();
        var first = await engine.StartAsync(Request(requestId: "r1"), Ct);
        var flow = new FlowRef(Realm, "order-1", first.RunId);
        await engine.StartAsync(AttachRequest("r2"), Ct);
        await CompleteRunAsync(engine, flow);

        var cold = NewEngine();
        var again = await cold.StartAsync(AttachRequest("r2"), Ct);
        Assert.Equal((FlowCallStatus.Ok, first.RunId, false, WorkflowExecutionStatus.Completed), (again.Status, again.RunId, again.Started, again.RunStatus));

        // Eklenmemiş istek kapanmış run'ın ID'sini olağan politikayla yeniden kullanır.
        var other = await cold.StartAsync(AttachRequest("r3"), Ct);
        Assert.Equal((FlowCallStatus.Ok, true, false), (other.Status, other.Started, other.Attached));
        Assert.NotEqual(first.RunId, other.RunId);
        var started = (await HistoryAsync(cold, new FlowRef(Realm, "order-1", other.RunId)))[0];
        Assert.Equal("job-r3", Assert.Single(started.Links).BatchJob.JobId);
    }

    [Fact]
    public async Task Attach_is_refused_when_the_run_cannot_hold_more_requests()
    {
        var engine = NewEngine(new FlowEngineOptions { Time = _time, MachineLimits = new FlowMachineLimits { MaxAttachedRequests = 1 } });
        await engine.StartAsync(Request(requestId: "r1"), Ct);
        Assert.Equal(FlowCallStatus.Ok, (await engine.StartAsync(AttachRequest("r2"), Ct)).Status);
        Assert.Equal(FlowCallStatus.Invalid, (await engine.StartAsync(AttachRequest("r3"), Ct)).Status);
        Assert.Equal(FlowCallStatus.Ok, (await engine.StartAsync(AttachRequest("r2"), Ct)).Status); // tekrar yine bulunur
    }

    [Fact]
    public async Task Signal_with_start_starts_with_the_signal_or_signals_the_running_run_once()
    {
        var engine = NewEngine();
        FlowStartRequest WithSignal(string requestId) => Request(requestId: requestId) with
        {
            ConflictPolicy = WorkflowIdConflictPolicy.UseExisting,
            InitialSignal = new FlowSignal("go", null, null, "client", requestId),
        };
        var created = await engine.StartAsync(WithSignal("s1"), Ct);
        Assert.True(created.Started);
        var flow = new FlowRef(Realm, "order-1", created.RunId);
        Assert.Equal(
            new[] { EventType.WorkflowExecutionStarted, EventType.WorkflowExecutionSignaled, EventType.WorkflowTaskScheduled },
            (await HistoryAsync(engine, flow)).Select(e => e.EventType));

        var signaled = await engine.StartAsync(WithSignal("s2"), Ct);
        Assert.Equal((created.RunId, false), (signaled.RunId, signaled.Started));
        Assert.Equal(FlowCallStatus.Ok, (await engine.StartAsync(WithSignal("s2"), Ct)).Status); // yeniden deneme
        var history = await HistoryAsync(engine, flow);
        Assert.Equal(2, history.Count(e => e.EventType == EventType.WorkflowExecutionSignaled));
    }

    [Fact]
    public async Task Signal_with_start_ends_the_start_delay_of_a_running_run()
    {
        var engine = NewEngine();
        var delayed = await engine.StartAsync(Request(requestId: "d1") with { FirstTurnDelay = TimeSpan.FromHours(1) }, Ct);
        var flow = new FlowRef(Realm, "order-1", delayed.RunId);
        Assert.Null(await engine.ReadAsync(flow, m => m.Info.Turn, Ct));

        var signaled = await engine.StartAsync(Request(requestId: "d2") with
        {
            ConflictPolicy = WorkflowIdConflictPolicy.UseExisting,
            InitialSignal = new FlowSignal("go", null, null, "client", "d2"),
        }, Ct);
        Assert.Equal((delayed.RunId, false), (signaled.RunId, signaled.Started));
        Assert.Equal(new[] { EventType.WorkflowExecutionStarted, EventType.WorkflowExecutionSignaled, EventType.WorkflowTaskScheduled },
            (await HistoryAsync(engine, flow)).Select(e => e.EventType)); // gecikme kalktı
    }

    [Fact]
    public async Task A_cold_engine_continues_exactly_where_the_previous_one_stopped()
    {
        var first = NewEngine();
        var run = await first.StartAsync(Request(), Ct);
        var flow = new FlowRef(Realm, "order-1", run.RunId);
        long started = await StartTurnAsync(first, flow);

        // Turn çalışırken gelen sinyal kalıcı gelen kutusuna yazılır.
        Assert.Equal(FlowCallStatus.Ok, (await first.UpdateAsync(flow, (m, now) => m.Signal("pay", null, null, "client", "sig-1", now), Ct)).Status);

        // Yeni motor (soğuk önbellek): durum kayıttan yüklenir, sinyal turn tamamlanınca journal'a geçer.
        var second = NewEngine();
        var result = await second.UpdateAsync(flow, (m, now) => m.CompleteTurn(started, new TurnCompletion([], "worker"), now), Ct);
        Assert.Equal(FlowCallStatus.Ok, result.Status);

        var history = await HistoryAsync(second, flow);
        Assert.Equal(
            new[]
            {
                EventType.WorkflowExecutionStarted, EventType.WorkflowTaskScheduled, EventType.WorkflowTaskStarted,
                EventType.WorkflowTaskCompleted, EventType.WorkflowExecutionSignaled, EventType.WorkflowTaskScheduled,
            },
            history.Select(e => e.EventType));
        Assert.Equal(Enumerable.Range(1, history.Count).Select(i => (long)i), history.Select(e => e.EventId));
        Assert.Empty((await _flows.GetAsync(Cell, flow, Ct))!.Inbox);
    }

    [Fact]
    public async Task Rejected_turn_is_written_and_reported()
    {
        var engine = NewEngine();
        var run = await engine.StartAsync(Request(), Ct);
        var flow = new FlowRef(Realm, "order-1", run.RunId);
        long started = await StartTurnAsync(engine, flow);

        var bad = new TurnCompletion([new Command { CommandType = CommandType.CancelTimer, CancelTimerCommandAttributes = new() { TimerId = "none" } }], "worker");
        var result = await engine.UpdateAsync(flow, (m, now) => m.CompleteTurn(started, bad, now), Ct);

        Assert.Equal(FlowCallStatus.Rejected, result.Status);
        Assert.Equal(WorkflowTaskFailedCause.BadCancelTimerAttributes, result.Rejection!.Value.Cause);
        var history = await HistoryAsync(NewEngine(), flow);
        Assert.Contains(history, e => e.EventType == EventType.WorkflowTaskFailed);
        Assert.Equal(EventType.WorkflowTaskScheduled, history[^1].EventType);
    }

    [Fact]
    public async Task Stale_operations_write_nothing()
    {
        var engine = NewEngine();
        var run = await engine.StartAsync(Request(), Ct);
        var flow = new FlowRef(Realm, "order-1", run.RunId);
        var before = (await _flows.GetAsync(Cell, flow, Ct))!.Snapshot.StateVersion;

        var result = await engine.UpdateAsync(flow, (m, now) => m.RecordTurnStarted(999, "x", "worker", now), Ct);

        Assert.Equal(FlowCallStatus.Stale, result.Status);
        Assert.Equal(before, (await _flows.GetAsync(Cell, flow, Ct))!.Snapshot.StateVersion);
    }

    [Fact]
    public async Task Unknown_run_is_not_found()
    {
        var engine = NewEngine();
        var result = await engine.UpdateAsync(new FlowRef(Realm, "nope", Guid.NewGuid()), (m, now) => m.Signal("x", null, null, "c", "r", now), Ct);
        Assert.Equal(FlowCallStatus.NotFound, result.Status);
        Assert.Equal(0, engine.CachedFlows);
    }

    [Fact]
    public async Task Inbox_limit_rejects_further_buffered_events()
    {
        var engine = NewEngine(new FlowEngineOptions { MachineLimits = new FlowMachineLimits { MaxBufferedSignals = 1 } });
        var run = await engine.StartAsync(Request(), Ct);
        var flow = new FlowRef(Realm, "order-1", run.RunId);
        await StartTurnAsync(engine, flow);

        Assert.Equal(FlowCallStatus.Ok, (await engine.UpdateAsync(flow, (m, now) => m.Signal("a", null, null, "c", "1", now), Ct)).Status);
        Assert.Equal(FlowCallStatus.LimitExceeded, (await engine.UpdateAsync(flow, (m, now) => m.Signal("b", null, null, "c", "2", now), Ct)).Status);
        Assert.Single((await _flows.GetAsync(Cell, flow, Ct))!.Inbox);
    }

    [Fact]
    public async Task Writes_after_another_node_takes_the_cell_report_cell_lost()
    {
        var engine = NewEngine();
        var run = await engine.StartAsync(Request(), Ct);
        var flow = new FlowRef(Realm, "order-1", run.RunId);

        await using var thief = await CellContext.AcquireAsync(Cell, _leases, () => FlowCodec.Encode(new CellState()), null, Ct);
        Assert.NotNull(thief);

        var result = await engine.UpdateAsync(flow, (m, now) => m.Signal("x", null, null, "c", "r", now), Ct);
        Assert.Equal(FlowCallStatus.CellLost, result.Status);
        Assert.False(_cell.IsOwned); // işleyiciler durur: eski sahip yeni sahibin task'larını silmesin
    }

    [Fact]
    public async Task Retried_signal_with_the_same_request_id_is_recorded_once()
    {
        // Fable Faz 2: commit edilmiş ama yanıtı kaybolmuş signal'ın yeniden denemesi ikinci kez yazılmamalı.
        var engine = NewEngine();
        var run = await engine.StartAsync(Request(), Ct);
        var flow = new FlowRef(Realm, "order-1", run.RunId);

        Assert.Equal(FlowCallStatus.Ok, (await engine.UpdateAsync(flow, (m, now) => m.Signal("go", null, null, "c", "req-1", now), Ct)).Status);
        Assert.Equal(FlowCallStatus.Ok, (await engine.UpdateAsync(flow, (m, now) => m.Signal("go", null, null, "c", "req-1", now), Ct)).Status);
        Assert.Equal(FlowCallStatus.Ok, (await engine.UpdateAsync(flow, (m, now) => m.Signal("go", null, null, "c", "req-2", now), Ct)).Status);

        var history = await engine.ReadHistoryAsync(flow, 1, Ct);
        Assert.Equal(2, history!.Count(e => e.EventType == EventType.WorkflowExecutionSignaled));
        Assert.Equal(2, await engine.ReadAsync(flow, m => m.Info.SignalCount, Ct));
    }

    [Fact]
    public async Task Stale_owner_cannot_delete_the_alarms_of_the_new_owner()
    {
        // Fable Faz 2: eski sahip cell'i kaybettiğini bilmiyor; bayat durumuna göre alarmı "işlendi" sayıp silmeye
        // çalışınca silme fence'lenir, alarm yeni sahip için kalır ve eski sahip cell'i bırakır.
        var engine = NewEngine();
        await engine.StartAsync(Request() with { RunTimeout = TimeSpan.FromMinutes(1) }, Ct);
        await using var thief = await CellContext.AcquireAsync(Cell, _leases, () => FlowCodec.Encode(new CellState()), null, Ct);
        Assert.NotNull(thief);
        Assert.True(_cell.IsOwned); // henüz bilmiyor
        _time.Advance(TimeSpan.FromMinutes(3));

        var alarms = new AlarmProcessor(_cell, _queue, new AlwaysHandled(),
            new QueueProcessorOptions { Time = _time, IdleDelay = TimeSpan.FromMilliseconds(20), ErrorDelay = TimeSpan.Zero });
        // Silme ertelenir (CompleteDelay); süresi dolunca yazılır, fence'lenir ve işleyici cell'i bırakıp döner.
        var loop = Task.Run(() => alarms.RunAsync(Ct), Ct);
        var deadline = DateTime.UtcNow.AddSeconds(10);
        while (!loop.IsCompleted && DateTime.UtcNow < deadline)
        {
            await Task.Delay(20, Ct);
            _time.Advance(TimeSpan.FromMilliseconds(500));
        }
        await loop.WaitAsync(TimeSpan.FromSeconds(1), Ct);

        Assert.False(_cell.IsOwned);
        Assert.Equal(1, await QueueLengthAsync(CellQueueKind.Alarm));
    }

    [Fact]
    public async Task An_alarm_of_an_unknown_kind_is_postponed_with_its_content_instead_of_blocking_or_parking()
    {
        // Karışık sürümlü kümede daha yeni bir düğümün yazdığı alarm türü: bu sürüm onu tanımaz. Kuyruğu tıkamamalı ve park
        // edilmemeli; aynı içerikle (bilinmeyen alanı korunarak) ertelenir ki yeni sürüm işlesin.
        var engine = NewEngine();
        var known = new AlarmRecord { RealmId = Realm.ToString(), FlowId = "order-1", RunId = Guid.NewGuid().ToString() };
        byte[] unknownField = [0xB8, 0x3E, 0x2A]; // alan 999, varint 42
        var bytes = known.ToByteArray().Concat(unknownField).ToArray();
        var record = AlarmRecord.Parser.ParseFrom(bytes);
        Assert.Equal(AlarmRecord.WorkOneofCase.None, record.WorkCase);

        Assert.True(await new FlowAlarmHandler(engine).HandleAsync(record, Ct));

        var queued = Assert.Single((await _queue.ReadAsync(Cell, CellQueueKind.Alarm, QueueKey.Min, QueueKey.Max, 10, Ct)).Tasks);
        var delay = TimeSpan.FromTicks(queued.Key.FireAtTicks - _time.GetUtcNow().UtcTicks);
        Assert.InRange(delay, FlowAlarmHandler.UnknownAlarmDelay, FlowAlarmHandler.UnknownAlarmDelay + TimeSpan.FromSeconds(10));
        Assert.Equal(bytes, FlowCodec.Decode(queued.Payload, AlarmRecord.Parser).ToByteArray()); // bilinmeyen alan korundu
    }

    /// <summary>Daha yeni bir düğümün yazdığı, bu sürümün tanımadığı türde dispatch kaydı (oneof aralığında bilinmeyen alan).</summary>
    private static (DispatchRecord Record, byte[] Bytes) UnknownDispatch()
    {
        var known = new DispatchRecord { RealmId = Realm.ToString(), FlowId = "order-1", RunId = Guid.NewGuid().ToString(), TaskQueue = "orders" };
        byte[] unknownWork = [0x62, 0x02, 0x08, 0x05]; // alan 12 (work oneof'unun yeni dalı), uzunluk 2
        var bytes = known.ToByteArray().Concat(unknownWork).ToArray();
        var record = DispatchRecord.Parser.ParseFrom(bytes);
        Assert.Equal(DispatchRecord.WorkOneofCase.None, record.WorkCase);
        return (record, bytes);
    }

    [Fact]
    public async Task A_dispatch_of_an_unknown_kind_is_postponed_with_its_content_instead_of_being_lost()
    {
        // Eskiden: lane anahtarı çıkarılamaz (ArgumentException: tıkanma ve park) ya da erteleme yolunda "beklenmiyor"
        // sayılıp sessizce silinirdi. Şimdi DispatchRetry alarmıyla içeriği korunarak ertelenir, lane'e verilmez.
        var engine = NewEngine();
        var (record, bytes) = UnknownDispatch();
        var ticket = (await _cell.BeginWriteAsync(1, Ct))!.Value;
        var queued = new QueuedTask(CellQueueKind.Dispatch, new QueueKey(0, ticket.Start), FlowCodec.Encode(record));
        Assert.Equal(FlowWriteOutcome.Committed, await _flows.EnqueueAsync(Cell, ticket.Epoch, [queued], Ct));
        await _cell.CompleteWriteAsync(ticket, outcomeKnown: true);
        _cell.NoteQueued([queued]);

        var sink = new RecordingSink();
        var dispatch = new DispatchProcessor(_cell, _queue, sink, new QueueProcessorOptions
        {
            Time = _time, IdleDelay = TimeSpan.FromMinutes(1), CompleteDelay = TimeSpan.Zero,
        }, engine.DeferDispatchAsync);
        using (var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct))
        {
            var loop = Task.Run(() => dispatch.RunAsync(stop.Token), Ct);
            await WaitUntilAsync(async () => await QueueLengthAsync(CellQueueKind.Dispatch) == 0);
            await stop.CancelAsync();
            await loop;
        }
        Assert.Equal(0, sink.Count);
        var alarm = FlowCodec.Decode(Assert.Single((await _queue.ReadAsync(Cell, CellQueueKind.Alarm, QueueKey.Min, QueueKey.Max, 10, Ct)).Tasks).Payload, AlarmRecord.Parser);
        Assert.Equal(bytes, alarm.DispatchRetry.Record.ToByteArray()); // bilinmeyen alan korundu

        // Alarm bu sürümde ateşlenince makineye gitmez ("bayat" sayılıp düşerdi), yeniden ertelenir.
        Assert.True(await new FlowAlarmHandler(engine).HandleAsync(alarm, Ct));
        var again = (await _queue.ReadAsync(Cell, CellQueueKind.Alarm, QueueKey.Min, QueueKey.Max, 10, Ct)).Tasks;
        Assert.Equal(2, again.Count); // özgün (işleyici siler) ve yeni kopya
        Assert.All(again, t => Assert.Equal(bytes, FlowCodec.Decode(t.Payload, AlarmRecord.Parser).DispatchRetry.Record.ToByteArray()));
    }

    [Fact]
    public async Task A_lane_task_of_an_unknown_kind_stays_in_the_backlog()
    {
        // Lane backlog'undaki tanınmayan iş "bayat" (null) sayılırsa backlog'dan silinirdi; başlatılamaz sayılır, kalır.
        var engine = NewEngine();
        var (record, _) = UnknownDispatch();
        await Assert.ThrowsAsync<TaskStartUnavailableException>(async () =>
            await FlowTaskStarter.StartAsync(engine, record, new PollRequest("worker", "poll-1"), Ct));
    }

    private sealed class AlwaysHandled : IAlarmHandler
    {
        public ValueTask<bool> HandleAsync(AlarmRecord record, CancellationToken ct) => ValueTask.FromResult(true);
    }

    [Fact]
    public async Task Alarm_processor_does_not_read_until_the_earliest_noted_alarm_is_due()
    {
        // Sıradaki alarm bellekte izlenir: ne alarm yazmayan commit'ler ne de daha geç alarmlar kuyruğu okutur. Bildirilen
        // erken alarm task ID'si düşük olsa da (eşzamanlı yazılar ID sırasıyla tamamlanmayabilir) hemen görülür.
        var engine = NewEngine();
        await engine.StartAsync(Request() with { RunTimeout = TimeSpan.FromHours(1) }, Ct); // uzak bir alarm
        var queue = new CountingQueueStore(_queue);
        var alarms = new AlarmProcessor(_cell, queue, new AlwaysHandled(),
            new QueueProcessorOptions { Time = _time, IdleDelay = TimeSpan.FromHours(2) });
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var loop = Task.Run(() => alarms.RunAsync(stop.Token), Ct);
        await WaitUntilAsync(() => queue.Reads >= 1); // ilk tur: yoklama
        await Task.Delay(100, Ct);
        Assert.Equal(1, queue.Reads);

        alarms.Notify(); // alarm yazmayan bir commit'in bildirimi
        engine.AfterWrite = alarms.Notify;
        await engine.StartAsync(Request("order-2", "req-2") with { RunTimeout = TimeSpan.FromMinutes(90) }, Ct); // daha geç bir alarm
        await engine.StartAsync(Request("order-3", "req-3") with { RunTimeout = TimeSpan.FromMinutes(30) }, Ct); // daha erken, vadesi gelmemiş
        await Task.Delay(100, Ct);
        Assert.Equal(1, queue.Reads);

        var lowId = new QueuedTask(CellQueueKind.Alarm, new QueueKey(_time.GetUtcNow().UtcTicks, 1), FlowCodec.Encode(new AlarmRecord()));
        _cell.NoteQueued([lowId]);
        alarms.Notify();
        await WaitUntilAsync(() => queue.Reads >= 2);
        await Task.Delay(100, Ct);
        Assert.Equal(2, queue.Reads); // hiç yazılmamış alarm sıcak döngü yaratmaz: sonraki yoklama 10 ms sonra (sahte saat)

        await stop.CancelAsync();
        await loop;
        // Her okuma nedeniyle sayılır: vadesi gelenler ve sonraki alarm yoklaması.
        var counted = _cell.Counters.QueueReads.Read();
        Assert.All(counted, s => Assert.Equal(CellQueueKind.Alarm, s.Kind));
        Assert.Equal(1, counted.Single(s => s.Reason == QueueReadReason.NextAlarm).Reads);
        Assert.Equal(1, counted.Single(s => s.Reason == QueueReadReason.Due).Reads);
    }

    [Fact]
    public async Task A_noted_alarm_shortens_the_sleep_of_the_alarm_processor()
    {
        var engine = NewEngine();
        await engine.StartAsync(Request() with { RunTimeout = TimeSpan.FromHours(1) }, Ct);
        var queue = new CountingQueueStore(_queue);
        var handler = new CountingAlarmHandler();
        var alarms = new AlarmProcessor(_cell, queue, handler, new QueueProcessorOptions { Time = _time, IdleDelay = TimeSpan.FromHours(2) });
        engine.AfterWrite = alarms.Notify;
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var loop = Task.Run(() => alarms.RunAsync(stop.Token), Ct);
        await WaitUntilAsync(() => queue.Reads >= 1);

        await engine.StartAsync(Request("order-2", "req-2") with { RunTimeout = TimeSpan.FromMinutes(1) }, Ct);
        _time.Advance(TimeSpan.FromMinutes(2)); // yoklamanın gördüğü alarma daha 58 dk var
        await WaitUntilAsync(() => handler.Count >= 1);

        // Sayfadan sonra sıradaki alarm yeniden yoklanır: ilk yoklamanın gördüğü alarm da zamanında işlenir.
        int handled = handler.Count;
        _time.Advance(TimeSpan.FromHours(1));
        await WaitUntilAsync(() => handler.Count > handled);
        await stop.CancelAsync();
        await loop;
    }

    [Fact]
    public async Task An_alarm_committed_while_the_queue_is_being_peeked_is_not_missed()
    {
        // Bildirim yoklamadan önce alınıp sıfırlanır; sonra alınsaydı yoklamanın görmediği bu alarm IdleDelay'e kadar kaçardı.
        var engine = NewEngine();
        var queue = new CountingQueueStore(_queue)
        {
            AfterFirstRead = async () => await engine.StartAsync(Request() with { RunTimeout = TimeSpan.FromMinutes(1) }, Ct),
        };
        var handler = new CountingAlarmHandler();
        var alarms = new AlarmProcessor(_cell, queue, handler, new QueueProcessorOptions { Time = _time, IdleDelay = TimeSpan.FromHours(2) });
        engine.AfterWrite = alarms.Notify;
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var loop = Task.Run(() => alarms.RunAsync(stop.Token), Ct);
        await WaitUntilAsync(() => queue.FirstReadDone);

        _time.Advance(TimeSpan.FromMinutes(2));
        await WaitUntilAsync(() => handler.Count >= 1);
        await stop.CancelAsync();
        await loop;
    }

    [Fact]
    public async Task An_alarm_that_was_never_noted_is_found_after_the_idle_delay()
    {
        var queue = new CountingQueueStore(_queue);
        var handler = new CountingAlarmHandler();
        var alarms = new AlarmProcessor(_cell, queue, handler, new QueueProcessorOptions { Time = _time, IdleDelay = TimeSpan.FromMinutes(1) });
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var loop = Task.Run(() => alarms.RunAsync(stop.Token), Ct);
        await WaitUntilAsync(() => queue.Reads >= 1);

        // Bildirimi unutulmuş bir yazı yolu: doğrudan depoya.
        var ticket = (await _cell.BeginWriteAsync(1, _time.GetUtcNow(), Ct))!.Value;
        var queued = new QueuedTask(CellQueueKind.Alarm, new QueueKey(ticket.AlarmMinKey!.Value.FireAtTicks, ticket.Start), FlowCodec.Encode(new AlarmRecord()));
        Assert.Equal(FlowWriteOutcome.Committed, await _flows.EnqueueAsync(Cell, ticket.Epoch, [queued], Ct));
        await _cell.CompleteWriteAsync(ticket, outcomeKnown: true);
        alarms.Notify();
        await Task.Delay(100, Ct);
        Assert.Equal(0, handler.Count);

        await WaitUntilAsync(() =>
        {
            _time.Advance(TimeSpan.FromSeconds(30));
            return handler.Count == 1;
        });
        await stop.CancelAsync();
        await loop;
    }

    private static async Task WaitUntilAsync(Func<bool> condition)
    {
        var deadline = DateTime.UtcNow.AddSeconds(10);
        while (!condition())
        {
            Assert.True(DateTime.UtcNow < deadline, "condition was not met in time");
            await Task.Delay(10, Ct);
        }
    }

    [Fact]
    public async Task Alarm_processor_fires_due_timers_through_the_engine()
    {
        var engine = NewEngine();
        var run = await engine.StartAsync(Request() with { RunTimeout = TimeSpan.FromMinutes(1) }, Ct);
        var flow = new FlowRef(Realm, "order-1", run.RunId);

        var alarms = new AlarmProcessor(_cell, _queue, new FlowAlarmHandler(engine),
            new QueueProcessorOptions { CompleteDelay = TimeSpan.Zero, Time = _time, IdleDelay = TimeSpan.FromMilliseconds(20) });
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var loop = alarms.RunAsync(stop.Token);

        _time.Advance(TimeSpan.FromMinutes(2));
        alarms.Notify();
        var deadline = DateTime.UtcNow.AddSeconds(10);
        while ((await engine.ReadAsync(flow, m => m.IsRunning, Ct) || await QueueLengthAsync(CellQueueKind.Alarm) > 0) && DateTime.UtcNow < deadline)
        {
            await Task.Delay(20, Ct);
            alarms.Notify();
        }
        await stop.CancelAsync();
        await loop;

        Assert.False(await engine.ReadAsync(flow, m => m.IsRunning, Ct));
        Assert.Equal((int)WorkflowExecutionStatus.TimedOut, await engine.ReadAsync(flow, m => m.Info.Status, Ct));
        var remaining = await _queue.ReadAsync(Cell, CellQueueKind.Alarm, QueueKey.Min, QueueKey.Max, 10, Ct);
        Assert.Empty(remaining.Tasks); // işlenen alarm silindi
    }

    [Fact]
    public async Task Dispatch_processor_hands_committed_tasks_to_the_sink_once()
    {
        var engine = NewEngine();
        var sink = new RecordingSink();
        var dispatch = new DispatchProcessor(_cell, _queue, sink, new QueueProcessorOptions { IdleDelay = TimeSpan.FromMilliseconds(20) });
        engine.AfterWrite = dispatch.Notify;
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var loop = dispatch.RunAsync(stop.Token);

        await engine.StartAsync(Request("a", "r-a"), Ct);
        await engine.StartAsync(Request("b", "r-b"), Ct);
        var deadline = DateTime.UtcNow.AddSeconds(10);
        while ((sink.Count < 2 || await QueueLengthAsync(CellQueueKind.Dispatch) > 0) && DateTime.UtcNow < deadline)
        {
            await Task.Delay(20, Ct);
        }
        await stop.CancelAsync();
        await loop;

        Assert.Equal(new[] { "a", "b" }, sink.Records.Select(r => r.FlowId).Order());
        var remaining = await _queue.ReadAsync(Cell, CellQueueKind.Dispatch, QueueKey.Min, _cell.DispatchReadLimit, 10, Ct);
        Assert.Empty(remaining.Tasks);
    }

    /// <summary>Belirli task queue'nun sahibine ulaşılamıyor; diğerlerini kaydeder.</summary>
    private sealed class PartlyUnreachableSink(string deadQueue, bool busy = false) : IDispatchSink
    {
        public RecordingSink Delivered { get; } = new();
        public int DeadAttempts;

        public ValueTask DispatchAsync(DispatchRecord record, CancellationToken ct)
        {
            if (record.TaskQueue == deadQueue)
            {
                Interlocked.Increment(ref DeadAttempts);
                throw busy ? new LaneBusyException("writer full") : new LaneUnavailableException("owner unreachable");
            }
            return Delivered.DispatchAsync(record, ct);
        }
    }

    [Fact]
    public async Task Unreachable_task_queue_is_deferred_and_does_not_block_other_dispatches()
    {
        var engine = NewEngine();
        var sink = new PartlyUnreachableSink("dead");
        var dispatch = new DispatchProcessor(_cell, _queue, sink, new QueueProcessorOptions { CompleteDelay = TimeSpan.Zero, IdleDelay = TimeSpan.FromMilliseconds(20), Time = _time },
            engine.DeferDispatchAsync);
        engine.AfterWrite = dispatch.Notify;
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var loop = Task.Run(() => dispatch.RunAsync(stop.Token), Ct);

        // Önce ulaşılamayan kuyruğun iki işi, arkalarında başka kuyruğun işi.
        var dead1 = await engine.StartAsync(Request("dead-1", "r-d1") with { TaskQueue = "dead" }, Ct);
        await engine.StartAsync(Request("dead-2", "r-d2") with { TaskQueue = "dead" }, Ct);
        await engine.StartAsync(Request("alive", "r-a"), Ct);
        var deadline = DateTime.UtcNow.AddSeconds(10);
        while ((sink.Delivered.Count < 1 || await QueueLengthAsync(CellQueueKind.Dispatch) > 0) && DateTime.UtcNow < deadline)
        {
            await Task.Delay(20, Ct);
        }
        await stop.CancelAsync();
        await loop;

        Assert.Equal(["alive"], sink.Delivered.Records.Select(r => r.FlowId));
        Assert.Equal(0, await QueueLengthAsync(CellQueueKind.Dispatch)); // kuyruk tıkanmadı
        Assert.Equal(1, sink.DeadAttempts); // ikincisi bekleme süresinde denenmeden ertelendi
        var retries = (await _queue.ReadAsync(Cell, CellQueueKind.Alarm, QueueKey.Min, QueueKey.Max, 100, Ct)).Tasks
            .Select(t => FlowCodec.Decode(t.Payload, AlarmRecord.Parser)).Where(a => a.DispatchRetry is not null).ToList();
        Assert.Equal(["dead-1", "dead-2"], retries.Select(r => r.FlowId).Order());
        Assert.All(retries, r => Assert.Equal(1, r.DispatchRetry.Record.DeferAttempt));

        // Alarm gelince iş dispatch kuyruğuna yeniden girer; turn başladıysa bayattır.
        var flow = new FlowRef(Realm, "dead-1", dead1.RunId);
        var retry = retries.Single(r => r.FlowId == "dead-1");
        Assert.Equal(FlowCallStatus.Ok, (await engine.UpdateAsync(flow, (m, now) => m.FireAlarm(retry, now), Ct)).Status);
        Assert.Equal(1, await QueueLengthAsync(CellQueueKind.Dispatch));
        await StartTurnAsync(engine, flow);
        Assert.Equal(FlowCallStatus.Stale, (await engine.UpdateAsync(flow, (m, now) => m.DeferDispatch(retry.DispatchRetry.Record, now), Ct)).Status);
    }

    [Fact]
    public async Task A_busy_lane_defers_only_the_rejected_task_without_cooling_the_queue_down()
    {
        var engine = NewEngine();
        var sink = new PartlyUnreachableSink("busy", busy: true);
        var dispatch = new DispatchProcessor(_cell, _queue, sink, new QueueProcessorOptions { CompleteDelay = TimeSpan.Zero, IdleDelay = TimeSpan.FromMilliseconds(20), Time = _time },
            engine.DeferDispatchAsync);
        engine.AfterWrite = dispatch.Notify;
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var loop = Task.Run(() => dispatch.RunAsync(stop.Token), Ct);
        await engine.StartAsync(Request("busy-1", "r-b1") with { TaskQueue = "busy" }, Ct);
        await engine.StartAsync(Request("busy-2", "r-b2") with { TaskQueue = "busy" }, Ct);
        var deadline = DateTime.UtcNow.AddSeconds(10);
        while (await QueueLengthAsync(CellQueueKind.Dispatch) > 0 && DateTime.UtcNow < deadline)
        {
            await Task.Delay(20, Ct);
        }
        await stop.CancelAsync();
        await loop;

        Assert.Equal(2, sink.DeadAttempts); // ikincisi de denendi: bekleme süresi yok
        Assert.Equal(2, (await _queue.ReadAsync(Cell, CellQueueKind.Alarm, QueueKey.Min, QueueKey.Max, 100, Ct)).Tasks
            .Count(t => FlowCodec.Decode(t.Payload, AlarmRecord.Parser).DispatchRetry is not null));
    }

    [Fact]
    public async Task Unreachable_sticky_queue_falls_back_to_the_normal_queue_and_is_not_retried_while_cooling_down()
    {
        var engine = NewEngine();
        var sink = new PartlyUnreachableSink("worker-1:sticky");
        var dispatch = new DispatchProcessor(_cell, _queue, sink, new QueueProcessorOptions { CompleteDelay = TimeSpan.Zero, IdleDelay = TimeSpan.FromMilliseconds(20), Time = _time },
            engine.DeferDispatchAsync);
        foreach (var id in new[] { "s-1", "s-2" })
        {
            var run = await engine.StartAsync(Request(id, "r-" + id), Ct);
            var flow = new FlowRef(Realm, id, run.RunId);
            long started = await StartTurnAsync(engine, flow);
            Assert.Equal(FlowCallStatus.Ok, (await engine.UpdateAsync(flow, (m, now) => m.CompleteTurn(started,
                new TurnCompletion([], "worker-1") { StickyQueue = "worker-1:sticky", StickyScheduleToStart = TimeSpan.FromSeconds(30) }, now), Ct)).Status);
            Assert.Equal(FlowCallStatus.Ok, (await engine.UpdateAsync(flow, (m, now) => m.Signal("dürt", null, null, "client", "sig-" + id, now), Ct)).Status);
        }
        engine.AfterWrite = dispatch.Notify;
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var loop = Task.Run(() => dispatch.RunAsync(stop.Token), Ct);
        var deadline = DateTime.UtcNow.AddSeconds(10);
        while ((sink.Delivered.Count < 4 || await QueueLengthAsync(CellQueueKind.Dispatch) > 0) && DateTime.UtcNow < deadline)
        {
            await Task.Delay(20, Ct);
        }
        await stop.CancelAsync();
        await loop;

        // İlk turn'ler normal kuyrukta; sticky turn'ler sticky sahibine ulaşılamayınca normal kuyruğa düştü.
        var second = sink.Delivered.Records.Where(r => r.Turn.ScheduledEventId > 2).ToList();
        Assert.Equal(["s-1", "s-2"], second.Select(r => r.FlowId).Order());
        Assert.All(second, r => Assert.False(r.Sticky));
        Assert.Equal(1, sink.DeadAttempts); // ikinci sticky turn bekleme süresinde sticky kuyrukta denenmedi
        Assert.Equal(0, await QueueLengthAsync(CellQueueKind.Dispatch));
    }

    /// <summary>Yazılan mutasyonları kaydeder.</summary>
    private sealed class RecordingFlowStore(IFlowStore inner) : IFlowStore
    {
        public readonly List<FlowMutation> Mutations = [];

        public ValueTask<CreateFlowResult> CreateAsync(CreateFlowRequest request, CancellationToken ct) => inner.CreateAsync(request, ct);
        public ValueTask<FlowWriteOutcome> UpdateAsync(UpdateFlowRequest request, CancellationToken ct)
        {
            Mutations.Add(request.Mutation);
            return inner.UpdateAsync(request, ct);
        }
        public ValueTask<FlowRecord?> GetAsync(CellId cell, FlowRef flow, CancellationToken ct) => inner.GetAsync(cell, flow, ct);
        public ValueTask<IReadOnlyList<FlowRef>> FindStoredAsync(CellId cell, IReadOnlyCollection<FlowRef> flows, CancellationToken ct) =>
            inner.FindStoredAsync(cell, flows, ct);
        public ValueTask<CurrentRun?> GetCurrentAsync(CellId cell, RealmId realm, string flowId, CancellationToken ct) => inner.GetCurrentAsync(cell, realm, flowId, ct);
        public ValueTask<IReadOnlyList<FlowRunSummary>> ListRunsAsync(CellId cell, FlowRef? after, int limit, CancellationToken ct) => inner.ListRunsAsync(cell, after, limit, ct);
        public ValueTask<(FlowWriteOutcome Outcome, int Deleted)> DeleteRealmRunsAsync(DeleteRealmRunsRequest request, CancellationToken ct) => inner.DeleteRealmRunsAsync(request, ct);
        public ValueTask<FlowWriteOutcome> DeleteRunAsync(DeleteRunRequest request, CancellationToken ct) => inner.DeleteRunAsync(request, ct);
        public ValueTask<int> DeleteJournalTreeAsync(CellId cell, Guid tree, int limit, CancellationToken ct) => inner.DeleteJournalTreeAsync(cell, tree, limit, ct);
        public ValueTask<FlowWriteOutcome> EnqueueAsync(CellId cell, Epoch epoch, IReadOnlyList<QueuedTask> tasks, CancellationToken ct) =>
            inner.EnqueueAsync(cell, epoch, tasks, ct);
        public ValueTask<JournalTreeScan> ScanOrphanJournalTreesAsync(CellId cell, Guid? after, long writtenBeforeTxn, int limit, CancellationToken ct) =>
            inner.ScanOrphanJournalTreesAsync(cell, after, writtenBeforeTxn, limit, ct);
    }

    [Fact]
    public async Task Step_heartbeat_and_start_do_not_rewrite_the_step_input()
    {
        var store = new RecordingFlowStore(_flows);
        var engine = new FlowEngine(_cell, store, _journal, new FlowEngineOptions { Time = _time });
        var run = await engine.StartAsync(Request(), Ct);
        var flow = new FlowRef(Realm, "order-1", run.RunId);
        long turn = await StartTurnAsync(engine, flow);
        var input = new Payloads();
        input.Payloads_.Add(new Payload { Data = ByteString.CopyFrom(new byte[4096]) });
        var schedule = new Command
        {
            CommandType = CommandType.ScheduleActivityTask,
            ScheduleActivityTaskCommandAttributes = new()
            {
                ActivityId = "a1",
                ActivityType = new() { Name = "Act" },
                TaskQueue = new() { Name = "tq" },
                Input = input,
                StartToCloseTimeout = Google.Protobuf.WellKnownTypes.Duration.FromTimeSpan(TimeSpan.FromMinutes(1)),
            },
        };
        Assert.Equal(FlowCallStatus.Ok, (await engine.UpdateAsync(flow, (m, now) => m.CompleteTurn(turn, new TurnCompletion([schedule], "worker"), now), Ct)).Status);
        var scheduled = store.Mutations[^1];
        long id = Assert.Single(scheduled.UpsertSteps).Key;
        Assert.Contains(id, scheduled.UpsertStepInputs.Keys);
        Assert.True(scheduled.UpsertStepInputs[id].Data.Length > 4096);
        Assert.True(scheduled.UpsertSteps[id].Data.Length < 1024); // step kaydı input taşımaz

        Assert.Equal(FlowCallStatus.Ok, (await engine.UpdateAsync(flow, (m, now) => m.RecordStepStarted(id, "p-1", "w", now), Ct)).Status);
        Assert.Equal(FlowCallStatus.Ok, (await engine.UpdateAsync(flow, (m, now) => m.RecordStepHeartbeat(id, null, now, out _), Ct)).Status);
        foreach (var mutation in store.Mutations.TakeLast(2))
        {
            Assert.Contains(id, mutation.UpsertSteps.Keys);
            Assert.Empty(mutation.UpsertStepInputs);
        }

        // Yeniden yüklenen makinede input yerinde; onun heartbeat'i de input yazmaz.
        store.Mutations.Clear();
        var reloaded = new FlowEngine(_cell, store, _journal, new FlowEngineOptions { Time = _time });
        Assert.Equal(input, await reloaded.ReadAsync(flow, m => m.Steps[id].Scheduled.Input, Ct));
        Assert.Equal(FlowCallStatus.Ok, (await reloaded.UpdateAsync(flow, (m, now) => m.RecordStepHeartbeat(id, null, now, out _), Ct)).Status);
        Assert.Empty(Assert.Single(store.Mutations).UpsertStepInputs);

        // Seçenek güncellemesi input'u yeniden yazar; asıl seçenekler step kaydında input'suz saklanır; geri dönüş input'u korur.
        var options = new Temporalio.Api.Activity.V1.ActivityOptions { TaskQueue = new() { Name = "tq-2" } };
        Assert.Equal(FlowCallStatus.Ok, (await reloaded.UpdateAsync(flow, (m, now) => m.UpdateStepOptions(new StepSelector("a1"), options, ["task_queue"], false, now, out _), Ct)).Status);
        var updated = store.Mutations[^1];
        Assert.Contains(id, updated.UpsertStepInputs.Keys);
        Assert.True(updated.UpsertSteps[id].Data.Length < 1024);
        Assert.Equal(FlowCallStatus.Ok, (await reloaded.UpdateAsync(flow, (m, now) => m.UpdateStepOptions(new StepSelector("a1"), options, [], true, now, out _), Ct)).Status);
        Assert.Equal(input, await NewEngine().ReadAsync(flow, m => m.Steps[id].Scheduled.Input, Ct));
        Assert.Equal("tq", await NewEngine().ReadAsync(flow, m => m.Steps[id].Scheduled.TaskQueue.Name, Ct));
    }

    [Fact]
    public async Task Deferred_dispatch_of_a_paused_step_is_stale()
    {
        var engine = NewEngine();
        var run = await engine.StartAsync(Request(), Ct);
        var flow = new FlowRef(Realm, "order-1", run.RunId);
        long started = await StartTurnAsync(engine, flow);
        var schedule = new Command
        {
            CommandType = CommandType.ScheduleActivityTask,
            ScheduleActivityTaskCommandAttributes = new()
            {
                ActivityId = "a1",
                ActivityType = new() { Name = "Act" },
                TaskQueue = new() { Name = "tq" },
                StartToCloseTimeout = Google.Protobuf.WellKnownTypes.Duration.FromTimeSpan(TimeSpan.FromMinutes(1)),
            },
        };
        Assert.Equal(FlowCallStatus.Ok, (await engine.UpdateAsync(flow, (m, now) => m.CompleteTurn(started, new TurnCompletion([schedule], "worker"), now), Ct)).Status);
        var record = (await _queue.ReadAsync(Cell, CellQueueKind.Dispatch, QueueKey.Min, QueueKey.Max, 100, Ct)).Tasks
            .Select(t => FlowCodec.Decode(t.Payload, DispatchRecord.Parser)).Single(r => r.Step is not null);
        Assert.True(await engine.DeferDispatchAsync(record, Ct));
        Assert.Equal(FlowCallStatus.Ok, (await engine.UpdateAsync(flow, (m, now) => m.PauseSteps(new StepSelector("a1"), "test", "op", now), Ct)).Status);
        Assert.Equal(FlowCallStatus.Stale, (await engine.UpdateAsync(flow, (m, now) => m.DeferDispatch(record, now), Ct)).Status);
    }

    [Fact]
    public async Task Queue_processors_do_not_read_on_commits_without_tasks_of_their_kind()
    {
        // Her commit bütün işleyicileri uyandırır; yalnızca kendi türünde yeni task varsa okumalılar.
        var engine = NewEngine();
        var sink = new RecordingSink();
        var queue = new CountingQueueStore(_queue);
        var options = new QueueProcessorOptions { IdleDelay = TimeSpan.FromMinutes(1) }; // süre dolumu okuması olmasın
        var dispatch = new DispatchProcessor(_cell, queue, sink, options);
        engine.AfterWrite = dispatch.Notify;
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var loop = Task.Run(() => dispatch.RunAsync(stop.Token), Ct);

        var started = await engine.StartAsync(Request(), Ct); // ilk turn'ün dispatch task'ı
        var flow = new FlowRef(Realm, "order-1", started.RunId);
        var deadline = DateTime.UtcNow.AddSeconds(10);
        while (sink.Count < 1 && DateTime.UtcNow < deadline)
        {
            await Task.Delay(10, Ct);
        }
        await Task.Delay(100, Ct);
        int readsBefore = queue.Reads;

        for (int i = 0; i < 20; i++) // turn beklerken gelen signal'lar dispatch task'ı yazmaz
        {
            Assert.Equal(FlowCallStatus.Ok, (await engine.UpdateAsync(flow, (m, now) => m.Signal("s", null, null, "c", $"s{i}", now), Ct)).Status);
        }
        await Task.Delay(200, Ct);
        int idleReads = queue.Reads - readsBefore;

        await engine.StartAsync(Request("order-2", "req-2"), Ct); // yeni bir dispatch task'ı hemen okunur
        deadline = DateTime.UtcNow.AddSeconds(10);
        while (sink.Count < 2 && DateTime.UtcNow < deadline)
        {
            await Task.Delay(10, Ct);
        }
        await stop.CancelAsync();
        await loop;

        Assert.Equal(0, idleReads);
        Assert.Equal(2, sink.Count);
    }

    [Fact]
    public async Task Processed_tasks_are_deleted_together_after_the_complete_delay()
    {
        // İşlenen task'ların silinmesi ertelenir ve tek aralık silmesinde birleşir.
        var engine = NewEngine();
        var sink = new RecordingSink();
        var queue = new CompletionCountingQueueStore(_queue);
        var dispatch = new DispatchProcessor(_cell, queue, sink, new QueueProcessorOptions
        {
            Time = _time, IdleDelay = TimeSpan.FromMinutes(1), CompleteDelay = TimeSpan.FromSeconds(1),
        });
        engine.AfterWrite = dispatch.Notify;
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var loop = Task.Run(() => dispatch.RunAsync(stop.Token), Ct);

        await engine.StartAsync(Request("a", "r-a"), Ct);
        await WaitUntilAsync(() => sink.Count == 1);
        await engine.StartAsync(Request("b", "r-b"), Ct);
        await WaitUntilAsync(() => sink.Count == 2);
        await Task.Delay(100, Ct);
        Assert.Equal((0, 2), (queue.Completes, await QueueLengthAsync(CellQueueKind.Dispatch))); // işlendi, silinmedi

        _time.Advance(TimeSpan.FromSeconds(1));
        await WaitUntilAsync(() => queue.Completes > 0);
        await stop.CancelAsync();
        await loop;
        Assert.Equal((1, 0), (queue.Completes, await QueueLengthAsync(CellQueueKind.Dispatch))); // ikisi tek silmede
        Assert.Equal(2, sink.Count); // yeniden işlenmedi
    }

    [Fact]
    public async Task Processed_tasks_are_deleted_without_waiting_once_the_complete_batch_is_reached()
    {
        var engine = NewEngine();
        await engine.StartAsync(Request("a", "r-a"), Ct);
        await engine.StartAsync(Request("b", "r-b"), Ct);
        var sink = new RecordingSink();
        var dispatch = new DispatchProcessor(_cell, _queue, sink, new QueueProcessorOptions
        {
            Time = _time, IdleDelay = TimeSpan.FromMinutes(1), CompleteDelay = TimeSpan.FromMinutes(1), CompleteBatch = 2,
        });
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var loop = Task.Run(() => dispatch.RunAsync(stop.Token), Ct);
        await WaitUntilAsync(() => sink.Count == 2);
        await WaitUntilAsync(async () => await QueueLengthAsync(CellQueueKind.Dispatch) == 0); // saat ilerlemeden
        await stop.CancelAsync();
        await loop;
    }

    [Fact]
    public async Task Processed_alarms_are_deleted_after_the_complete_delay()
    {
        var engine = NewEngine();
        await engine.StartAsync(Request() with { RunTimeout = TimeSpan.FromMinutes(1) }, Ct);
        _time.Advance(TimeSpan.FromMinutes(3));
        var handler = new CountingAlarmHandler();
        var alarms = new AlarmProcessor(_cell, _queue, handler, new QueueProcessorOptions
        {
            Time = _time, IdleDelay = TimeSpan.FromMinutes(1), CompleteDelay = TimeSpan.FromSeconds(1),
        });
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var loop = Task.Run(() => alarms.RunAsync(stop.Token), Ct);
        await WaitUntilAsync(() => handler.Count >= 1);
        int handled = handler.Count;
        await Task.Delay(100, Ct);
        Assert.True(await QueueLengthAsync(CellQueueKind.Alarm) >= 1); // işlendi, silinmedi

        _time.Advance(TimeSpan.FromSeconds(1)); // bekleme silmenin son tarihine kısılmıştı
        await WaitUntilAsync(async () => await QueueLengthAsync(CellQueueKind.Alarm) == 0);
        await stop.CancelAsync();
        await loop;
        Assert.Equal(handled, handler.Count); // yeniden işlenmedi
    }

    private sealed class CountingAlarmHandler : IAlarmHandler
    {
        private int _count;

        public int Count => Volatile.Read(ref _count);

        public ValueTask<bool> HandleAsync(AlarmRecord record, CancellationToken ct)
        {
            Interlocked.Increment(ref _count);
            return ValueTask.FromResult(true);
        }
    }

    [Fact]
    public async Task A_failed_delete_is_retried_without_processing_the_page_again()
    {
        var engine = NewEngine();
        await engine.StartAsync(Request("a", "r-a"), Ct);
        await engine.StartAsync(Request("b", "r-b"), Ct);
        var queue = new CompletionCountingQueueStore(_queue) { FailFirst = 1 };
        var sink = new RecordingSink();
        var dispatch = new DispatchProcessor(_cell, queue, sink, new QueueProcessorOptions
        {
            Time = _time, IdleDelay = TimeSpan.FromMinutes(1), CompleteDelay = TimeSpan.Zero, ErrorDelay = TimeSpan.Zero,
        });
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var loop = Task.Run(() => dispatch.RunAsync(stop.Token), Ct);
        await WaitUntilAsync(async () => sink.Count == 2 && await QueueLengthAsync(CellQueueKind.Dispatch) == 0);
        await stop.CancelAsync();
        await loop;
        Assert.Equal(2, sink.Count); // silme yeniden denendi, sayfa yeniden işlenmedi
        Assert.Equal(1, queue.Completes);
    }

    [Fact]
    public async Task Tasks_processed_but_not_yet_deleted_are_processed_again_by_the_next_owner()
    {
        // Silme yazılmadan çökme: yeni sahip kuyruğu baştan okur, işlenmiş ama silinmemiş task'lar yeniden işlenir
        // (en az bir kez) ve sonra silinir. Hiçbir task kaybolmaz.
        var engine = NewEngine();
        await engine.StartAsync(Request("a", "r-a"), Ct);
        await engine.StartAsync(Request("b", "r-b"), Ct);
        var crashed = new CompletionCountingQueueStore(_queue) { FailCompletes = true };
        var first = new RecordingSink();
        var dispatch = new DispatchProcessor(_cell, crashed, first, new QueueProcessorOptions
        {
            Time = _time, IdleDelay = TimeSpan.FromMinutes(1), CompleteDelay = TimeSpan.FromMinutes(1),
        });
        using (var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct))
        {
            var loop = Task.Run(() => dispatch.RunAsync(stop.Token), Ct);
            await WaitUntilAsync(() => first.Count == 2);
            await stop.CancelAsync();
            await loop; // çıkıştaki silme de yazılamadı
        }
        Assert.Equal(2, await QueueLengthAsync(CellQueueKind.Dispatch));

        var second = new RecordingSink();
        var next = new DispatchProcessor(_cell, _queue, second, new QueueProcessorOptions
        {
            Time = _time, IdleDelay = TimeSpan.FromMinutes(1), CompleteDelay = TimeSpan.Zero,
        });
        using (var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct))
        {
            var loop = Task.Run(() => next.RunAsync(stop.Token), Ct);
            await WaitUntilAsync(() => second.Count == 2);
            await WaitUntilAsync(async () => await QueueLengthAsync(CellQueueKind.Dispatch) == 0);
            await stop.CancelAsync();
            await loop;
        }
    }

    [Fact]
    public async Task A_lost_async_delete_is_processed_again_by_the_next_owner()
    {
        // PostgreSQL aralık silmeyi eşzamansız commit eder: silme "başarılı" döner ama veritabanı çökerse kaybolur. Süreç
        // ayakta kalırsa okuma konumu bellekte ilerlemiştir, aynı sahip yeniden işlemez; sonraki sahip baştan okur, task'lar
        // yeniden işlenir (en az bir kez) ve silinir. Hiçbir task kaybolmaz.
        var engine = NewEngine();
        await engine.StartAsync(Request("a", "r-a"), Ct);
        await engine.StartAsync(Request("b", "r-b"), Ct);
        var lost = new CompletionCountingQueueStore(_queue) { LoseCompletes = true };
        var first = new RecordingSink();
        var dispatch = new DispatchProcessor(_cell, lost, first, new QueueProcessorOptions
        {
            Time = _time, IdleDelay = TimeSpan.FromMinutes(1), CompleteDelay = TimeSpan.Zero,
        });
        using (var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct))
        {
            var loop = Task.Run(() => dispatch.RunAsync(stop.Token), Ct);
            await WaitUntilAsync(() => first.Count == 2 && lost.Completes >= 1);
            await stop.CancelAsync();
            await loop;
        }
        Assert.Equal(2, first.Count);
        Assert.Equal(2, await QueueLengthAsync(CellQueueKind.Dispatch)); // silme kayboldu

        var second = new RecordingSink();
        var next = new DispatchProcessor(_cell, _queue, second, new QueueProcessorOptions
        {
            Time = _time, IdleDelay = TimeSpan.FromMinutes(1), CompleteDelay = TimeSpan.Zero,
        });
        using (var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct))
        {
            var loop = Task.Run(() => next.RunAsync(stop.Token), Ct);
            await WaitUntilAsync(() => second.Count == 2);
            await WaitUntilAsync(async () => await QueueLengthAsync(CellQueueKind.Dispatch) == 0);
            await stop.CancelAsync();
            await loop;
        }
    }

    [Fact]
    public async Task Pending_deletes_are_written_when_the_processor_stops()
    {
        var engine = NewEngine();
        await engine.StartAsync(Request("a", "r-a"), Ct);
        var sink = new RecordingSink();
        var dispatch = new DispatchProcessor(_cell, _queue, sink, new QueueProcessorOptions
        {
            Time = _time, IdleDelay = TimeSpan.FromMinutes(1), CompleteDelay = TimeSpan.FromMinutes(1),
        });
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var loop = Task.Run(() => dispatch.RunAsync(stop.Token), Ct);
        await WaitUntilAsync(() => sink.Count == 1);
        Assert.Equal(1, await QueueLengthAsync(CellQueueKind.Dispatch));
        await stop.CancelAsync();
        await loop;
        Assert.Equal(0, await QueueLengthAsync(CellQueueKind.Dispatch));
    }

    private static async Task WaitUntilAsync(Func<ValueTask<bool>> condition)
    {
        var deadline = DateTime.UtcNow.AddSeconds(10);
        while (!await condition())
        {
            Assert.True(DateTime.UtcNow < deadline, "koşul 10 sn içinde sağlanmadı");
            await Task.Delay(10, Ct);
        }
    }

    /// <summary>Aralık silmelerini sayar; istenirse yazmadan başarısız olur (silmeden önce çökme).</summary>
    private sealed class CompletionCountingQueueStore(ICellQueueStore inner) : ICellQueueStore
    {
        private int _completes;

        public int Completes => Volatile.Read(ref _completes);

        public bool FailCompletes { get; init; }

        /// <summary>Silme başarılı döner ama hiçbir şey silinmez (eşzamansız commit'in çökmede kaybı).</summary>
        public bool LoseCompletes { get; init; }

        /// <summary>İlk bu kadar silme başarısız olur.</summary>
        public int FailFirst { get; init; }

        private int _attempts;

        public ValueTask<QueuePage> ReadAsync(CellId cell, CellQueueKind kind, QueueKey inclusiveMin, QueueKey exclusiveMax, int batchSize, CancellationToken ct) =>
            inner.ReadAsync(cell, kind, inclusiveMin, exclusiveMax, batchSize, ct);

        public ValueTask<bool> RangeCompleteAsync(CellId cell, Epoch epoch, CellQueueKind kind, QueueKey inclusiveMin, QueueKey exclusiveMax, CancellationToken ct)
        {
            if (FailCompletes || Interlocked.Increment(ref _attempts) <= FailFirst)
            {
                throw new TimeoutException("store unreachable");
            }
            Interlocked.Increment(ref _completes);
            return LoseCompletes ? ValueTask.FromResult(true) : inner.RangeCompleteAsync(cell, epoch, kind, inclusiveMin, exclusiveMax, ct);
        }

        public ValueTask<bool> ParkAsync(CellId cell, Epoch epoch, CellQueueKind kind, QueueKey key, CancellationToken ct) =>
            inner.ParkAsync(cell, epoch, kind, key, ct);
    }

    /// <summary>Kuyruk okumalarını sayar.</summary>
    private sealed class CountingQueueStore(ICellQueueStore inner) : ICellQueueStore
    {
        private int _reads;

        private volatile bool _firstReadDone;

        public int Reads => Volatile.Read(ref _reads);

        /// <summary>İlk okumanın sonucu alındıktan sonra, işleyiciye dönmeden önce çağrılır.</summary>
        public Func<Task>? AfterFirstRead { get; init; }

        public bool FirstReadDone => _firstReadDone;

        public async ValueTask<QueuePage> ReadAsync(CellId cell, CellQueueKind kind, QueueKey inclusiveMin, QueueKey exclusiveMax, int batchSize, CancellationToken ct)
        {
            int read = Interlocked.Increment(ref _reads);
            var page = await inner.ReadAsync(cell, kind, inclusiveMin, exclusiveMax, batchSize, ct);
            if (read == 1)
            {
                if (AfterFirstRead is { } hook)
                {
                    await hook();
                }
                _firstReadDone = true;
            }
            return page;
        }

        public ValueTask<bool> RangeCompleteAsync(CellId cell, Epoch epoch, CellQueueKind kind, QueueKey inclusiveMin, QueueKey exclusiveMax, CancellationToken ct) =>
            inner.RangeCompleteAsync(cell, epoch, kind, inclusiveMin, exclusiveMax, ct);

        public ValueTask<bool> ParkAsync(CellId cell, Epoch epoch, CellQueueKind kind, QueueKey key, CancellationToken ct) =>
            inner.ParkAsync(cell, epoch, kind, key, ct);
    }

    [Fact]
    public async Task Unreachable_lane_owner_is_retried_and_never_parks_the_dispatch()
    {
        // Fable 2d: lane sahibine ulaşılamaması geçicidir; arkadaki işler başarılı olsa bile ilk iş park edilmez.
        var engine = NewEngine();
        await engine.StartAsync(Request("a", "r-a"), Ct);
        await engine.StartAsync(Request("b", "r-b"), Ct);
        var events = new ParkRecorder();
        var sink = new UnreachableFor("a", new RecordingSink());
        var dispatch = new DispatchProcessor(_cell, _queue, sink, new QueueProcessorOptions
        {
            // Gerçek saat ve küçük bekleme: sıfır beklemeyle işleyici senkron dönüp testin iş parçacığını bırakmazdı.
            IdleDelay = TimeSpan.FromMilliseconds(20), ErrorDelay = TimeSpan.FromMilliseconds(5), MaxTaskAttempts = 2, MinParkAge = TimeSpan.Zero,
            Events = events,
        });
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var loop = Task.Run(() => dispatch.RunAsync(stop.Token), Ct);

        var deadline = DateTime.UtcNow.AddSeconds(10);
        while (events.Failures < 5 && DateTime.UtcNow < deadline)
        {
            await Task.Delay(20, Ct);
            dispatch.Notify();
        }
        await stop.CancelAsync();
        await loop;

        Assert.True(events.Failures >= 5);
        Assert.Equal(0, events.Parked);
        Assert.Equal(2, await QueueLengthAsync(CellQueueKind.Dispatch)); // ikisi de kuyrukta, sırasıyla yeniden denenecek
    }

    private sealed class UnreachableFor(string flowId, IDispatchSink inner) : IDispatchSink
    {
        public ValueTask DispatchAsync(DispatchRecord record, CancellationToken ct) =>
            record.FlowId == flowId ? throw new LaneUnavailableException("lane owner is down") : inner.DispatchAsync(record, ct);
    }

    private async Task<int> QueueLengthAsync(CellQueueKind kind) =>
        (await _queue.ReadAsync(Cell, kind, QueueKey.Min, QueueKey.Max, 100, Ct)).Tasks.Count;

    [Fact]
    public async Task Canceled_operation_does_not_leave_a_phantom_state_in_the_cache()
    {
        // Fable K-1: değişiklikler alındıktan sonra iptal edilen bir istek bellekte kayıttan ileride durum bırakmamalı.
        var engine = NewEngine();
        var run = await engine.StartAsync(Request(), Ct);
        var flow = new FlowRef(Realm, "order-1", run.RunId);

        using var canceled = new CancellationTokenSource();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            await engine.UpdateAsync(flow, (m, now) =>
            {
                var r = m.Signal("lost", null, null, "c", "1", now);
                canceled.Cancel(); // değişiklikler alınacak, yazı iptal edilecek
                return r;
            }, canceled.Token));

        Assert.Equal(FlowCallStatus.Ok, (await engine.UpdateAsync(flow, (m, now) => m.Signal("kept", null, null, "c", "2", now), Ct)).Status);
        var history = await HistoryAsync(NewEngine(), flow);
        Assert.Equal(Enumerable.Range(1, history.Count).Select(i => (long)i), history.Select(e => e.EventId));
        Assert.DoesNotContain(history, e => e.WorkflowExecutionSignaledEventAttributes?.SignalName == "lost");
    }

    [Fact]
    public async Task Signal_just_under_the_payload_limit_is_persisted()
    {
        // Fable: payload sınırı journal düğümü sınırına eşitken sınırın hemen altındaki bir signal hiç yazılamıyordu.
        var engine = NewEngine();
        var run = await engine.StartAsync(Request(), Ct);
        var flow = new FlowRef(Realm, "order-1", run.RunId);
        int limit = FlowMachineLimits.Default.MaxPayloadBytes;
        var payload = new Payloads();
        payload.Payloads_.Add(new Payload { Data = ByteString.CopyFrom(new byte[limit - 64]) });
        var header = new Header();
        header.Fields.Add("big", new Payload { Data = ByteString.CopyFrom(new byte[limit - 64]) });

        Assert.Equal(FlowCallStatus.Ok, (await engine.UpdateAsync(flow, (m, now) => m.Signal("big", payload, header, "c", "r1", now), Ct)).Status);

        var history = await HistoryAsync(NewEngine(), flow);
        Assert.Contains(history, e => e.WorkflowExecutionSignaledEventAttributes?.SignalName == "big");
    }

    [Fact]
    public async Task Large_buffered_flush_is_split_into_several_journal_nodes()
    {
        var engine = NewEngine(new FlowEngineOptions { MaxEventBatchBytes = 400 });
        var run = await engine.StartAsync(Request(), Ct);
        var flow = new FlowRef(Realm, "order-1", run.RunId);
        long started = await StartTurnAsync(engine, flow);
        var payload = new Payloads();
        payload.Payloads_.Add(new Payload { Data = ByteString.CopyFrom(new byte[150]) });
        for (int i = 0; i < 6; i++)
        {
            Assert.Equal(FlowCallStatus.Ok, (await engine.UpdateAsync(flow, (m, now) => m.Signal($"s{i}", payload, null, "c", $"r{i}", now), Ct)).Status);
        }

        Assert.Equal(FlowCallStatus.Ok, (await engine.UpdateAsync(flow, (m, now) => m.CompleteTurn(started, new TurnCompletion([], "worker"), now), Ct)).Status);

        var history = await HistoryAsync(NewEngine(), flow);
        Assert.Equal(6, history.Count(e => e.EventType == EventType.WorkflowExecutionSignaled));
        Assert.Equal(Enumerable.Range(1, history.Count).Select(i => (long)i), history.Select(e => e.EventId));
    }

    [Fact]
    public async Task A_poisoned_alarm_is_parked_instead_of_blocking_the_cell()
    {
        // Fable: tek bir işlenemeyen alarm bütün cell'in alarm kuyruğunu durdurmamalı.
        var engine = NewEngine();
        await engine.StartAsync(Request("a", "r-a") with { RunTimeout = TimeSpan.FromMinutes(1) }, Ct);
        await engine.StartAsync(Request("b", "r-b") with { RunTimeout = TimeSpan.FromMinutes(2) }, Ct);

        var handler = new PoisonedHandler(new FlowAlarmHandler(engine), poisonFlowId: "a");
        var events = new ParkRecorder();
        var alarms = new AlarmProcessor(_cell, _queue, handler, new QueueProcessorOptions
        {
            CompleteDelay = TimeSpan.Zero, // sahte saat: silme hemen (kuyruğun boşalması bekleniyor)
            Time = _time, IdleDelay = TimeSpan.FromMilliseconds(20), ErrorDelay = TimeSpan.Zero, MaxTaskAttempts = 3, MinParkAge = TimeSpan.Zero,
            Events = events,
        });
        _time.Advance(TimeSpan.FromMinutes(3));
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var loop = alarms.RunAsync(stop.Token);

        var deadline = DateTime.UtcNow.AddSeconds(10);
        while (await QueueLengthAsync(CellQueueKind.Alarm) > 0 && DateTime.UtcNow < deadline)
        {
            await Task.Delay(20, Ct);
            alarms.Notify();
        }
        await stop.CancelAsync();
        await loop;

        Assert.Equal(1, events.Parked);
        Assert.True(events.Failures > 0);
        var current = await _flows.GetCurrentAsync(Cell, Realm, "b", Ct);
        Assert.Equal((int)WorkflowExecutionStatus.TimedOut, current!.ExecutionStatus); // zehirlinin arkasındaki alarm işlendi
    }

    private sealed class ParkRecorder : INodeEvents
    {
        private int _parked;
        private int _failures;

        public int Parked => Volatile.Read(ref _parked);
        public int Failures => Volatile.Read(ref _failures);

        public void CellAcquired(CellId cell, Epoch epoch)
        {
        }

        public void CellLost(CellId cell, Epoch epoch)
        {
        }

        public void CellAcquireFailed(CellId cell, Exception error)
        {
        }

        public void LeaseRenewalFailed(CellId cell, Epoch epoch, Exception? error)
        {
        }

        public void QueueProcessorFailed(CellId cell, CellQueueKind kind, int consecutiveFailures, Exception error) => Interlocked.Increment(ref _failures);

        public void TaskParked(CellId cell, CellQueueKind kind, QueueKey key, Exception error) => Interlocked.Increment(ref _parked);

        public int PrepareFailures => Volatile.Read(ref _prepareFailures);

        private int _prepareFailures;

        public void QueuePrepareFailed(CellId cell, CellQueueKind kind, Exception error) => Interlocked.Increment(ref _prepareFailures);

        public void MembershipChanged(string nodeId, IReadOnlyList<string> members)
        {
        }

        public void MembershipFailed(string nodeId, Exception error)
        {
        }
    }

    private sealed class PoisonedHandler(FlowAlarmHandler inner, string poisonFlowId) : IAlarmHandler
    {
        public ValueTask<bool> HandleAsync(AlarmRecord record, CancellationToken ct) =>
            record.FlowId == poisonFlowId ? throw new InvalidOperationException("poison") : inner.HandleAsync(record, ct);
    }

    private sealed class RecordingSink : IDispatchSink
    {
        private readonly List<DispatchRecord> _records = [];
        private readonly Lock _lock = new();

        public int Count
        {
            get
            {
                lock (_lock)
                {
                    return _records.Count;
                }
            }
        }

        public IReadOnlyList<DispatchRecord> Records
        {
            get
            {
                lock (_lock)
                {
                    return [.. _records];
                }
            }
        }

        public ValueTask DispatchAsync(DispatchRecord record, CancellationToken ct)
        {
            lock (_lock)
            {
                _records.Add(record);
            }
            return ValueTask.CompletedTask;
        }
    }

    [Fact]
    public async Task Catalog_page_writes_each_run_once_in_a_single_batch()
    {
        var engine = NewEngine();
        var first = await engine.StartAsync(Request("order-1", "r1"), Ct);
        await engine.StartAsync(Request("order-2", "r2"), Ct);
        await engine.StartAsync(Request("order-3", "r3"), Ct);
        var flow = new FlowRef(Realm, "order-1", first.RunId);
        await engine.UpdateAsync(flow, (m, now) => m.Terminate("bitti", null, "test", now), Ct); // aynı run'ın ikinci task'ı
        Assert.True(await QueueLengthAsync(CellQueueKind.Catalog) >= 4);

        var catalog = new CountingCatalogStore(new SqliteCatalogStore(_db));
        await DrainCatalogAsync(engine, catalog);

        Assert.Equal(1, catalog.Batches); // sayfa tek commit'te
        Assert.Equal(3, catalog.BatchedRows); // run başına bir satır (başlangıç ve kapanış birleşti)
        Assert.Equal(0, catalog.Singles); // task başına yol tekrar yazmadı
        Assert.Equal(3, (await catalog.CountAsync(new CatalogCountRequest(Realm), Ct)).Count);
    }

    [Fact]
    public async Task Catalog_checks_the_closed_runs_of_a_page_with_one_query()
    {
        var store = new CountingFlowStore(_flows);
        var engine = new FlowEngine(_cell, store, _journal, new FlowEngineOptions { Time = _time });
        for (int i = 0; i < 3; i++)
        {
            var run = await engine.StartAsync(Request($"order-{i}", $"r{i}"), Ct);
            if (i < 2)
            {
                await engine.UpdateAsync(new FlowRef(Realm, $"order-{i}", run.RunId), (m, now) => m.Terminate("bitti", null, "test", now), Ct);
            }
        }

        var catalog = new CountingCatalogStore(new SqliteCatalogStore(_db));
        await DrainCatalogAsync(engine, catalog);

        Assert.Equal([2], store.Finds); // kapanmış iki run tek sorguda, görev başına yeniden sorulmadan; çalışan run sorulmaz
        Assert.Equal(0, store.TotalLoads);
        Assert.Equal(3, (await catalog.CountAsync(new CatalogCountRequest(Realm), Ct)).Count);
    }

    [Fact]
    public async Task Catalog_deletes_the_row_of_a_run_deleted_before_the_check()
    {
        var store = new CountingFlowStore(_flows);
        var engine = new FlowEngine(_cell, store, _journal, new FlowEngineOptions { Time = _time });
        foreach (string id in new[] { "order-1", "order-2" })
        {
            var run = await engine.StartAsync(Request(id, id), Ct);
            await engine.UpdateAsync(new FlowRef(Realm, id, run.RunId), (m, now) => m.Terminate("bitti", null, "test", now), Ct);
        }
        // Bu düğüm fark etmeden run silinir (kirayı devralan sahip): yazılmış satır geri gelmemeli.
        bool deleted = false;
        store.BeforeFind = async () =>
        {
            if (!deleted)
            {
                deleted = true;
                await using var conn = await _db.OpenAsync(Ct);
                await using var delete = conn.CreateCommand();
                delete.CommandText = "DELETE FROM flow_run WHERE flow_id = 'order-1'";
                await delete.ExecuteNonQueryAsync(Ct);
            }
        };

        var catalog = new CountingCatalogStore(new SqliteCatalogStore(_db));
        await DrainCatalogAsync(engine, catalog);

        Assert.True(deleted);
        Assert.Equal(1, (await catalog.CountAsync(new CatalogCountRequest(Realm), Ct)).Count);
    }

    [Fact]
    public async Task Catalog_checks_runs_one_by_one_when_the_page_check_fails()
    {
        var store = new CountingFlowStore(_flows);
        var engine = new FlowEngine(_cell, store, _journal, new FlowEngineOptions { Time = _time });
        foreach (string id in new[] { "order-1", "order-2" })
        {
            var run = await engine.StartAsync(Request(id, id), Ct);
            await engine.UpdateAsync(new FlowRef(Realm, id, run.RunId), (m, now) => m.Terminate("bitti", null, "test", now), Ct);
        }
        int calls = 0;
        store.BeforeFind = () => calls++ == 0 ? Task.FromException(new IOException("denetim başarısız")) : Task.CompletedTask;

        var catalog = new CountingCatalogStore(new SqliteCatalogStore(_db));
        await DrainCatalogAsync(engine, catalog);

        Assert.Equal([2, 1, 1], store.Finds);
        Assert.Equal(2, (await catalog.CountAsync(new CatalogCountRequest(Realm), Ct)).Count);
    }

    [Fact]
    public async Task Starting_a_run_known_to_be_absent_still_notices_one_that_appeared()
    {
        var store = new CountingFlowStore(_flows);
        var engine = new FlowEngine(_cell, store, _journal, new FlowEngineOptions { Time = _time });
        var first = await engine.StartAbsentAsync(Request("order-1", "r1"), Ct);
        Assert.Equal(FlowCallStatus.Ok, first.Status);
        Assert.Equal(0, store.CurrentReads);

        var repeat = await engine.StartAbsentAsync(Request("order-1", "r1"), Ct); // aynı istek
        Assert.Equal((FlowCallStatus.Ok, first.RunId), (repeat.Status, repeat.RunId));
        var other = await engine.StartAbsentAsync(Request("order-1", "r2"), Ct);
        Assert.Equal((FlowCallStatus.AlreadyRunning, first.RunId), (other.Status, other.RunId));
    }

    [Fact]
    public async Task Catalog_falls_back_to_single_writes_when_the_batch_fails()
    {
        var engine = NewEngine();
        var first = await engine.StartAsync(Request("order-1", "r1"), Ct);
        await engine.StartAsync(Request("order-2", "r2"), Ct);
        await engine.UpdateAsync(new FlowRef(Realm, "order-1", first.RunId), (m, now) => m.Terminate("bitti", null, "test", now), Ct);

        var catalog = new CountingCatalogStore(new SqliteCatalogStore(_db)) { FailBatches = true };
        var events = new ParkRecorder();
        await DrainCatalogAsync(engine, catalog, events);

        Assert.Equal(1, catalog.Batches);
        Assert.Equal(1, events.PrepareFailures); // toplu yazı hatası sessiz kalmaz
        Assert.Equal(2, catalog.Singles); // her run bir kez; aynı run'ın ikinci task'ı aynı sürümü yeniden yazmaz
        Assert.Equal(2, (await catalog.CountAsync(new CatalogCountRequest(Realm), Ct)).Count);
    }

    [Fact]
    public async Task Catalog_linger_delays_only_notified_reads()
    {
        var engine = NewEngine();
        var catalog = new CountingCatalogStore(new SqliteCatalogStore(_db));
        var processor = new CatalogProcessor(_cell, _queue, new FlowCatalogHandler(engine, catalog, new Core.Visibility.SearchAttributeRegistry(catalog, _time)),
            new QueueProcessorOptions { Time = _time, IdleDelay = TimeSpan.FromHours(2), CompleteDelay = TimeSpan.Zero, CatalogLinger = TimeSpan.FromSeconds(1) });
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var loop = Task.Run(() => processor.RunAsync(stop.Token), Ct);
        await WaitUntilAsync(() => Reads(QueueReadReason.Forced) >= 1); // ilk tur zorunlu: beklemez

        await engine.StartAsync(Request("order-1", "r1"), Ct);
        processor.Notify();
        await Task.Delay(100, Ct);
        Assert.Equal(0, Reads(QueueReadReason.Notified)); // bekleme sürüyor
        Assert.Equal(0, catalog.Batches + catalog.Singles);

        _time.Advance(TimeSpan.FromSeconds(1));
        await WaitUntilAsync(async () => await QueueLengthAsync(CellQueueKind.Catalog) == 0);
        Assert.Equal(1, Reads(QueueReadReason.Notified));
        Assert.Equal(1, (await catalog.CountAsync(new CatalogCountRequest(Realm), Ct)).Count);

        await stop.CancelAsync();
        await loop;

        long Reads(QueueReadReason reason) => _cell.Counters.QueueReads.Read()
            .Where(r => r.Kind == CellQueueKind.Catalog && r.Reason == reason).Sum(r => r.Reads);
    }

    [Fact]
    public async Task A_corrupt_catalog_task_does_not_make_a_later_page_reuse_an_earlier_read()
    {
        // Önceki sayfada yazılan bir run'ın yeni sürümü, aynı sayfadaki çözülemeyen bir kayıt yüzünden eski okunmuş satırla
        // "zaten yazıldı" sayılmamalı (kapanmış run sonsuza dek Running görünürdü).
        var engine = NewEngine();
        var catalog = new CountingCatalogStore(new SqliteCatalogStore(_db));
        var processor = new CatalogProcessor(_cell, _queue, new FlowCatalogHandler(engine, catalog, new Core.Visibility.SearchAttributeRegistry(catalog, _time)),
            new QueueProcessorOptions { Time = _time, IdleDelay = TimeSpan.FromHours(2), CompleteDelay = TimeSpan.Zero });
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var loop = Task.Run(() => processor.RunAsync(stop.Token), Ct);

        var run = await engine.StartAsync(Request("order-1", "r1"), Ct);
        processor.Notify();
        await WaitUntilAsync(() => catalog.Batches == 1);

        await engine.UpdateAsync(new FlowRef(Realm, "order-1", run.RunId), (m, now) => m.Terminate("bitti", null, "test", now), Ct);
        var ticket = (await _cell.BeginWriteAsync(1, Ct))!.Value;
        var corrupt = new QueuedTask(CellQueueKind.Catalog, new QueueKey(0, ticket.Start), new Blob(new byte[] { 0xff, 0xff, 0xff }, new BlobFormat(BlobFormat.Protobuf, 1)));
        Assert.Equal(FlowWriteOutcome.Committed, await _flows.EnqueueAsync(Cell, ticket.Epoch, [corrupt], Ct));
        await _cell.CompleteWriteAsync(ticket, outcomeKnown: true);
        _cell.NoteQueued([corrupt]);
        processor.Notify();

        await WaitUntilAsync(() => catalog.Closed(run.RunId)); // kapanış sürümü yazıldı
        await stop.CancelAsync();
        await loop;
    }

    private async Task DrainCatalogAsync(FlowEngine engine, ICatalogStore catalog, INodeEvents? events = null)
    {
        var processor = new CatalogProcessor(_cell, _queue, new FlowCatalogHandler(engine, catalog, new Core.Visibility.SearchAttributeRegistry(catalog, _time)),
            new QueueProcessorOptions { Time = _time, IdleDelay = TimeSpan.FromHours(2), CompleteDelay = TimeSpan.Zero, Events = events ?? NullNodeEvents.Instance });
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var loop = Task.Run(() => processor.RunAsync(stop.Token), Ct);
        await WaitUntilAsync(async () => await QueueLengthAsync(CellQueueKind.Catalog) == 0);
        await stop.CancelAsync();
        await loop;
    }

    /// <summary>Toplu ve tekil görünürlük yazılarını sayan sarmalayıcı; istenirse toplu yazı başarısız olur.</summary>
    private sealed class CountingCatalogStore(ICatalogStore inner) : ICatalogStore
    {
        public int Batches;
        public int BatchedRows;
        public int Singles;

        private readonly System.Collections.Concurrent.ConcurrentDictionary<Guid, bool> _closed = new();

        public bool FailBatches { get; init; }

        /// <summary>Run'ın kapanmış sürümü yazıldı mı.</summary>
        public bool Closed(Guid run) => _closed.TryGetValue(run, out bool closed) && closed;

        public ValueTask UpsertAsync(CatalogEntry entry, CancellationToken ct)
        {
            Interlocked.Increment(ref Singles);
            _closed[entry.RunId] = entry.CloseTime is not null;
            return inner.UpsertAsync(entry, ct);
        }

        public ValueTask UpsertManyAsync(IReadOnlyList<CatalogEntry> entries, CancellationToken ct)
        {
            Interlocked.Increment(ref Batches);
            Interlocked.Add(ref BatchedRows, entries.Count);
            if (FailBatches)
            {
                return ValueTask.FromException(new IOException("toplu yazı başarısız"));
            }
            foreach (var entry in entries)
            {
                _closed[entry.RunId] = entry.CloseTime is not null;
            }
            return inner.UpsertManyAsync(entries, ct);
        }

        public ValueTask DeleteExecutionAsync(RealmId realm, Guid runId, CancellationToken ct) => inner.DeleteExecutionAsync(realm, runId, ct);
        public ValueTask<CatalogPage> ListAsync(CatalogListRequest request, CancellationToken ct) => inner.ListAsync(request, ct);
        public ValueTask<CatalogCount> CountAsync(CatalogCountRequest request, CancellationToken ct) => inner.CountAsync(request, ct);
        public ValueTask<IReadOnlyList<SearchAttributeAlias>> ListSearchAttributesAsync(RealmId realm, CancellationToken ct) => inner.ListSearchAttributesAsync(realm, ct);
        public ValueTask<bool> AddSearchAttributesAsync(RealmId realm, IReadOnlyList<SearchAttributeAlias> aliases, CancellationToken ct) => inner.AddSearchAttributesAsync(realm, aliases, ct);
        public ValueTask RemoveSearchAttributesAsync(RealmId realm, IReadOnlyCollection<string> names, CancellationToken ct) => inner.RemoveSearchAttributesAsync(realm, names, ct);
        public ValueTask<IReadOnlyList<SearchAttributeScrub>> ListSearchAttributeScrubsAsync(CancellationToken ct) => inner.ListSearchAttributeScrubsAsync(ct);
        public ValueTask<int> ScrubSearchAttributeColumnAsync(RealmId realm, string column, int limit, TimeSpan settle, CancellationToken ct) => inner.ScrubSearchAttributeColumnAsync(realm, column, limit, settle, ct);
        public ValueTask<IReadOnlyList<NamespaceRecord>> ListNamespacesAsync(CancellationToken ct) => inner.ListNamespacesAsync(ct);
        public ValueTask<bool> InsertNamespaceAsync(NamespaceRecord record, CancellationToken ct) => inner.InsertNamespaceAsync(record, ct);
        public ValueTask<bool> UpdateNamespaceAsync(NamespaceRecord record, long expectedVersion, CancellationToken ct) => inner.UpdateNamespaceAsync(record, expectedVersion, ct);
        public ValueTask MarkCellPurgedAsync(RealmId realm, CellId cell, CancellationToken ct) => inner.MarkCellPurgedAsync(realm, cell, ct);
        public ValueTask<int> CountPurgedCellsAsync(RealmId realm, CancellationToken ct) => inner.CountPurgedCellsAsync(realm, ct);
        public ValueTask<int> DeleteRealmVisibilityAsync(RealmId realm, int limit, CancellationToken ct) => inner.DeleteRealmVisibilityAsync(realm, limit, ct);
    }

}
