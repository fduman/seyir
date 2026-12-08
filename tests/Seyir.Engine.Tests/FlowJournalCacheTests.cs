using Microsoft.Extensions.Time.Testing;
using Seyir.Core;
using Seyir.Core.Cells;
using Seyir.Core.Flows;
using Seyir.Core.Ports;
using Seyir.Persistence;
using Seyir.Persistence.Sqlite;
using Seyir.Protocol.Persistence;
using Temporalio.Api.Command.V1;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.History.V1;

namespace Seyir.Engine.Tests;

/// <summary>
/// Flow önbelleğindeki journal: poll yolu workflow task'ın history'sini journal'ı okumadan verir; verdiği olaylar kayıttan
/// okunanlarla (soğuk motor) birebir aynı olmalı ve run'ın zincir ucunu karşılamadığında journal'a düşülmeli.
/// </summary>
public sealed class FlowJournalCacheTests : IAsyncLifetime
{
    private static readonly CellId Cell = new(1);
    private static readonly RealmId Realm = new(Guid.Parse("7b2e4c10-5d3f-4a8e-9b61-0c2d3e4f5a6b"));

    private readonly FakeTimeProvider _time = new(new DateTimeOffset(2026, 12, 8, 9, 0, 0, TimeSpan.Zero));
    private SqliteDatabase _db = null!;
    private SqliteFlowStore _flows = null!;
    private CountingJournalStore _journal = null!;
    private CellContext _cell = null!;

    public async ValueTask InitializeAsync()
    {
        _db = new SqliteDatabase($"Data Source=journal-cache-{Guid.NewGuid():N};Mode=Memory;Cache=Shared");
        await using (var conn = await _db.OpenAsync(Ct))
        await using (var session = new SqliteSchemaSession(conn))
        {
            var runner = new MigrationRunner(SqliteSchema.Steps, TimeProvider.System);
            await runner.MigrateAsync(session, runner.LatestVersion, contractGateOpen: true, Ct);
        }
        _flows = new SqliteFlowStore(_db);
        _journal = new CountingJournalStore(new SqliteJournalStore(_db));
        _cell = (await CellContext.AcquireAsync(Cell, new SqliteCellLeaseStore(_db), () => FlowCodec.Encode(new CellState()), null, Ct))!;
    }

    public async ValueTask DisposeAsync()
    {
        await _cell.DisposeAsync();
        await _db.DisposeAsync();
    }

    private FlowEngine NewEngine(FlowEngineOptions? options = null, IFlowStore? flows = null) =>
        new(_cell, flows ?? _flows, _journal, (options ?? new FlowEngineOptions()) with { Time = _time });

    private static FlowStartRequest Request(string flowId = "order-1", string requestId = "req-1") =>
        new(Realm, flowId, requestId, "OrderFlow", "orders", Input: null, RunTimeout: null, TurnTimeout: TimeSpan.FromSeconds(10), Identity: "client");

    private static async Task<long> StartTurnAsync(FlowEngine engine, FlowRef flow, string requestId)
    {
        long scheduled = await engine.ReadAsync(flow, m => m.Info.Turn.ScheduledEventId, Ct);
        var result = await engine.UpdateAsync(flow, (m, now) => m.RecordTurnStarted(scheduled, requestId, "worker", now), Ct);
        Assert.Equal(FlowCallStatus.Ok, result.Status);
        return await engine.ReadAsync(flow, m => m.Info.Turn.StartedEventId, Ct);
    }

    /// <summary>Birden çok düğümlü bir run: turn sırasında gelen signal'ler turn bitince küçük düğümlere bölünerek yazılır.</summary>
    private static async Task<FlowRef> MultiNodeRunAsync(FlowEngine engine, string flowId = "order-1")
    {
        var flow = new FlowRef(Realm, flowId, (await engine.StartAsync(Request(flowId, $"req-{flowId}"), Ct)).RunId);
        long started = await StartTurnAsync(engine, flow, "poll-1");
        var payload = new Temporalio.Api.Common.V1.Payloads();
        payload.Payloads_.Add(new Temporalio.Api.Common.V1.Payload { Data = Google.Protobuf.ByteString.CopyFrom(new byte[150]) });
        for (int i = 0; i < 5; i++)
        {
            Assert.Equal(FlowCallStatus.Ok, (await engine.UpdateAsync(flow, (m, now) => m.Signal($"s{i}", payload, null, "c", $"r{i}", now), Ct)).Status);
        }
        Assert.Equal(FlowCallStatus.Ok, (await engine.UpdateAsync(flow, (m, now) => m.CompleteTurn(started, new TurnCompletion([], "worker"), now), Ct)).Status);
        await StartTurnAsync(engine, flow, "poll-2");
        return flow;
    }

    private static async Task<List<HistoryPage>> ReadAllPagesAsync(FlowEngine engine, FlowRef flow, int size, long bound)
    {
        var pages = new List<HistoryPage>();
        long? from = 1, txn = null;
        while (from is { } f)
        {
            var page = (await engine.ReadHistoryPageAsync(flow, f, txn, size, Ct, bound))!;
            pages.Add(page);
            (from, txn) = (page.Next, page.NextTxn);
        }
        return pages;
    }

    private static void AssertSamePages(List<HistoryPage> expected, List<HistoryPage> actual)
    {
        Assert.Equal(expected.Count, actual.Count);
        for (int i = 0; i < expected.Count; i++)
        {
            Assert.Equal(expected[i].Events, actual[i].Events);
            Assert.Equal(expected[i].Next, actual[i].Next);
            Assert.Equal(expected[i].NextTxn, actual[i].NextTxn);
            Assert.Equal(expected[i].Resume, actual[i].Resume);
            Assert.Equal(expected[i].ResumeTxn, actual[i].ResumeTxn);
        }
    }

    [Fact]
    public async Task Poll_path_history_comes_from_the_cache_without_reading_the_journal()
    {
        var engine = NewEngine();
        var flow = new FlowRef(Realm, "order-1", (await engine.StartAsync(Request(), Ct)).RunId);
        long started = await StartTurnAsync(engine, flow, "poll-1");

        int before = _journal.Reads;
        var page = (await engine.ReadHistoryPageAsync(flow, 1, null, 1000, Ct, exclusiveMaxEventId: started + 1))!;
        var range = (await engine.ReadHistoryAsync(flow, 1, started + 1, Ct))!;
        Assert.Equal(before, _journal.Reads);

        var cold = NewEngine();
        Assert.Equal((await cold.ReadHistoryPageAsync(flow, 1, null, 1000, Ct, exclusiveMaxEventId: started + 1))!.Events, page.Events);
        Assert.Equal((await cold.ReadHistoryAsync(flow, 1, started + 1, Ct))!, range);
        Assert.True(_journal.Reads > before); // kayıttan kurulan run'ın journal'ı önbellekte değil
        Assert.Equal(new[] { EventType.WorkflowExecutionStarted, EventType.WorkflowTaskScheduled, EventType.WorkflowTaskStarted },
            page.Events.Select(e => e.EventType));
    }

    [Fact]
    public async Task Cached_pages_and_ranges_match_the_journal_for_every_page_size_and_bound()
    {
        var engine = NewEngine(new FlowEngineOptions { MaxEventBatchBytes = 400 });
        var flow = await MultiNodeRunAsync(engine);
        var cold = NewEngine();
        long next = (await cold.ReadAsync(flow, m => m.NextEventId, Ct))!;
        Assert.True(next > 8);

        // Önce kayıttan (soğuk motor): journal okuması düğüm başından başlamayan aralığı reddeder; önbellek de aynısını yapmalı.
        var expectedRanges = new Dictionary<(long, long), IReadOnlyList<HistoryEvent>?>();
        for (long from = 1; from <= next; from++)
        {
            for (long to = from; to <= next + 1; to++)
            {
                try
                {
                    expectedRanges[(from, to)] = (await cold.ReadHistoryAsync(flow, from, to, Ct))!;
                }
                catch (InvalidOperationException)
                {
                    expectedRanges[(from, to)] = null;
                }
            }
        }
        Assert.Contains(expectedRanges.Values, v => v is null);

        int before = _journal.Reads;
        var cachedPages = new Dictionary<(int, long), List<HistoryPage>>();
        foreach (long bound in new[] { long.MaxValue, next, next - 1, next - 2, 4, 3 })
        {
            for (int size = 1; size <= 8; size++)
            {
                cachedPages[(size, bound)] = await ReadAllPagesAsync(engine, flow, size, bound);
            }
        }
        foreach (var ((from, to), expected) in expectedRanges)
        {
            if (expected is not null)
            {
                Assert.Equal(expected, (await engine.ReadHistoryAsync(flow, from, to, Ct))!);
            }
        }
        Assert.Equal(before, _journal.Reads);

        foreach (var ((size, bound), pages) in cachedPages)
        {
            AssertSamePages(await ReadAllPagesAsync(cold, flow, size, bound), pages);
        }
        foreach (var ((from, to), expected) in expectedRanges)
        {
            if (expected is null)
            {
                await Assert.ThrowsAsync<InvalidOperationException>(async () => await engine.ReadHistoryAsync(flow, from, to, Ct));
            }
        }
    }

    [Fact]
    public async Task Invalid_page_starts_are_still_refused()
    {
        var engine = NewEngine(new FlowEngineOptions { MaxEventBatchBytes = 400 });
        var flow = await MultiNodeRunAsync(engine);
        var first = (await engine.ReadHistoryPageAsync(flow, 1, null, 1, Ct))!;
        Assert.NotNull(first.Next);

        await Assert.ThrowsAsync<HistoryPageStartException>(async () => await engine.ReadHistoryPageAsync(flow, first.Next!.Value, 12_345, 10, Ct));
        await Assert.ThrowsAsync<HistoryPageStartException>(async () => await engine.ReadHistoryPageAsync(flow, first.Next!.Value + 1, first.NextTxn, 10, Ct));
        await Assert.ThrowsAsync<HistoryPageStartException>(async () => await engine.ReadHistoryPageAsync(flow, first.Next!.Value, null, 10, Ct));
    }

    [Fact]
    public async Task Runs_over_the_per_run_or_engine_limit_are_read_from_the_journal()
    {
        int n = 0;
        foreach (var options in new[]
        {
            new FlowEngineOptions { MaxCachedJournalBytesPerRun = 0 },
            new FlowEngineOptions { MaxCachedJournalBytes = 1 },
            new FlowEngineOptions { MaxEventBatchBytes = 400, MaxCachedJournalBytesPerRun = 1_000 }, // ilk yazı sığar, sonrası aşar
        })
        {
            var engine = NewEngine(options);
            var flow = await MultiNodeRunAsync(engine, $"order-{++n}");
            int before = _journal.Reads;
            var events = (await engine.ReadHistoryAsync(flow, 1, Ct))!;
            Assert.True(_journal.Reads > before);
            Assert.Equal((await NewEngine().ReadHistoryAsync(flow, 1, Ct))!, events);
        }
    }

    [Fact]
    public async Task Closed_runs_drop_their_cached_journal()
    {
        var engine = NewEngine();
        var flow = new FlowRef(Realm, "order-1", (await engine.StartAsync(Request(), Ct)).RunId);
        Assert.Equal(FlowCallStatus.Ok, (await engine.UpdateAsync(flow, (m, now) => m.Terminate("bitti", null, "test", now), Ct)).Status);

        int before = _journal.Reads;
        var events = (await engine.ReadHistoryAsync(flow, 1, Ct))!;
        Assert.True(_journal.Reads > before);
        Assert.Equal(EventType.WorkflowExecutionTerminated, events[^1].EventType);
    }

    [Fact]
    public async Task Continue_as_new_successor_starts_with_its_own_cached_journal()
    {
        var engine = NewEngine();
        var flow = new FlowRef(Realm, "order-1", (await engine.StartAsync(Request(), Ct)).RunId);
        long started = await StartTurnAsync(engine, flow, "poll-1");
        _time.Advance(TimeSpan.FromSeconds(2)); // ardılın ilk turn'ü beklemesin
        var command = new Command
        {
            CommandType = CommandType.ContinueAsNewWorkflowExecution,
            ContinueAsNewWorkflowExecutionCommandAttributes = new ContinueAsNewWorkflowExecutionCommandAttributes(),
        };
        Assert.Equal(FlowCallStatus.Ok, (await engine.UpdateAsync(flow, (m, now) => m.CompleteTurn(started, new TurnCompletion([command], "worker"), now), Ct)).Status);
        var nextRun = (await _flows.GetCurrentAsync(Cell, Realm, "order-1", Ct))!.RunId;
        var next = new FlowRef(Realm, "order-1", nextRun);

        int before = _journal.Reads;
        var events = (await engine.ReadHistoryAsync(next, 1, Ct))!;
        Assert.Equal(before, _journal.Reads);
        Assert.Equal((await NewEngine().ReadHistoryAsync(next, 1, Ct))!, events);
        Assert.Equal(EventType.WorkflowExecutionStarted, events[0].EventType);
    }

    [Fact]
    public async Task A_write_with_an_unknown_outcome_does_not_leave_a_cached_journal_ahead_of_the_record()
    {
        var failing = new FailingFlowStore(_flows);
        var engine = NewEngine(flows: failing);
        var flow = new FlowRef(Realm, "order-1", (await engine.StartAsync(Request(), Ct)).RunId);

        failing.FailNextUpdate = true;
        await Assert.ThrowsAnyAsync<Exception>(async () =>
            await engine.UpdateAsync(flow, (m, now) => m.Signal("lost", null, null, "c", "1", now), Ct));
        Assert.Equal(FlowCallStatus.Ok, (await engine.UpdateAsync(flow, (m, now) => m.Signal("kept", null, null, "c", "2", now), Ct)).Status);

        var events = (await engine.ReadHistoryAsync(flow, 1, Ct))!;
        Assert.Equal((await NewEngine().ReadHistoryAsync(flow, 1, Ct))!, events);
        Assert.DoesNotContain(events, e => e.WorkflowExecutionSignaledEventAttributes?.SignalName == "lost");
        Assert.Contains(events, e => e.WorkflowExecutionSignaledEventAttributes?.SignalName == "kept");
    }

    [Fact]
    public async Task A_full_journal_read_rebuilds_the_cache_of_a_run_loaded_from_the_record()
    {
        var flow = await MultiNodeRunAsync(NewEngine(new FlowEngineOptions { MaxEventBatchBytes = 400 }));
        var cold = NewEngine();
        long next = (await cold.ReadAsync(flow, m => m.NextEventId, Ct))!;

        int before = _journal.Reads;
        var first = (await cold.ReadHistoryPageAsync(flow, 1, null, 1000, Ct, exclusiveMaxEventId: next))!;
        Assert.True(_journal.Reads > before);
        Assert.True(cold.CachedJournalBytes > 0);

        before = _journal.Reads;
        var again = (await cold.ReadHistoryPageAsync(flow, 1, null, 1000, Ct, exclusiveMaxEventId: next))!;
        var tail = await cold.ReadHistoryAsync(flow, 1, next, Ct);
        Assert.Equal(before, _journal.Reads);
        Assert.Equal(first.Events, again.Events);
        Assert.NotNull(tail);

        // Kısmi okuma (sayfa sona varmıyor) kurmaz.
        var partial = NewEngine();
        _ = await partial.ReadHistoryPageAsync(flow, 1, null, 2, Ct);
        Assert.Equal(0, partial.CachedJournalBytes);
    }

    [Fact]
    public async Task Cached_journal_bytes_return_to_zero_when_runs_close_or_are_evicted()
    {
        var engine = NewEngine(new FlowEngineOptions { MaxCachedFlows = 10 });
        var flows = new List<FlowRef>();
        for (int i = 0; i < 30; i++)
        {
            flows.Add(new FlowRef(Realm, $"f{i}", (await engine.StartAsync(Request($"f{i}", $"req-f{i}"), Ct)).RunId));
            Assert.True(engine.CachedJournalBytes >= 0);
        }
        Assert.True(engine.CachedJournalBytes > 0);
        Assert.True(engine.CachedFlows <= 10); // atılanların journal'ı iade edildi, kalanlar sayılıyor
        foreach (var flow in flows)
        {
            Assert.Equal(FlowCallStatus.Ok, (await engine.UpdateAsync(flow, (m, now) => m.Terminate("bitti", null, "test", now), Ct)).Status);
        }
        Assert.Equal(0, engine.CachedJournalBytes);
    }

    /// <summary>Journal okumalarını sayar.</summary>
    private sealed class CountingJournalStore(IJournalStore inner) : IJournalStore
    {
        private int _reads;

        public int Reads => Volatile.Read(ref _reads);

        public ValueTask AppendAsync(JournalAppend append, CancellationToken ct) => inner.AppendAsync(append, ct);

        public ValueTask<JournalPage> ReadAsync(JournalRead read, CancellationToken ct)
        {
            Interlocked.Increment(ref _reads);
            return inner.ReadAsync(read, ct);
        }
    }

    /// <summary>İstenince bir run güncellemesini yazmadan sonucu belirsiz bırakır (sözleşme dışı hata).</summary>
    private sealed class FailingFlowStore(IFlowStore inner) : IFlowStore
    {
        public bool FailNextUpdate { get; set; }

        public ValueTask<CreateFlowResult> CreateAsync(CreateFlowRequest request, CancellationToken ct) => inner.CreateAsync(request, ct);

        public ValueTask<FlowWriteOutcome> UpdateAsync(UpdateFlowRequest request, CancellationToken ct)
        {
            if (FailNextUpdate)
            {
                FailNextUpdate = false;
                throw new InvalidOperationException("yazı kayboldu");
            }
            return inner.UpdateAsync(request, ct);
        }

        public ValueTask<FlowRecord?> GetAsync(CellId cell, FlowRef flow, CancellationToken ct) => inner.GetAsync(cell, flow, ct);

        public ValueTask<CurrentRun?> GetCurrentAsync(CellId cell, RealmId realm, string flowId, CancellationToken ct) =>
            inner.GetCurrentAsync(cell, realm, flowId, ct);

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
}
