using Microsoft.Extensions.Time.Testing;
using Seyir.Core;
using Seyir.Core.Cells;
using Seyir.Core.Flows;
using Seyir.Core.Lanes;
using Seyir.Core.Ports;
using Seyir.Core.Queues;
using Seyir.Core.Realms;
using Seyir.Features.Node;
using Seyir.Persistence;
using Seyir.Persistence.Sqlite;
using Seyir.Protocol.Persistence;

namespace Seyir.Engine.Tests;

/// <summary>Silinen namespace temizliği: iki düğüm, iki cell, gerçek SQLite store'ları.</summary>
public sealed class NamespacePurgerTests : IAsyncLifetime
{
    private readonly FakeTimeProvider _time = new(new DateTimeOffset(2026, 12, 1, 9, 0, 0, TimeSpan.Zero));
    private SqliteDatabase _db = null!;
    private SqliteCatalogStore _catalog = null!;
    private SqliteFlowStore _flows = null!;
    private readonly List<CellContext> _cells = [];
    private readonly List<LaneRegistry> _lanes = [];

    public async ValueTask InitializeAsync()
    {
        _db = new SqliteDatabase($"Data Source=purger-{Guid.NewGuid():N};Mode=Memory;Cache=Shared");
        await using (var conn = await _db.OpenAsync(Ct))
        await using (var session = new SqliteSchemaSession(conn))
        {
            var runner = new MigrationRunner(SqliteSchema.Steps, TimeProvider.System);
            await runner.MigrateAsync(session, runner.LatestVersion, contractGateOpen: true, Ct);
        }
        _catalog = new SqliteCatalogStore(_db);
        _flows = new SqliteFlowStore(_db);
    }

    public async ValueTask DisposeAsync()
    {
        foreach (var cell in _cells)
        {
            await cell.DisposeAsync();
        }
        foreach (var lanes in _lanes)
        {
            lanes.Dispose();
        }
        await _db.DisposeAsync();
    }

    [Fact]
    public async Task Each_node_purges_its_cells_failures_stay_isolated_and_the_last_cell_finishes_after_the_grace()
    {
        var registry = new NamespaceRegistry(_catalog, _time);
        var good = await registry.RegisterAsync("good", "", "", null, new Dictionary<string, string>(), Ct);
        var bad = await registry.RegisterAsync("bad", "", "", null, new Dictionary<string, string>(), Ct);
        var failing = new FailingFlowStore(_flows, bad.Id);
        var cell1 = await EngineAsync(1, failing);
        var cell2 = await EngineAsync(2, failing);
        var goodRun1 = await cell1.StartAsync(Request(good.Id, "g-1"), Ct);
        var goodRun2 = await cell2.StartAsync(Request(good.Id, "g-2"), Ct);
        await cell1.StartAsync(Request(bad.Id, "b-1"), Ct);

        await registry.DeleteAsync("bad", null, Ct);
        var deleted = await registry.DeleteAsync("good", null, Ct);
        var events = new Recorder();
        var nodeA = Purger("a", registry, [cell1], events);
        var nodeB = Purger("b", registry, [cell2], events);

        // A: kendi cell'i biter; "bad"in hatası "good"u durdurmaz. Bekleme dolmadığından son adım yok.
        await nodeA.TickAsync(Ct);
        Assert.Null(await _flows.GetAsync(cell1.Cell, new FlowRef(good.Id, "g-1", goodRun1.RunId), Ct));
        Assert.NotNull(await _flows.GetAsync(cell2.Cell, new FlowRef(good.Id, "g-2", goodRun2.RunId), Ct));
        Assert.Equal(1, events.Failures);
        Assert.Equal(1, await _catalog.CountPurgedCellsAsync(good.Id, Ct));

        // B: bekleme dolunca kendi cell'ini bitirir; son adımı yalnızca 1. cell'in sahibi (A) yapar.
        _time.Advance(registry.DeleteGrace);
        await nodeB.TickAsync(Ct);
        Assert.Null(await _flows.GetAsync(cell2.Cell, new FlowRef(good.Id, "g-2", goodRun2.RunId), Ct));
        Assert.Empty(events.Purged);
        Assert.Equal(2, await _catalog.CountPurgedCellsAsync(good.Id, Ct));

        // A: namespace temizlendi diye işaretlenir; ilerleme kayıtları silinir. "bad" yine başarısız.
        await nodeA.TickAsync(Ct);
        Assert.Equal([deleted.Name], events.Purged);
        Assert.Equal(0, await _catalog.CountPurgedCellsAsync(good.Id, Ct));
        Assert.Equal([bad.Id], (await registry.PendingDeletionsAsync(Ct)).Select(r => r.Id));
        Assert.Equal(2, events.Failures);

        // "bad": hata geçince sonraki turda biter.
        failing.Fail = false;
        await nodeA.TickAsync(Ct);
        Assert.Empty(await registry.PendingDeletionsAsync(Ct));
        Assert.Equal(2, events.Failures);
    }

    private async Task<FlowEngine> EngineAsync(int cell, IFlowStore flows)
    {
        var context = (await CellContext.AcquireAsync(new CellId(cell), new SqliteCellLeaseStore(_db), () => FlowCodec.Encode(new CellState()), null, Ct))!;
        _cells.Add(context);
        return new FlowEngine(context, flows, new SqliteJournalStore(_db), new FlowEngineOptions { Time = _time });
    }

    private NamespacePurger Purger(string node, NamespaceRegistry registry, IReadOnlyList<FlowEngine> engines, Recorder events)
    {
        var store = new SqliteLaneStore(_db);
        var lanes = new LaneRegistry(store, new NoStarter());
        _lanes.Add(lanes);
        return new NamespacePurger(node, registry, _catalog, store, lanes, () => engines,
            cellCount: 2, TimeSpan.FromSeconds(5), _time, events);
    }

    private static FlowStartRequest Request(RealmId realm, string flowId) =>
        new(realm, flowId, $"req-{flowId}", "OrderFlow", "orders", Input: null, RunTimeout: null, TurnTimeout: TimeSpan.FromSeconds(10), Identity: "client");

    private sealed class FailingFlowStore(IFlowStore inner, RealmId failing) : IFlowStore
    {
        public bool Fail { get; set; } = true;

        public ValueTask<CreateFlowResult> CreateAsync(CreateFlowRequest request, CancellationToken ct) => inner.CreateAsync(request, ct);

        public ValueTask<FlowWriteOutcome> UpdateAsync(UpdateFlowRequest request, CancellationToken ct) => inner.UpdateAsync(request, ct);

        public ValueTask<FlowRecord?> GetAsync(CellId cell, FlowRef flow, CancellationToken ct) => inner.GetAsync(cell, flow, ct);

        public ValueTask<IReadOnlyList<FlowRef>> FindStoredAsync(CellId cell, IReadOnlyCollection<FlowRef> flows, CancellationToken ct) =>
            inner.FindStoredAsync(cell, flows, ct);
        public ValueTask<CurrentRun?> GetCurrentAsync(CellId cell, RealmId realm, string flowId, CancellationToken ct) =>
            inner.GetCurrentAsync(cell, realm, flowId, ct);

        public ValueTask<IReadOnlyList<FlowRunSummary>> ListRunsAsync(CellId cell, FlowRef? after, int limit, CancellationToken ct) =>
            inner.ListRunsAsync(cell, after, limit, ct);

        public ValueTask<FlowWriteOutcome> DeleteRunAsync(DeleteRunRequest request, CancellationToken ct) => inner.DeleteRunAsync(request, ct);

        public ValueTask<int> DeleteJournalTreeAsync(CellId cell, Guid tree, int limit, CancellationToken ct) =>
            inner.DeleteJournalTreeAsync(cell, tree, limit, ct);

        public ValueTask<FlowWriteOutcome> EnqueueAsync(CellId cell, Epoch epoch, IReadOnlyList<QueuedTask> tasks, CancellationToken ct) =>
            inner.EnqueueAsync(cell, epoch, tasks, ct);

        public ValueTask<JournalTreeScan> ScanOrphanJournalTreesAsync(CellId cell, Guid? after, long writtenBeforeTxn, int limit, CancellationToken ct) =>
            inner.ScanOrphanJournalTreesAsync(cell, after, writtenBeforeTxn, limit, ct);

        public ValueTask<(FlowWriteOutcome Outcome, int Deleted)> DeleteRealmRunsAsync(DeleteRealmRunsRequest request, CancellationToken ct) =>
            Fail && request.Realm == failing && request.Cell == new CellId(1)
                ? throw new InvalidOperationException("disk dolu")
                : inner.DeleteRealmRunsAsync(request, ct);
    }

    private sealed class NoStarter : ITaskStarter
    {
        public ValueTask<StartedTask?> TryStartAsync(DispatchRecord record, PollRequest poll, CancellationToken ct) => ValueTask.FromResult<StartedTask?>(null);
    }

    private sealed class Recorder : INodeEvents
    {
        public int Failures { get; private set; }

        public List<string> Purged { get; } = [];

        public void NamespacePurgeFailed(string nodeId, Exception error) => Failures++;

        public void NamespacePurged(string name) => Purged.Add(name);

        public void CellAcquired(CellId cell, Epoch epoch)
        {
        }

        public void CellLost(CellId cell, Epoch epoch)
        {
        }

        public void LeaseRenewalFailed(CellId cell, Epoch epoch, Exception? error)
        {
        }

        public void CellAcquireFailed(CellId cell, Exception error)
        {
        }

        public void QueueProcessorFailed(CellId cell, CellQueueKind kind, int consecutiveFailures, Exception error)
        {
        }

        public void TaskParked(CellId cell, CellQueueKind kind, QueueKey key, Exception error)
        {
        }

        public void MembershipChanged(string nodeId, IReadOnlyList<string> members)
        {
        }

        public void MembershipFailed(string nodeId, Exception error)
        {
        }
    }
}
