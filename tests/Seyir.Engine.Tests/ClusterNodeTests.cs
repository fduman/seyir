using Seyir.Core;
using Seyir.Core.Flows;
using Seyir.Core.Ports;
using Seyir.Features.Node;
using Seyir.Persistence;
using Seyir.Persistence.Sqlite;

namespace Seyir.Engine.Tests;

/// <summary>
/// İki düğüm aynı veritabanını paylaşır: cell'ler aralarında bölünür, her flow tek düğümde çalışır; düğümlerden
/// biri durunca diğeri bütün cell'leri devralır ve flow'lar kaldığı yerden devam eder.
/// </summary>
public sealed class ClusterNodeTests : IAsyncLifetime
{
    private const int Cells = 8;
    private static readonly RealmId Realm = new(Guid.Parse("5b2d7c8e-1f3a-4b6c-9d0e-7a8b9c0d1e2f"));
    private SqliteDatabase _db = null!;
    private readonly System.Collections.Concurrent.ConcurrentQueue<string> _diagLog = new();
    private string DiagText => string.Join(" | ", _diagLog);

    private sealed class Diag(string node, System.Collections.Concurrent.ConcurrentQueue<string> log) : Seyir.Core.Ports.INodeEvents
    {
        private void Add(string s) => log.Enqueue($"{DateTime.UtcNow:HH:mm:ss.fff} {node} {s}");
        public void CellAcquired(CellId cell, Epoch epoch) => Add($"acq {cell} {epoch}");
        public void CellLost(CellId cell, Epoch epoch) => Add($"lost {cell} {epoch}");
        public void LeaseRenewalFailed(CellId cell, Epoch epoch, Exception? error) => Add($"renewfail {cell} {epoch} {error?.GetType().Name} {error?.Message}");
        public void CellAcquireFailed(CellId cell, Exception error) => Add($"acqfail {cell} {error.GetType().Name} {error.Message}");
        public void QueueProcessorFailed(CellId cell, Seyir.Core.Queues.CellQueueKind kind, int n, Exception error) => Add($"qfail {cell} {kind} {error.Message}");
        public void TaskParked(CellId cell, Seyir.Core.Queues.CellQueueKind kind, Seyir.Core.Queues.QueueKey key, Exception error) => Add($"park {cell}");
        public void MembershipChanged(string nodeId, IReadOnlyList<string> members) => Add($"view {nodeId} [{string.Join(",", members)}]");
        public void MembershipFailed(string nodeId, Exception error) => Add($"mfail {nodeId} {error.GetType().Name} {error.Message}");
    }

    public async ValueTask InitializeAsync()
    {
        _db = new SqliteDatabase($"Data Source=cluster-{Guid.NewGuid():N};Mode=Memory;Cache=Shared");
        await using var conn = await _db.OpenAsync(Ct);
        await using var session = new SqliteSchemaSession(conn);
        var runner = new MigrationRunner(SqliteSchema.Steps, TimeProvider.System);
        await runner.MigrateAsync(session, runner.LatestVersion, contractGateOpen: true, Ct);
    }

    public async ValueTask DisposeAsync() => await _db.DisposeAsync();

    private SeyirNode Node(string id, int cells = Cells, IPeerNodes? peers = null, TimeSpan? lameDuck = null) => new(
        new SqliteCellLeaseStore(_db), new SqliteFlowStore(_db), new SqliteJournalStore(_db), new SqliteCellQueueStore(_db),
        new SqliteLaneStore(_db), new SqliteMembershipStore(_db), new SqliteClusterSettingsStore(_db),
        new SeyirNodeOptions
        {
            NodeId = id,
            Address = $"{id}:7233",
            CellCount = cells,
            HeartbeatInterval = TimeSpan.FromMilliseconds(100),
            MembershipTtl = TimeSpan.FromSeconds(6),
            ShutdownLameDuck = lameDuck ?? TimeSpan.FromSeconds(2),
        }, new Diag(id, _diagLog), peers);

    /// <summary>Yalnızca üyelik dürtülerini kaydeden eş düğüm portu.</summary>
    private sealed class RecordingPeers : IPeerNodes
    {
        public System.Collections.Concurrent.ConcurrentQueue<(string Address, string From)> Refreshes { get; } = new();

        public ValueTask OfferAsync(string address, LaneKey lane, Protocol.Persistence.DispatchRecord record, CancellationToken ct) =>
            throw new Core.Lanes.LaneUnavailableException("test");

        public ValueTask<Core.Lanes.StartedTask?> StartAsync(string address, Protocol.Persistence.DispatchRecord record, Core.Lanes.PollRequest poll, CancellationToken ct) =>
            throw new InvalidOperationException("test");

        public ValueTask<Protocol.Node.DeliverResponse> DeliverAsync(string address, Protocol.Node.Delivery delivery, CancellationToken ct) =>
            throw new RelayUnavailableException("test");

        public ValueTask RefreshMembershipAsync(string address, string fromNodeId, CancellationToken ct)
        {
            Refreshes.Enqueue((address, fromNodeId));
            return ValueTask.CompletedTask;
        }
    }

    [Fact]
    public async Task Hand_off_releases_cells_leaves_and_forwards_during_the_lame_duck()
    {
        var peers = new RecordingPeers();
        using var a = Node("node-a");
        using var b = Node("node-b", peers: peers, lameDuck: TimeSpan.FromSeconds(30));
        await a.StartAsync(Ct);
        // b katıldığında a'nın kaydı görünür olsun: katılma haberi yalnızca o an canlı görülen düğümlere gider.
        await WaitUntilAsync(() => a.HostedCells.Count == Cells, "a alone");
        await b.StartAsync(Ct);
        await WaitUntilAsync(() => SplitsAllCells(a, b), "cell split");
        string flowId = Enumerable.Range(0, 100).Select(i => $"order-{i}")
            .First(id => b.HostedCells.Contains(new Core.Cells.CellRouter(Cells).Route(Realm, id)));
        // Katılınca da haber verir: a, b'ye düşen cell'leri bir sonraki heartbeat'i beklemeden bırakır.
        await WaitUntilAsync(() => !peers.Refreshes.IsEmpty, "join announcement");
        Assert.Equal([("node-a:7233", "node-b")], peers.Refreshes);
        peers.Refreshes.Clear();

        using var handOff = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var task = b.HandOffAsync(handOff.Token);
        await WaitUntilAsync(() => b.HostedCells.Count == 0 && !peers.Refreshes.IsEmpty, "release");

        // Üyelikten çıktı ve diğer düğüme haber verdi; topal ördek süresince bırakılan cell'in isteği yeni sahibe yönlenir.
        Assert.Equal([("node-a:7233", "node-b")], peers.Refreshes);
        Assert.DoesNotContain(await new SqliteMembershipStore(_db).ListLiveAsync(Ct), m => m.NodeId == "node-b");
        Assert.False(task.IsCompleted);
        var notOwned = await Assert.ThrowsAsync<CellNotOwnedException>(() => b.EngineForAsync(Realm, flowId, Ct).AsTask());
        Assert.Equal("node-a:7233", notOwned.OwnerAddress);
        await WaitUntilAsync(() => a.HostedCells.Count == Cells, "takeover");

        await handOff.CancelAsync(); // kapanış süresi doldu: topal ördek kesilir
        await task;
        await b.StopAsync(Ct);
        Assert.Equal(Cells, a.HostedCells.Count);
        await a.StopAsync(Ct);
    }

    private static FlowStartRequest Request(string flowId) =>
        new(Realm, flowId, $"req-{flowId}", "OrderFlow", "orders", Input: null, RunTimeout: null, TurnTimeout: TimeSpan.FromSeconds(10), Identity: "client");

    private static async Task WaitUntilAsync(Func<bool> condition, string what)
    {
        var deadline = DateTime.UtcNow.AddSeconds(20);
        while (!condition() && DateTime.UtcNow < deadline)
        {
            await Task.Delay(50, Ct);
        }
        Assert.True(condition(), $"{what} not reached in time");
    }

    private static bool SplitsAllCells(SeyirNode a, SeyirNode b) =>
        a.HostedCells.Count > 0 && b.HostedCells.Count > 0
        && a.HostedCells.Count + b.HostedCells.Count == Cells
        && !a.HostedCells.Intersect(b.HostedCells).Any();

    [Fact]
    public async Task Cells_are_split_between_nodes_and_taken_over_when_one_stops()
    {
        using var a = Node("node-a");
        using var b = Node("node-b");
        await a.StartAsync(Ct);
        await b.StartAsync(Ct);
        await WaitUntilAsync(() => SplitsAllCells(a, b), "cell split");

        // Her flow cell'ine sahip düğümde başlar; diğer düğüm "sahip değilim" der (uç nokta isteği iletir).
        string flowId = Enumerable.Range(0, 100).Select(i => $"order-{i}")
            .First(id => b.HostedCells.Contains(new Core.Cells.CellRouter(Cells).Route(Realm, id)));
        // Bölünme denetleyicinin kararıdır; kira bir an bayat görünümlü diğer düğümde olabilir (epoch fence korur, yazı
        // CellLost döner). İstemcinin yaptığı gibi yeniden denenir.
        var run = default(FlowCallResult);
        var deadline = DateTime.UtcNow.AddSeconds(20);
        while (true)
        {
            try
            {
                var engine = await b.EngineForAsync(Realm, flowId, Ct);
                run = await engine.StartAsync(Request(flowId), Ct);
            }
            catch (Exception ex) when (ex is CellNotOwnedException or CellLostException)
            {
                run = new FlowCallResult(FlowCallStatus.CellLost);
            }
            if (run.Status == FlowCallStatus.Ok || DateTime.UtcNow > deadline)
            {
                break;
            }
            await Task.Delay(50, Ct);
        }
        Assert.True(run.Status == FlowCallStatus.Ok, $"start {run.Status} cell {new Core.Cells.CellRouter(Cells).Route(Realm, flowId)}: {DiagText}");
        await Assert.ThrowsAsync<CellNotOwnedException>(() => a.EngineForAsync(Realm, flowId, Ct).AsTask());

        await b.StopAsync(Ct); // cell'lerini bırakır ve üyelikten ayrılır
        await WaitUntilAsync(() => a.HostedCells.Count == Cells, "takeover");

        var takenOver = await a.EngineForAsync(Realm, flowId, Ct);
        Assert.Equal(run.RunId, (await takenOver.GetCurrentAsync(Realm, flowId, Ct))?.RunId);
        await a.StopAsync(Ct);
    }

    [Fact]
    public async Task Invalid_cell_count_is_refused_before_it_is_stored()
    {
        using var node = Node("node-a", cells: 0);
        await node.StartAsync(Ct);
        await Assert.ThrowsAsync<ClusterConfigurationException>(() => node.ExecuteTask!);

        // Hiçbir şey yazılmadı: geçerli değerle başlayan düğüm kendi değerini sabitler.
        Assert.Equal("8", await new SqliteClusterSettingsStore(_db).GetOrInitAsync("cell_count", "8", Ct));
    }
}
