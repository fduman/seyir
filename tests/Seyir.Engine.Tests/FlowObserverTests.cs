using Microsoft.Extensions.Time.Testing;
using Seyir.Core;
using Seyir.Core.Cells;
using Seyir.Core.Flows;
using Seyir.Core.Ports;
using Seyir.Persistence;
using Seyir.Persistence.Sqlite;
using Seyir.Protocol.Persistence;

namespace Seyir.Engine.Tests;

/// <summary>
/// Motor gözlemleri yalnızca commit edilmiş işlemler için bildirir; gözlemcinin hatası commit edilmiş yazıyı
/// başarısız göstermez.
/// </summary>
public sealed class FlowObserverTests : IAsyncLifetime
{
    private static readonly CellId Cell = new(1);
    private static readonly RealmId Realm = new(Guid.Parse("6a1c3e5f-7b9d-4f1a-8c2e-4b6d8f0a2c4e"));

    private readonly FakeTimeProvider _time = new(new DateTimeOffset(2026, 11, 29, 9, 0, 0, TimeSpan.Zero));
    private SqliteDatabase _db = null!;
    private CellContext _cell = null!;

    private sealed class Recording : IFlowObserver
    {
        public List<(string Ns, string Type, FlowObservation Observation)> Seen { get; } = [];

        public bool Throw { get; set; }

        public void Observed(string ns, string workflowType, string taskQueue, IReadOnlyList<FlowObservation> observations)
        {
            Seen.AddRange(observations.Select(o => (ns, workflowType, o)));
            if (Throw)
            {
                throw new InvalidOperationException("gözlemci bozuk");
            }
        }

        public void SpeculativeTurnLost(string ns) => throw new InvalidOperationException("gözlemci bozuk");

        public void NexusCalled(string ns, string endpoint, string method, string outcome, TimeSpan elapsed) => throw new InvalidOperationException("gözlemci bozuk");
    }

    public async ValueTask InitializeAsync()
    {
        _db = new SqliteDatabase($"Data Source=observer-{Guid.NewGuid():N};Mode=Memory;Cache=Shared");
        await using (var conn = await _db.OpenAsync(Ct))
        await using (var session = new SqliteSchemaSession(conn))
        {
            var runner = new MigrationRunner(SqliteSchema.Steps, TimeProvider.System);
            await runner.MigrateAsync(session, runner.LatestVersion, contractGateOpen: true, Ct);
        }
        _cell = (await CellContext.AcquireAsync(Cell, new SqliteCellLeaseStore(_db), () => FlowCodec.Encode(new CellState()), null, Ct))!;
    }

    public async ValueTask DisposeAsync()
    {
        await _cell.DisposeAsync();
        await _db.DisposeAsync();
    }

    private FlowEngine Engine(IFlowObserver observer) =>
        new(_cell, new SqliteFlowStore(_db), new SqliteJournalStore(_db), new FlowEngineOptions { Time = _time, Observer = observer });

    private static async Task<FlowRef> StartAsync(FlowEngine engine, string id)
    {
        var started = await engine.StartAsync(new FlowStartRequest(Realm, id, $"req-{id}", "OrderFlow", "orders", null, null,
            TimeSpan.FromSeconds(10), "client"), Ct);
        return new FlowRef(Realm, id, started.RunId);
    }

    [Fact]
    public async Task Only_committed_operations_are_reported()
    {
        var observer = new Recording();
        var engine = Engine(observer);
        var flow = await StartAsync(engine, "observed");
        _time.Advance(TimeSpan.FromSeconds(2));

        // Bayat işlem (olmayan turn): hiçbir şey yazılmaz, gözlem bildirilmez.
        Assert.Equal(FlowCallStatus.Stale, (await engine.UpdateAsync(flow, (m, now) => m.RecordTurnStarted(99, "poll", "w", now), Ct)).Status);
        Assert.Empty(observer.Seen);

        Assert.Equal(FlowCallStatus.Ok, (await engine.UpdateAsync(flow, (m, now) => m.RecordTurnStarted(2, "poll", "w", now), Ct)).Status);
        var started = Assert.Single(observer.Seen);
        Assert.Equal(("OrderFlow", FlowObservationKind.TaskStarted, FlowMachine.TaskTypeWorkflow, TimeSpan.FromSeconds(2)),
            (started.Type, started.Observation.Kind, started.Observation.TaskType, started.Observation.Total));

        // Tekrarlanan başlatma (aynı istek) yeni gözlem üretmez.
        Assert.Equal(FlowCallStatus.Ok, (await engine.UpdateAsync(flow, (m, now) => m.RecordTurnStarted(2, "poll", "w", now), Ct)).Status);
        Assert.Single(observer.Seen);
    }

    [Fact]
    public async Task A_throwing_observer_does_not_fail_a_committed_write()
    {
        var observer = new Recording { Throw = true };
        var engine = Engine(observer);
        var flow = await StartAsync(engine, "throwing");

        Assert.Equal(FlowCallStatus.Ok, (await engine.UpdateAsync(flow, (m, now) => m.RecordTurnStarted(2, "poll", "w", now), Ct)).Status);
        Assert.Single(observer.Seen);
        // Yazı kalıcı: yeni bir motor (önbelleksiz) turn'ü başlamış görür.
        long startedId = await Engine(NullFlowObserver.Instance).ReadAsync(flow, m => m.Info.Turn?.StartedEventId ?? 0, Ct);
        Assert.Equal(3, startedId);
    }
}
