using Microsoft.Extensions.Time.Testing;
using Seyir.Core;
using Seyir.Core.Cells;
using Seyir.Core.Flows;
using Seyir.Core.Lanes;
using Seyir.Core.Queues;
using Seyir.Persistence;
using Seyir.Persistence.Sqlite;
using Seyir.Protocol.Persistence;
using Temporalio.Api.Enums.V1;

namespace Seyir.Engine.Tests;

/// <summary>
/// Turn tamamlanırken yeni turn'ün aynı yazıda başlatılıp runner'a dönmesi (Temporal: return_new_workflow_task), gerçek
/// SQLite store'larıyla: geçmiş aralığı, gelen kutusundaki olaylar ve kuyruğa hiçbir şey gitmemesi.
/// </summary>
public sealed class FlowInlineTurnTests : IAsyncLifetime
{
    private static readonly CellId Cell = new(1);
    private static readonly RealmId Realm = new(Guid.Parse("3c5e7a9b-1d2f-4a6c-8e0b-2d4f6a8c0e1b"));

    private readonly FakeTimeProvider _time = new(new DateTimeOffset(2026, 11, 28, 9, 0, 0, TimeSpan.Zero));
    private SqliteDatabase _db = null!;
    private CellContext _cell = null!;
    private FlowEngine _engine = null!;

    public async ValueTask InitializeAsync()
    {
        _db = new SqliteDatabase($"Data Source=inline-{Guid.NewGuid():N};Mode=Memory;Cache=Shared");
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

    private async Task<(FlowRef Flow, long Started)> StartedTurnAsync(string flowId)
    {
        var started = await _engine.StartAsync(new FlowStartRequest(Realm, flowId, $"req-{flowId}", "OrderFlow", "orders", null, null,
            TimeSpan.FromSeconds(10), "client"), Ct);
        var flow = new FlowRef(Realm, flowId, started.RunId);
        Assert.Equal(FlowCallStatus.Ok, (await _engine.UpdateAsync(flow, (m, now) => m.RecordTurnStarted(2, "poll-1", "worker", now), Ct)).Status);
        return (flow, 3);
    }

    private async Task<IReadOnlyList<DispatchRecord>> TurnDispatchesAsync(Guid run) =>
        [.. (await new SqliteCellQueueStore(_db).ReadAsync(Cell, CellQueueKind.Dispatch, QueueKey.Min, QueueKey.Max, 100, Ct)).Tasks
            .Select(t => FlowCodec.Decode(t.Payload, DispatchRecord.Parser))
            .Where(d => d.RunId == run.ToString() && d.Turn is not null)];

    [Fact]
    public async Task Signal_buffered_during_the_turn_comes_back_on_the_returned_task()
    {
        var (flow, started) = await StartedTurnAsync("order-1");
        Assert.Equal(FlowCallStatus.Ok, (await _engine.UpdateAsync(flow, (m, now) => m.Signal("dürt", null, null, "client", "sig-1", now), Ct)).Status);

        var result = await _engine.CompleteTurnAsync(flow, started, new TurnCompletion([], "worker") { ReturnNewTurn = true }, null, Ct);
        Assert.Equal(FlowCallStatus.Ok, result.Status);
        var inline = Assert.IsType<InlineTurn>(result.InlineTurn);
        Assert.Equal((6L, 7L, 1, 3L), (inline.ScheduledEventId, inline.StartedEventId, inline.Attempt, inline.PreviousStartedEventId));

        var task = await FlowTaskStarter.InlineTurnAsync(_engine, flow, inline, Ct);
        // Önceki turn'den sonrası: Completed, gelen kutusundan signal, yeni turn.
        Assert.Equal([EventType.WorkflowTaskCompleted, EventType.WorkflowExecutionSignaled, EventType.WorkflowTaskScheduled, EventType.WorkflowTaskStarted],
            task.History.Select(e => e.EventType));
        Assert.Equal("request-from-RespondWorkflowTaskCompleted", task.History[^1].WorkflowTaskStartedEventAttributes.RequestId);
        // Ne kuyrukta ne dağıtımda: ilk turn'ün kaydı dışında dispatch yok.
        Assert.DoesNotContain(await TurnDispatchesAsync(flow.RunId), d => d.Turn.ScheduledEventId == 6);
        Assert.Equal(7L, await _engine.ReadAsync(flow, m => m.Info.Turn!.StartedEventId, Ct));
    }

    [Fact]
    public async Task Nothing_is_returned_without_a_new_turn_and_a_stale_inline_turn_is_refused()
    {
        var (flow, started) = await StartedTurnAsync("order-2");
        var result = await _engine.CompleteTurnAsync(flow, started, new TurnCompletion([], "worker") { ReturnNewTurn = true }, null, Ct);
        Assert.Equal(FlowCallStatus.Ok, result.Status);
        Assert.Null(result.InlineTurn);

        // Turn bu arada değiştiyse (zaman aşımı) eski turn'ün task'ı kurulmaz.
        var stale = new InlineTurn("OrderFlow", "orders", 99, 100, 1, 3, _time.GetUtcNow(), _time.GetUtcNow());
        await Assert.ThrowsAnyAsync<Exception>(async () => await FlowTaskStarter.InlineTurnAsync(_engine, flow, stale, Ct));
    }
}
