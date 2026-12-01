using BenchmarkDotNet.Attributes;
using Seyir.Core;
using Seyir.Core.Flows;
using Seyir.Core.Queues;

namespace Seyir.Benchmarks.Store;

/// <summary>
/// Yazma ve okuma yolunun gerçek veritabanıyla maliyeti (motor + store, tek düğüm, tek cell, sıralı istekler):
/// <list type="bullet">
/// <item><c>StartWorkflow</c>: bir başlatma yazısı (durum, journal, dispatch task'ı).</item>
/// <item><c>Lifecycle</c>: tek activity'li workflow'un bütün yazıları (7 yazı), poll ve dispatch hariç.</item>
/// <item><c>ReadHistory</c>: biten bir workflow'un geçmişinin journal'dan okunup çözülmesi.</item>
/// <item><c>ReadDispatchPage</c>: dispatch işlemcisinin bir sayfa (100 task) okuması.</item>
/// </list>
/// Süre çoğunlukla veritabanı gidiş-dönüşüdür; allocation motor ve sürücünün toplamıdır.
/// </summary>
[MemoryDiagnoser]
[InProcess]
[BenchmarkCategory("Store")]
public class FlowEngineStoreBenchmarks
{
    private readonly Temporalio.Api.Common.V1.Payloads _result = BenchData.Payload(256);
    private BenchStore _store = null!;
    private FlowEngine _engine = null!;
    private FlowRef _closed;
    private int _next;

    [Params(BenchStore.Sqlite, BenchStore.Postgres)]
    public string Store { get; set; } = "";

    [GlobalSetup]
    public async Task SetupAsync()
    {
        _store = await BenchStore.CreateAsync(Store, default);
        _engine = _store.NewEngine();
        for (int i = 0; i < 200; i++)
        {
            await StartWorkflowAsync(); // dispatch kuyruğunda okunacak task'lar
        }
        _closed = await LifecycleAsync();
    }

    [GlobalCleanup]
    public async Task CleanupAsync() => await _store.DisposeAsync();

    [Benchmark]
    public async Task<Guid> StartWorkflowAsync()
    {
        var result = await _engine.StartAsync(BenchData.Request($"order-{_next++}"), default);
        Ok(result);
        return result.RunId;
    }

    [Benchmark]
    public async Task<FlowRef> LifecycleAsync()
    {
        string id = $"order-{_next++}";
        var started = await _engine.StartAsync(BenchData.Request(id), default);
        Ok(started);
        var flow = new FlowRef(BenchData.Realm, id, started.RunId);

        long scheduled = await _engine.ReadAsync(flow, m => m.Info.Turn.ScheduledEventId, default);
        Ok(await _engine.UpdateAsync(flow, (m, now) => m.RecordTurnStarted(scheduled, "poll-1", "worker", now), default));
        long turn = await _engine.ReadAsync(flow, m => m.Info.Turn.StartedEventId, default);
        Ok(await _engine.CompleteTurnAsync(flow, turn, new TurnCompletion([BenchData.ScheduleActivity("a1")], "worker"), null, default));

        long step = await _engine.ReadAsync(flow, m => m.Steps.Keys.First(), default);
        Ok(await _engine.UpdateAsync(flow, (m, now) => m.RecordStepStarted(step, "poll-2", "worker", now), default));
        Ok(await _engine.UpdateAsync(flow, (m, now) => m.CompleteStep(step, _result, "worker", now), default));

        scheduled = await _engine.ReadAsync(flow, m => m.Info.Turn.ScheduledEventId, default);
        Ok(await _engine.UpdateAsync(flow, (m, now) => m.RecordTurnStarted(scheduled, "poll-3", "worker", now), default));
        turn = await _engine.ReadAsync(flow, m => m.Info.Turn.StartedEventId, default);
        Ok(await _engine.CompleteTurnAsync(flow, turn, new TurnCompletion([BenchData.CompleteWorkflow()], "worker"), null, default));
        return flow;
    }

    [Benchmark]
    public async Task<int> ReadHistoryAsync() => (await _engine.ReadHistoryAsync(_closed, 1, default))!.Count;

    [Benchmark]
    public async Task<int> ReadDispatchPageAsync()
    {
        var page = await _store.Queue.ReadAsync(_store.CellContext.Cell, CellQueueKind.Dispatch, new QueueKey(0, 0),
            _store.CellContext.DispatchReadLimit, 100, default);
        return page.Tasks.Count;
    }

    private static void Ok(FlowCallResult result)
    {
        if (!result.IsOk)
        {
            throw new InvalidOperationException($"unexpected {result.Status}");
        }
    }
}
