using BenchmarkDotNet.Attributes;
using Seyir.Core;
using Seyir.Core.Flows;
using Seyir.Core.Queues;
using Temporalio.Api.Common.V1;

namespace Seyir.Benchmarks.Store;

/// <summary>
/// Yazma yolunun gerçek veritabanıyla maliyeti (motor + store, tek düğüm, tek cell, sıralı istekler):
/// <c>StartWorkflow</c> bir başlatma yazısı (durum, journal, dispatch task'ı); <c>Lifecycle</c> tek activity'li
/// workflow'un bütün yazıları (7 yazı), poll ve dispatch hariç. İşlem sayısı sabittir (pilot yok): yazılar tabloları
/// büyüttüğü için ortalama, makineden makineye değişen bir işlem sayısına bağlı kalmasın. Her iterasyondan sonra
/// dispatch kuyruğu boşaltılır (işlemcinin yaptığı gibi).
/// </summary>
[MemoryDiagnoser]
[InProcess]
[InvocationCount(1024)]
[WarmupCount(3)]
[IterationCount(15)]
[BenchmarkCategory("Store")]
public class FlowEngineStoreWriteBenchmarks
{
    private readonly Payloads _result = BenchData.Payload(256);
    private BenchStore _store = null!;
    private FlowEngine _engine = null!;
    private QueueKey _dispatchFrom;
    private int _next;

    [Params(BenchStore.Sqlite, BenchStore.Postgres)]
    public string Store { get; set; } = "";

    [GlobalSetup]
    public async Task SetupAsync()
    {
        _store = await BenchStore.CreateAsync(Store, default);
        _engine = _store.NewEngine();
    }

    [GlobalCleanup]
    public async Task CleanupAsync() => await _store.DisposeAsync();

    [IterationCleanup]
    public void DrainDispatch() => DrainDispatchAsync().AsTask().GetAwaiter().GetResult();

    [Benchmark]
    public async Task<Guid> StartWorkflowAsync()
    {
        var result = await _engine.StartAsync(BenchData.Request($"order-{_next++}"), default);
        BenchData.Ok(result);
        return result.RunId;
    }

    [Benchmark]
    public Task<FlowRef> LifecycleAsync() => BenchData.EngineLifecycleAsync(_engine, $"order-{_next++}", _result);

    private async ValueTask DrainDispatchAsync()
    {
        var cell = _store.CellContext;
        var limit = cell.DispatchReadLimit;
        if (_dispatchFrom.CompareTo(limit) < 0
            && !await _store.Queue.RangeCompleteAsync(cell.Cell, cell.Epoch, CellQueueKind.Dispatch, _dispatchFrom, limit, default))
        {
            throw new InvalidOperationException("cell lease lost");
        }
        _dispatchFrom = limit;
    }
}

/// <summary>
/// Okuma yolunun gerçek veritabanıyla maliyeti (veri kurulumda yazılır, ölçüm sırasında değişmez):
/// <c>ReadHistory</c> / <c>ReadHistoryCold</c> 500 signal'lı (500'den fazla journal düğümlü) bir geçmişin okunup
/// çözülmesi, soğukta flow önbellekte yoktur ve önce kayıttan kurulur; <c>ReadDispatchPage</c> dispatch işlemcisinin
/// bir sayfa (varsayılan 256 task) okuması.
/// </summary>
[MemoryDiagnoser]
[InProcess]
[BenchmarkCategory("Store")]
public class FlowEngineStoreReadBenchmarks
{
    private const int HistorySignals = 500;

    private static readonly int DispatchBatch = new QueueProcessorOptions().BatchSize;

    private readonly Payloads _signal = BenchData.Payload(256);
    private BenchStore _store = null!;
    private FlowEngine _engine = null!;
    private FlowRef _history;

    [Params(BenchStore.Sqlite, BenchStore.Postgres)]
    public string Store { get; set; } = "";

    [GlobalSetup]
    public async Task SetupAsync()
    {
        _store = await BenchStore.CreateAsync(Store, default);
        _engine = _store.NewEngine();

        // Uzun geçmiş: her signal ayrı bir yazı, yani ayrı bir journal düğümü.
        var started = await _engine.StartAsync(BenchData.Request("history"), default);
        BenchData.Ok(started);
        _history = new FlowRef(BenchData.Realm, "history", started.RunId);
        for (int i = 0; i < HistorySignals; i++)
        {
            BenchData.Ok(await _engine.UpdateAsync(_history,
                (m, now) => m.Signal("approve", _signal, null, "client", $"sig-{i}", now), default));
        }
        if (await ReadHistoryAsync() <= HistorySignals)
        {
            throw new InvalidOperationException("history is shorter than the signals written");
        }

        // Dispatch kuyruğunda en az bir tam sayfa.
        for (int i = 0; i < DispatchBatch; i++)
        {
            BenchData.Ok(await _engine.StartAsync(BenchData.Request($"order-{i}"), default));
        }
        if (await ReadDispatchPageAsync() != DispatchBatch)
        {
            throw new InvalidOperationException("dispatch queue does not hold a full page");
        }
    }

    [GlobalCleanup]
    public async Task CleanupAsync() => await _store.DisposeAsync();

    [Benchmark]
    public async Task<int> ReadHistoryAsync() => (await _engine.ReadHistoryAsync(_history, 1, default))!.Count;

    [Benchmark]
    public async Task<int> ReadHistoryColdAsync() => (await _store.NewEngine().ReadHistoryAsync(_history, 1, default))!.Count;

    [Benchmark]
    public async Task<int> ReadDispatchPageAsync()
    {
        var page = await _store.Queue.ReadAsync(_store.CellContext.Cell, CellQueueKind.Dispatch, new QueueKey(0, 0),
            _store.CellContext.DispatchReadLimit, DispatchBatch, default);
        return page.Tasks.Count;
    }
}
