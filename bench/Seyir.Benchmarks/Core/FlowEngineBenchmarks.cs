using BenchmarkDotNet.Attributes;
using Seyir.Core;
using Seyir.Core.Cells;
using Seyir.Core.Flows;
using Seyir.Protocol.Persistence;
using Temporalio.Api.Common.V1;

namespace Seyir.Benchmarks.Core;

/// <summary>
/// Motorun kendi maliyeti, store'lar hiçbir şey yapmazken: yazı bileti, flow kilidi ve önbelleği, durum makinesi,
/// journal ve FlowState kodlaması, gözlemler. Store benchmark'larıyla farkı veritabanı ve sürücünün payıdır.
/// <c>Start</c>: başlatma yazısı. <c>Lifecycle</c>: tek activity'li workflow'un 7 yazısı.
/// Store hiçbir şey saklamadığı için önbellekten atılan flow geri yüklenemez; bu yüzden önbellek sınırı iterasyonun
/// işlem sayısından büyüktür ve motor her iterasyondan sonra yenilenir (işlem sayısı sabit). Store'lar senkron
/// tamamlandığı için motorun async durum makineleri askıya alınmaz; gerçek yoldaki o allocation Store sonuçlarındadır.
/// </summary>
[MemoryDiagnoser]
[InProcess]
[InvocationCount(4096)]
[BenchmarkCategory("Core")]
public class FlowEngineBenchmarks
{
    private readonly Payloads _result = BenchData.Payload(256);
    private CellContext _cell = null!;
    private FlowEngine _engine = null!;
    private int _next;

    [GlobalSetup]
    public async Task SetupAsync()
    {
        _cell = (await CellContext.AcquireAsync(new CellId(1), new NoopLeaseStore(), () => FlowCodec.Encode(new CellState()), null, default))!;
        NewEngine();
    }

    [IterationCleanup]
    public void NewEngine() =>
        _engine = new FlowEngine(_cell, new NoopFlowStore(), new NoopJournalStore(), new FlowEngineOptions { MaxCachedFlows = 100_000 });

    [GlobalCleanup]
    public async Task CleanupAsync() => await _cell.DisposeAsync();

    [Benchmark]
    public async Task<Guid> StartAsync()
    {
        var result = await _engine.StartAsync(BenchData.Request($"order-{_next++}"), default);
        BenchData.Ok(result);
        return result.RunId;
    }

    [Benchmark]
    public Task<FlowRef> LifecycleAsync() => BenchData.EngineLifecycleAsync(_engine, $"order-{_next++}", _result);
}
