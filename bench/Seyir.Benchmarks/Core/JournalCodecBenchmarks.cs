using BenchmarkDotNet.Attributes;
using Seyir.Core.Flows;
using Seyir.Core.Ports;
using Temporalio.Api.History.V1;

namespace Seyir.Benchmarks.Core;

/// <summary>
/// Journal'ın saf maliyeti: olayları Temporal History baytlarına kodlama (yazı), geri çözme (history okuması ve flow
/// yeniden kurma) ve düğümlere bölme. Olay sayısı bir turn'ün tipik yazısından büyük bir gelen kutusu flush'ına kadar.
/// </summary>
[MemoryDiagnoser]
[InProcess]
[BenchmarkCategory("Core")]
public class JournalCodecBenchmarks
{
    private List<HistoryEvent> _events = null!;
    private Blob _encoded;

    [Params(4, 100)]
    public int EventCount { get; set; }

    [Params(256)]
    public int PayloadBytes { get; set; }

    [GlobalSetup]
    public void Setup()
    {
        _events = BenchData.SignalEvents(EventCount, PayloadBytes);
        _encoded = FlowCodec.EncodeEvents(_events);
    }

    [Benchmark]
    public Blob Encode() => FlowCodec.EncodeEvents(_events);

    [Benchmark]
    public int Decode() => FlowCodec.DecodeEvents(_encoded).Count;

    [Benchmark]
    public int Split() => FlowCodec.SplitEvents(_events, BenchData.MaxNodeBytes)!.Count;
}
