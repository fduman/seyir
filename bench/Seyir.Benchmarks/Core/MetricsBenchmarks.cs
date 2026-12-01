using System.Diagnostics.Metrics;
using BenchmarkDotNet.Attributes;
using Seyir.Observability;

namespace Seyir.Benchmarks.Core;

/// <summary>
/// Her istekte ve her store çağrısında ödenen metrik bedeli, bir dinleyici (OTLP dışa aktarıcısı gibi) bağlıyken:
/// RPC başlangıç + bitiş ve bir persistence ölçümü. Etiketler TagList ile; hedef allocation'sız.
/// </summary>
[MemoryDiagnoser]
[InProcess]
[BenchmarkCategory("Core")]
#pragma warning disable CA1001 // dinleyici ve metrikleri BenchmarkDotNet'in GlobalCleanup'ı kapatır
public class MetricsBenchmarks
#pragma warning restore CA1001
{
    private SeyirMetrics _metrics = null!;
    private MeterListener _listener = null!;

    [GlobalSetup]
    public void Setup()
    {
        _metrics = new SeyirMetrics(new Factory());
        _metrics.BoundNamespace("default"); // ad kümesine girsin (ilk görülüşteki ekleme ölçülmesin)
        _listener = new MeterListener
        {
            InstrumentPublished = (instrument, listener) =>
            {
                if (instrument.Meter.Name == SeyirMetrics.Name)
                {
                    listener.EnableMeasurementEvents(instrument);
                }
            },
        };
        _listener.SetMeasurementEventCallback<long>(static (_, _, _, _) => { });
        _listener.SetMeasurementEventCallback<double>(static (_, _, _, _) => { });
        _listener.Start();
    }

    [GlobalCleanup]
    public void Cleanup()
    {
        _listener.Dispose();
        _metrics.Dispose();
    }

    [Benchmark]
    public void Rpc()
    {
        _metrics.RecordRequestStarted(SeyirMetrics.Frontend, "StartWorkflowExecution", "default");
        _metrics.RecordRequestFinished(SeyirMetrics.Frontend, "StartWorkflowExecution", "default", 3);
    }

    [Benchmark]
    public void Persistence() => _metrics.RecordPersistence(SeyirMetrics.History, "UpdateFlow", 2);

    private sealed class Factory : IMeterFactory
    {
        public Meter Create(MeterOptions options) => new(options);

        public void Dispose()
        {
        }
    }
}
