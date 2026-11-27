using System.Diagnostics;
using System.Diagnostics.Metrics;

namespace Seyir.Observability;

/// <summary>
/// Metrik ve trace kaynakları. TagList stack'te tutulur; sıcak yolda allocation yok.
/// OTel'e "Seyir" meter ve activity source adlarıyla bağlanır.
/// </summary>
public sealed class SeyirMetrics : IDisposable
{
    public const string Name = "Seyir";
    public static readonly ActivitySource Tracing = new(Name);

    private readonly Meter _meter;
    private readonly Histogram<double> _scheduleToStartMs;
    private readonly Histogram<double> _storeOpMs;
    private readonly Counter<long> _fenceConflicts;

    public SeyirMetrics(IMeterFactory meters)
    {
        ArgumentNullException.ThrowIfNull(meters);
        _meter = meters.Create(Name);
        _scheduleToStartMs = _meter.CreateHistogram<double>("seyir.lane.schedule_to_start", "ms", "Task'ın lane'e girişinden runner'a verilmesine kadar geçen süre.");
        _storeOpMs = _meter.CreateHistogram<double>("seyir.store.operation", "ms", "Store çağrısı süresi.");
        _fenceConflicts = _meter.CreateCounter<long>("seyir.cell.fence_conflicts", description: "Eski epoch ya da sürüm yüzünden reddedilen yazılar.");
    }

    public void RecordScheduleToStart(string realm, string lane, double milliseconds)
    {
        var tags = new TagList { { "realm", realm }, { "lane", lane } };
        _scheduleToStartMs.Record(milliseconds, tags);
    }

    public void RecordStoreOperation(string store, string operation, double milliseconds)
    {
        var tags = new TagList { { "store", store }, { "op", operation } };
        _storeOpMs.Record(milliseconds, tags);
    }

    public void RecordFenceConflict(int cell) =>
        _fenceConflicts.Add(1, new KeyValuePair<string, object?>("cell", cell));

    public void Dispose() => _meter.Dispose();
}
