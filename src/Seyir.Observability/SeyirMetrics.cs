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
    private readonly Counter<long> _cellOwnership;
    private readonly Counter<long> _processorErrors;
    private readonly Counter<long> _parkedTasks;
    private readonly Counter<long> _membershipChanges;
    private readonly Counter<long> _membershipFailures;
    private volatile int _liveMembers;

    public SeyirMetrics(IMeterFactory meters)
    {
        ArgumentNullException.ThrowIfNull(meters);
        _meter = meters.Create(Name);
        _scheduleToStartMs = _meter.CreateHistogram<double>("seyir.lane.schedule_to_start", "ms", "Task'ın lane'e girişinden runner'a verilmesine kadar geçen süre.");
        _storeOpMs = _meter.CreateHistogram<double>("seyir.store.operation", "ms", "Store çağrısı süresi.");
        _fenceConflicts = _meter.CreateCounter<long>("seyir.cell.fence_conflicts", description: "Eski epoch ya da sürüm yüzünden reddedilen yazılar.");
        _cellOwnership = _meter.CreateCounter<long>("seyir.cell.ownership_changes", description: "Cell devralma, kaybetme ve devralma hataları (event etiketiyle).");
        _processorErrors = _meter.CreateCounter<long>("seyir.queue.processor_errors", description: "Kuyruk işleyicisinin yeniden denenecek sayfa hataları.");
        _membershipChanges = _meter.CreateCounter<long>("seyir.cluster.membership_changes", description: "Canlı üye kümesinin değiştiği heartbeat'ler.");
        _membershipFailures = _meter.CreateCounter<long>("seyir.cluster.membership_failures", description: "Başarısız üyelik heartbeat'leri.");
        _meter.CreateObservableGauge("seyir.cluster.live_members", () => _liveMembers, description: "Bu düğümün gördüğü canlı üye sayısı.");
        _parkedTasks = _meter.CreateCounter<long>("seyir.queue.parked_tasks", description: "Park kuyruğuna taşınan, elle inceleme bekleyen task'lar.");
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

    public void RecordCellOwnership(int cell, string change)
    {
        var tags = new TagList { { "cell", cell }, { "event", change } };
        _cellOwnership.Add(1, tags);
    }

    public void RecordProcessorError(int cell, string queue)
    {
        var tags = new TagList { { "cell", cell }, { "queue", queue } };
        _processorErrors.Add(1, tags);
    }

    public void RecordParkedTask(int cell, string queue)
    {
        var tags = new TagList { { "cell", cell }, { "queue", queue } };
        _parkedTasks.Add(1, tags);
    }

    public void RecordMembershipChange(int liveMembers)
    {
        _membershipChanges.Add(1);
        _liveMembers = liveMembers;
    }

    public void RecordMembershipFailure() => _membershipFailures.Add(1);

    public void Dispose() => _meter.Dispose();
}
