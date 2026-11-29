using System.Diagnostics;
using System.Diagnostics.Metrics;

namespace Seyir.Observability;

/// <summary>
/// Metrik ve trace kaynakları. Adlar ve etiketler Temporal sunucusununkiler (common/metrics/metric_defs.go): Temporal
/// için kurulmuş panolar ve uyarılar aynı adlarla çalışsın. Süreler Temporal'ın OTel çıktısı gibi milisaniye, tam sayı
/// histogram. Temporal'da karşılığı olmayanlar <c>seyir_</c> önekiyle aynı biçimde adlandırılır. <c>service_name</c>
/// etiketi Temporal'ın servis ayrımını taklit eder: istemci RPC'leri <c>frontend</c>, düğümler arası RPC'ler ve
/// kalıcılık <c>history</c>, lane'ler <c>matching</c>. TagList stack'te tutulur; sıcak yolda allocation yok.
/// OTel'e "Seyir" meter ve activity source adlarıyla bağlanır.
/// </summary>
public sealed class SeyirMetrics : IDisposable
{
    public const string Name = "Seyir";
    public static readonly ActivitySource Tracing = new(Name);

    public const string Frontend = "frontend";
    public const string History = "history";
    public const string Matching = "matching";

    private readonly Meter _meter;

    private readonly Counter<long> _serviceRequests;
    private readonly Histogram<long> _serviceLatency;
    private readonly Counter<long> _serviceErrorWithType;
    private readonly Counter<long> _serviceErrors;
    private readonly Counter<long> _serviceResourceExhausted;

    private readonly Counter<long> _persistenceRequests;
    private readonly Histogram<long> _persistenceLatency;
    private readonly Counter<long> _persistenceErrorWithType;
    private readonly Counter<long> _persistenceErrors;

    private readonly Histogram<long> _scheduleToStart;
    private readonly Counter<long> _shardCreated;
    private readonly Counter<long> _shardRemoved;
    private readonly Counter<long> _cellLeaseErrors;
    private readonly Counter<long> _taskErrors;
    private readonly Counter<long> _taskTerminalFailures;
    private readonly Counter<long> _membershipChanged;
    private readonly Counter<long> _membershipFailures;
    private volatile int _liveMembers;

    public SeyirMetrics(IMeterFactory meters)
    {
        ArgumentNullException.ThrowIfNull(meters);
        _meter = meters.Create(Name);

        _serviceRequests = _meter.CreateCounter<long>("service_requests", description: "RPC istekleri (operation, namespace).");
        _serviceLatency = _meter.CreateHistogram<long>("service_latency", "ms", "RPC süresi.");
        _serviceErrorWithType = _meter.CreateCounter<long>("service_error_with_type", description: "RPC hataları, error_type etiketiyle.");
        _serviceErrors = _meter.CreateCounter<long>("service_errors", description: "Beklenmeyen RPC hataları (istemci hataları sayılmaz).");
        _serviceResourceExhausted = _meter.CreateCounter<long>("service_errors_resource_exhausted", description: "Sınır yüzünden reddedilen istekler.");

        _persistenceRequests = _meter.CreateCounter<long>("persistence_requests", description: "Store çağrıları (operation).");
        _persistenceLatency = _meter.CreateHistogram<long>("persistence_latency", "ms", "Store çağrısı süresi.");
        _persistenceErrorWithType = _meter.CreateCounter<long>("persistence_error_with_type", description: "Store hataları, error_type etiketiyle.");
        _persistenceErrors = _meter.CreateCounter<long>("persistence_errors", description: "Store hataları (iptal sayılmaz).");

        _scheduleToStart = _meter.CreateHistogram<long>("task_schedule_to_start_latency", "ms", "Task'ın lane'e girişinden runner'a verilmesine kadar geçen süre.");
        _shardCreated = _meter.CreateCounter<long>("sharditem_created_count", description: "Devralınan cell'ler (Temporal: shard).");
        _shardRemoved = _meter.CreateCounter<long>("sharditem_removed_count", description: "Kaybedilen cell'ler.");
        _cellLeaseErrors = _meter.CreateCounter<long>("seyir_cell_lease_errors", description: "Cell devralma ve kira yenileme hataları (event etiketiyle).");
        _taskErrors = _meter.CreateCounter<long>("task_errors", description: "Kuyruk işleyicisinin yeniden denenecek sayfa hataları (task_category).");
        _taskTerminalFailures = _meter.CreateCounter<long>("task_terminal_failures", description: "Park kuyruğuna taşınan, elle inceleme bekleyen task'lar.");
        _membershipChanged = _meter.CreateCounter<long>("membership_changed_count", description: "Canlı üye kümesinin değiştiği heartbeat'ler.");
        _membershipFailures = _meter.CreateCounter<long>("seyir_membership_heartbeat_failures", description: "Başarısız üyelik heartbeat'leri.");
        _meter.CreateObservableGauge("seyir_cluster_live_members", () => _liveMembers, description: "Bu düğümün gördüğü canlı üye sayısı.");
    }

    // ------------------------------------------------------------------ RPC

    /// <summary>Bir RPC'nin sonucu (Temporal: TelemetryInterceptor + RequestErrorHandler).</summary>
    /// <param name="errorType">Hata yoksa null; varsa Temporal'ın hata türü adı (ör. NotFound, WorkflowExecutionAlreadyStarted).</param>
    /// <param name="expected">İstemci kaynaklı hata (Temporal: isExpectedError); <c>service_errors</c>'a sayılmaz.</param>
    public void RecordRequest(string service, string operation, string ns, long milliseconds, string? errorType = null, bool expected = false)
    {
        var tags = new TagList { { "service_name", service }, { "operation", operation }, { "namespace", ns } };
        _serviceRequests.Add(1, tags);
        _serviceLatency.Record(milliseconds, tags);
        if (errorType is null)
        {
            return;
        }
        var typed = tags;
        typed.Add("error_type", errorType);
        _serviceErrorWithType.Add(1, typed);
        if (errorType == "ResourceExhausted")
        {
            _serviceResourceExhausted.Add(1, tags);
        }
        if (!expected)
        {
            _serviceErrors.Add(1, tags);
        }
    }

    // ------------------------------------------------------------------ kalıcılık

    /// <summary>Bir store çağrısı (Temporal: persistence metricEmitter). İptal hata sayılmaz.</summary>
    public void RecordPersistence(string operation, long milliseconds, string? errorType = null, bool canceled = false)
    {
        var tags = new TagList { { "service_name", History }, { "operation", operation } };
        _persistenceRequests.Add(1, tags);
        _persistenceLatency.Record(milliseconds, tags);
        if (errorType is null)
        {
            return;
        }
        var typed = tags;
        typed.Add("error_type", errorType);
        _persistenceErrorWithType.Add(1, typed);
        if (!canceled)
        {
            _persistenceErrors.Add(1, tags);
        }
    }

    // ------------------------------------------------------------------ lane ve cell

    public void RecordScheduleToStart(string ns, string taskQueue, long milliseconds)
    {
        var tags = new TagList { { "service_name", Matching }, { "namespace", ns }, { "taskqueue", taskQueue } };
        _scheduleToStart.Record(milliseconds, tags);
    }

    public void RecordCellOwnership(int cell, string change)
    {
        var tags = new TagList { { "service_name", History } };
        switch (change)
        {
            case "acquired":
                _shardCreated.Add(1, tags);
                break;
            case "lost":
                _shardRemoved.Add(1, tags);
                break;
            default:
                tags.Add("event", change);
                tags.Add("cell", cell);
                _cellLeaseErrors.Add(1, tags);
                break;
        }
    }

    public void RecordProcessorError(int cell, string queue)
    {
        var tags = new TagList { { "service_name", History }, { "task_category", queue }, { "cell", cell } };
        _taskErrors.Add(1, tags);
    }

    public void RecordParkedTask(int cell, string queue)
    {
        var tags = new TagList { { "service_name", History }, { "task_category", queue }, { "cell", cell } };
        _taskTerminalFailures.Add(1, tags);
    }

    public void RecordMembershipChange(int liveMembers)
    {
        _membershipChanged.Add(1, new KeyValuePair<string, object?>("service_name", History));
        _liveMembers = liveMembers;
    }

    public void RecordMembershipFailure() => _membershipFailures.Add(1, new KeyValuePair<string, object?>("service_name", History));

    public void Dispose() => _meter.Dispose();
}
