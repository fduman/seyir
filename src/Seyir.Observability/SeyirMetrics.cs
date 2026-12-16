using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using Seyir.Core.Flows;
using Seyir.Core.Ports;
using Seyir.Core.Queues;
using Temporalio.Api.Enums.V1;

namespace Seyir.Observability;

/// <summary>
/// Metrik ve trace kaynakları. Adlar ve etiketler Temporal sunucusununkiler (common/metrics/metric_defs.go): Temporal
/// için kurulmuş panolar ve uyarılar aynı adlarla çalışsın. Süreler Temporal'ın OTel çıktısı gibi milisaniye, tam sayı
/// histogram. Temporal'da karşılığı olmayanlar <c>seyir_</c> önekiyle aynı biçimde adlandırılır. <c>service_name</c>
/// etiketi Temporal'ın servis ayrımını taklit eder: istemci RPC'leri <c>frontend</c>, düğümler arası RPC'ler ve
/// kalıcılık <c>history</c>, lane'ler <c>matching</c>. TagList stack'te tutulur; sıcak yolda allocation yok.
/// OTel'e "Seyir" meter adıyla bağlanır (trace kaynağı: <see cref="Core.SeyirTracing"/>).
/// </summary>
public sealed class SeyirMetrics : IFlowObserver, IDisposable
{
    public const string Name = "Seyir";

    public const string Frontend = "frontend";
    public const string History = "history";
    public const string Matching = "matching";

    /// <summary>Boş ya da tanınmayan namespace (Temporal: NamespaceUnknownTag).</summary>
    public const string Unknown = "_unknown_";

    /// <summary>Task queue etiketi kapalıyken yazılan değer (Temporal: metrics.breakdownByTaskQueue=false).</summary>
    public const string Omitted = "__omitted__";

    /// <summary>
    /// Etiketlenen en fazla ayrı namespace (yedek sınır). Asıl süzgeç <see cref="NamespaceKnown"/>: yalnızca kayıtlı
    /// namespace'ler etiketlenir, istemcinin uydurduğu adlar sınırı doldurup sonraki gerçek namespace'leri
    /// <see cref="Unknown"/>'a itemez. Sınırdan sonra gelen yeni adlar <see cref="Unknown"/>.
    /// </summary>
    public const int MaxNamespaces = 1000;

    /// <summary>Etiketlenen en fazla ayrı task queue, workflow tipi ve activity tipi (her biri ayrı; adları istemci verir).</summary>
    public const int MaxTagValues = 1000;

    /// <summary>
    /// Metrik <c>namespace</c>, <c>taskqueue</c>, workflow ya da activity tipi gibi istemcinin verdiği değerlerle mi
    /// etiketleniyor (RPC, workflow, activity, schedule-to-start ve spekülatif turn metrikleri). Bunların seri sayısı
    /// çarpımla büyür ve yüksek bir seri sınırı (OTel cardinality limit) ister. Öbürlerinin (kalıcılık, cell, üyelik,
    /// kuyruk okuma) etiketleri sunucunun sabit kümesinden gelir. OTel her metriğin noktalarını sınır kadar baştan ayırır
    /// (20 000'lik sınır metrik başına ≈ 1,8 MB), bu yüzden sınırı yalnızca gerekenlere vermek boşta ~35 MB kazandırır.
    /// <c>nexus_*</c> metrikleri de istemci değeri taşır ama düşük sınırdadır: endpoint'ler elle kaydedilir, az sayıdadır.
    /// </summary>
    public static bool IsHighCardinality(string instrument) =>
        instrument.StartsWith("service_", StringComparison.Ordinal)
        || instrument.StartsWith("workflow_", StringComparison.Ordinal)
        || instrument.StartsWith("activity_", StringComparison.Ordinal)
        || instrument.StartsWith("task_schedule_to_start", StringComparison.Ordinal)
        || instrument.StartsWith("speculative_", StringComparison.Ordinal)
        || instrument.StartsWith("seyir_speculative_", StringComparison.Ordinal);

    private readonly ConcurrentDictionary<string, byte> _namespaces = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, byte> _taskQueues = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, byte> _workflowTypes = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, byte> _activityTypes = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, byte> _nexusEndpoints = new(StringComparer.Ordinal);

    /// <summary>
    /// <c>taskqueue</c> etiketi gerçek adı mı taşır (Temporal: metrics.breakdownByTaskQueue, varsayılan açık). Kapalıysa
    /// <see cref="Omitted"/>. Ayar: <c>Seyir:Metrics:BreakdownByTaskQueue</c>.
    /// </summary>
    public bool BreakdownByTaskQueue { get; init; } = true;

    /// <summary>
    /// Cell kuyruğu okuma sayaçları (<c>seyir_queue_reads</c>, <c>seyir_queue_reads_empty</c>, <c>seyir_queue_read_tasks</c>;
    /// <c>task_category</c> ve <c>reason</c> etiketleriyle). Verilmezse bu metrikler ölçüm vermez.
    /// </summary>
    public QueueReadCounters? QueueReads { get; init; }

    /// <summary>
    /// Alarm sonuç sayaçları (<c>seyir_alarm_tasks</c>, <c>seyir_alarm_task_time</c>; <c>task_type</c>, <c>outcome</c> ve
    /// <c>source</c> etiketleriyle). Verilmezse bu metrikler ölçüm vermez.
    /// </summary>
    public AlarmOutcomeCounters? AlarmOutcomes { get; init; }

    /// <summary>Temporal'ın milisaniye histogram sınırları (common/metrics/config.go, defaultPerUnitHistogramBoundaries).</summary>
    private static readonly InstrumentAdvice<long> MillisecondBuckets = new()
    {
        HistogramBucketBoundaries = [1, 2, 5, 10, 20, 50, 100, 200, 500, 1_000, 2_000, 5_000, 10_000, 20_000, 50_000, 100_000, 200_000, 500_000, 1_000_000],
    };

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
    private readonly Counter<long> _visibilityRequests;
    private readonly Histogram<long> _visibilityLatency;
    private readonly Counter<long> _visibilityErrorWithType;
    private readonly Counter<long> _visibilityErrors;

    private readonly Histogram<long> _scheduleToStart;
    private readonly Counter<long> _shardCreated;
    private readonly Counter<long> _shardRemoved;
    private readonly Counter<long> _cellLeaseErrors;
    private readonly Counter<long> _taskErrors;
    private readonly Counter<long> _queuePrepareFailures;
    private readonly Counter<long> _taskTerminalFailures;
    private readonly Counter<long> _membershipChanged;
    private readonly Counter<long> _membershipFailures;
    private readonly Counter<long> _ruleDecodeFailures;
    private readonly Counter<long> _tokenNamespaceMismatches;
    private volatile int _liveMembers;

    private readonly Counter<long>[] _workflowClosed;
    private readonly Histogram<long> _workflowScheduleToClose;
    private readonly Counter<long> _activitySuccess;
    private readonly Counter<long> _activityFail;
    private readonly Counter<long> _activityTaskFail;
    private readonly Counter<long> _activityCancel;
    private readonly Counter<long> _activityTaskTimeout;
    private readonly Counter<long> _activityTimeout;
    private readonly Histogram<long> _activityEndToEnd;
    private readonly Histogram<long> _activityStartToClose;
    private readonly Histogram<long> _activityScheduleToClose;
    private readonly Counter<long> _nexusRequests;
    private readonly Histogram<long> _nexusLatency;
    private readonly Counter<long> _nexusSuccess;
    private readonly Counter<long> _nexusFail;
    private readonly Counter<long> _nexusCancel;
    private readonly Counter<long> _nexusTimeout;
    private readonly Histogram<long> _nexusScheduleToStart;
    private readonly Histogram<long> _nexusStartToClose;
    private readonly Histogram<long> _nexusScheduleToClose;
    private readonly Counter<long> _speculativeCommits;
    private readonly Counter<long> _speculativeRollbacks;
    private readonly Counter<long> _speculativeLost;

    public SeyirMetrics(IMeterFactory meters)
    {
        ArgumentNullException.ThrowIfNull(meters);
        _meter = meters.Create(Name);

        _serviceRequests = _meter.CreateCounter<long>("service_requests", description: "RPC istekleri (operation, namespace).");
        _serviceLatency = _meter.CreateHistogram("service_latency", "ms", "RPC süresi.", advice: MillisecondBuckets);
        _serviceErrorWithType = _meter.CreateCounter<long>("service_error_with_type", description: "RPC hataları, error_type etiketiyle.");
        _serviceErrors = _meter.CreateCounter<long>("service_errors", description: "Beklenmeyen RPC hataları (istemci hataları sayılmaz).");
        _serviceResourceExhausted = _meter.CreateCounter<long>("service_errors_resource_exhausted", description: "Sınır yüzünden reddedilen istekler.");

        _persistenceRequests = _meter.CreateCounter<long>("persistence_requests", description: "Store çağrıları (operation).");
        _persistenceLatency = _meter.CreateHistogram("persistence_latency", "ms", "Store çağrısı süresi.", advice: MillisecondBuckets);
        _persistenceErrorWithType = _meter.CreateCounter<long>("persistence_error_with_type", description: "Store hataları, error_type etiketiyle.");
        _persistenceErrors = _meter.CreateCounter<long>("persistence_errors", description: "Store hataları (iptal sayılmaz).");
        _visibilityRequests = _meter.CreateCounter<long>("visibility_persistence_requests", description: "Görünürlük deposu çağrıları (operation).");
        _visibilityLatency = _meter.CreateHistogram("visibility_persistence_latency", "ms", "Görünürlük deposu çağrısı süresi.", advice: MillisecondBuckets);
        _visibilityErrorWithType = _meter.CreateCounter<long>("visibility_persistence_error_with_type", description: "Görünürlük deposu hataları, error_type etiketiyle.");
        _visibilityErrors = _meter.CreateCounter<long>("visibility_persistence_errors", description: "Görünürlük deposu hataları (iptal sayılmaz).");

        _scheduleToStart = _meter.CreateHistogram("task_schedule_to_start_latency", "ms", "Turn ya da activity denemesinin zamanlanmasından bir runner'a verilmesine (poll) kadar geçen süre.", advice: MillisecondBuckets);
        _shardCreated = _meter.CreateCounter<long>("sharditem_created_count", description: "Devralınan cell'ler (Temporal: shard).");
        _shardRemoved = _meter.CreateCounter<long>("sharditem_removed_count", description: "Kaybedilen cell'ler.");
        _cellLeaseErrors = _meter.CreateCounter<long>("seyir_cell_lease_errors", description: "Cell devralma ve kira yenileme hataları (event etiketiyle).");
        _taskErrors = _meter.CreateCounter<long>("task_errors", description: "Kuyruk işleyicisinin yeniden denenecek sayfa hataları (task_category).");
        _queuePrepareFailures = _meter.CreateCounter<long>("seyir_queue_prepare_failures",
            description: "Başarısız toplu sayfa hazırlıkları (task_category); sayfa task başına işlendi.");
        _taskTerminalFailures = _meter.CreateCounter<long>("task_terminal_failures", description: "Park kuyruğuna taşınan, elle inceleme bekleyen task'lar.");
        _membershipChanged = _meter.CreateCounter<long>("membership_changed_count", description: "Canlı üye kümesinin değiştiği heartbeat'ler.");
        _membershipFailures = _meter.CreateCounter<long>("seyir_membership_heartbeat_failures", description: "Başarısız üyelik heartbeat'leri.");
        _ruleDecodeFailures = _meter.CreateCounter<long>("seyir_rule_decode_failures",
            description: "Bu düğümün okuyup çözemediği (atladığı) workflow kuralı kayıtları; her kural bir kez sayılır.");
        _tokenNamespaceMismatches = _meter.CreateCounter<long>("seyir_token_namespace_mismatch",
            description: "İstekteki namespace'i görev jetonununkiyle uyuşmayan jetonlu RPC'ler (operation, enforced: reddedildi mi).");
        _meter.CreateObservableGauge("seyir_cluster_live_members", () => _liveMembers, description: "Bu düğümün gördüğü canlı üye sayısı.");
        _meter.CreateObservableGauge("seyir_held_workflows", ObserveHeldWorkflows,
            description: "Çalışan ve bir Hold kuralına uyan workflow'lar (görünürlük deposundan, dakikada bir; yalnızca sayan düğüm yazar).");
        _meter.CreateObservableGauge("seyir_held_tasks", () => HeldTasks?.Invoke() ?? 0,
            description: "Bu düğümün lane'lerinde workflow kuralıyla park edilmiş task'lar.");
        _meter.CreateObservableCounter("seyir_queue_reads", () => ObserveQueueReads(s => s.Reads),
            description: "Cell kuyruğu okumaları (task_category, reason: notified, forced, due, next_alarm).");
        _meter.CreateObservableCounter("seyir_queue_reads_empty", () => ObserveQueueReads(s => s.EmptyReads),
            description: "Hiç task döndürmeyen cell kuyruğu okumaları (task_category, reason).");
        _meter.CreateObservableCounter("seyir_queue_read_tasks", () => ObserveQueueReads(s => s.Tasks),
            description: "Cell kuyruğu okumalarının döndürdüğü task'lar (task_category, reason).");
        _meter.CreateObservableCounter("seyir_alarm_tasks", () => ObserveAlarmOutcomes(s => s.Count),
            description: "İşlenen alarmlar (task_type, outcome: handled, stale, closed, not_found, other; source: cache, closed_runs, store).");
        _meter.CreateObservableCounter("seyir_alarm_task_time", () => ObserveAlarmOutcomes(s => s.Ticks / TimeSpan.TicksPerMillisecond),
            unit: "ms", description: "Alarm işlemede geçen toplam süre (task_type, outcome, source).");

        _workflowClosed = new Counter<long>[(int)WorkflowExecutionStatus.Paused + 1];
        foreach (var (status, name) in new[]
        {
            (WorkflowExecutionStatus.Completed, "workflow_success"), (WorkflowExecutionStatus.Canceled, "workflow_cancel"),
            (WorkflowExecutionStatus.Failed, "workflow_failed"), (WorkflowExecutionStatus.TimedOut, "workflow_timeout"),
            (WorkflowExecutionStatus.Terminated, "workflow_terminate"), (WorkflowExecutionStatus.ContinuedAsNew, "workflow_continued_as_new"),
        })
        {
            _workflowClosed[(int)status] = _meter.CreateCounter<long>(name, description: "Kapanan run'lar (Temporal: workflow completion stats).");
        }
        _workflowScheduleToClose = _meter.CreateHistogram("workflow_schedule_to_close_latency", "ms", "Run'ın başlangıcından kapanışına.", advice: MillisecondBuckets);
        _activitySuccess = _meter.CreateCounter<long>("activity_success", description: "Başarıyla biten activity'ler (yeniden denemeler sayılmaz).");
        _activityFail = _meter.CreateCounter<long>("activity_fail", description: "Başarısız olup artık yeniden denenmeyecek activity'ler.");
        _activityTaskFail = _meter.CreateCounter<long>("activity_task_fail", description: "Başarısız activity denemeleri (yeniden denemeler dahil).");
        _activityCancel = _meter.CreateCounter<long>("activity_cancel", description: "İptal edilen activity'ler.");
        _activityTaskTimeout = _meter.CreateCounter<long>("activity_task_timeout", description: "Activity deneme zaman aşımları (yeniden denemeler dahil).");
        _activityTimeout = _meter.CreateCounter<long>("activity_timeout", description: "Son zaman aşımları (yeniden denenmeyecek).");
        _activityEndToEnd = _meter.CreateHistogram("activity_end_to_end_latency", "ms", "Deneme süresi (Temporal: eski ad, activity_start_to_close_latency ile aynı).", advice: MillisecondBuckets);
        _activityStartToClose = _meter.CreateHistogram("activity_start_to_close_latency", "ms", "Deneme süresi.", advice: MillisecondBuckets);
        _activityScheduleToClose = _meter.CreateHistogram("activity_schedule_to_close_latency", "ms", "İlk zamanlamadan son sonuca (yeniden denemeler ve beklemeler dahil).", advice: MillisecondBuckets);
        _nexusRequests = _meter.CreateCounter<long>("nexus_outbound_requests", description: "Worker'a verilen Nexus çağrıları (method, outcome).");
        _nexusLatency = _meter.CreateHistogram("nexus_outbound_latency", "ms", "Nexus çağrısının süresi.", advice: MillisecondBuckets);
        _nexusSuccess = _meter.CreateCounter<long>("nexus_operation_success", description: "Başarıyla biten Nexus işlemleri.");
        _nexusFail = _meter.CreateCounter<long>("nexus_operation_fail", description: "Başarısız biten Nexus işlemleri (reason).");
        _nexusCancel = _meter.CreateCounter<long>("nexus_operation_cancel", description: "İptal edilmiş olarak biten Nexus işlemleri.");
        _nexusTimeout = _meter.CreateCounter<long>("nexus_operation_timeout", description: "Zaman aşımına uğrayan Nexus işlemleri (timeout_type).");
        _nexusScheduleToStart = _meter.CreateHistogram("nexus_operation_schedule_to_start_latency", "ms", "Zamanlanmadan başlamaya (başlamadan bittiyse bitişe).", advice: MillisecondBuckets);
        _nexusStartToClose = _meter.CreateHistogram("nexus_operation_start_to_close_latency", "ms", "Eşzamansız işlemin başlamasından bitişine.", advice: MillisecondBuckets);
        _nexusScheduleToClose = _meter.CreateHistogram("nexus_operation_schedule_to_close_latency", "ms", "Zamanlanmadan bitişe.", advice: MillisecondBuckets);
        _speculativeCommits = _meter.CreateCounter<long>("speculative_workflow_task_commits", description: "Atılamayıp kalıcı yazılan spekülatif turn'ler (reason).");
        _speculativeRollbacks = _meter.CreateCounter<long>("speculative_workflow_task_rollbacks", description: "Hiçbir şey yazılmadan atılan spekülatif turn'ler.");
        _speculativeLost = _meter.CreateCounter<long>("seyir_speculative_workflow_task_lost", description: "Yazılamadan kaybolan spekülatif turn'ler; bekleyen update ve query'ler yeniden denenir.");
    }

    /// <summary>
    /// Namespace kayıtlı mı (eşzamanlı, depoya gitmeden; Temporal: namespace önbelleğinden etiket). Verilmezse her ad
    /// kabul edilir (testler, gömülü kullanım).
    /// </summary>
    public Func<string, bool>? NamespaceKnown { get; set; }

    /// <summary>Durdurulan workflow sayısı (<c>SeyirNode.HeldWorkflows</c>); null: bu düğüm saymıyor.</summary>
    public Func<long?>? HeldWorkflows { get; set; }

    /// <summary>Park edilmiş task sayısı (<c>SeyirNode.ParkedTasks</c>).</summary>
    public Func<long>? HeldTasks { get; set; }

    private IEnumerable<Measurement<long>> ObserveHeldWorkflows()
    {
        if (HeldWorkflows?.Invoke() is { } n)
        {
            yield return new Measurement<long>(n);
        }
    }

    /// <summary>
    /// Etiket olarak yazılacak namespace: boşsa, kayıtlı değilse (ya da silindiyse) veya ayrı ad sınırı aşıldıysa
    /// <see cref="Unknown"/>.
    /// </summary>
    public string BoundNamespace(string ns) =>
        string.IsNullOrEmpty(ns) || (NamespaceKnown is { } known && !known(ns)) ? Unknown : Bound(_namespaces, ns, MaxNamespaces);

    private string TaskQueueTag(string? queue) => BreakdownByTaskQueue ? Bound(_taskQueues, queue, MaxTagValues) : Omitted;

    /// <summary>Sınırlı küme: boş değer ya da sınırdan sonra gelen yeni değer <see cref="Unknown"/> (eşzamanlı eklemede sınır az aşılabilir).</summary>
    private static string Bound(ConcurrentDictionary<string, byte> seen, string? value, int max)
    {
        if (string.IsNullOrEmpty(value))
        {
            return Unknown;
        }
        if (seen.ContainsKey(value))
        {
            return value;
        }
        if (seen.Count >= max)
        {
            return Unknown;
        }
        seen.TryAdd(value, 0);
        return value;
    }

    // ------------------------------------------------------------------ workflow ve activity (IFlowObserver)

    /// <summary>
    /// Commit edilmiş işlemin gözlemleri Temporal'ın history metriklerine (workflow/metrics.go): kapanış sayaçları,
    /// activity sonuçları ve süreleri, task_schedule_to_start_latency, spekülatif turn sayaçları. Activity metrikleri
    /// activity'nin kendi task queue'suyla, sticky turn normal kuyruğun adıyla etiketlenir (Temporal gibi).
    /// </summary>
    public void Observed(string ns, string workflowType, string taskQueue, IReadOnlyList<FlowObservation> observations)
    {
        ArgumentNullException.ThrowIfNull(observations);
        string tagNs = BoundNamespace(ns);
        string tagType = Bound(_workflowTypes, workflowType, MaxTagValues);
        foreach (var o in observations)
        {
            switch (o.Kind)
            {
                case FlowObservationKind.WorkflowClosed:
                    RecordWorkflowClosed(tagNs, tagType, TaskQueueTag(o.TaskQueue ?? taskQueue), o);
                    break;
                case FlowObservationKind.ActivityClosed or FlowObservationKind.ActivityAttemptFailed:
                    RecordActivity(tagNs, tagType, TaskQueueTag(o.TaskQueue ?? taskQueue), o);
                    break;
                case FlowObservationKind.TaskStarted when o.Total is { } latency && latency >= TimeSpan.Zero:
                    // Temporal: GetPerTaskQueuePartitionTypeScope (taskqueue, task_type, partition) + işlem adı.
                    var started = new TagList
                    {
                        { "service_name", History },
                        { "operation", o.TaskType == FlowMachine.TaskTypeActivity ? "RecordActivityTaskStarted" : "RecordWorkflowTaskStarted" },
                        { "namespace", tagNs }, { "taskqueue", TaskQueueTag(o.TaskQueue ?? taskQueue) }, { "task_type", o.TaskType },
                        { "partition", o.Sticky ? "__sticky__" : "__normal__" },
                    };
                    _scheduleToStart.Record(Milliseconds(latency), started);
                    break;
                case FlowObservationKind.NexusStarted or FlowObservationKind.NexusClosed:
                    RecordNexus(tagNs, tagType, o);
                    break;
                case FlowObservationKind.SpeculativeCommitted:
                    var commit = new TagList { { "service_name", History }, { "namespace", tagNs }, { "reason", o.Reason } };
                    _speculativeCommits.Add(1, commit);
                    break;
                case FlowObservationKind.SpeculativeRolledBack:
                    var rollback = new TagList { { "service_name", History }, { "namespace", tagNs } };
                    _speculativeRollbacks.Add(1, rollback);
                    break;
            }
        }
    }

    public void SpeculativeTurnLost(string ns)
    {
        var tags = new TagList { { "service_name", History }, { "namespace", BoundNamespace(ns) } };
        _speculativeLost.Add(1, tags);
    }

    private void RecordWorkflowClosed(string ns, string workflowType, string taskQueue, FlowObservation o)
    {
        if ((int)o.Status >= _workflowClosed.Length || _workflowClosed[(int)o.Status] is not { } counter)
        {
            return;
        }
        var tags = new TagList
        {
            { "service_name", History }, { "operation", "CompletionStats" }, { "namespace", ns }, { "taskqueue", taskQueue },
            { "workflowType", workflowType },
        };
        counter.Add(1, tags);
        if (o.Total is { } total && total > TimeSpan.Zero)
        {
            _workflowScheduleToClose.Record(Milliseconds(total), tags);
        }
    }

    /// <summary>Temporal: RecordActivityCompletionMetrics. İşlem adı sonucu veren yola göre.</summary>
    private void RecordActivity(string ns, string workflowType, string taskQueue, FlowObservation o)
    {
        bool closed = o.Kind == FlowObservationKind.ActivityClosed;
        string operation = o.Result switch
        {
            ActivityResult.Succeeded => "RespondActivityTaskCompleted",
            ActivityResult.Canceled => "RespondActivityTaskCanceled",
            ActivityResult.TimedOut => "TimerActiveTaskActivityTimeout",
            _ => "RespondActivityTaskFailed",
        };
        var tags = new TagList
        {
            { "service_name", History }, { "operation", operation }, { "namespace", ns }, { "taskqueue", taskQueue },
            { "workflowType", workflowType }, { "activityType", Bound(_activityTypes, o.ActivityType, MaxTagValues) },
        };
        if (o.AttemptDuration is { } attempt && attempt >= TimeSpan.Zero)
        {
            _activityEndToEnd.Record(Milliseconds(attempt), tags);
            _activityStartToClose.Record(Milliseconds(attempt), tags);
        }
        if (closed && o.Total is { } total && total >= TimeSpan.Zero)
        {
            _activityScheduleToClose.Record(Milliseconds(total), tags);
        }
        switch (o.Result)
        {
            case ActivityResult.Failed:
                _activityTaskFail.Add(1, tags);
                if (closed)
                {
                    _activityFail.Add(1, tags);
                }
                break;
            case ActivityResult.Canceled:
                _activityCancel.Add(1, tags);
                break;
            case ActivityResult.Succeeded:
                _activitySuccess.Add(1, tags);
                break;
            case ActivityResult.TimedOut:
                var timeout = tags;
                timeout.Add("timeout_type", TimeoutName(o.TimeoutType));
                _activityTaskTimeout.Add(1, timeout);
                if (closed)
                {
                    _activityTimeout.Add(1, timeout);
                }
                break;
        }
    }

    /// <summary>Temporal: emitOperationOutcome ve emitScheduleToStartLatency.</summary>
    private void RecordNexus(string ns, string workflowType, FlowObservation o)
    {
        var tags = new TagList
        {
            { "service_name", History }, { "namespace", ns }, { "nexus_endpoint", Bound(_nexusEndpoints, o.Endpoint, MaxTagValues) }, { "workflowType", workflowType },
        };
        long total = Milliseconds(o.Total ?? TimeSpan.Zero);
        if (o.Kind == FlowObservationKind.NexusStarted)
        {
            _nexusScheduleToStart.Record(total, tags);
            return;
        }
        var counted = tags;
        (var counter, string outcome) = o.Result switch
        {
            ActivityResult.Succeeded => (_nexusSuccess, "succeeded"),
            ActivityResult.Canceled => (_nexusCancel, "canceled"),
            ActivityResult.TimedOut => (_nexusTimeout, "timed_out"),
            _ => (_nexusFail, "failed"),
        };
        if (o.Result == ActivityResult.TimedOut)
        {
            counted.Add("timeout_type", TimeoutName(o.TimeoutType));
        }
        else if (o.Result == ActivityResult.Failed)
        {
            counted.Add("reason", o.Reason);
        }
        counter.Add(1, counted);
        var closed = tags;
        closed.Add("outcome", outcome);
        _nexusScheduleToClose.Record(total, closed);
        if (o.AttemptDuration is { } running)
        {
            _nexusStartToClose.Record(Milliseconds(running), closed);
        }
        else
        {
            _nexusScheduleToStart.Record(total, tags);
        }
    }

    public void NexusCalled(string ns, string endpoint, string method, string outcome, TimeSpan elapsed)
    {
        var tags = new TagList
        {
            { "service_name", History }, { "namespace", BoundNamespace(ns) }, { "destination", Bound(_nexusEndpoints, endpoint, MaxTagValues) },
            { "method", method }, { "outcome", outcome },
        };
        _nexusRequests.Add(1, tags);
        _nexusLatency.Record(Milliseconds(elapsed), tags);
    }

    /// <summary>Temporal'ın enum adı (api-go kısa biçimi: ScheduleToStart).</summary>
    private static string TimeoutName(TimeoutType type) => type switch
    {
        TimeoutType.StartToClose => "StartToClose",
        TimeoutType.ScheduleToStart => "ScheduleToStart",
        TimeoutType.ScheduleToClose => "ScheduleToClose",
        TimeoutType.Heartbeat => "Heartbeat",
        _ => "Unspecified",
    };

    private static long Milliseconds(TimeSpan duration) => (long)duration.TotalMilliseconds;

    /// <summary>Testler için: bu örneğin meter'ı (süreç genelindeki dinleyicide kendi sunucusunu süzmek için).</summary>
    public Meter Meter => _meter;

    // ------------------------------------------------------------------ RPC

    /// <summary>RPC başladı (Temporal: service_requests isteğin başında sayılır; bekleyen long poll'lar da görünür).</summary>
    public void RecordRequestStarted(string service, string operation, string ns)
    {
        var tags = new TagList { { "service_name", service }, { "operation", operation }, { "namespace", ns } };
        _serviceRequests.Add(1, tags);
    }

    /// <summary>RPC bitti (Temporal: TelemetryInterceptor + RequestErrorHandler).</summary>
    /// <param name="errorType">Hata yoksa null; varsa Temporal'ın hata türü adı (ör. serviceerror.NotFound).</param>
    /// <param name="expected">İstemci kaynaklı hata (Temporal: isExpectedError); <c>service_errors</c>'a sayılmaz.</param>
    public void RecordRequestFinished(string service, string operation, string ns, long milliseconds, string? errorType = null, bool expected = false)
    {
        var tags = new TagList { { "service_name", service }, { "operation", operation }, { "namespace", ns } };
        _serviceLatency.Record(milliseconds, tags);
        if (errorType is null)
        {
            return;
        }
        var typed = tags;
        typed.Add("error_type", errorType);
        _serviceErrorWithType.Add(1, typed);
        if (errorType == "serviceerror.ResourceExhausted")
        {
            _serviceResourceExhausted.Add(1, tags);
        }
        if (!expected)
        {
            _serviceErrors.Add(1, tags);
        }
    }

    // ------------------------------------------------------------------ kalıcılık

    /// <summary>
    /// Bir store çağrısı (Temporal: persistence metricEmitter). <paramref name="expected"/> hatalar (iptal, koşul
    /// çakışması) türüyle sayılır ama <c>persistence_errors</c>'a girmez (Temporal: ConditionFailed, ShardOwnershipLost).
    /// Store çağrıları namespace bilmez: <c>namespace</c> etiketi <see cref="Unknown"/>.
    /// </summary>
    /// <param name="visibility">Görünürlük deposu çağrısı: <c>visibility_persistence_*</c> metrikleri (Temporal gibi ayrı).</param>
    public void RecordPersistence(string service, string operation, long milliseconds, string? errorType = null, bool expected = false,
        bool visibility = false)
    {
        var tags = new TagList { { "service_name", service }, { "operation", operation }, { "namespace", Unknown } };
        (visibility ? _visibilityRequests : _persistenceRequests).Add(1, tags);
        (visibility ? _visibilityLatency : _persistenceLatency).Record(milliseconds, tags);
        if (errorType is null)
        {
            return;
        }
        var typed = tags;
        typed.Add("error_type", errorType);
        (visibility ? _visibilityErrorWithType : _persistenceErrorWithType).Add(1, typed);
        if (!expected)
        {
            (visibility ? _visibilityErrors : _persistenceErrors).Add(1, tags);
        }
    }

    // ------------------------------------------------------------------ lane ve cell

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
                // Cell kimliği etiket değil (16384'e kadar seri); log satırında var.
                tags.Add("event", change);
                _cellLeaseErrors.Add(1, tags);
                break;
        }
    }

    /// <summary>Temporal'ın task kategorisi adı: dispatch transfer'e, alarm timer'a, relay outbound'a karşılık gelir. Nexus çağrıları Temporal'da da outbound'dur; burada ayrı kuyruk oldukları için ayrı ad alır.</summary>
    public static string TaskCategoryOf(CellQueueKind kind) => kind switch
    {
        CellQueueKind.Dispatch => "transfer",
        CellQueueKind.Alarm => "timer",
        CellQueueKind.Relay => "outbound",
        CellQueueKind.Catalog => "visibility",
        CellQueueKind.Outbound => "nexus",
        _ => "other",
    };

    private static string ReasonName(QueueReadReason reason) => reason switch
    {
        QueueReadReason.Notified => "notified",
        QueueReadReason.Forced => "forced",
        QueueReadReason.Due => "due",
        QueueReadReason.NextAlarm => "next_alarm",
        _ => "other",
    };

    private IEnumerable<Measurement<long>> ObserveQueueReads(Func<QueueReadSample, long> value)
    {
        if (QueueReads is not { } counters)
        {
            yield break;
        }
        foreach (var sample in counters.Read())
        {
            yield return new Measurement<long>(value(sample), new TagList
            {
                { "service_name", History }, { "task_category", TaskCategoryOf(sample.Kind) }, { "reason", ReasonName(sample.Reason) },
            });
        }
    }

    private static string OutcomeName(AlarmOutcome outcome) => outcome switch
    {
        AlarmOutcome.Handled => "handled",
        AlarmOutcome.Stale => "stale",
        AlarmOutcome.Closed => "closed",
        AlarmOutcome.NotFound => "not_found",
        _ => "other",
    };

    private IEnumerable<Measurement<long>> ObserveAlarmOutcomes(Func<AlarmOutcomeSample, long> value)
    {
        if (AlarmOutcomes is not { } counters)
        {
            yield break;
        }
        foreach (var sample in counters.Read())
        {
            yield return new Measurement<long>(value(sample), new TagList
            {
                { "service_name", History }, { "task_type", AlarmProcessor.TaskTypeOf(sample.Kind) },
                { "outcome", OutcomeName(sample.Outcome) }, { "source", sample.Source switch { AlarmSource.Cache => "cache", AlarmSource.ClosedRuns => "closed_runs", _ => "store" } },
            });
        }
    }

    public void RecordPrepareFailure(string category)
    {
        var tags = new TagList { { "service_name", History }, { "task_category", category } };
        _queuePrepareFailures.Add(1, tags);
    }

    public void RecordProcessorError(string category)
    {
        var tags = new TagList { { "service_name", History }, { "task_category", category } };
        _taskErrors.Add(1, tags);
    }

    public void RecordParkedTask(string category)
    {
        var tags = new TagList { { "service_name", History }, { "task_category", category } };
        _taskTerminalFailures.Add(1, tags);
    }

    public void RecordMembershipChange(int liveMembers)
    {
        _membershipChanged.Add(1, new KeyValuePair<string, object?>("service_name", History));
        _liveMembers = liveMembers;
    }

    public void RecordMembershipFailure() => _membershipFailures.Add(1, new KeyValuePair<string, object?>("service_name", History));

    /// <summary>Görev jetonu namespace uyuşmazlığı. Namespace etiketi yok: istemcinin yazdığı ad seri sayısını şişirmesin.</summary>
    public void RecordTokenNamespaceMismatch(string operation, bool enforced) => _tokenNamespaceMismatches.Add(1,
        new KeyValuePair<string, object?>("service_name", Frontend), new KeyValuePair<string, object?>("operation", operation),
        new KeyValuePair<string, object?>("enforced", enforced));

    public void RecordRuleDecodeFailure() => _ruleDecodeFailures.Add(1, new KeyValuePair<string, object?>("service_name", History));

    public void Dispose() => _meter.Dispose();
}
