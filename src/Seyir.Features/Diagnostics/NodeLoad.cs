using System.Collections.Frozen;
using System.Diagnostics.Metrics;
using Microsoft.Extensions.Hosting;

namespace Seyir.Features.Diagnostics;

/// <summary>
/// Bir düğümün bir örnekleme aralığındaki yükü (<see cref="NodeLoadMonitor"/>). Oranlar aralık boyunca; p95 değerleri kova
/// üst sınırıdır (aralıktaki en büyük değerle sınırlı) ve aralıkta <see cref="NodeLoadMonitor.MinLatencyCount"/>'tan az
/// ölçüm varsa null. Npgsql ve Kestrel alanları o kaynak bu süreçte yoksa null.
/// </summary>
public sealed class NodeLoadSample
{
    public DateTimeOffset Time { get; init; }
    public TimeSpan Interval { get; init; }
    public double CpuPercent { get; init; }
    public double WorkingSetMb { get; init; }
    public double AllocatedMbPerSecond { get; init; }
    public double GcPausePercent { get; init; }
    public int Gen2Collections { get; init; }
    public double ThreadPoolDelayMs { get; init; }
    public long ThreadPoolQueue { get; init; }
    public int ThreadPoolThreads { get; init; }
    public double LockContentionsPerSecond { get; init; }
    public double RpcPerSecond { get; init; }
    public double? RpcP95Ms { get; init; }
    public long RpcErrors { get; init; }
    public long RpcResourceExhausted { get; init; }
    public double StorePerSecond { get; init; }
    public double? StoreP95Ms { get; init; }
    public long StoreErrors { get; init; }
    public double? ScheduleToStartP95Ms { get; init; }
    /// <summary>Workflow task'larının (turn) schedule-to-start p95'i.</summary>
    public double? WorkflowTaskScheduleToStartP95Ms { get; init; }
    /// <summary>Activity denemelerinin schedule-to-start p95'i.</summary>
    public double? ActivityScheduleToStartP95Ms { get; init; }
    /// <summary>Aralıkta en geç verilen görevin task queue'su ve türü ("Workflow" ya da "Activity"); görev yoksa boş.</summary>
    public string SlowestTaskQueue { get; init; } = "";
    public string SlowestTaskType { get; init; } = "";
    public double SlowestScheduleToStartMs { get; init; }
    public long TaskErrors { get; init; }
    public long ParkedTasks { get; init; }
    public double? DbConnectionsUsed { get; init; }
    public double? DbConnectionsMax { get; init; }
    public double? DbPendingRequests { get; init; }
    public long? DbTimeouts { get; init; }
    public double? HttpConnections { get; init; }
    public double? HttpQueuedRequests { get; init; }
    public double? HttpQueuedConnections { get; init; }
    public double WriteWaitAvgMs { get; init; }
    public long WriteWaits { get; init; }
    public long SlowWriteWaits { get; init; }
    public long FlowCacheHits { get; init; }
    public long FlowCacheMisses { get; init; }
    public long FlowCacheEvictions { get; init; }

    /// <summary>Atılanlardan bayt sınırı (<c>MaxCachedBytes</c>) için olanlar.</summary>
    public long FlowCacheByteEvictions { get; init; }
    public double? SqliteWritesPerSecond { get; init; }
    public double? SqliteWriteWaitAvgMs { get; init; }
    public double QueueBehindMs { get; init; }
    public string QueueBehindKind { get; init; } = "";
    public int QueueBehindCell { get; init; }
}

/// <summary>
/// Düğümün sürekli açık yük örnekleyicisi (plan F4): <see cref="Interval"/>'da bir örnek alır, son <see cref="Capacity"/>
/// örneği (≈10 dk) bellekte tutar. Dış bağımlılık yoktur: süreç sayaçları <see cref="Environment"/>, <see cref="GC"/>,
/// <see cref="ThreadPool"/> ve <see cref="Monitor"/>'dan; Seyir'in kendi metrikleri, Kestrel ve Npgsql bir
/// <see cref="MeterListener"/> ile okunur. Seyir ve Kestrel meter'ları bu host'un <see cref="IMeterFactory"/>'sinden
/// gelenlerle sınırlıdır (aynı süreçte birden çok sunucu: testler); Npgsql'in meter'ı süreç geneldir.
/// </summary>
/// <remarks>
/// Örnekleme kendi thread'inde çalışır: thread pool tıkandığında da örnek alınır ve tıkanma, thread pool'a konan bir
/// sondanın (<see cref="NodeLoadSample.ThreadPoolDelayMs"/>) gecikmesiyle görünür. Long poll'lar RPC süresine katılmaz.
/// </remarks>
public sealed class NodeLoadMonitor : IHostedService, IDisposable
{
    public static readonly TimeSpan Interval = TimeSpan.FromSeconds(5);

    /// <summary>Bellekte tutulan örnek sayısı: <see cref="Interval"/> ile 10 dakika.</summary>
    public const int Capacity = 120;

    /// <summary>p95'in hesaplanması için aralıktaki en az ölçüm.</summary>
    public const int MinLatencyCount = 5;

    internal const string SeyirMeter = "Seyir"; // SeyirMetrics.Name (Observability'ye bağımlılık kurulmaz)
    internal const string KestrelMeter = "Microsoft.AspNetCore.Server.Kestrel";
    internal const string NpgsqlMeter = "Npgsql";

    /// <summary>
    /// Üyeliğin ayrı bağlantı havuzunun adı. Havuz göstergeleri iş yükünün havuzunu anlatır: bu havuz sayılsaydı boş duran
    /// bağlantıları dolu bir iş havuzunu gizlerdi (heartbeat'in gecikmesi üyelik tazeliğinden görünür).
    /// </summary>
    public const string MembershipPool = "seyir-membership";

    /// <summary>Süresi çağıranın ya da worker'ın beklemesiyle belirlenen RPC'ler (Temporal'ın long poll API'leri; query worker'ı bekler).</summary>
    private static readonly FrozenSet<string> LongPolls = new[]
    {
        "PollWorkflowTaskQueue", "PollActivityTaskQueue", "PollNexusTaskQueue", "PollWorkflowExecutionHistory",
        "PollWorkflowExecutionUpdate", "UpdateWorkflowExecution", "ExecuteMultiOperation", "PollActivityExecution",
        "QueryWorkflow", "OfferQuery",
    }.ToFrozenSet(StringComparer.Ordinal);

    private enum Target
    {
        RpcLatency, RpcErrors, RpcExhausted, StoreLatency, StoreErrors, ScheduleToStart, TaskErrors, Parked,
        DbCount, DbMax, DbPending, DbTimeouts, HttpConnections, HttpQueuedRequests, HttpQueuedConnections,
    }

    private static readonly FrozenDictionary<string, Target> SeyirInstruments = new Dictionary<string, Target>
    {
        ["service_latency"] = Target.RpcLatency,
        ["service_errors"] = Target.RpcErrors,
        ["service_errors_resource_exhausted"] = Target.RpcExhausted,
        ["persistence_latency"] = Target.StoreLatency,
        ["visibility_persistence_latency"] = Target.StoreLatency,
        ["persistence_errors"] = Target.StoreErrors,
        ["visibility_persistence_errors"] = Target.StoreErrors,
        ["task_schedule_to_start_latency"] = Target.ScheduleToStart,
        ["task_errors"] = Target.TaskErrors,
        ["task_terminal_failures"] = Target.Parked,
    }.ToFrozenDictionary(StringComparer.Ordinal);

    private static readonly FrozenDictionary<string, Target> NpgsqlInstruments = new Dictionary<string, Target>
    {
        ["db.client.connection.count"] = Target.DbCount,
        ["db.client.connection.max"] = Target.DbMax,
        ["db.client.connection.npgsql.pending_requests"] = Target.DbPending,
        ["db.client.connection.npgsql.timeouts"] = Target.DbTimeouts,
    }.ToFrozenDictionary(StringComparer.Ordinal);

    private static readonly FrozenDictionary<string, Target> KestrelInstruments = new Dictionary<string, Target>
    {
        ["kestrel.active_connections"] = Target.HttpConnections,
        ["kestrel.queued_requests"] = Target.HttpQueuedRequests,
        ["kestrel.queued_connections"] = Target.HttpQueuedConnections,
    }.ToFrozenDictionary(StringComparer.Ordinal);

    private readonly IMeterFactory _factory;
    private readonly TimeProvider _time;
    private readonly Core.NodeCounters? _counters;
    private readonly Node.SeyirNode? _node;
    private Core.NodeCountersSnapshot _prevCounters;
    private readonly MeterListener _listener = new();
    private readonly Lock _sampleLock = new();
    private readonly Lock _ringLock = new();
    private readonly NodeLoadSample[] _ring = new NodeLoadSample[Capacity];
    private readonly ManualResetEventSlim _stop = new();
    private int _ringCount;
    private int _ringNext;
    private Thread? _thread;

    private readonly Latency _rpc = new();
    private readonly Latency _store = new();
    private readonly Latency _scheduleToStart = new();
    private readonly Latency _workflowTaskScheduleToStart = new();
    private readonly Latency _activityScheduleToStart = new();
    private readonly Lock _slowestLock = new();
    private double _slowestMs; // kilitsiz ön okuma için; değişiklik kilit altında
    private string _slowestQueue = "";
    private string _slowestType = "";
    private long _rpcErrors, _rpcExhausted, _storeErrors, _taskErrors, _parked;
    private long _dbTimeouts; // sayaç olarak yayımlanırsa aralık toplamı
    private long _dbPending, _httpConnections, _httpQueuedRequests, _httpQueuedConnections; // UpDownCounter: koşan toplam
    private volatile bool _sawNpgsql, _sawKestrel, _dbTimeoutsSeen;

    // Gözlenebilir enstrümanlar yalnızca örnekleme thread'inde (RecordObservableInstruments içinde) yazılır.
    private double _obsDbUsed, _obsDbMax, _obsDbPending;
    private long _obsDbTimeouts, _prevObsDbTimeouts;
    private bool _obsDbTimeoutsSeen;

    private long _prevAt;
    private TimeSpan _prevCpu;
    private long _prevAllocated;
    private TimeSpan _prevPause;
    private int _prevGen2;
    private long _prevContentions;

    private long _probeStart; // bekleyen sondanın başlangıcı; 0: bekleyen yok
    private double _probeLastMs;

    /// <param name="counters">Düğümün iç sayaçları (cell yazı bileti, flow cache, SQLite yazarı); verilmezse bu alanlar sıfır.</param>
    /// <param name="node">Kuyruk işleyicilerinin gecikmesi için; verilmezse sıfır.</param>
    public NodeLoadMonitor(IMeterFactory factory, TimeProvider? time = null, Core.NodeCounters? counters = null, Node.SeyirNode? node = null)
    {
        ArgumentNullException.ThrowIfNull(factory);
        _factory = factory;
        _time = time ?? TimeProvider.System;
        _counters = counters;
        _node = node;
        _listener.InstrumentPublished = Publish;
        _listener.SetMeasurementEventCallback<long>((i, v, tags, state) => Record(i, (Target)state!, v, tags));
        _listener.SetMeasurementEventCallback<int>((i, v, tags, state) => Record(i, (Target)state!, v, tags));
        _listener.SetMeasurementEventCallback<double>((i, v, tags, state) => Record(i, (Target)state!, v, tags));
        _listener.SetMeasurementEventCallback<float>((i, v, tags, state) => Record(i, (Target)state!, v, tags));
        _listener.Start();
        Prime();
    }

    /// <summary>
    /// Her örnekten sonra, örneği alan thread'de (<see cref="Run"/>) çağrılır (teşhis logu). Dinleyicinin istisnası
    /// örneklemeyi durdurmaz; dinleyici beklememelidir.
    /// </summary>
    public event Action<NodeLoadSample>? Sampled;

    /// <summary>En yeni en çok <paramref name="max"/> örnek, eskiden yeniye (0 ya da negatif: hepsi).</summary>
    public IReadOnlyList<NodeLoadSample> Recent(int max = 0)
    {
        lock (_ringLock)
        {
            int n = max > 0 ? Math.Min(max, _ringCount) : _ringCount;
            var list = new NodeLoadSample[n];
            for (int i = 0; i < n; i++)
            {
                list[i] = _ring[(_ringNext - n + i + Capacity) % Capacity];
            }
            return list;
        }
    }

    /// <summary>Şimdi bir örnek alır ve saklar (örnekleme thread'i ve testler).</summary>
    public NodeLoadSample Collect()
    {
        var sample = Sample();
        lock (_ringLock)
        {
            _ring[_ringNext] = sample;
            _ringNext = (_ringNext + 1) % Capacity;
            _ringCount = Math.Min(_ringCount + 1, Capacity);
        }
        Sampled?.Invoke(sample);
        return sample;
    }

    public Task StartAsync(CancellationToken cancellationToken)
    {
        lock (_sampleLock)
        {
            if (_thread is null && !_stop.IsSet)
            {
                _thread = new Thread(Run) { IsBackground = true, Name = "seyir-load" };
                _thread.Start();
            }
        }
        return Task.CompletedTask;
    }

    public Task StopAsync(CancellationToken cancellationToken)
    {
        _stop.Set();
        return Task.CompletedTask;
    }

    private void Run()
    {
        while (!_stop.Wait(Interval))
        {
            try
            {
                Collect();
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                // Bir örnek alınamadı (ör. kapanırken atılmış enstrüman): sıradaki aralıkta yeniden denenir.
            }
        }
    }

    private void Publish(Instrument instrument, MeterListener listener)
    {
        var meter = instrument.Meter;
        Target target;
        if (meter.Name == SeyirMeter && ReferenceEquals(meter.Scope, _factory) && SeyirInstruments.TryGetValue(instrument.Name, out target))
        {
            listener.EnableMeasurementEvents(instrument, target);
        }
        else if (meter.Name == KestrelMeter && ReferenceEquals(meter.Scope, _factory) && KestrelInstruments.TryGetValue(instrument.Name, out target))
        {
            _sawKestrel = true;
            listener.EnableMeasurementEvents(instrument, target);
        }
        else if (meter.Name == NpgsqlMeter && NpgsqlInstruments.TryGetValue(instrument.Name, out target))
        {
            _sawNpgsql = true;
            listener.EnableMeasurementEvents(instrument, target);
        }
    }

    private void Record<T>(Instrument instrument, Target target, T value, ReadOnlySpan<KeyValuePair<string, object?>> tags)
        where T : struct, IConvertible
    {
        if (target is Target.DbCount or Target.DbMax or Target.DbPending or Target.DbTimeouts && IsMembershipPool(tags))
        {
            return;
        }
        double v = value.ToDouble(System.Globalization.CultureInfo.InvariantCulture);
        switch (target)
        {
            case Target.RpcLatency:
                if (!IsLongPoll(tags))
                {
                    _rpc.Record(v);
                }
                break;
            case Target.StoreLatency:
                _store.Record(v);
                break;
            case Target.ScheduleToStart:
                _scheduleToStart.Record(v);
                RecordScheduleToStart(v, tags);
                break;
            case Target.RpcErrors:
                Interlocked.Add(ref _rpcErrors, (long)v);
                break;
            case Target.RpcExhausted:
                Interlocked.Add(ref _rpcExhausted, (long)v);
                break;
            case Target.StoreErrors:
                Interlocked.Add(ref _storeErrors, (long)v);
                break;
            case Target.TaskErrors:
                Interlocked.Add(ref _taskErrors, (long)v);
                break;
            case Target.Parked:
                Interlocked.Add(ref _parked, (long)v);
                break;
            case Target.DbCount:
                if (instrument.IsObservable && IsUsedConnection(tags))
                {
                    _obsDbUsed += v;
                }
                break;
            case Target.DbMax:
                if (instrument.IsObservable)
                {
                    _obsDbMax += v;
                }
                break;
            case Target.DbPending:
                if (instrument.IsObservable)
                {
                    _obsDbPending += v;
                }
                else
                {
                    Interlocked.Add(ref _dbPending, (long)v); // Npgsql 11: UpDownCounter, değişimi bildirir
                }
                break;
            case Target.DbTimeouts:
                if (instrument.IsObservable)
                {
                    (_obsDbTimeouts, _obsDbTimeoutsSeen) = (_obsDbTimeouts + (long)v, true);
                }
                else
                {
                    _dbTimeoutsSeen = true;
                    Interlocked.Add(ref _dbTimeouts, (long)v);
                }
                break;
            case Target.HttpConnections:
                Interlocked.Add(ref _httpConnections, (long)v);
                break;
            case Target.HttpQueuedRequests:
                Interlocked.Add(ref _httpQueuedRequests, (long)v);
                break;
            case Target.HttpQueuedConnections:
                Interlocked.Add(ref _httpQueuedConnections, (long)v);
                break;
        }
    }

    private static bool IsLongPoll(ReadOnlySpan<KeyValuePair<string, object?>> tags)
    {
        foreach (var tag in tags)
        {
            if (tag.Key == "operation")
            {
                return tag.Value is string op && LongPolls.Contains(op);
            }
        }
        return false;
    }

    private static bool IsUsedConnection(ReadOnlySpan<KeyValuePair<string, object?>> tags)
    {
        foreach (var tag in tags)
        {
            if (tag.Key == "db.client.connection.state")
            {
                return tag.Value is string state && state == "used";
            }
        }
        return false;
    }

    private static bool IsMembershipPool(ReadOnlySpan<KeyValuePair<string, object?>> tags)
    {
        foreach (var tag in tags)
        {
            if (tag.Key == "db.client.connection.pool.name")
            {
                return tag.Value is string pool && pool == MembershipPool;
            }
        }
        return false;
    }

    /// <summary>Aralığın başlangıç değerleri (ilk örneğin oranları kurulumdan beri sayılmasın).</summary>
    private void Prime()
    {
        _prevAt = _time.GetTimestamp();
        _prevCpu = Environment.CpuUsage.TotalTime;
        _prevAllocated = GC.GetTotalAllocatedBytes();
        _prevPause = GC.GetTotalPauseDuration();
        _prevGen2 = GC.CollectionCount(2);
        _prevContentions = Monitor.LockContentionCount;
        _prevCounters = _counters?.Read() ?? default;
        _ = ProbeDelay(_prevAt);
    }

    private NodeLoadSample Sample()
    {
        lock (_sampleLock)
        {
            long now = _time.GetTimestamp();
            var interval = _time.GetElapsedTime(_prevAt, now);
            double seconds = Math.Max(interval.TotalSeconds, 0.001);
            var cpu = Environment.CpuUsage.TotalTime;
            long allocated = GC.GetTotalAllocatedBytes();
            var pause = GC.GetTotalPauseDuration();
            int gen2 = GC.CollectionCount(2);
            long contentions = Monitor.LockContentionCount;

            (_obsDbUsed, _obsDbMax, _obsDbPending, _obsDbTimeouts, _obsDbTimeoutsSeen) = (0, 0, 0, 0, false);
            _listener.RecordObservableInstruments();

            var counters = _counters?.Read() ?? default;
            var c = counters - _prevCounters;
            var lag = _node?.WorstQueueLag();
            var rpc = _rpc.Drain();
            var store = _store.Drain();
            var scheduleToStart = _scheduleToStart.Drain();
            var workflowTaskScheduleToStart = _workflowTaskScheduleToStart.Drain();
            var activityScheduleToStart = _activityScheduleToStart.Drain();
            var slowest = DrainSlowest();
            long? dbTimeouts = null;
            if (_obsDbTimeoutsSeen)
            {
                dbTimeouts = Math.Max(0, _obsDbTimeouts - _prevObsDbTimeouts);
                _prevObsDbTimeouts = _obsDbTimeouts;
            }
            else if (_dbTimeoutsSeen || _sawNpgsql)
            {
                dbTimeouts = Interlocked.Exchange(ref _dbTimeouts, 0);
            }

            var sample = new NodeLoadSample
            {
                Time = _time.GetUtcNow(),
                Interval = interval,
                CpuPercent = Math.Clamp((cpu - _prevCpu).TotalSeconds / seconds / Environment.ProcessorCount * 100, 0, 100),
                WorkingSetMb = Environment.WorkingSet / 1048576.0,
                AllocatedMbPerSecond = Math.Max(0, allocated - _prevAllocated) / 1048576.0 / seconds,
                GcPausePercent = Math.Clamp((pause - _prevPause).TotalSeconds / seconds * 100, 0, 100),
                Gen2Collections = Math.Max(0, gen2 - _prevGen2),
                ThreadPoolDelayMs = ProbeDelay(now),
                ThreadPoolQueue = ThreadPool.PendingWorkItemCount,
                ThreadPoolThreads = ThreadPool.ThreadCount,
                LockContentionsPerSecond = Math.Max(0, contentions - _prevContentions) / seconds,
                RpcPerSecond = rpc.Count / seconds,
                RpcP95Ms = rpc.P95,
                RpcErrors = Interlocked.Exchange(ref _rpcErrors, 0),
                RpcResourceExhausted = Interlocked.Exchange(ref _rpcExhausted, 0),
                StorePerSecond = store.Count / seconds,
                StoreP95Ms = store.P95,
                StoreErrors = Interlocked.Exchange(ref _storeErrors, 0),
                ScheduleToStartP95Ms = scheduleToStart.P95,
                WorkflowTaskScheduleToStartP95Ms = workflowTaskScheduleToStart.P95,
                ActivityScheduleToStartP95Ms = activityScheduleToStart.P95,
                SlowestTaskQueue = slowest.Queue,
                SlowestTaskType = slowest.Type,
                SlowestScheduleToStartMs = slowest.Ms,
                TaskErrors = Interlocked.Exchange(ref _taskErrors, 0),
                ParkedTasks = Interlocked.Exchange(ref _parked, 0),
                DbConnectionsUsed = _sawNpgsql ? _obsDbUsed : null,
                DbConnectionsMax = _sawNpgsql && _obsDbMax > 0 ? _obsDbMax : null,
                DbPendingRequests = _sawNpgsql ? _obsDbPending + Math.Max(0, Interlocked.Read(ref _dbPending)) : null,
                DbTimeouts = dbTimeouts,
                HttpConnections = _sawKestrel ? Math.Max(0, Interlocked.Read(ref _httpConnections)) : null,
                HttpQueuedRequests = _sawKestrel ? Math.Max(0, Interlocked.Read(ref _httpQueuedRequests)) : null,
                HttpQueuedConnections = _sawKestrel ? Math.Max(0, Interlocked.Read(ref _httpQueuedConnections)) : null,
                WriteWaitAvgMs = c.WriteWaits > 0 ? TimeSpan.FromTicks(c.WriteWaitTicks).TotalMilliseconds / c.WriteWaits : 0,
                SlowWriteWaits = Math.Max(0, c.SlowWriteWaits),
                WriteWaits = Math.Max(0, c.WriteWaits),
                FlowCacheHits = Math.Max(0, c.FlowCacheHits),
                FlowCacheMisses = Math.Max(0, c.FlowCacheMisses),
                FlowCacheEvictions = Math.Max(0, c.FlowCacheEvictions),
                FlowCacheByteEvictions = Math.Max(0, c.FlowCacheByteEvictions),
                SqliteWritesPerSecond = counters.SqliteWrites > 0 ? c.SqliteWrites / seconds : null,
                SqliteWriteWaitAvgMs = counters.SqliteWrites > 0 ? (c.SqliteWrites > 0 ? TimeSpan.FromTicks(c.SqliteWaitTicks).TotalMilliseconds / c.SqliteWrites : 0) : null,
                QueueBehindMs = lag?.Behind.TotalMilliseconds ?? 0,
                QueueBehindKind = lag is { } l ? l.Kind.ToString().ToLowerInvariant() : "",
                QueueBehindCell = lag?.Cell.Value ?? 0,
            };
            _prevCounters = counters;
            (_prevAt, _prevCpu, _prevAllocated, _prevPause, _prevGen2, _prevContentions) = (now, cpu, allocated, pause, gen2, contentions);
            return sample;
        }
    }

    /// <summary>
    /// Thread pool sondası: bekleyen sonda varsa yaşı (tıkanma sürüyor), yoksa son sondanın gecikmesi; ardından yeni sonda
    /// konur.
    /// </summary>
    private double ProbeDelay(long now)
    {
        long started = Volatile.Read(ref _probeStart);
        if (started != 0)
        {
            return _time.GetElapsedTime(started, now).TotalMilliseconds;
        }
        double last = Volatile.Read(ref _probeLastMs);
        Volatile.Write(ref _probeStart, now);
        ThreadPool.UnsafeQueueUserWorkItem(static self => self.ProbeRan(), this, preferLocal: false);
        return last;
    }

    private void ProbeRan()
    {
        long started = Volatile.Read(ref _probeStart);
        Volatile.Write(ref _probeLastMs, _time.GetElapsedTime(started).TotalMilliseconds);
        Volatile.Write(ref _probeStart, 0);
    }

    /// <remarks>
    /// <see cref="_stop"/> atılmaz: örnekleme thread'i bir saniyede bitmezse (uzun bir örnek) sonraki <c>Wait</c>'i atılmış nesnede
    /// yakalanmayan istisna verirdi. Olay nesnesi küçük ve yönetilen; GC toplar.
    /// </remarks>
    public void Dispose()
    {
        _stop.Set();
        _listener.Dispose();
        _thread?.Join(TimeSpan.FromSeconds(1));
    }

    /// <summary>Aralık başına süre kovaları (ms); kilitsiz yazılır, örneklemede yenisiyle değiştirilir.</summary>
    /// <summary>
    /// Schedule-to-start'ı görev türüne göre ayırır ve aralığın en geç verilen görevinin task queue'sunu tutar
    /// (<c>task_type</c> ve <c>taskqueue</c> etiketleri; task queue etiketi kapalıysa Seyir'in yer tutucusu).
    /// </summary>
    private void RecordScheduleToStart(double ms, ReadOnlySpan<KeyValuePair<string, object?>> tags)
    {
        string? type = null, queue = null;
        foreach (var tag in tags)
        {
            if (tag.Key == "task_type")
            {
                type = tag.Value as string;
            }
            else if (tag.Key == "taskqueue")
            {
                queue = tag.Value as string;
            }
        }
        if (type == Core.Flows.FlowMachine.TaskTypeActivity)
        {
            _activityScheduleToStart.Record(ms);
        }
        else if (type == Core.Flows.FlowMachine.TaskTypeWorkflow)
        {
            _workflowTaskScheduleToStart.Record(ms);
        }
        if (ms > Volatile.Read(ref _slowestMs))
        {
            lock (_slowestLock)
            {
                if (ms > _slowestMs)
                {
                    _slowestMs = ms;
                    _slowestQueue = queue ?? "";
                    _slowestType = type ?? "";
                }
            }
        }
    }

    private (string Queue, string Type, double Ms) DrainSlowest()
    {
        lock (_slowestLock)
        {
            var slowest = (_slowestQueue, _slowestType, _slowestMs);
            (_slowestQueue, _slowestType, _slowestMs) = ("", "", 0);
            return slowest;
        }
    }

    internal sealed class Latency
    {
        internal static readonly double[] Bounds = [1, 2, 5, 10, 20, 50, 100, 200, 500, 1_000, 2_000, 5_000, 10_000, 30_000, 60_000];

        private long[] _buckets = new long[Bounds.Length + 1];
        private long _maxBits; // pozitif double'ların bit sırası değer sırasıdır

        public void Record(double ms)
        {
            if (!(ms >= 0))
            {
                return;
            }
            int i = Array.BinarySearch(Bounds, ms);
            i = i >= 0 ? i : ~i;
            Interlocked.Increment(ref Volatile.Read(ref _buckets)[i]);
            long bits = BitConverter.DoubleToInt64Bits(ms);
            long current = Interlocked.Read(ref _maxBits);
            while (bits > current)
            {
                long seen = Interlocked.CompareExchange(ref _maxBits, bits, current);
                if (seen == current)
                {
                    break;
                }
                current = seen;
            }
        }

        public (long Count, double? P95) Drain()
        {
            var buckets = Interlocked.Exchange(ref _buckets, new long[Bounds.Length + 1]);
            double max = BitConverter.Int64BitsToDouble(Interlocked.Exchange(ref _maxBits, 0));
            long total = 0;
            foreach (long n in buckets)
            {
                total += n;
            }
            if (total < MinLatencyCount)
            {
                return (total, null);
            }
            long target = (long)Math.Ceiling(total * 0.95);
            long cumulative = 0;
            for (int i = 0; i < buckets.Length; i++)
            {
                cumulative += buckets[i];
                if (cumulative >= target)
                {
                    return (total, Math.Min(i < Bounds.Length ? Bounds[i] : max, max));
                }
            }
            return (total, max);
        }
    }
}
