using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using System.Globalization;
using Seyir.Features.Diagnostics;
using Seyir.Features.Node;
using Seyir.Observability;

namespace Seyir.Server;

/// <summary><see cref="DiagnosticsLog"/> ayarları (<c>Seyir:Diagnostics:*</c>).</summary>
public sealed record DiagnosticsLogOptions
{
    /// <summary>Bu süreden uzun süren tek store çağrısı ayrıca yazılır.</summary>
    public TimeSpan SlowStoreCall { get; init; } = TimeSpan.FromMilliseconds(500);
}

/// <summary>
/// Ayrıntılı teşhis logu (<c>Seyir:Diagnostics:Log=true</c>; varsayılan kapalı). Her <see cref="NodeLoadMonitor.Interval"/>'da
/// düğümün yükünü (CPU, thread pool, bağlantı havuzu, kuyruk gecikmesi, önbellek, cell ve üye sayısı), toplam süresi en
/// uzun store işlemlerini ve RPC/store hatalarının türlere göre sayısını yazar; ayrıca yavaş store çağrılarını tek tek.
/// Satır sayısı yükle büyümez: hatalar toplanır, yavaş çağrılar aralık başına <see cref="MaxSlowPerInterval"/> ile sınırlıdır.
/// </summary>
/// <remarks>
/// Özet, örnekleyicinin kendi thread'inde yazılır: thread pool ya da bağlantı havuzu tıkandığında da log akar.
/// </remarks>
public sealed partial class DiagnosticsLog : IHostedService, IDisposable
{
    /// <summary>Aralık başına tek tek yazılan en çok yavaş store çağrısı; fazlası özette sayılır.</summary>
    public const int MaxSlowPerInterval = 10;

    private const int TopStoreOperations = 6;
    private const int TopErrors = 8;

    private enum Target
    {
        StoreLatency, StoreError, RpcError,
    }

    private readonly ILogger<DiagnosticsLog> _logger;
    private readonly NodeLoadMonitor _load;
    private readonly SeyirNode? _node;
    private readonly double _slowMs;
    private readonly MeterListener _listener = new();
    private ConcurrentDictionary<string, OperationStats> _store = new(StringComparer.Ordinal);
    private ConcurrentDictionary<(string Source, string Operation, string Error), Counter> _errors = new();
    private int _slow;

    public DiagnosticsLog(ILogger<DiagnosticsLog> logger, NodeLoadMonitor load, IMeterFactory factory, DiagnosticsLogOptions options, SeyirNode? node = null)
    {
        ArgumentNullException.ThrowIfNull(load);
        ArgumentNullException.ThrowIfNull(options);
        _logger = logger;
        _load = load;
        _node = node;
        _slowMs = options.SlowStoreCall.TotalMilliseconds;
        _listener.InstrumentPublished = (instrument, listener) =>
        {
            // Aynı süreçte birden çok sunucu olabilir (testler): yalnızca bu host'un meter'ı.
            if (instrument.Meter.Name != SeyirMetrics.Name || !ReferenceEquals(instrument.Meter.Scope, factory))
            {
                return;
            }
            Target? target = instrument.Name switch
            {
                "persistence_latency" or "visibility_persistence_latency" => Target.StoreLatency,
                "persistence_error_with_type" or "visibility_persistence_error_with_type" => Target.StoreError,
                "service_error_with_type" => Target.RpcError,
                _ => null,
            };
            if (target is { } t)
            {
                listener.EnableMeasurementEvents(instrument, t);
            }
        };
        _listener.SetMeasurementEventCallback<long>((_, value, tags, state) => Record((Target)state!, value, tags));
    }

    public Task StartAsync(CancellationToken cancellationToken)
    {
        _listener.Start();
        _load.Sampled += Write;
        return Task.CompletedTask;
    }

    public Task StopAsync(CancellationToken cancellationToken)
    {
        _load.Sampled -= Write;
        return Task.CompletedTask;
    }

    public void Dispose()
    {
        _load.Sampled -= Write;
        _listener.Dispose();
    }

    private void Record(Target target, long value, ReadOnlySpan<KeyValuePair<string, object?>> tags)
    {
        string operation = "", error = "";
        foreach (var tag in tags)
        {
            if (tag.Key == "operation")
            {
                operation = tag.Value as string ?? "";
            }
            else if (tag.Key == "error_type")
            {
                error = tag.Value as string ?? "";
            }
        }
        if (target != Target.StoreLatency)
        {
            _errors.GetOrAdd((target == Target.RpcError ? "rpc" : "store", operation, error), static _ => new Counter()).Add(value);
            return;
        }
        _store.GetOrAdd(operation, static _ => new OperationStats()).Record(value);
        if (value >= _slowMs && Interlocked.Increment(ref _slow) <= MaxSlowPerInterval)
        {
            LogSlowStoreCall(operation, value);
        }
    }

    /// <summary>Örneği ve son aralıkta toplananları yazar.</summary>
    private void Write(NodeLoadSample s)
    {
        // Değiş tokuş sırasında eski sözlüğe yazan bir ölçüm bu özete yetişmeyebilir: teşhis için önemsiz.
        var store = Interlocked.Exchange(ref _store, new(StringComparer.Ordinal));
        var errors = Interlocked.Exchange(ref _errors, new());
        int slow = Interlocked.Exchange(ref _slow, 0);
        if (!_logger.IsEnabled(LogLevel.Information))
        {
            return;
        }

        string process = string.Create(CultureInfo.InvariantCulture,
            $"cpu={s.CpuPercent:F0}% mem={s.WorkingSetMb:F0}MB gcPause={s.GcPausePercent:F1}% poolDelay={s.ThreadPoolDelayMs:F0}ms poolQueue={s.ThreadPoolQueue} threads={s.ThreadPoolThreads}");
        string node = string.Create(CultureInfo.InvariantCulture,
            $"cells={_node?.HostedCells.Count ?? 0} members={_node?.LiveAddresses.Count ?? 0} queueBehind={s.QueueBehindMs:F0}ms({s.QueueBehindKind}/{s.QueueBehindCell}) writeWaits={s.WriteWaits} writeWaitAvg={s.WriteWaitAvgMs:F1}ms cacheHit={s.FlowCacheHits} cacheMiss={s.FlowCacheMisses} cacheEvicted={s.FlowCacheEvictions} cacheEvictedForBytes={s.FlowCacheByteEvictions}");
        string traffic = string.Create(CultureInfo.InvariantCulture,
            $"db={Text(s.DbConnectionsUsed)}/{Text(s.DbConnectionsMax)} dbPending={Text(s.DbPendingRequests)} dbTimeouts={Text(s.DbTimeouts)} store={s.StorePerSecond:F0}/s storeP95={Text(s.StoreP95Ms)}ms rpc={s.RpcPerSecond:F0}/s rpcP95={Text(s.RpcP95Ms)}ms scheduleToStartP95={Text(s.ScheduleToStartP95Ms)}ms");
        LogLoad(process, node, traffic);

        if (!store.IsEmpty)
        {
            string operations = string.Join(", ", store.Select(kv => (kv.Key, Value: kv.Value.Read()))
                .OrderByDescending(x => x.Value.Total).Take(TopStoreOperations)
                .Select(x => string.Create(CultureInfo.InvariantCulture,
                    $"{x.Key} n={x.Value.Count} avg={(double)x.Value.Total / Math.Max(1, x.Value.Count):F1}ms max={x.Value.Max}ms")));
            LogStore(operations, slow);
        }
        if (!errors.IsEmpty)
        {
            long total = errors.Values.Sum(c => c.Value);
            string frequent = string.Join(", ", errors.OrderByDescending(kv => kv.Value.Value).Take(TopErrors)
                .Select(kv => string.Create(CultureInfo.InvariantCulture, $"{kv.Key.Source}/{kv.Key.Operation}/{kv.Key.Error}={kv.Value.Value}")));
            LogErrors(total, frequent);
        }
    }

    private static string Text(double? value) => value?.ToString("F0", CultureInfo.InvariantCulture) ?? "-";

    private sealed class Counter
    {
        private long _value;

        public long Value => Interlocked.Read(ref _value);

        public void Add(long value) => Interlocked.Add(ref _value, value);
    }

    private sealed class OperationStats
    {
        private long _count, _total, _max;

        public void Record(long ms)
        {
            Interlocked.Increment(ref _count);
            Interlocked.Add(ref _total, ms);
            long seen = Interlocked.Read(ref _max);
            while (ms > seen)
            {
                long previous = Interlocked.CompareExchange(ref _max, ms, seen);
                if (previous == seen)
                {
                    break;
                }
                seen = previous;
            }
        }

        public (long Count, long Total, long Max) Read() => (Interlocked.Read(ref _count), Interlocked.Read(ref _total), Interlocked.Read(ref _max));
    }

    [LoggerMessage(EventId = 1601, Level = LogLevel.Information, Message = "Load: {Process} | {Node} | {Traffic}")]
    private partial void LogLoad(string process, string node, string traffic);

    [LoggerMessage(EventId = 1602, Level = LogLevel.Information, Message = "Store calls by total time: {Operations}; slow calls: {Slow}")]
    private partial void LogStore(string operations, int slow);

    [LoggerMessage(EventId = 1603, Level = LogLevel.Information, Message = "Errors: {Total} in the interval; most frequent: {Errors}")]
    private partial void LogErrors(long total, string errors);

    [LoggerMessage(EventId = 1604, Level = LogLevel.Warning, Message = "Slow store call: {Operation} took {Milliseconds} ms.")]
    private partial void LogSlowStoreCall(string operation, long milliseconds);
}
