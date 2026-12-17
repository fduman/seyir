using System.Collections.Concurrent;
using Seyir.Core.Visibility;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.Worker.V1;

namespace Seyir.Core.Workers;

/// <summary>Worker kaydının sınırları.</summary>
/// <param name="Ttl">Bu süre heartbeat göndermeyen worker düşer (Temporal: matching'in worker kaydı).</param>
/// <param name="MaxWorkersPerRealm">Namespace başına en çok worker; doluyken yeni worker kaydedilmez (kayıtlılar güncellenir).</param>
/// <param name="SweepInterval">Süresi dolanların bütün namespace'lerden silinme aralığı (okuma süreyi ayrıca denetler).</param>
public sealed record WorkerRegistryOptions(TimeSpan Ttl, int MaxWorkersPerRealm = 10_000, TimeSpan? SweepInterval = null)
{
    public static readonly WorkerRegistryOptions Default = new(TimeSpan.FromMinutes(5));

    internal TimeSpan Sweep => SweepInterval ?? TimeSpan.FromSeconds(30);
}

/// <summary>
/// Worker heartbeat'leri (Temporal: RecordWorkerHeartbeat, ListWorkers, DescribeWorker, CountWorkers). Bellekte, namespace
/// başına; namespace'in sahibi düğümde tutulur. Kalıcı değil: sahiplik değişince ya da düğüm yeniden başlayınca kayıt
/// sonraki heartbeat'lerle dolar. Süresi dolan kayıt okumada görünmez; aralıklı süpürme onu ve boşalan namespace'i siler
/// (sahipliği başka düğüme geçen namespace'in kaydı da böyle temizlenir).
/// </summary>
public sealed class WorkerRegistry(WorkerRegistryOptions? options = null, TimeProvider? time = null)
{
    private readonly WorkerRegistryOptions _options = options ?? WorkerRegistryOptions.Default;
    private readonly TimeProvider _time = time ?? TimeProvider.System;
    private readonly ConcurrentDictionary<RealmId, Realm> _realms = new();
    private long _nextSweepTicks;

    private sealed record Entry(WorkerHeartbeat Heartbeat, DateTimeOffset ReceivedAt);

    /// <summary>Bir namespace'in worker'ları; kilidiyle korunur. Süpürme boşalanı kaldırınca <see cref="Removed"/> olur.</summary>
    private sealed class Realm
    {
        public readonly Dictionary<string, Entry> Workers = new(StringComparer.Ordinal);
        public bool Removed;
    }

    /// <summary>
    /// Heartbeat'leri kaydeder: aynı <c>worker_instance_key</c>'in daha eski heartbeat'inin yerine (geç gelen eski
    /// heartbeat yenisini ezmez; kapanmış worker'ın durumu eşit zamanlı bir "çalışıyor" ile geri dönmez). Anahtarsız olan
    /// yok sayılır.
    /// </summary>
    public void Record(RealmId realm, IEnumerable<WorkerHeartbeat> heartbeats)
    {
        ArgumentNullException.ThrowIfNull(heartbeats);
        var now = _time.GetUtcNow();
        var list = heartbeats.Where(h => !string.IsNullOrEmpty(h.WorkerInstanceKey)).ToList();
        while (list.Count > 0)
        {
            var entry = _realms.GetOrAdd(realm, _ => new Realm());
            lock (entry)
            {
                if (entry.Removed)
                {
                    continue; // süpürme bu arada kaldırdı: yenisiyle yeniden dene
                }
                foreach (var heartbeat in list)
                {
                    if (entry.Workers.TryGetValue(heartbeat.WorkerInstanceKey, out var existing) && IsAlive(existing, now))
                    {
                        if (!Supersedes(heartbeat, existing.Heartbeat))
                        {
                            continue;
                        }
                    }
                    else if (entry.Workers.Count >= _options.MaxWorkersPerRealm && !RemoveExpired(entry, now))
                    {
                        continue; // dolu: yeni worker kaydedilmez
                    }
                    entry.Workers[heartbeat.WorkerInstanceKey] = new Entry(heartbeat.Clone(), now);
                }
            }
            break;
        }
        SweepIfDue(now);
    }

    /// <summary>Kimliğiyle bir worker (yoksa ya da düştüyse null).</summary>
    public WorkerHeartbeat? Describe(RealmId realm, string workerInstanceKey)
    {
        var now = _time.GetUtcNow();
        if (!_realms.TryGetValue(realm, out var entry))
        {
            return null;
        }
        lock (entry)
        {
            return entry.Workers.TryGetValue(workerInstanceKey, out var found) && IsAlive(found, now) ? found.Heartbeat : null;
        }
    }

    /// <summary>Sorguya uyan worker'lar, <c>worker_instance_key</c> sırasıyla; sayfa jetonu son anahtardır.</summary>
    /// <exception cref="VisibilityQueryException">Sorgu geçersiz.</exception>
    public (IReadOnlyList<WorkerHeartbeat> Workers, string? Next) List(RealmId realm, string query, int pageSize, string? after)
    {
        var filter = WorkerQuery.Parse(query);
        var matched = Matching(realm, filter)
            .Where(h => after is null || string.CompareOrdinal(h.WorkerInstanceKey, after) > 0)
            .OrderBy(h => h.WorkerInstanceKey, StringComparer.Ordinal)
            .Take(pageSize + 1)
            .ToList();
        if (matched.Count <= pageSize)
        {
            return (matched, null);
        }
        matched.RemoveAt(pageSize);
        return (matched, matched[^1].WorkerInstanceKey);
    }

    /// <exception cref="VisibilityQueryException">Sorgu geçersiz.</exception>
    public long Count(RealmId realm, string query) => Matching(realm, WorkerQuery.Parse(query)).Count;

    private List<WorkerHeartbeat> Matching(RealmId realm, WorkerQuery filter)
    {
        var now = _time.GetUtcNow();
        if (!_realms.TryGetValue(realm, out var entry))
        {
            return [];
        }
        lock (entry)
        {
            return entry.Workers.Values.Where(e => IsAlive(e, now)).Select(e => e.Heartbeat).Where(filter.Matches).ToList();
        }
    }

    private bool IsAlive(Entry entry, DateTimeOffset now) => now - entry.ReceivedAt <= _options.Ttl;

    /// <summary>Yeni heartbeat eskisinin yerine geçer mi: daha yeni zamanlı; zamanlar eşit ya da yoksa kapanış geri alınmaz.</summary>
    private static bool Supersedes(WorkerHeartbeat next, WorkerHeartbeat previous)
    {
        var nextTime = WorkerQuery.SafeTime(next.HeartbeatTime);
        var previousTime = WorkerQuery.SafeTime(previous.HeartbeatTime);
        if (nextTime is { } n && previousTime is { } p && n != p)
        {
            return n > p;
        }
        return !(previous.Status is WorkerStatus.Shutdown or WorkerStatus.ShuttingDown && next.Status == WorkerStatus.Running)
            && !(previous.Status == WorkerStatus.Shutdown && next.Status == WorkerStatus.ShuttingDown);
    }

    /// <returns>En az bir kayıt silindi mi.</returns>
    private bool RemoveExpired(Realm entry, DateTimeOffset now)
    {
        var expired = entry.Workers.Where(p => !IsAlive(p.Value, now)).Select(p => p.Key).ToList();
        foreach (var key in expired)
        {
            entry.Workers.Remove(key);
        }
        return expired.Count > 0;
    }

    private void SweepIfDue(DateTimeOffset now)
    {
        long due = Interlocked.Read(ref _nextSweepTicks);
        // ReSharper disable once InconsistentlySynchronizedField // _options salt okunur, kilit gerektirmez
        if (now.UtcTicks < due || Interlocked.CompareExchange(ref _nextSweepTicks, (now + _options.Sweep).UtcTicks, due) != due)
        {
            return;
        }
        foreach (var (realm, entry) in _realms)
        {
            lock (entry)
            {
                RemoveExpired(entry, now);
                if (entry.Workers.Count == 0)
                {
                    entry.Removed = true;
                    _realms.TryRemove(new KeyValuePair<RealmId, Realm>(realm, entry));
                }
            }
        }
    }
}

/// <summary>
/// ListWorkers/CountWorkers sorgusu: görünürlük sorgu dilinin WHERE ifadesi, worker alanları üzerinde (Temporal'ın
/// worker görünürlüğü): WorkerInstanceKey, WorkerIdentity, HostName, TaskQueue, DeploymentName, BuildId, SdkName,
/// SdkVersion, Status (metin), StartTime, HeartbeatTime (zaman). Operatörler: =, !=, &lt;, &lt;=, &gt;, &gt;=, IN,
/// NOT IN, STARTS_WITH, BETWEEN, AND, OR, NOT. Status değerleri Running, ShuttingDown, Shutdown.
/// </summary>
internal sealed class WorkerQuery
{
    private static readonly WorkerQuery All = new(null);
    private readonly QExpr? _where;

    private WorkerQuery(QExpr? where) => _where = where;

    public static WorkerQuery Parse(string query)
    {
        if (string.IsNullOrWhiteSpace(query))
        {
            return All;
        }
        var parsed = QueryParser.Parse(query);
        if (parsed.GroupBy.Count > 0 || parsed.OrderBy.Count > 0 || parsed.HasLimit)
        {
            throw new VisibilityQueryException("invalid query: ORDER BY, GROUP BY and LIMIT are not supported for workers");
        }
        if (parsed.Where is { } where)
        {
            Validate(where);
        }
        return new WorkerQuery(parsed.Where);
    }

    public bool Matches(WorkerHeartbeat worker) => _where is null || Evaluate(_where, worker);

    private static readonly string[] TextColumns =
        ["WorkerInstanceKey", "WorkerIdentity", "HostName", "TaskQueue", "DeploymentName", "BuildId", "SdkName", "SdkVersion", "Status"];

    private static readonly string[] TimeColumns = ["StartTime", "HeartbeatTime"];

    private static void Validate(QExpr expr)
    {
        switch (expr)
        {
            case QAnd a: Validate(a.Left); Validate(a.Right); break;
            case QOr o: Validate(o.Left); Validate(o.Right); break;
            case QNot n: Validate(n.Inner); break;
            case QCompare c:
                var column = Column(c.Left);
                if (c.Right is QTuple && c.Operator is not ("in" or "not in"))
                {
                    throw new VisibilityQueryException($"invalid query: operator '{c.Operator}' does not take a list");
                }
                if (column == "Status" && c.Operator is "<" or "<=" or ">" or ">=")
                {
                    throw new VisibilityQueryException($"invalid query: operator '{c.Operator}' is not supported for Status");
                }
                if (c.Operator is "like" or "not like")
                {
                    throw new VisibilityQueryException($"invalid query: operator '{c.Operator}' is not supported");
                }
                if (TimeColumns.Contains(column))
                {
                    if (c.Operator is "starts_with" or "not starts_with")
                    {
                        throw new VisibilityQueryException($"invalid query: operator '{c.Operator}' is not supported for {column}");
                    }
                    foreach (var value in Values(c.Right))
                    {
                        _ = Time(value);
                    }
                }
                else
                {
                    foreach (var value in Values(c.Right))
                    {
                        _ = Text(value);
                    }
                }
                break;
            case QRange r:
                if (Column(r.Left) == "Status")
                {
                    throw new VisibilityQueryException("invalid query: BETWEEN is not supported for Status");
                }
                _ = Comparable(Column(r.Left), r.From);
                _ = Comparable(Column(r.Left), r.To);
                break;
            default:
                throw new VisibilityQueryException("invalid query: unsupported expression");
        }
    }

    private static string Column(QOperand operand) => operand switch
    {
        QColumn { Name: var name } when TextColumns.Contains(name) || TimeColumns.Contains(name) => name,
        QColumn { Name: var name } => throw new VisibilityQueryException($"invalid query: unknown worker field '{name}'"),
        _ => throw new VisibilityQueryException("invalid query: left side must be a worker field"),
    };

    private static IEnumerable<QValue> Values(QValue value) => value is QTuple t ? t.Items : [value];

    private static string Text(QValue value) => value switch
    {
        QString s => s.Value,
        QNumber n => n.Text,
        QBool b => b.Value ? "true" : "false",
        _ => throw new VisibilityQueryException("invalid query: value must be a literal"),
    };

    private static DateTimeOffset Time(QValue value) => value is QString s && VisibilityQueries.ParseRfc3339(s.Value) is { } t
        ? t
        : throw new VisibilityQueryException("invalid query: time value must be an RFC 3339 string");

    private static object Comparable(string column, QValue value) =>
        TimeColumns.Contains(column) ? Time(value) : Text(value);

    private static bool Evaluate(QExpr expr, WorkerHeartbeat worker) => expr switch
    {
        QAnd a => Evaluate(a.Left, worker) && Evaluate(a.Right, worker),
        QOr o => Evaluate(o.Left, worker) || Evaluate(o.Right, worker),
        QNot n => !Evaluate(n.Inner, worker),
        QCompare c => Compare(c, worker),
        QRange r => InRange(r, worker),
        _ => false,
    };

    private static bool Compare(QCompare c, WorkerHeartbeat worker)
    {
        string column = Column(c.Left);
        if (TimeColumns.Contains(column))
        {
            var actual = TimeOf(column, worker);
            var values = Values(c.Right).Select(Time).ToList();
            // Alan yoksa (SQL NULL gibi) hiçbir karşılaştırma doğru değil.
            return actual is { } v && c.Operator switch
            {
                "in" => values.Contains(v),
                "not in" => !values.Contains(v),
                _ => Ordered(c.Operator, v.CompareTo(values[0])),
            };
        }
        string text = TextOf(column, worker);
        var texts = Values(c.Right).Select(Text).ToList();
        bool status = column == "Status";
        bool Equal(string expected) => status ? string.Equals(Normalize(text), Normalize(expected), StringComparison.OrdinalIgnoreCase)
            : string.Equals(text, expected, StringComparison.Ordinal);
        bool StartsWith(string prefix) => status ? Normalize(text).StartsWith(Normalize(prefix), StringComparison.OrdinalIgnoreCase)
            : text.StartsWith(prefix, StringComparison.Ordinal);
        return c.Operator switch
        {
            "=" => Equal(texts[0]),
            "!=" => !Equal(texts[0]),
            "in" => texts.Any(Equal),
            "not in" => !texts.Any(Equal),
            "starts_with" => StartsWith(texts[0]),
            "not starts_with" => !StartsWith(texts[0]),
            _ => Ordered(c.Operator, string.CompareOrdinal(text, texts[0])),
        };
    }

    private static bool InRange(QRange r, WorkerHeartbeat worker)
    {
        string column = Column(r.Left);
        bool inside;
        if (TimeColumns.Contains(column))
        {
            if (TimeOf(column, worker) is not { } actual)
            {
                return false; // alan yok: NOT BETWEEN de doğru değil
            }
            inside = actual >= Time(r.From) && actual <= Time(r.To);
        }
        else
        {
            string text = TextOf(column, worker);
            inside = string.CompareOrdinal(text, Text(r.From)) >= 0 && string.CompareOrdinal(text, Text(r.To)) <= 0;
        }
        return inside != r.Negated;
    }

    private static bool Ordered(string op, int comparison) => op switch
    {
        "<" => comparison < 0,
        "<=" => comparison <= 0,
        ">" => comparison > 0,
        ">=" => comparison >= 0,
        "=" => comparison == 0,
        "!=" => comparison != 0,
        _ => false,
    };

    private static string Normalize(string status) => status.Replace("_", "", StringComparison.Ordinal);

    private static string TextOf(string column, WorkerHeartbeat w) => column switch
    {
        "WorkerInstanceKey" => w.WorkerInstanceKey,
        "WorkerIdentity" => w.WorkerIdentity,
        "HostName" => w.HostInfo?.HostName ?? "",
        "TaskQueue" => w.TaskQueue,
        "DeploymentName" => w.DeploymentVersion?.DeploymentName ?? "",
        "BuildId" => w.DeploymentVersion?.BuildId ?? "",
        "SdkName" => w.SdkName,
        "SdkVersion" => w.SdkVersion,
        "Status" => StatusName(w.Status),
        _ => "",
    };

    private static DateTimeOffset? TimeOf(string column, WorkerHeartbeat w) => column switch
    {
        "StartTime" => SafeTime(w.StartTime),
        "HeartbeatTime" => SafeTime(w.HeartbeatTime),
        _ => null,
    };

    /// <summary>İstemcinin verdiği zaman; geçersizse (aralık dışı saniye ya da nanosaniye) yok sayılır.</summary>
    internal static DateTimeOffset? SafeTime(Google.Protobuf.WellKnownTypes.Timestamp? t) =>
        t is { Nanos: >= 0 and < 1_000_000_000, Seconds: >= -62_135_596_800 and <= 253_402_300_799 } ? t.ToDateTimeOffset() : null;

    internal static string StatusName(WorkerStatus status) => status switch
    {
        WorkerStatus.Running => "Running",
        WorkerStatus.ShuttingDown => "ShuttingDown",
        WorkerStatus.Shutdown => "Shutdown",
        _ => "Unspecified",
    };
}
