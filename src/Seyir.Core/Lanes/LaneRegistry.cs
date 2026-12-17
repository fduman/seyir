using Seyir.Core.Ports;
using Seyir.Core.Queues;
using Seyir.Protocol.Persistence;

namespace Seyir.Core.Lanes;

/// <summary>
/// Düğümdeki lane'ler (Temporal: matching engine). Lane ilk kullanımda oluşturulur; sahipliği başka düğüme geçen
/// lane <see cref="Remove(LaneKey)"/> ile kapatılır (bekleyen poller'lar boş döner, yeniden poll yeni sahibe yönlenir).
/// </summary>
public sealed class LaneRegistry(ILaneStore store, ITaskStarter starter, LaneOptions? options = null) : IDisposable
{
    /// <summary>
    /// Sticky kuyrukta bu süre içinde poll görülmediyse iş oraya verilmez, normal kuyruğa gider (Temporal:
    /// stickyPollerUnavailableWindow, StickyWorkerUnavailable).
    /// </summary>
    public static readonly TimeSpan StickyPollerWindow = TimeSpan.FromSeconds(10);

    /// <summary>Bu kadar süre poll görmeyen boş sticky lane bellekten atılır.</summary>
    public static readonly TimeSpan StickyIdleTimeout = TimeSpan.FromMinutes(2);

    /// <summary>Kapanan sticky lane'in backlog'unu normal kuyruğa aktarmanın üst sınırı.</summary>
    private static readonly TimeSpan StickyHandOffLimit = TimeSpan.FromSeconds(10);

    private readonly Dictionary<LaneKey, Lane> _lanes = [];
    private readonly StickyLaneStore _sticky = new();

    /// <summary>
    /// Sticky lane kapanınca (sahiplik başka düğüme geçti, worker kapandı, uzun süre boş kaldı) bellekteki işleri normal
    /// kuyruğa teslim eder; verilmemişse ya da teslim başarısızsa işler turn'ün ScheduleToStart alarmıyla normal kuyruğa
    /// geçer (yalnızca daha geç).
    /// </summary>
    public Func<DispatchRecord, CancellationToken, ValueTask>? StickyHandOff { get; set; }
    private readonly Lock _lock = new();
    private bool _closed;

    private Action? _released;

    /// <summary>Workflow kuralı kalkınca lane'lerde park edilen işler yeniden okunur (<see cref="Lane.ReleaseParked"/>).</summary>
    private void WatchRules()
    {
        if (options?.Rules is { } rules)
        {
            _released = () =>
            {
                foreach (var lane in Snapshot())
                {
                    lane.ReleaseParked();
                }
            };
            rules.Released += _released;
        }
    }

    /// <summary>Bu düğümün lane'lerinde workflow kuralıyla park edilmiş işler (gözlem).</summary>
    public long ParkedCount => Snapshot().Sum(l => l.ParkedCount);

    public Lane Get(LaneKey key)
    {
        lock (_lock)
        {
            if (_closed)
            {
                // Düğüm kapanıyor: kapalı bir lane (poll hemen boş döner, teklif LaneUnavailableException ile reddedilir).
                var closed = new Lane(key, key.IsInMemory ? _sticky : store, starter, options);
                closed.Dispose();
                return closed;
            }
            if (!_lanes.TryGetValue(key, out var lane))
            {
                if (_released is null)
                {
                    WatchRules(); // ilk lane'le (birincil kurucuda this'e erişilemez)
                }
                lane = new Lane(key, key.IsInMemory ? _sticky : store, starter, options);
                _lanes[key] = lane;
            }
            return lane;
        }
    }

    /// <summary>Açık lane (yoksa null; yenisi açılmaz). Query cevabı gibi yalnızca var olan lane'i ilgilendiren işler için.</summary>
    public Lane? TryGet(LaneKey key)
    {
        lock (_lock)
        {
            return _lanes.GetValueOrDefault(key);
        }
    }

    /// <summary>Gözlemde sayılan en çok backlog işi (büyük bir backlog'u her seferinde baştan sona saymamak için).</summary>
    public const long MaxDescribedBacklog = 100_000;

    /// <summary>
    /// Lane'in gözlemi (Temporal: DescribeTaskQueue). Lane bu düğümde açık değilse yalnızca store'daki iş sayısı; yeni
    /// lane açılmaz.
    /// </summary>
    public async ValueTask<LaneDescription> DescribeAsync(LaneKey key, CancellationToken ct)
    {
        var lane = TryGet(key);
        // Teslim edilip arka planda henüz silinmemiş işler sayılmaz (sayımdan önce alınır: arada silinen fazla düşülmez).
        var undeleted = lane?.UndeletedBySubqueue();
        var stored = await (key.IsInMemory ? _sticky : store).CountBySubqueueAsync(key, MaxDescribedBacklog, ct);
        var backlog = stored.ToDictionary(c => c.Key, c => Math.Max(0, c.Value - (undeleted?.GetValueOrDefault(c.Key) ?? 0)));
        return lane?.Describe(backlog) ?? LaneDescription.Empty(backlog);
    }

    /// <summary>Silinen namespace: realm'in bu düğümdeki bütün lane'leri kapatılır (bekleyen poller'lar boş döner).</summary>
    public void RemoveRealm(RealmId realm)
    {
        List<LaneKey> keys;
        lock (_lock)
        {
            keys = [.. _lanes.Keys.Where(k => k.Realm == realm)];
        }
        foreach (var key in keys)
        {
            Remove(key, handOff: false); // sticky lane'lerin bellekteki işleri atılır (realm kapalı)
        }
    }

    /// <summary>Lane'i kapatıp çıkarır; yeniden istenirse store'dan baştan yüklenir.</summary>
    public void Remove(LaneKey key) => Remove(key, handOff: true);

    private void Remove(LaneKey key, bool handOff)
    {
        Lane? removed;
        lock (_lock)
        {
            _lanes.Remove(key, out removed);
        }
        removed?.Dispose();
        if (key.Kind == LaneKind.Nexus)
        {
            _sticky.Forget(key); // backlog'u yok: bekleyen istekler kapanan lane'den hata aldı, çağıran yeniden dener
        }
        else if (key.Kind == LaneKind.StickyTurn)
        {
            // Teslim edilmiş ama henüz silinmemiş işler devredilmez (teslimde bayat çıkacaklardı).
            var delivered = removed?.UndeletedDeliveries();
            var backlog = _sticky.Forget(key).Where(t => delivered is null || !delivered.Contains(t.TaskNo)).ToList();
            if (handOff)
            {
                _ = HandOffAsync(backlog);
            }
        }
    }

    /// <summary>Bütün sticky lane'leri kapatır ve backlog'larını normal kuyruğa teslim eder (düğüm kapanırken).</summary>
    public async Task DrainStickyAsync()
    {
        List<LaneKey> keys;
        List<Lane> removed;
        lock (_lock)
        {
            keys = [.. _lanes.Keys.Where(k => k.Kind == LaneKind.StickyTurn)];
            removed = [.. keys.Select(k => _lanes[k])];
            foreach (var key in keys)
            {
                _lanes.Remove(key);
            }
        }
        foreach (var lane in removed)
        {
            lane.Dispose();
        }
        await Task.WhenAll(removed.Select(lane =>
        {
            var delivered = lane.UndeletedDeliveries();
            return HandOffAsync([.. _sticky.Forget(lane.Key).Where(t => !delivered.Contains(t.TaskNo))]);
        }));
    }

    private async Task HandOffAsync(List<LaneTask> tasks)
    {
        // Lane'i kapatan isteğin bağlamından kopar (Temporal: arka plan işi context.Background ile).
        System.Diagnostics.Activity.Current = null;
        if (tasks.Count == 0 || StickyHandOff is not { } handOff)
        {
            return;
        }
        using var limit = new CancellationTokenSource(StickyHandOffLimit, options?.Time ?? TimeProvider.System);
        foreach (var task in tasks)
        {
            try
            {
                await handOff(Unstick(Flows.FlowCodec.Decode(task.Payload, DispatchRecord.Parser)), limit.Token);
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                // En iyi çaba: turn'ün ScheduleToStart alarmı onu yine normal kuyruğa geçirir.
            }
        }
    }

    /// <summary>
    /// Sticky lane işi alabilir mi: lane bu düğümde açık ve yakın zamanda poll görmüş (Temporal: stickyWorkerAvailable).
    /// </summary>
    public bool IsStickyAvailable(LaneKey key) => StickyLane(key) is not null;

    /// <summary>
    /// İşi alabilecek sticky lane (yoksa null). Çağıran işi bu örneğe verir, <see cref="Get"/> ile yeniden almaz: arada
    /// kaldırılırsa yeni açılan poller'sız lane'e değil, kapanmış örneğe düşer ve <see cref="LaneUnavailableException"/> alır.
    /// </summary>
    public Lane? StickyLane(LaneKey key) => TryGet(key) is { } lane && lane.HasRecentPoller(StickyPollerWindow) ? lane : null;

    /// <summary>
    /// Uzun süre poll görmeyen boş sticky lane'leri atar (her worker sürecinin kuyruğu bellekte birikmesin). Nexus lane'leri de
    /// veritabanında iz bırakmadığından atılır; poller geçmişi silinmesin diye onun süresi (<see cref="LaneOptions.PollerHistoryTtl"/>) beklenir.
    /// </summary>
    public void EvictIdleInMemory()
    {
        List<LaneKey> idle;
        lock (_lock)
        {
            var nexusIdle = (options ?? new LaneOptions()).PollerHistoryTtl;
            idle = [.. _lanes.Where(l => l.Key.IsInMemory && l.Value.IsIdle(l.Key.Kind == LaneKind.Nexus ? nexusIdle : StickyIdleTimeout)).Select(l => l.Key)];
        }
        foreach (var key in idle)
        {
            Remove(key);
        }
    }

    /// <summary>Sticky turn'ün normal kuyruğa düşen kopyası (sticky worker yakın zamanda poll etmedi).</summary>
    public static DispatchRecord Unstick(DispatchRecord record)
    {
        ArgumentNullException.ThrowIfNull(record);
        var normal = record.Clone();
        normal.TaskQueue = record.NormalTaskQueue;
        normal.Sticky = false;
        return normal;
    }

    /// <summary>
    /// Düğüm kapanışı: önce sticky backlog'lar normal kuyruğa teslim edilir (normal lane'ler hâlâ açıkken; süre
    /// <see cref="StickyHandOffLimit"/> ile sınırlı), sonra bütün lane'ler kapanır.
    /// </summary>
    public async Task DrainAndCloseAsync()
    {
        try
        {
            await DrainStickyAsync();
        }
        finally
        {
            Close();
        }
    }

    /// <summary>
    /// Bütün lane'leri kapatır ve yenilerinin açılmasını engeller (düğüm kapanışı): bekleyen poll'lar boş döner,
    /// sonrakiler beklemez.
    /// </summary>
    public void Close()
    {
        List<Lane> closing;
        lock (_lock)
        {
            _closed = true;
            closing = [.. _lanes.Values];
            _lanes.Clear();
        }
        foreach (var lane in closing)
        {
            lane.Dispose();
        }
    }

    /// <summary>Gözlem için anlık liste.</summary>
    public IReadOnlyList<Lane> Snapshot()
    {
        lock (_lock)
        {
            return [.. _lanes.Values];
        }
    }

    public void Dispose()
    {
        if (_released is not null && options?.Rules is { } rules)
        {
            rules.Released -= _released;
        }
        lock (_lock)
        {
            foreach (var lane in _lanes.Values)
            {
                lane.Dispose();
            }
            _lanes.Clear();
        }
    }

    /// <summary>Dispatch kaydının lane'i, bölümü burada seçilerek: turn ise workflow lane'i, step ise activity lane'i.</summary>
    public static LaneKey KeyOf(DispatchRecord record) => KeyOf(record, LanePartitions.Pick());

    /// <summary>Dispatch kaydının verilen bölümdeki lane'i.</summary>
    public static LaneKey KeyOf(DispatchRecord record, int partition)
    {
        ArgumentNullException.ThrowIfNull(record);
        var realm = new RealmId(Guid.ParseExact(record.RealmId, "N"));
        if (record.Sticky)
        {
            return new LaneKey(realm, record.TaskQueue, LaneKind.StickyTurn); // sticky kuyrukta bölüm yok
        }
        return record.WorkCase switch
        {
            DispatchRecord.WorkOneofCase.Turn => LanePartitions.KeyOf(realm, record.TaskQueue, LaneKind.Turn, partition),
            DispatchRecord.WorkOneofCase.Step => LanePartitions.KeyOf(realm, record.TaskQueue, LaneKind.Step, partition),
            _ => throw new ArgumentException($"Dispatch record has no work: {record.WorkCase}.", nameof(record)),
        };
    }
}

/// <summary>Dispatch işleyicisinin çıkışı: işi lane'ine teslim eder.</summary>
public sealed class LaneDispatchSink(LaneRegistry lanes) : IDispatchSink
{
    public ValueTask DispatchAsync(DispatchRecord record, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(record);
        if (record.Sticky)
        {
            if (lanes.StickyLane(LaneRegistry.KeyOf(record)) is { } sticky)
            {
                return sticky.OfferAsync(record, ct);
            }
            record = LaneRegistry.Unstick(record);
        }
        return lanes.Get(LaneRegistry.KeyOf(record)).OfferAsync(record, ct);
    }
}
