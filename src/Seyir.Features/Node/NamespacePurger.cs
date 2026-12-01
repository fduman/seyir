using Seyir.Core;
using Seyir.Core.Flows;
using Seyir.Core.Lanes;
using Seyir.Core.Ports;
using Seyir.Core.Queues;
using Seyir.Core.Realms;
using Seyir.Core.Visibility;

namespace Seyir.Features.Node;

/// <summary>
/// Silinen namespace'lerin kayıtlarını temizler (Temporal: reclaim resources). Düğüm başına bir döngü; silinmiş ve henüz
/// temizlenmemiş namespace yoksa yalnızca 1. cell'in sahibi temizlenecek search attribute sütunlarını sorar. Her tur iki
/// geçişlidir:
/// 1. bütün bekleyen namespace'ler için bu düğümdeki lane'ler kapatılır ve bu düğümün cell'lerinde realm kalıcı olarak
///    kapatılır (yeni yazı, başlatma, zamanlayıcı ve okuma yok; cell'in sonraki sahipleri de devralır). Ucuzdur: büyük bir
///    namespace'in silinmesi diğerlerinin kapanmasını bekletmez;
/// 2. run'lar namespace ve cell başına sınırlı adımlarla (<see cref="StepBatches"/>) silinir, biten cell işaretlenir; iş
///    kalırsa sonraki tur beklemeden başlar (namespace'ler sırayla ilerler);
/// 3. bekleme süresi dolduysa ve bütün cell'ler bittiyse görünürlük kayıtları, search attribute eşlemesi ve lane işleri
///    partilerle silinir, namespace temizlendi diye işaretlenir. Bu adımı yalnızca 1. cell'in sahibi yapar: düğümler aynı
///    satırları aynı anda silmeye çalışmasın (Postgres'te kilit beklemesi ve deadlock). Bütün adımlar tekrarlanabilir.
/// Aynı düğüm kaldırılmış search attribute sütunlarını da partilerle temizler: işaret, kaldırmadan
/// <see cref="ScrubSettle"/> geçmeden silinmez (eski şemalı düğümler o süre içinde sütuna yazmış olabilir).
/// </summary>
internal sealed class NamespacePurger(
    string nodeId,
    NamespaceRegistry registry,
    ICatalogStore catalog,
    ILaneStore laneStore,
    LaneRegistry lanes,
    Func<IReadOnlyList<FlowEngine>> ownedEngines,
    int cellCount,
    TimeSpan interval,
    TimeProvider time,
    INodeEvents events)
{
    /// <summary>Görünürlük kayıtlarının ve lane işlerinin bir transaction'da silinen en fazla sayısı.</summary>
    public const int VisibilityBatch = 2000;

    /// <summary>Bir turda bir namespace'in bir cell'i için en çok kaç silme transaction'ı yapılır.</summary>
    public const int StepBatches = 20;

    /// <summary>Kaldırılan bir takma adı bütün düğümlerin görmüş olması için geçmesi gereken süre (şema önbelleği + pay).</summary>
    public static readonly TimeSpan ScrubSettle = SearchAttributeRegistry.RefreshInterval + SearchAttributeRegistry.StaleLimit + TimeSpan.FromSeconds(10);

    /// <summary>Son adımı yapan düğüm: bu cell'in sahibi.</summary>
    private static readonly CellId FinalStepCell = new(1);

    private readonly HashSet<(RealmId Realm, CellId Cell)> _done = [];
    private readonly WakeSignal _wake = new();

    /// <summary>Bir namespace silindi: sonraki tur beklemeden başlasın (tur sürerken gelirse tur bitince yeniden).</summary>
    public void Wake() => _wake.Set();

    public async Task RunAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            try
            {
                await _wake.WaitAsync(interval, time, ct);
                await TickAsync(ct);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                return;
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                events.NamespacePurgeFailed(nodeId, ex);
            }
        }
    }

    /// <summary>
    /// Bir tur (testler doğrudan çağırabilir). Bir namespace'in ya da cell'in hatası diğerlerini durdurmaz: olay olarak
    /// bildirilir, sonraki turda yeniden denenir.
    /// </summary>
    public async Task TickAsync(CancellationToken ct)
    {
        var pending = await registry.PendingDeletionsAsync(ct);
        _done.RemoveWhere(d => !pending.Any(ns => ns.Id == d.Realm)); // başka düğümün bitirdiği namespace'ler
        var engines = ownedEngines();

        // 1. geçiş: hepsini kapat.
        var closed = new HashSet<(RealmId, CellId)>();
        foreach (var ns in pending)
        {
            await IsolatedAsync(() =>
            {
                lanes.RemoveRealm(ns.Id);
                return Task.CompletedTask;
            }, ct);
            foreach (var engine in engines.Where(e => !_done.Contains((ns.Id, e.Cell))))
            {
                await IsolatedAsync(async () =>
                {
                    if (await engine.CloseRealmAsync(ns.Id, ct))
                    {
                        closed.Add((ns.Id, engine.Cell));
                    }
                }, ct);
            }
        }

        // 2. geçiş: sınırlı adımlarla sil.
        bool more = false;
        foreach (var ns in pending)
        {
            foreach (var engine in engines.Where(e => closed.Contains((ns.Id, e.Cell))))
            {
                await IsolatedAsync(async () =>
                {
                    switch (await engine.PurgeRealmStepAsync(ns.Id, StepBatches, ct))
                    {
                        case RealmPurge.Done:
                            await catalog.MarkCellPurgedAsync(ns.Id, engine.Cell, ct);
                            _done.Add((ns.Id, engine.Cell));
                            break;
                        case RealmPurge.More:
                            more = true;
                            break;
                    }
                }, ct);
            }
        }

        // 3. son adım ve kaldırılan sütunların temizliği.
        if (engines.Any(e => e.Cell == FinalStepCell))
        {
            foreach (var ns in pending)
            {
                await IsolatedAsync(() => FinishAsync(ns, ct), ct);
            }
            await IsolatedAsync(async () => more |= await ScrubAsync(ct), ct);
        }
        if (more)
        {
            Wake();
        }
    }

    private async Task FinishAsync(NamespaceRecord ns, CancellationToken ct)
    {
        if (!registry.DeleteGraceElapsed(ns) || await catalog.CountPurgedCellsAsync(ns.Id, ct) < cellCount)
        {
            return;
        }
        while (await catalog.DeleteRealmVisibilityAsync(ns.Id, VisibilityBatch, ct) >= VisibilityBatch)
        {
        }
        while (await laneStore.DeleteRealmAsync(ns.Id, VisibilityBatch, ct) >= VisibilityBatch)
        {
        }
        await registry.MarkPurgedAsync(ns.Id, ct); // cell ilerleme kayıtları da silinir
        _done.RemoveWhere(d => d.Realm == ns.Id);
        events.NamespacePurged(ns.Name);
    }

    /// <summary>Boşaltılmış ama henüz yerleşmemiş bir sütunun yeniden taranma aralığı (Text ve KeywordList sütunlarında indeks yok).</summary>
    private static readonly TimeSpan DrainedRecheck = TimeSpan.FromSeconds(15);

    private readonly Dictionary<(RealmId, string), long> _drained = [];

    /// <summary>Her bekleyen sütundan bir parti; iş kaldıysa true. İşaretin yerleşip yerleşmediğine depo karar verir (kendi saatiyle).</summary>
    private async Task<bool> ScrubAsync(CancellationToken ct)
    {
        bool more = false;
        var scrubs = await catalog.ListSearchAttributeScrubsAsync(ct);
        foreach (var key in _drained.Keys.Where(k => !scrubs.Any(s => (s.Realm, s.Column) == k)).ToList())
        {
            _drained.Remove(key);
        }
        foreach (var scrub in scrubs)
        {
            var key = (scrub.Realm, scrub.Column);
            if (_drained.TryGetValue(key, out long at) && time.GetElapsedTime(at) < DrainedRecheck)
            {
                continue; // değer kalmadı: yerleşmesini beklerken her turda yeniden taranmaz
            }
            int scrubbed = await catalog.ScrubSearchAttributeColumnAsync(scrub.Realm, scrub.Column, VisibilityBatch, ScrubSettle, ct);
            if (scrubbed >= VisibilityBatch)
            {
                more = true;
                _drained.Remove(key);
            }
            else
            {
                _drained[key] = time.GetTimestamp();
            }
        }
        return more;
    }

    private async Task IsolatedAsync(Func<Task> step, CancellationToken ct)
    {
        try
        {
            await step();
        }
        catch (Exception ex) when (ex is not OutOfMemoryException && !(ex is OperationCanceledException && ct.IsCancellationRequested))
        {
            events.NamespacePurgeFailed(nodeId, ex);
        }
    }
}
