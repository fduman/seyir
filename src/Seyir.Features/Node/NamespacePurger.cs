using Seyir.Core;
using Seyir.Core.Flows;
using Seyir.Core.Lanes;
using Seyir.Core.Ports;
using Seyir.Core.Queues;
using Seyir.Core.Realms;

namespace Seyir.Features.Node;

/// <summary>
/// Silinen namespace'lerin kayıtlarını temizler (Temporal: reclaim resources). Düğüm başına bir döngü; silinmiş ve henüz
/// temizlenmemiş namespace yoksa veritabanına gitmez. Her turda, her silinmiş namespace için:
/// 1. bu düğümdeki lane'leri kapatılır,
/// 2. bu düğümün cell'lerinde realm kalıcı olarak kapatılır (yeni yazı, başlatma ve okuma yok; cell'in sonraki sahipleri de
///    devralır) ve run'ları silinir; biten cell işaretlenir,
/// 3. bekleme süresi dolduysa ve bütün cell'ler bittiyse (hangi düğüm görürse) görünürlük kayıtları, search attribute
///    eşlemesi ve lane'leri silinir, namespace temizlendi diye işaretlenir. Bütün adımlar tekrarlanabilir.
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
    /// <summary>Görünürlük kayıtlarının bir transaction'da silinen en fazla sayısı.</summary>
    public const int VisibilityBatch = 2000;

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
        foreach (var ns in pending)
        {
            try
            {
                await PurgeAsync(ns, ct);
            }
            catch (Exception ex) when (ex is not OutOfMemoryException && !(ex is OperationCanceledException && ct.IsCancellationRequested))
            {
                events.NamespacePurgeFailed(nodeId, ex);
            }
        }
    }

    private async Task PurgeAsync(NamespaceRecord ns, CancellationToken ct)
    {
        lanes.RemoveRealm(ns.Id);
        foreach (var engine in ownedEngines())
        {
            if (_done.Contains((ns.Id, engine.Cell)))
            {
                continue;
            }
            try
            {
                if (await engine.CloseRealmAsync(ns.Id, ct) && await engine.PurgeRealmAsync(ns.Id, ct))
                {
                    await catalog.MarkCellPurgedAsync(ns.Id, engine.Cell, ct);
                    _done.Add((ns.Id, engine.Cell));
                }
            }
            catch (Exception ex) when (ex is not OutOfMemoryException && !(ex is OperationCanceledException && ct.IsCancellationRequested))
            {
                events.NamespacePurgeFailed(nodeId, ex);
            }
        }
        if (!registry.DeleteGraceElapsed(ns) || await catalog.CountPurgedCellsAsync(ns.Id, ct) < cellCount)
        {
            return;
        }
        while (await catalog.DeleteRealmVisibilityAsync(ns.Id, VisibilityBatch, ct) >= VisibilityBatch)
        {
        }
        await laneStore.DeleteRealmAsync(ns.Id, ct);
        await registry.MarkPurgedAsync(ns.Id, ct); // cell ilerleme kayıtları da silinir
        _done.RemoveWhere(d => d.Realm == ns.Id);
        events.NamespacePurged(ns.Name);
    }
}
