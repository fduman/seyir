using Seyir.Core;
using Seyir.Core.Flows;
using Seyir.Core.Lanes;
using Seyir.Core.Ports;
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
    private TaskCompletionSource _wake = NewSignal();

    /// <summary>Bir namespace silindi: sonraki tur beklemeden başlasın.</summary>
    public void Wake() => Interlocked.Exchange(ref _wake, NewSignal()).TrySetResult();

    private static TaskCompletionSource NewSignal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    public async Task RunAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            var wake = Volatile.Read(ref _wake).Task;
            using (var delay = CancellationTokenSource.CreateLinkedTokenSource(ct))
            {
                await Task.WhenAny(wake, Task.Delay(interval, time, delay.Token));
                await delay.CancelAsync();
            }
            if (ct.IsCancellationRequested)
            {
                return;
            }
            try
            {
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

    /// <summary>Bir tur (testler doğrudan çağırabilir).</summary>
    public async Task TickAsync(CancellationToken ct)
    {
        var pending = await registry.PendingDeletionsAsync(ct);
        foreach (var ns in pending)
        {
            lanes.RemoveRealm(ns.Id);
            foreach (var engine in ownedEngines())
            {
                if (_done.Contains((ns.Id, engine.Cell)))
                {
                    continue;
                }
                if (await engine.CloseRealmAsync(ns.Id, ct) && await engine.PurgeRealmAsync(ns.Id, ct))
                {
                    await catalog.MarkCellPurgedAsync(ns.Id, engine.Cell, ct);
                    _done.Add((ns.Id, engine.Cell));
                }
            }
            if (!registry.DeleteGraceElapsed(ns) || await catalog.CountPurgedCellsAsync(ns.Id, ct) < cellCount)
            {
                continue;
            }
            while (await catalog.DeleteRealmVisibilityAsync(ns.Id, VisibilityBatch, ct) >= VisibilityBatch)
            {
            }
            await laneStore.DeleteRealmAsync(ns.Id, ct);
            await registry.MarkPurgedAsync(ns.Id, ct);
            _done.RemoveWhere(d => d.Realm == ns.Id);
            events.NamespacePurged(ns.Name);
        }
    }
}
