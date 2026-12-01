using Google.Protobuf;
using Seyir.Core.Cells;
using Seyir.Core.Flows;
using Seyir.Core.Ports;
using Seyir.Core.Visibility;

namespace Seyir.Core.Queues;

/// <summary>
/// Cell'in run'larını görünürlüğe bir kez yazar: catalog görevi olmadan önce (yükseltmeden önce ya da yükseltme
/// sırasında eski düğümlerde) değişmiş run'lar listede eksik ya da bayat kalmasın. <paramref name="ready"/> doğru
/// olana kadar (küme biçimi: bütün düğümler catalog görevi üretiyor) bekler; ondan sonraki her değişiklik zaten kendi
/// görevini taşır. Kayıt kalıcı durumdan okunur (makine yüklenmez); sürüm koruması eşzamanlı yazıların yenisini korur.
/// Tarama biten cell işaretlenir; yarıda kalan tarama yeni sahipte baştan yapılır (yazılar idempotent).
/// </summary>
public sealed class CatalogBackfill(CellContext cell, IFlowStore flows, ICatalogStore catalog, SearchAttributeRegistry searchAttributes,
    Func<bool> ready, QueueProcessorOptions options)
{
    public const int PageSize = 200;

    /// <summary>Biçim gelene kadar denetim aralığı.</summary>
    public static readonly TimeSpan ReadyPoll = TimeSpan.FromSeconds(5);

    public async Task RunAsync(CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(ready);
        int failures = 0;
        while (!ct.IsCancellationRequested && cell.IsOwned)
        {
            try
            {
                if (!ready())
                {
                    if (!await QueueProcessorDelay.TryWaitAsync(ReadyPoll, options.Time, ct))
                    {
                        return;
                    }
                    continue;
                }
                if (await catalog.IsBackfilledAsync(cell.Cell, ct))
                {
                    return;
                }
                FlowRef? after = null;
                while (cell.IsOwned)
                {
                    var page = await flows.ListRunsAsync(cell.Cell, after, PageSize, ct);
                    var schemas = new Dictionary<RealmId, SearchAttributeSchema>();
                    foreach (var run in page)
                    {
                        if (!schemas.ContainsKey(run.Flow.Realm))
                        {
                            schemas[run.Flow.Realm] = await searchAttributes.GetAsync(run.Flow.Realm, ct);
                        }
                    }
                    foreach (var run in page)
                    {
                        CatalogEntry entry;
                        try
                        {
                            entry = CatalogEntries.Of(run, r => schemas.TryGetValue(r, out var s) ? s : SearchAttributeSchema.Empty);
                        }
                        catch (Exception ex) when (ex is InvalidProtocolBufferException or FormatException)
                        {
                            options.Events.QueueProcessorFailed(cell.Cell, CellQueueKind.Catalog, 1, ex); // bozuk kayıt taramayı durdurmasın
                            continue;
                        }
                        await catalog.UpsertAsync(entry, ct);
                    }
                    if (page.Count < PageSize)
                    {
                        await catalog.MarkBackfilledAsync(cell.Cell, ct);
                        return;
                    }
                    after = page[^1].Flow;
                }
                return; // cell bırakıldı: yeni sahip baştan tarar
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                return;
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                failures++;
                options.Events.QueueProcessorFailed(cell.Cell, CellQueueKind.Catalog, failures, ex);
                if (!await QueueProcessorDelay.TryWaitAsync(QueueProcessorDelay.Backoff(options, failures), options.Time, ct))
                {
                    return;
                }
            }
        }
    }
}
