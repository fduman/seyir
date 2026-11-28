using Seyir.Cluster.Membership;
using Seyir.Core;

namespace Seyir.Features.Node;

/// <summary>
/// Cell denetleyici (Temporal: shard controller). Üyelik görüntüsü değiştikçe (ve düzenli aralıklarla) bu düğüme
/// düşen cell'ler için <see cref="CellHost"/> başlatır, artık başka düğüme düşenleri durdurur (kirayı bırakır, yeni
/// sahip hemen devralabilsin). Üyelik bayatsa (heartbeat'ler başarısız) ya da düğüm canlı üyeler arasında değilse
/// bütün cell'leri bırakır: diğerleri kaydın süresi dolunca devralacak. Sahiplik tavsiyedir: yanlış kalan sahibin
/// yazılarını cell epoch fence'i reddeder.
/// </summary>
public sealed class CellController(string nodeId, int cellCount, Func<CellId, CellHost> hostFactory) : IAsyncDisposable
{
    private readonly Dictionary<CellId, CellHost> _hosts = [];
    private readonly List<Task> _stopping = [];
    private readonly Lock _lock = new();

    /// <summary>Bu düğümde çalıştırılan cell'in host'u; yoksa null.</summary>
    public CellHost? HostOf(CellId cell)
    {
        lock (_lock)
        {
            return _hosts.GetValueOrDefault(cell);
        }
    }

    /// <summary>Bu düğümde çalıştırılan cell'ler.</summary>
    public IReadOnlyList<CellId> HostedCells()
    {
        lock (_lock)
        {
            return [.. _hosts.Keys.OrderBy(c => c.Value)];
        }
    }

    /// <summary>
    /// Görüntüye göre host'ları başlatır ve durdurur. Durdurma arka planda sürer (kira yazısı asılı bir veritabanında
    /// uzun sürebilir; sonraki kararları geciktirmesin); <see cref="DisposeAsync"/> hepsini bekler.
    /// <paramref name="fresh"/> false ise (üyelik bayat) bu düğüm hiçbir cell'e sahip sayılmaz.
    /// </summary>
    public void Reconcile(MembershipView view, bool fresh)
    {
        ArgumentNullException.ThrowIfNull(view);
        if (view.Version == 0)
        {
            return; // henüz başarılı heartbeat yok: karar verecek bilgi yok
        }
        lock (_lock)
        {
            _stopping.RemoveAll(t => t.IsCompleted);
            for (int i = 1; i <= cellCount; i++)
            {
                var cell = new CellId(i);
                bool mine = fresh && view.SelfLive && view.Ring.OwnerOf(cell)?.NodeId == nodeId;
                if (mine && !_hosts.ContainsKey(cell))
                {
                    _hosts[cell] = hostFactory(cell);
                }
                else if (!mine && _hosts.Remove(cell, out var host))
                {
                    _stopping.Add(host.DisposeAsync().AsTask());
                }
            }
        }
    }

    /// <summary>
    /// Görüntü değiştikçe ve her <paramref name="recheck"/> aralığında uzlaştırır (bayatlık görüntüyü değiştirmez,
    /// zamanla anlaşılır); iptal edilince döner. Host'lar <see cref="DisposeAsync"/> ile durur.
    /// </summary>
    public async Task RunAsync(MembershipAgent membership, TimeSpan recheck, TimeProvider time, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(membership);
        ArgumentNullException.ThrowIfNull(time);
        var view = membership.View;
        while (!ct.IsCancellationRequested)
        {
            Reconcile(view, membership.IsFresh);
            using var wait = CancellationTokenSource.CreateLinkedTokenSource(ct);
            wait.CancelAfter(recheck);
            try
            {
                view = await membership.WaitForChangeAsync(view.Version, wait.Token);
            }
            catch (OperationCanceledException) when (!ct.IsCancellationRequested)
            {
                view = membership.View; // aralık doldu: tazelik yeniden değerlendirilir
            }
            catch (OperationCanceledException)
            {
                return;
            }
        }
    }

    public async ValueTask DisposeAsync()
    {
        List<Task> stops;
        lock (_lock)
        {
            stops = [.. _stopping, .. _hosts.Values.Select(h => h.DisposeAsync().AsTask())];
            _hosts.Clear();
            _stopping.Clear();
        }
        await Task.WhenAll(stops);
    }
}
