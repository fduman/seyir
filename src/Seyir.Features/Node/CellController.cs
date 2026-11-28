using Seyir.Cluster.Membership;
using Seyir.Core;

namespace Seyir.Features.Node;

/// <summary>
/// Cell denetleyici (Temporal: shard controller). Üyelik görüntüsü her değiştiğinde bu düğüme düşen cell'ler için
/// <see cref="CellHost"/> başlatır, artık başka düğüme düşenleri durdurur (kirayı bırakır, yeni sahip hemen
/// devralabilsin). Sahiplik tavsiyedir: yanlış kalan sahibin yazılarını cell epoch fence'i reddeder.
/// </summary>
public sealed class CellController(string nodeId, int cellCount, Func<CellId, CellHost> hostFactory) : IAsyncDisposable
{
    private readonly Dictionary<CellId, CellHost> _hosts = [];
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
    /// Görüntüye göre host'ları başlatır ve durdurur; durdurulanlar beklenir (kira bırakılmış olur). Bu düğüm canlı
    /// üyeler arasında değilse (yerine geçildi ya da ayrıldı) bütün cell'leri bırakır.
    /// </summary>
    public async Task ReconcileAsync(MembershipView view)
    {
        ArgumentNullException.ThrowIfNull(view);
        if (view.Version == 0)
        {
            return; // henüz başarılı heartbeat yok: karar verecek bilgi yok
        }
        List<CellHost> stopping = [];
        lock (_lock)
        {
            for (int i = 1; i <= cellCount; i++)
            {
                var cell = new CellId(i);
                bool mine = view.SelfLive && view.Ring.OwnerOf(cell)?.NodeId == nodeId;
                if (mine && !_hosts.ContainsKey(cell))
                {
                    _hosts[cell] = hostFactory(cell);
                }
                else if (!mine && _hosts.Remove(cell, out var host))
                {
                    stopping.Add(host);
                }
            }
        }
        await Task.WhenAll(stopping.Select(h => h.DisposeAsync().AsTask()));
    }

    /// <summary>
    /// Görüntü değiştikçe uzlaştırır; iptal edilince döner (host'lar <see cref="DisposeAsync"/> ile durur). Görüntü
    /// yalnızca başarılı heartbeat'lerde değişir; veritabanına ulaşılamazken mevcut host'lar olduğu gibi kalır.
    /// </summary>
    public async Task RunAsync(MembershipAgent membership, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(membership);
        var view = membership.View;
        await ReconcileAsync(view);
        while (!ct.IsCancellationRequested)
        {
            try
            {
                view = await membership.WaitForChangeAsync(view.Version, ct);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                return;
            }
            await ReconcileAsync(view);
        }
    }

    public async ValueTask DisposeAsync()
    {
        CellHost[] hosts;
        lock (_lock)
        {
            hosts = [.. _hosts.Values];
            _hosts.Clear();
        }
        await Task.WhenAll(hosts.Select(h => h.DisposeAsync().AsTask()));
    }
}
