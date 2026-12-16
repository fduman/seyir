using Seyir.Cluster.Membership;
using Seyir.Core;
using Seyir.Core.Flows;
using Seyir.Core.Lanes;
using Seyir.Core.Nexus;
using Seyir.Core.Ports;
using Seyir.Core.Queues;
using Seyir.Protocol.Node;
using Seyir.Protocol.Persistence;

namespace Seyir.Features.Node;

/// <summary>
/// Diğer düğümlere yapılan iç çağrılar (Temporal: matching ve history istemcileri). Taşıma katmanı (gRPC) bu
/// arayüzü uygular; düğüm taşımayı bilmez. Ulaşılamayan düğüm geçici hatadır ve iş kaybolmaz.
/// </summary>
public interface IPeerNodes
{
    /// <summary>
    /// Dispatch kaydını <paramref name="address"/>'teki lane sahibine, gönderenin seçtiği bölüme
    /// (<paramref name="lane"/>) teslim eder; döndüğünde kayıt silinebilir. Sahip ulaşılamıyorsa ya da kendini sahip
    /// saymıyorsa <see cref="LaneUnavailableException"/>.
    /// </summary>
    ValueTask OfferAsync(string address, LaneKey lane, DispatchRecord record, CancellationToken ct);

    /// <summary>
    /// İşi <paramref name="address"/>'teki flow sahibinde başlatır. null: iş bayat. Sahip ulaşılamıyorsa ya da cell'i
    /// artık tutmuyorsa <see cref="TaskStartUnavailableException"/>. Başlatma yalnızca süre sınırıyla kesilir, poller'ın
    /// iptaliyle değil: sahipte başlamış bir iş yarıda bırakılırsa kimseye verilmeden zaman aşımına düşerdi.
    /// </summary>
    ValueTask<StartedTask?> StartAsync(string address, DispatchRecord record, PollRequest poll, CancellationToken ct);

    /// <summary>
    /// Relay teslimini <paramref name="address"/>'teki hedef flow sahibinde uygular (dış signal, dış iptal). Sahip
    /// ulaşılamıyorsa ya da cell'i tutmuyorsa <see cref="RelayUnavailableException"/>.
    /// </summary>
    ValueTask<DeliverResponse> DeliverAsync(string address, Delivery delivery, CancellationToken ct);

    /// <summary>
    /// Nexus görevini <paramref name="address"/>'teki lane sahibine verir ve worker'ın cevabını bekler. Sahip ulaşılamıyorsa ya da
    /// lane'i tutmuyorsa <see cref="LaneUnavailableException"/>, lane doluysa <see cref="LaneBusyException"/>.
    /// </summary>
    ValueTask<NexusOfferResult> OfferNexusAsync(string address, LaneKey lane, NexusTask task, TimeSpan timeout, CancellationToken ct) =>
        throw new LaneUnavailableException($"The owner of {lane} is not reachable.");

    /// <summary>
    /// <paramref name="address"/>'teki düğüme üyeliği heartbeat beklemeden yeniden okumasını söyler (kapanan düğüm
    /// ayrıldıktan sonra). En iyi çaba: hatalar yutulur, heartbeat yine yakınsar.
    /// </summary>
    ValueTask RefreshMembershipAsync(string address, string fromNodeId, CancellationToken ct) => ValueTask.CompletedTask;
}

/// <summary>Bir lane'in nerede çalıştığı: bu düğümde, başka bir düğümde (adresi) ya da henüz bilinmiyor.</summary>
public readonly record struct LaneRoute(bool IsLocal, string? OwnerAddress)
{
    public static LaneRoute Local => new(true, null);

    /// <summary>Sahip bilinmiyor (üyelik bayat ya da yakınsıyor): kısa süre sonra yeniden denenmeli.</summary>
    public static LaneRoute Unknown => new(false, null);

    public static LaneRoute Remote(string address) => new(false, address);
}

/// <summary>
/// Dispatch işleyicisinin çıkışı: işi lane'in sahibine teslim eder (bu düğümse yerel lane'e, değilse
/// <see cref="IPeerNodes.OfferAsync"/>). Dispatch kaydı ancak lane işi kabul edince silinir.
/// </summary>
internal sealed class RoutedDispatchSink(LaneRegistry lanes, Func<LaneKey, LaneRoute> route, IPeerNodes? peers) : IDispatchSink
{
    public async ValueTask DispatchAsync(DispatchRecord record, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(record);
        if (record.Sticky)
        {
            try
            {
                await OfferAsync(record, sticky: true, ct);
                return;
            }
            catch (Exception ex) when (ex is StickyUnavailableException or LaneLostException)
            {
                // Temporal: StickyWorkerUnavailable; iş normal kuyruğa (sticky turn'ü başka worker alınca sticky kapanır).
                // Sticky sahibine ulaşılamaması (LaneUnavailableException) işleyiciye geçer: bekleme süresine alıp
                // normal kuyruğa kendisi düşürür (yanıt vermeyen sahip her sticky turn'de yeniden beklenmesin).
                record = LaneRegistry.Unstick(record);
            }
        }
        await OfferAsync(record, sticky: false, ct);
    }

    private async ValueTask OfferAsync(DispatchRecord record, bool sticky, CancellationToken ct)
    {
        var key = LaneRegistry.KeyOf(record);
        var target = route(key);
        if (target.IsLocal)
        {
            var lane = sticky
                ? lanes.StickyLane(key) ?? throw new StickyUnavailableException($"Sticky task queue {key.Name} has no recent poller.")
                : lanes.Get(key);
            await lane.OfferAsync(record, ct);
            return;
        }
        if (target.OwnerAddress is not { } address || peers is null)
        {
            throw new LaneUnavailableException($"The owner of lane {key.Name} is not known yet.");
        }
        await peers.OfferAsync(address, key, record, ct);
    }
}

/// <summary>
/// Lane denetleyici: üyelik değişince artık başka düğüme düşen lane'leri kapatır (bekleyen poller'lar boş döner,
/// yeniden poll yeni sahibe yönlenir) ve kalanların sahipliğini yeniden doğrulatır (<see cref="Lane.Refresh"/>).
/// Görüntü değişmese de her uzlaştırmada sahibi olmadığı lane'leri kapatır (yarışta açılmış bir lane kalmasın) ve
/// <paramref name="recheckEvery"/> aralığında sahip olduklarına store'u yeniden okutur (<see cref="Lane.Recheck"/>):
/// düğümler üyelik değişikliğini farklı anlarda görür; bayat halkalı bir düğümün o arada yazdığı iş burada boşta
/// beklemesin. Üyelik bayatlayınca bütün lane'ler kapanır (bilinçli: sahipliği bilinmeyen lane iş vermemeli);
/// poller'lar bu sürede kısa boş poll'larla bekler.
/// </summary>
internal sealed class LaneController(LaneRegistry lanes, Func<LaneKey, LaneRoute> route, TimeSpan recheckEvery, TimeProvider time)
{
    private long _version = -1;
    private bool _fresh;
    private long _lastRecheck = time.GetTimestamp();

    public void Reconcile(MembershipView view, bool fresh)
    {
        ArgumentNullException.ThrowIfNull(view);
        bool changed = view.Version != _version || fresh != _fresh;
        _version = view.Version;
        _fresh = fresh;
        bool recheck = !changed && time.GetElapsedTime(_lastRecheck) >= recheckEvery;
        if (changed || recheck)
        {
            _lastRecheck = time.GetTimestamp();
        }
        lanes.EvictIdleInMemory();
        foreach (var lane in lanes.Snapshot())
        {
            if (!route(lane.Key).IsLocal)
            {
                lanes.Remove(lane.Key);
            }
            else if (changed)
            {
                lane.Refresh();
            }
            else if (recheck)
            {
                lane.Recheck();
            }
        }
    }
}

/// <summary>Üyelik görüntüsü değiştikçe ve düzenli aralıklarla uzlaştırma çalıştırır.</summary>
internal static class MembershipWatch
{
    /// <summary>
    /// Görüntü değiştikçe ve her <paramref name="recheck"/> aralığında <paramref name="reconcile"/> çağırır (bayatlık
    /// görüntüyü değiştirmez, zamanla anlaşılır); iptal edilince döner.
    /// </summary>
    public static async Task RunAsync(MembershipAgent membership, TimeSpan recheck, Action<MembershipView, bool> reconcile, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(membership);
        ArgumentNullException.ThrowIfNull(reconcile);
        var view = membership.View;
        while (!ct.IsCancellationRequested)
        {
            reconcile(view, membership.IsFresh);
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
}

/// <summary>Relay teslimini bir temsilciye bırakan taşıyıcı (düğüm, yönlendirmeyi kendi bileşenleriyle yapar).</summary>
internal sealed class RelayTransport(Func<Delivery, CancellationToken, ValueTask<DeliverResponse>> deliver) : IRelayTransport
{
    public ValueTask<DeliverResponse> DeliverAsync(Delivery delivery, CancellationToken ct) => deliver(delivery, ct);
}

/// <summary>Nexus çağrılarının yolu: düğümün endpoint kaydı ve hedef lane'in sahibi (<see cref="SeyirNode.OfferNexusAsync"/>).</summary>
internal sealed class NexusTransport(SeyirNode node, NexusEndpointRegistry endpoints) : INexusTransport
{
    public ValueTask<NexusEndpoint?> FindEndpointAsync(string id, string name, CancellationToken ct) =>
        endpoints.FindVerifiedAsync(Guid.Parse(id, System.Globalization.CultureInfo.InvariantCulture), name, ct);

    public ValueTask<NexusOfferResult> OfferAsync(RealmId realm, string taskQueue, NexusTask task, TimeSpan timeout, CancellationToken ct) =>
        node.OfferNexusAsync(realm, taskQueue, task, timeout, ct);
}
