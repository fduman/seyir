using System.Globalization;
using System.Runtime.CompilerServices;
using System.Security.Cryptography;
using System.Text;
using Microsoft.Extensions.Hosting;
using Seyir.Cluster.Membership;
using Seyir.Core;
using Seyir.Core.Cells;
using Seyir.Core.Flows;
using Seyir.Core.Lanes;
using Seyir.Core.Ports;
using Seyir.Core.Queues;

namespace Seyir.Features.Node;

public sealed record SeyirNodeOptions
{
    /// <summary>Düğümün kümedeki kalıcı adı (yeniden başlatmada aynı kalmalı).</summary>
    public string NodeId { get; init; } = Environment.MachineName;

    /// <summary>Diğer düğümlerin bu düğüme ulaştığı adres (host:port); üyelik kaydında yayımlanır.</summary>
    public string Address { get; init; } = "localhost:7233";

    /// <summary>
    /// Yeni bir küme kurulurken kullanılacak cell sayısı. Küme ayarlarına bir kez yazılır, sonra değişmez (değişirse
    /// flow'lar başka cell'lere yönlenir); mevcut kümede kayıtlı değer geçerlidir.
    /// </summary>
    public int CellCount { get; init; } = 16;

    /// <summary>Bu sunucunun bildiği en yüksek şema sürümü (üyelikte yayımlanır).</summary>
    public int SchemaVersion { get; init; }

    /// <summary>Long poll üst sınırı. SDK'ların istemci süresinden (≈70 sn) kısa olmalı.</summary>
    public TimeSpan LongPollTimeout { get; init; } = TimeSpan.FromSeconds(55);

    public TimeSpan HeartbeatInterval { get; init; } = TimeSpan.FromSeconds(2);

    public TimeSpan MembershipTtl { get; init; } = TimeSpan.FromSeconds(10);

    public FlowEngineOptions Engine { get; init; } = new();
    /// <summary>
    /// Kuyruk işleyicileri. Yeni işler commit sonrası bildirimle uyandırır; boşta bekleme yalnızca kaçan bildirimlere
    /// karşı bir emniyettir. Bu yüzden uzundur: çok cell'li düğümde boştaki sorgu yükü düşük kalsın.
    /// </summary>
    public QueueProcessorOptions Queues { get; init; } = new() { IdleDelay = TimeSpan.FromSeconds(10) };
    public LaneOptions Lanes { get; init; } = new();
    public TimeProvider Time { get; init; } = TimeProvider.System;
}

/// <summary>Flow'un cell'i bu düğümde değil; <see cref="OwnerAddress"/> (biliniyorsa) sahibin adresidir.</summary>
public sealed class CellNotOwnedException(CellId cell, string? ownerAddress)
    : Exception($"Cell {cell.Value} is not owned by this node{(ownerAddress is null ? "" : $"; owner: {ownerAddress}")}.")
{
    public CellId Cell { get; } = cell;

    public string? OwnerAddress { get; } = ownerAddress;
}

/// <summary>
/// Bir Seyir düğümü. Kümeye katılır (üyelik), cell sayısını küme ayarlarından okur, kendine düşen cell'leri
/// çalıştırır (<see cref="CellController"/>) ve düğüm genelindeki lane'leri tutar. gRPC uç noktaları flow'un
/// motoruna <see cref="EngineForAsync"/> ile ulaşır. Kapanırken önce cell'leri bırakır, sonra üyelikten ayrılır.
/// </summary>
public sealed class SeyirNode(
    ICellLeaseStore leases,
    IFlowStore flows,
    IJournalStore journal,
    ICellQueueStore queue,
    ILaneStore laneStore,
    IMembershipStore membership,
    IClusterSettingsStore settings,
    SeyirNodeOptions options,
    INodeEvents? events = null) : BackgroundService
{
    private readonly INodeEvents _events = events ?? NullNodeEvents.Instance;
    private readonly TaskCompletionSource<Runtime> _ready = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private volatile Runtime? _runtime;
    private volatile bool _stopped;

    public SeyirNodeOptions Options => options;

    /// <summary>Çalışan düğüm bileşenleri.</summary>
    private sealed record Runtime(CellRouter Router, LaneRegistry Lanes, CellController Cells, MembershipAgent Membership);

    /// <summary>Düğüm hazır olunca (cell sayısı okunup bileşenler kurulunca) döner; düğüm duruyorsa <see cref="NodeUnavailableException"/>.</summary>
    private async ValueTask<Runtime> ReadyAsync(CancellationToken ct) =>
        _stopped ? throw new NodeUnavailableException("Node is shutting down.")
        : _runtime ?? await _ready.Task.WaitAsync(ct);

    /// <summary>Düğüm genelindeki lane'ler.</summary>
    public async ValueTask<LaneRegistry> LanesAsync(CancellationToken ct) => (await ReadyAsync(ct)).Lanes;

    /// <summary>Flow'un cell'i.</summary>
    public async ValueTask<CellId> CellOfAsync(RealmId realm, string flowId, CancellationToken ct) => (await ReadyAsync(ct)).Router.Route(realm, flowId);

    /// <summary>Canlı üyelerin adresleri (son üyelik görüntüsüne göre).</summary>
    public IReadOnlySet<string> LiveAddresses =>
        _runtime?.Membership.View.Ring.Members.Select(m => m.Address).ToHashSet(StringComparer.Ordinal) ?? new HashSet<string>();

    /// <summary>Bu düğümde çalışan cell'ler.</summary>
    public IReadOnlyList<CellId> HostedCells => _runtime?.Cells.HostedCells() ?? [];

    /// <summary>
    /// Flow'un motoru. Cell bu düğüme düşüyorsa devralınana kadar bekler; başka düğüme düşüyorsa
    /// <see cref="CellNotOwnedException"/> (düğümler arası yönlendirme Faz 2c).
    /// </summary>
    public async ValueTask<FlowEngine> EngineForAsync(RealmId realm, string flowId, CancellationToken ct)
    {
        ArgumentException.ThrowIfNullOrEmpty(flowId);
        var runtime = await ReadyAsync(ct);
        var cell = runtime.Router.Route(realm, flowId);
        if (runtime.Cells.HostOf(cell) is { } host)
        {
            // Devralma sürüyorsa (eski sahip henüz bırakmadı) istek sonsuza dek beklemesin: kısa bir süre sonra
            // Unavailable, istemci yeniden dener.
            using var wait = CancellationTokenSource.CreateLinkedTokenSource(ct);
            wait.CancelAfter(HostWaitTimeout);
            try
            {
                return await host.EngineAsync(wait.Token);
            }
            catch (OperationCanceledException) when (!ct.IsCancellationRequested)
            {
                throw new NodeUnavailableException($"Cell {cell.Value} is being acquired; retry.");
            }
        }
        // Halka cell'i bu düğüme veriyor ama host henüz yok (ilk uzlaştırmadan önce ya da bayat üyelik): kendine
        // iletmek yerine sahip bilinmiyor say.
        var owner = runtime.Membership.View.Ring.OwnerOf(cell);
        throw new CellNotOwnedException(cell, owner is { } o && o.NodeId != options.NodeId ? o.Address : null);
    }

    /// <summary>Bir kümede izin verilen en çok cell (Temporal'da tipik shard sayıları 4-16384).</summary>
    public const int MaxCellCount = 16_384;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        try
        {
            int cellCount = await ReadCellCountAsync(stoppingToken);
            var router = new CellRouter(cellCount);
            var agent = new MembershipAgent(membership, new MembershipOptions
            {
                NodeId = options.NodeId,
                Address = options.Address,
                SchemaVersion = options.SchemaVersion,
                HeartbeatInterval = options.HeartbeatInterval,
                Ttl = options.MembershipTtl,
                Events = _events,
                Time = options.Time,
            });
            bool ShouldOwn(CellId cell) =>
                agent.IsFresh && agent.View.SelfLive && agent.View.Ring.OwnerOf(cell)?.NodeId == options.NodeId;

            // Lane'ler cell host'larından önce kurulur (host'lar dispatch'i lane'lere teslim eder); işi başlatırken
            // flow'un motoruna denetleyici üzerinden ulaşılır. Denetleyici kurulana kadar hiçbir host çalışmaz.
            var controller = new StrongBox<CellController?>();
            using var lanes = new LaneRegistry(laneStore,
                new FlowTaskStarter(flow => controller.Value?.HostOf(router.Route(flow.Realm, flow.FlowId))?.EngineIfRunning),
                options.Lanes with { Time = options.Time });
            using var acquireGate = new SemaphoreSlim(AcquireConcurrency);
            var services = new CellHostServices(leases, flows, journal, queue, lanes, _events, options.Engine, options.Queues,
                ShouldOwn, acquireGate, RetryDelayFor(options.HeartbeatInterval), options.Time);
            var cells = new CellController(options.NodeId, cellCount, cell => new CellHost(cell, services));
            controller.Value = cells;

            var runtime = new Runtime(router, lanes, cells, agent);
            _runtime = runtime;
            _ready.TrySetResult(runtime);
            try
            {
                var heartbeat = agent.RunAsync(stoppingToken);
                var control = cells.RunAsync(agent, options.HeartbeatInterval, options.Time, stoppingToken);
                var first = await Task.WhenAny(heartbeat, control);
                await first; // istisnayı yüzeye çıkar
                if (!stoppingToken.IsCancellationRequested)
                {
                    // Heartbeat döngüsü kendiliğinden bitti: aynı adla daha yeni bir süreç başladı. Bu süreç hiçbir
                    // şey sunmadan cell sahiplenmesin diye host durdurulur (BackgroundService hatası uygulamayı durdurur).
                    throw new MembershipSupersededException(options.NodeId);
                }
                await Task.WhenAll(heartbeat, control);
            }
            finally
            {
                _stopped = true;
                _runtime = null;
                await cells.DisposeAsync(); // önce cell'ler bırakılır...
                await agent.LeaveAsync();   // ...sonra üyelikten çıkılır: diğerleri boşaltma bitmeden devralmaz
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
        }
        finally
        {
            _stopped = true;
            if (_ready.TrySetException(new NodeUnavailableException("Node is shutting down.")))
            {
                _ = _ready.Task.Exception;
            }
        }
    }

    /// <summary>Devralınmakta olan bir cell için isteğin en çok bekleyeceği süre.</summary>
    private static readonly TimeSpan HostWaitTimeout = TimeSpan.FromSeconds(5);

    /// <summary>Aynı anda devralınan en çok cell (Temporal: AcquireShardConcurrency).</summary>
    private const int AcquireConcurrency = 4;

    /// <summary>
    /// Kira kaybından ya da reddedilen devralmadan sonra bekleme: en az iki heartbeat (diğer düğümlerin görüntüsü
    /// yeni üyeliğe yakınsasın; yoksa cell'i yeni sahibinin elinden geri kapardık), en az yarım saniye.
    /// </summary>
    private static TimeSpan RetryDelayFor(TimeSpan heartbeat) =>
        heartbeat * 2 > TimeSpan.FromMilliseconds(500) ? heartbeat * 2 : TimeSpan.FromMilliseconds(500);

    /// <summary>Küme ayarlarından cell sayısı; veritabanı hazır olana kadar geri çekilerek dener.</summary>
    private async Task<int> ReadCellCountAsync(CancellationToken ct)
    {
        if (options.CellCount is < 1 or > MaxCellCount)
        {
            // Geçersiz değer küme ayarına yazılırsa bütün düğümler kalıcı olarak başlamaz; yazmadan önce reddet.
            throw new ClusterConfigurationException($"CellCount must be between 1 and {MaxCellCount}; got {options.CellCount}.");
        }
        var backoff = TimeSpan.FromSeconds(1);
        while (true)
        {
            try
            {
                string value = await settings.GetOrInitAsync("cell_count", options.CellCount.ToString(CultureInfo.InvariantCulture), ct);
                // Kayıtlı değer bozuksa yeniden denemek işe yaramaz: düğüm başlamaz (veritabanı elle düzeltilmeli).
                return int.TryParse(value, NumberStyles.None, CultureInfo.InvariantCulture, out int count) && count is >= 1 and <= MaxCellCount
                    ? count
                    : throw new ClusterConfigurationException($"Stored cluster setting cell_count '{value}' is invalid.");
            }
            catch (Exception ex) when (ex is not ClusterConfigurationException && (ex is not OperationCanceledException || !ct.IsCancellationRequested))
            {
                _events.MembershipFailed(options.NodeId, ex);
                await Task.Delay(backoff, options.Time, ct);
                backoff = backoff * 2 < TimeSpan.FromSeconds(30) ? backoff * 2 : TimeSpan.FromSeconds(30);
            }
        }
    }
}

/// <summary>Küme yapılandırması geçersiz (ör. cell sayısı); yeniden denemek düzeltmez, düğüm başlamaz.</summary>
public sealed class ClusterConfigurationException(string message) : Exception(message);

/// <summary>Düğüm istek kabul edemiyor (kapanıyor). Uç noktalar bunu taşıma katmanının "yeniden dene" hatasına çevirir.</summary>
public sealed class NodeUnavailableException(string message) : Exception(message);

/// <summary>
/// Realm (Temporal namespace) adları. Faz 1: realm kimliği addan türetilir (SHA-256'nın ilk 16 baytı), her ad
/// geçerlidir; kayıt, saklama süresi ve arşiv ayarları Faz 2'de realm kataloğuyla gelir.
/// </summary>
public static class RealmNames
{
    public const string Default = "default";

    public static RealmId IdOf(string name)
    {
        ArgumentException.ThrowIfNullOrEmpty(name);
        Span<byte> hash = stackalloc byte[32];
        SHA256.HashData(Encoding.UTF8.GetBytes(name), hash);
        return new RealmId(new Guid(hash[..16]));
    }
}
