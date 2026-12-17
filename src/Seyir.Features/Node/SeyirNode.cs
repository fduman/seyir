using System.Globalization;
using System.Runtime.CompilerServices;
using Microsoft.Extensions.Hosting;
using Seyir.Cluster.Membership;
using Seyir.Core;
using Seyir.Core.Cells;
using Seyir.Core.Flows;
using Seyir.Core.Lanes;
using Seyir.Core.Nexus;
using Seyir.Core.Ports;
using Seyir.Core.Queues;
using Seyir.Core.Realms;
using Seyir.Core.Rules;
using Seyir.Core.Visibility;
using Seyir.Protocol.Node;
using Seyir.Protocol.Persistence;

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

    /// <summary>Kümenin adı (Temporal: clusterMetadata.currentClusterName; tek kümede varsayılan "active").</summary>
    public string ClusterName { get; init; } = "active";

    /// <summary>Kalıcılık deposunun adı (GetClusterInfo'da kalıcılık ve görünürlük deposu olarak görünür).</summary>
    public string PersistenceStore { get; init; } = "sqlite";

    /// <summary>Bu sunucunun bildiği en yüksek şema sürümü (üyelikte yayımlanır).</summary>
    public int SchemaVersion { get; init; }

    /// <summary>Long poll üst sınırı. SDK'ların istemci süresinden (≈70 sn) kısa olmalı.</summary>
    public TimeSpan LongPollTimeout { get; init; } = TimeSpan.FromSeconds(55);

    /// <summary>
    /// Sticky yürütme açık mı (Temporal: sticky task queue). Kapalıysa worker'ların sticky öznitelikleri yok sayılır ve
    /// her turn normal kuyruğa bütün history'yle gider.
    /// </summary>
    public bool StickyExecution { get; init; } = true;

    /// <summary>
    /// Eager activity açık mı (Temporal: system.enableActivityEagerExecution). Açıksa turn tamamlanırken
    /// <c>request_eager_execution</c> isteyen, workflow'un task queue'sundaki activity'ler aynı yazıda başlatılır ve
    /// cevapta worker'a döner: dağıtım, lane ve ayrı "başladı" yazısı olmaz.
    /// </summary>
    public bool EagerActivityExecution { get; init; } = true;

    /// <summary>Üyelik heartbeat'i ve uzlaştırma aralığı (<c>Seyir:HeartbeatInterval</c>).</summary>
    public TimeSpan HeartbeatInterval { get; init; } = TimeSpan.FromSeconds(1);

    /// <summary>
    /// Heartbeat gelmeyen düğümün canlı sayıldığı süre (<c>Seyir:MembershipTtl</c>); en az üç heartbeat. Çöken düğümün
    /// cell'leri bu süre (+ bir heartbeat) sonra devralınır; veritabanı bundan uzun durursa düğüm cell'lerini bırakır.
    /// </summary>
    public TimeSpan MembershipTtl { get; init; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Üyelik kaydı yazıldıktan sonra, ilk cell sahiplenilmeden önce şema uyumluluğunu yeniden denetler (migration
    /// kilidi altında). Açılıştaki denetim ile kaydın yazılması arasında başka bir düğüm contract adımı uyguladıysa
    /// (o an bu düğümü canlı üye olarak görmediği için) burada <c>SchemaIncompatibleException</c> atılır ve düğüm durur.
    /// Verilmemişse denetlenmez.
    /// </summary>
    public Func<CancellationToken, ValueTask>? VerifySchemaAfterJoin { get; init; }

    public FlowEngineOptions Engine { get; init; } = new();
    /// <summary>
    /// Kuyruk işleyicileri. Yeni işler commit sonrası bildirimle uyandırır; boşta bekleme yalnızca kaçan bildirimlere
    /// karşı bir emniyettir. Bu yüzden uzundur: çok cell'li düğümde boştaki sorgu yükü düşük kalsın. Catalog okuması
    /// bildirimden sonra 150 ms bekler: kısa ömürlü run'ların başlangıç ve kapanış kaydı tek görünürlük yazısına iner.
    /// Dispatch ve relay task'ları cell başına 4'e kadar aynı anda işlenir (aynı flow'unkiler sırayla; plan P9).
    /// </summary>
    public QueueProcessorOptions Queues { get; init; } = new()
    {
        IdleDelay = TimeSpan.FromSeconds(10),
        CatalogLinger = TimeSpan.FromMilliseconds(150),
        DispatchConcurrency = 4,
        RelayConcurrency = 4,
    };
    public LaneOptions Lanes { get; init; } = new();

    /// <summary>Batch işlerinin sınırları.</summary>
    public BatchOptions Batch { get; init; } = new();

    /// <summary>
    /// Workflow kuralı kalkınca ertelenen alarmların bu düğümde salınma hızı (saniyede; bkz.
    /// <see cref="WorkflowRuleBook.ReleasesPerSecond"/>).
    /// </summary>
    public int RuleReleasesPerSecond { get; init; } = WorkflowRuleBook.DefaultReleasesPerSecond;

    /// <summary>Batch işlerinin yürütücüsü (host kurar); yoksa batch işleri ilerlemez.</summary>
    public IBatchWakes? BatchWakes { get; init; }

    /// <summary>
    /// Namespace yeteneklerinde poller ölçeklemesine otomatik katılım bildirilir (Temporal: PollerAutoscalingAutoEnroll):
    /// poller ayarı verilmemiş worker'lar (SDK .NET 1.22+, Go 1.47+, Java 1.38+, Python 1.36+) sabit poller yerine
    /// lane'in önerileriyle ölçeklenir. Yalnızca <see cref="LaneOptions.PollerScaling"/> açıkken bildirilir.
    /// </summary>
    public bool PollerAutoscalingAutoEnroll { get; init; } = true;

    public TimeProvider Time { get; init; } = TimeProvider.System;

    /// <summary>Kayıtsız namespace ilk kullanımda kaydedilir (geliştirme; Temporal'da kayıt zorunlu).</summary>
    public bool AutoRegisterNamespaces { get; init; }

    /// <summary>
    /// Görev jetonlu RPC'de istekteki namespace jetonun namespace'iyle uyuşmazsa istek reddedilir (Temporal:
    /// frontend.enableTokenNamespaceEnforcement). Kapalıyken (varsayılan) uyuşmazlık yalnızca sayılır ve loglanır.
    /// </summary>
    public bool EnforceTokenNamespace { get; init; }

    /// <summary>
    /// Silinemeyen namespace'ler (Temporal: worker.protectedNamespaces); null ise
    /// <see cref="NamespaceRegistry.DefaultProtected"/>.
    /// </summary>
    public IReadOnlyList<string>? ProtectedNamespaces { get; init; }

    /// <summary>Silmenin her düğüme yayılma süresi; verilmezse <see cref="NamespaceRegistry.DefaultDeleteGrace"/> (testler kısaltır).</summary>
    public TimeSpan? NamespaceDeleteGrace { get; init; }

    /// <summary>Silinen namespace'lerin temizlik turları arasındaki süre.</summary>
    public TimeSpan NamespacePurgeInterval { get; init; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Düzgün kapanışta cell'ler bırakılıp üyelikten çıkıldıktan sonra sunucu kapanmadan önce beklenen süre ("topal
    /// ördek"): diğer düğümler cell'leri devralırken bu düğüme gelen istekler yeni sahiplere iletilir.
    /// </summary>
    public TimeSpan ShutdownLameDuck { get; init; } = TimeSpan.FromSeconds(2);

    /// <summary>
    /// Workflow kurallarının küme ayarlarından yeniden okunma aralığı. Değişiklik diğer düğümlere hemen de bildirilir; bu
    /// aralık kaçan bildirime karşıdır.
    /// </summary>
    public TimeSpan RulePollInterval { get; init; } = TimeSpan.FromSeconds(5);

    /// <summary>Yetim journal ağaçlarının taranma aralığı (Temporal: history scavenger); sıfır ya da negatif: kapalı.</summary>
    public TimeSpan JournalScavengeInterval { get; init; } = TimeSpan.FromHours(6);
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
/// çalıştırır (<see cref="CellController"/>) ve halkada kendine düşen lane'leri tutar (<see cref="LaneController"/>).
/// gRPC uç noktaları flow'un motoruna <see cref="EngineForAsync"/>, lane'in yerine <see cref="RouteLaneAsync"/> ile
/// ulaşır. Lane ile flow farklı düğümlerdeyse iş <paramref name="peers"/> üzerinden teslim edilir ve başlatılır;
/// verilmemişse (tek düğüm, testler) yalnızca yerel lane'ler ve cell'ler kullanılır. <paramref name="catalog"/>
/// verilmemişse görünürlük kaydı yazılmaz (catalog görevleri silinir). <paramref name="nexusEndpoints"/> verilmemişse Nexus
/// endpoint'leri yoktur. Kapanırken önce cell'leri bırakır, sonra
/// üyelikten ayrılır.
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
    INodeEvents? events = null,
    IPeerNodes? peers = null,
    ICatalogStore? catalog = null,
    INexusEndpointStore? nexusEndpoints = null) : BackgroundService, IHostedLifecycleService
{
    private readonly INodeEvents _events = events ?? NullNodeEvents.Instance;
    private readonly TaskCompletionSource<Runtime> _ready = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private volatile Runtime? _runtime;

    /// <summary>Kapanırken de (cell'ler bırakılırken) yönetim görüntüsü düğümün oturumunu ve bıraktığı cell'leri gösterebilsin.</summary>
    private volatile Runtime? _lastRuntime;
    private volatile bool _stopped;
    private readonly CancellationTokenSource _draining = new();

    public SeyirNodeOptions Options => options;

    /// <summary>İşletim olayları (log ve metrik).</summary>
    public INodeEvents Events => _events;

    /// <summary>
    /// Kayıtlı namespace'ler (kayıt zorunlu); <see cref="SeyirNodeOptions.AutoRegisterNamespaces"/> geliştirme için örtük
    /// kaydı açar.
    /// </summary>
    public NamespaceRegistry Namespaces { get; } = new(catalog, options.Time, options.AutoRegisterNamespaces,
        options.ProtectedNamespaces, options.NamespaceDeleteGrace);

    /// <summary>Motor seçenekleri: kapanan run'ların silme alarmı namespace'in saklama süresiyle kurulur.</summary>
    private FlowEngineOptions EngineOptions() => options.Engine with
    {
        MachineLimits = options.Engine.MachineLimits with
        {
            Retention = options.Engine.MachineLimits.Retention ?? (realm => Namespaces.RetentionOf(realm)),
            Rules = options.Engine.MachineLimits.Rules ?? Rules,
        },
    };

    /// <summary>Namespace silinebilir mi: temizlik görünürlük deposundaki ilerleme tablosunu kullanır.</summary>
    public bool CanPurgeNamespaces => catalog is not null;

    private volatile NamespacePurger? _purger;

    /// <summary>Bir namespace silindi: temizlik turu beklemeden başlasın.</summary>
    public void WakeNamespacePurger() => _purger?.Wake();

    /// <summary>Bu düğümde yürürlükteki workflow kuralları (<see cref="WatchRulesAsync"/> yeniler).</summary>
    public WorkflowRuleBook Rules { get; } = new(options.Time) { ReleasesPerSecond = options.RuleReleasesPerSecond };

    /// <summary>Kümenin kayıtlı workflow kuralları (yönetim servisi değiştirir, sonra <see cref="RulesChangedAsync"/>).</summary>
    public WorkflowRuleStore RuleStore { get; } = new(settings, options.Time);

    /// <summary>Kümenin Nexus endpoint'leri; deposu verilmemişse (gömülü düğüm, testler) null ve özellik kapalı.</summary>
    public NexusEndpointRegistry? NexusEndpoints { get; } = nexusEndpoints is null ? null : new(nexusEndpoints, options.Time);

    /// <summary>Nexus hedeflerinin devre kesicileri; bu düğümün cell'lerinin yaptığı çağrılardan öğrenir.</summary>
    public OutboundBreakers NexusBreakers { get; } = new(options.Time);

    /// <summary>
    /// Endpoint'ler bu düğümde değiştirildi: diğer düğümlere söylenir, sonraki kullanımda yeniden okurlar (ulaşılamayan düğüm
    /// en geç <see cref="NexusEndpointRegistry.RefreshInterval"/> sonra görür).
    /// </summary>
    public async ValueTask NexusEndpointsChangedAsync()
    {
        if (_runtime is { } runtime)
        {
            await NotifyPeersAsync(runtime.Membership.View);
        }
    }

    /// <summary>Realm'lerin search attribute şemaları (görünürlük deposu yoksa boş).</summary>
    public SearchAttributeRegistry SearchAttributes { get; } = new(catalog, options.Time);

    /// <summary>
    /// Worker heartbeat'leri (bellekte). Bir namespace'inki o namespace'in worker anahtarının (<see cref="WorkerRegistryLane"/>)
    /// sahibi düğümde tutulur; diğer düğümler oraya iletir.
    /// </summary>
    public Core.Workers.WorkerRegistry Workers { get; } = new(time: options.Time);

    /// <summary>Namespace'in worker kaydının yönlendirme anahtarı (lane açılmaz; yalnızca sahip düğümü seçer).</summary>
    public static LaneKey WorkerRegistryLane(RealmId realm) => new(realm, FlowMachine.ReservedTaskQueuePrefix + "workers", LaneKind.Turn);

    /// <summary>Çalışan düğüm bileşenleri.</summary>
    private sealed record Runtime(CellRouter Router, LaneRegistry Lanes, CellController Cells, MembershipAgent Membership);

    /// <summary>Düğüm hazır olunca (cell sayısı okunup bileşenler kurulunca) döner; düğüm duruyorsa <see cref="NodeUnavailableException"/>.</summary>
    private async ValueTask<Runtime> ReadyAsync(CancellationToken ct) =>
        _stopped ? throw new NodeUnavailableException("Node is shutting down.")
        : _runtime ?? await _ready.Task.WaitAsync(ct);

    /// <summary>Düğüm kapanmaya başladı (<see cref="BeginDrain"/>): yeni poll'lar beklemeden boş döner.</summary>
    public bool IsDraining => _draining.IsCancellationRequested;

    /// <summary>Kapanış başlayınca iptal edilir; long poll ve iletilmiş poll'lar buna bağlanır.</summary>
    public CancellationToken Draining => _draining.Token;

    /// <summary>
    /// Kapanışın ilk adımı (uygulama durmaya başlarken, sunucu bağlantıları boşaltmadan önce çağrılır): lane'ler
    /// kapanır ve bekleyen poll'lar boş döner. Böylece sunucu açık long poll'ları beklemez ve cell'ler kapanış süresi
    /// dolmadan bırakılıp üyelikten ayrılınır. Yanıt (Respond*) çağrıları kabul edilmeye devam eder.
    /// </summary>
    public void BeginDrain()
    {
        if (_draining.IsCancellationRequested)
        {
            return;
        }
        _draining.Cancel(); // poll'lar hemen boş döner
        if (_runtime?.Lanes is { } lanes)
        {
            // Sticky işler normal kuyruğa (ScheduleToStart alarmını beklemesin), sonra lane'ler kapanır.
            _closingLanes = lanes.DrainAndCloseAsync();
        }
    }

    private Task _closingLanes = Task.CompletedTask;

    /// <summary>
    /// Cell'leri bırakıp üyelikten çıkan adım (bir kez çalışır). <see cref="ExecuteAsync"/> kurar; düzgün kapanışta
    /// <see cref="HandOffAsync"/>, değilse kapanışın kendisi çağırır.
    /// </summary>
    private Lazy<Task>? _release;

    /// <summary>Kümeden ayrılma başladı: heartbeat ve denetim durduruldu, cell'ler bırakılıyor ya da bırakıldı.</summary>
    private volatile bool _released;

    /// <summary>Kapanan bir düğüm ayrıldı (iç RPC): üyelik bir sonraki heartbeat beklenmeden okunur.</summary>
    public void RefreshMembership()
    {
        _runtime?.Membership.Nudge();
        Volatile.Read(ref _rulesWake).TrySetResult(); // aynı haber kural değişince de verilir (ayrı bir RPC eski düğümlerde olmazdı)
        NexusEndpoints?.Invalidate(); // Nexus endpoint'i değişince de
    }

    /// <summary>
    /// Kurallar bu düğümde değiştirildi: burada hemen yürürlüğe girer, diğer düğümlere yeniden okumaları söylenir (ulaşılamayan
    /// düğüm en geç <see cref="SeyirNodeOptions.RulePollInterval"/> sonra okur).
    /// </summary>
    public async ValueTask RulesChangedAsync(WorkflowRuleSet set)
    {
        Apply(set);
        Volatile.Read(ref _rulesWake).TrySetResult(); // yeni kuralın bitiş anı beklenmeye başlasın
        if (_runtime is { } runtime)
        {
            await NotifyPeersAsync(runtime.Membership.View);
        }
    }

    private TaskCompletionSource _rulesWake = new(TaskCreationOptions.RunContinuationsAsynchronously);

    private void Apply(WorkflowRuleSet set)
    {
        foreach (string invalid in Rules.Apply(set))
        {
            _events.WorkflowRulesFailed(options.NodeId, new FormatException($"Workflow rule cannot be evaluated: {invalid}"));
        }
        // Çözülemeyen kural atlanır (diğerleri yürürlükte, düğüm cell almaya devam eder); her biri bir kez bildirilir.
        foreach (var broken in set.BrokenRules)
        {
            if (_reportedBrokenRules.TryAdd(broken.Id + "\n" + broken.Error, 0))
            {
                _events.WorkflowRuleUndecodable(options.NodeId, broken.Id, broken.Error);
            }
        }
    }

    private readonly System.Collections.Concurrent.ConcurrentDictionary<string, byte> _reportedBrokenRules = new(StringComparer.Ordinal);

    /// <summary>Kuralları düzenli ve dürtüldükçe okur, süresi dolanları düşürür. Hatada son okunanlar yürürlükte kalır.</summary>
    private async Task WatchRulesAsync(CancellationToken ct)
    {
        try
        {
            while (true)
            {
                var wait = options.RulePollInterval;
                var wake = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                Volatile.Write(ref _rulesWake, wake); // okumadan önce: okuma sürerken gelen dürtü kaçmasın
                try
                {
                    using var limit = CancellationTokenSource.CreateLinkedTokenSource(ct);
                    limit.CancelAfter(RuleReadTimeout);
                    Apply(await RuleStore.LoadAsync(limit.Token));
                }
                catch (Exception ex) when (ex is not OutOfMemoryException && !ct.IsCancellationRequested)
                {
                    _events.WorkflowRulesFailed(options.NodeId, ex);
                    wait = wait < RuleRetryDelay ? wait : RuleRetryDelay;
                }
                Rules.Expire();
                if (Rules.NextExpiry is { } expiry && expiry - options.Time.GetUtcNow() is var left && left < wait)
                {
                    wait = left > TimeSpan.Zero ? left : TimeSpan.FromMilliseconds(1);
                }
                try
                {
                    await wake.Task.WaitAsync(wait, options.Time, ct);
                }
                catch (TimeoutException)
                {
                }
                await Task.Delay(RuleReadGap, options.Time, ct); // dürtü fırtınası veritabanını istek hızında okutmasın
                Rules.Expire();
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
        }
    }

    /// <summary>Durdurulan workflow sayısının yenilenme aralığı (görünürlük deposunda bir sayım).</summary>
    public static readonly TimeSpan HeldCountInterval = TimeSpan.FromMinutes(1);

    private long _heldWorkflows = -1;

    /// <summary>
    /// Çalışan ve bir Hold kuralına uyan workflow sayısı (görünürlük deposundan, dakikada bir; yaklaşık: kurallar
    /// örtüşürse iki kez sayılır, continue-as-new run'ları zincirin değil kendi başlangıcıyla eşleşir). Bu düğüm saymıyorsa
    /// (ilk cell'in sahibi değil, depo yok) null.
    /// </summary>
    public long? HeldWorkflows => Volatile.Read(ref _heldWorkflows) is var n && n >= 0 ? n : null;

    /// <summary>Bu düğümün lane'lerinde workflow kuralıyla park edilmiş iş sayısı.</summary>
    public long ParkedTasks => _runtime?.Lanes.ParkedCount ?? 0;

    private async Task CountHeldWorkflowsAsync(Func<bool> counts, CancellationToken ct)
    {
        if (catalog is null)
        {
            return;
        }
        try
        {
            while (true)
            {
                long n = -1;
                if (counts())
                {
                    try
                    {
                        n = Rules.HasHolds ? await CountHeldAsync(ct) : 0;
                    }
                    catch (Exception ex) when (ex is not OutOfMemoryException && !ct.IsCancellationRequested)
                    {
                        _events.WorkflowRulesFailed(options.NodeId, ex);
                        n = Volatile.Read(ref _heldWorkflows); // son bilinen
                    }
                }
                Volatile.Write(ref _heldWorkflows, n);
                await Task.Delay(HeldCountInterval, options.Time, ct);
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
        }
    }

    private async Task<long> CountHeldAsync(CancellationToken ct)
    {
        var now = options.Time.GetUtcNow();
        long total = 0;
        foreach (var rule in (await RuleStore.LoadAsync(ct)).Rules.Where(r => (r.Hold || r.BlockStart) && r.ExpiresAt.ToDateTimeOffset() > now))
        {
            total += await CountRunningAsync(rule, ct, bornAfterRule: !rule.Hold) ?? 0;
        }
        return total;
    }

    /// <summary>Kurala uyan çalışan workflow sayısı (görünürlük deposundan; depo yoksa null).</summary>
    /// <param name="bornAfterRule">
    /// Yalnızca kuraldan sonra başlamış run'lar (başlatmayı engelleyen kuralın durdurdukları; görünürlükteki başlangıç run'ınki).
    /// </param>
    public async ValueTask<long?> CountRunningAsync(WorkflowRule rule, CancellationToken ct, bool bornAfterRule = false)
    {
        ArgumentNullException.ThrowIfNull(rule);
        if (catalog is null)
        {
            return null;
        }
        var realm = new RealmId(Guid.ParseExact(rule.RealmId, "N"));
        var schema = await SearchAttributes.GetAsync(realm, ct);
        // Kuralın NOW()'ı oluşturulduğu an (RuleMatcher gibi).
        string born = bornAfterRule
            ? string.Create(CultureInfo.InvariantCulture, $" AND StartTime > '{rule.CreatedAt.ToDateTimeOffset().UtcDateTime:yyyy-MM-dd'T'HH:mm:ss.fffffff'Z'}'")
            : "";
        var query = VisibilityQueries.Parse($"ExecutionStatus IN ('Running', 'Paused') AND ({rule.Query}){born}", schema.Custom, rule.CreatedAt.ToDateTimeOffset());
        return (await catalog.CountAsync(new CatalogCountRequest(realm, query.Filter), ct)).Count;
    }

    private static readonly TimeSpan RuleReadTimeout = TimeSpan.FromSeconds(5);
    private static readonly TimeSpan RuleRetryDelay = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan RuleReadGap = TimeSpan.FromMilliseconds(50);

    /// <summary>
    /// Düzgün kapanış (uygulama sunucusu kapanmadan önce, <see cref="StoppingAsync"/>): poll'lar boş döner, cell'ler
    /// bırakılır, üyelikten çıkılır ve diğer düğümlere üyeliği yeniden okumaları söylenir; sonra
    /// <see cref="SeyirNodeOptions.ShutdownLameDuck"/> kadar beklenir. Bu sürede iki port da açıktır ve bu düğüme
    /// gelen istekler cell'lerin yeni sahiplerine iletilir. Sunucu ancak bundan sonra bağlantı kabul etmeyi bırakır;
    /// böylece cell'ler, sahibi ulaşılamazken sahipli kalmaz.
    /// </summary>
    public async Task HandOffAsync(CancellationToken ct)
    {
        BeginDrain();
        if (_release is not { } release)
        {
            return; // bileşenler kurulmadı: bırakılacak bir şey yok
        }
        try
        {
            await release.Value.WaitAsync(ct);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            return; // kapanış süresi doldu: kalanı kapanışın kendisi bitirir
        }
        try
        {
            await Task.Delay(options.ShutdownLameDuck, options.Time, ct);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
        }
    }

    Task IHostedLifecycleService.StartingAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    Task IHostedLifecycleService.StartedAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    /// <summary>Host'un bütün <c>StopAsync</c>'lerinden (uygulama sunucusunun durması dahil) önce çalışır.</summary>
    public Task StoppingAsync(CancellationToken cancellationToken) => HandOffAsync(cancellationToken);

    Task IHostedLifecycleService.StoppedAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    /// <summary>Düğüm genelindeki lane'ler.</summary>
    public async ValueTask<LaneRegistry> LanesAsync(CancellationToken ct) => (await ReadyAsync(ct)).Lanes;

    /// <summary>
    /// Lane'in nerede çalıştığı. Halka lane'i bu düğüme veriyor ama üyelik bayatsa ya da düğüm canlı üyeler arasında
    /// değilse sahip bilinmiyor sayılır (lane'i yeni sahibinin elinden kapmamak için).
    /// </summary>
    public async ValueTask<LaneRoute> RouteLaneAsync(LaneKey lane, CancellationToken ct) => RouteLane((await ReadyAsync(ct)).Membership, lane);

    /// <summary>
    /// Nexus görevini task queue'nun lane'ine (bu düğümde ya da sahibinde) verir ve worker'ın cevabını bekler (Temporal: matching
    /// DispatchNexusTask). Sahip bilinmiyorsa ya da ulaşılamıyorsa <see cref="LaneUnavailableException"/>: worker'a ulaşılmadı,
    /// çağıran yeniden denemeli.
    /// </summary>
    public async ValueTask<NexusOfferResult> OfferNexusAsync(RealmId realm, string taskQueue, NexusTask task, TimeSpan timeout, CancellationToken ct)
    {
        var runtime = await ReadyAsync(ct);
        var key = LanePartitions.KeyOf(realm, taskQueue, LaneKind.Nexus, LanePartitions.Pick());
        var route = RouteLane(runtime.Membership, key);
        if (route.IsLocal)
        {
            return await runtime.Lanes.Get(key).OfferNexusAsync(task, timeout, ct);
        }
        return peers is not null && route.OwnerAddress is { } owner
            ? await peers.OfferNexusAsync(owner, key, task, timeout, ct)
            : throw new LaneUnavailableException($"The owner of {key} is not known yet.");
    }

    private LaneRoute RouteLane(MembershipAgent agent, LaneKey lane)
    {
        var view = agent.View;
        if (view.Ring.OwnerOf(lane) is not { } owner)
        {
            return LaneRoute.Unknown;
        }
        if (owner.NodeId != options.NodeId)
        {
            return LaneRoute.Remote(owner.Address);
        }
        return agent.IsFresh && view.SelfLive ? LaneRoute.Local : LaneRoute.Unknown;
    }

    /// <summary>Flow'un cell'i.</summary>
    public async ValueTask<CellId> CellOfAsync(RealmId realm, string flowId, CancellationToken ct) => (await ReadyAsync(ct)).Router.Route(realm, flowId);

    /// <summary>Canlı üyelerin adresleri (son üyelik görüntüsüne göre).</summary>
    public IReadOnlySet<string> LiveAddresses =>
        _runtime?.Membership.View.Ring.Members.Select(m => m.Address).ToHashSet(StringComparer.Ordinal) ?? new HashSet<string>();

    /// <summary>
    /// Düğümün yönetim görüntüsü (yalnızca okur): hazır mı, tuttuğu cell'ler ve kira epoch'ları, halka. Düğüm henüz
    /// hazır değilse cell'ler ve halka boştur.
    /// </summary>
    public NodeSnapshot Snapshot()
    {
        var runtime = _runtime;
        if (runtime is null)
        {
            // Hazırlanıyor ya da kapanıyor: kapanırken oturum ve hâlâ bırakılan cell'ler gösterilir ("başka süreç" sanılmasın).
            return _lastRuntime is { } last
                ? new NodeSnapshot(options.NodeId, last.Membership.SessionId, Ready: false, Draining: true, MembershipFresh: false,
                    last.Router.CellCount, [.. last.Cells.Hosts().Select(h => new HostedCellState(h.Host.Cell, h.Host.RunningEpoch, Stopping: true))], Ring: null,
                    Rules.Version)
                : new NodeSnapshot(options.NodeId, Guid.Empty, Ready: false, IsDraining, MembershipFresh: false, CellCount: 0, [], Ring: null);
        }
        var cells = runtime.Cells.Hosts().Select(h => new HostedCellState(h.Host.Cell, h.Host.RunningEpoch, h.Stopping)).ToList();
        return new NodeSnapshot(options.NodeId, runtime.Membership.SessionId, Ready: true, IsDraining, runtime.Membership.IsFresh,
            runtime.Router.CellCount, cells, runtime.Membership.View.Ring, Rules.Version);
    }

    /// <summary>Kuyruk işleyicileri arasında en geride olanı (küme analizi); hiçbiri geride değilse null.</summary>
    public (CellQueueKind Kind, CellId Cell, TimeSpan Behind)? WorstQueueLag()
    {
        (CellQueueKind, CellId, TimeSpan)? worst = null;
        foreach (var (host, _) in _runtime?.Cells.Hosts() ?? [])
        {
            foreach (var (kind, behind) in host.QueueLags())
            {
                if (behind > TimeSpan.Zero && (worst is null || behind > worst.Value.Item3))
                {
                    worst = (kind, host.Cell, behind);
                }
            }
        }
        return worst;
    }

    /// <summary>Bu düğümde çalışan cell'ler.</summary>
    public IReadOnlyList<CellId> HostedCells => _runtime?.Cells.HostedCells() ?? [];

    /// <summary>
    /// Flow'un motoru. Cell bu düğüme düşüyorsa devralınana kadar bekler; başka düğüme düşüyorsa
    /// <see cref="CellNotOwnedException"/> (uç nokta isteği sahibine iletir).
    /// </summary>
    public async ValueTask<FlowEngine> EngineForAsync(RealmId realm, string flowId, CancellationToken ct)
    {
        ArgumentException.ThrowIfNullOrEmpty(flowId);
        var runtime = await ReadyAsync(ct);
        var cell = runtime.Router.Route(realm, flowId);
        if (runtime.Cells.HostOf(cell) is { } host)
        {
            if (host.EngineIfRunning is { } running)
            {
                return running; // olağan yol: istek başına zamanlayıcı ve bağlı iptal kaynağı kurulmaz
            }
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

    private string? _clusterId;

    /// <summary>
    /// Kümenin kalıcı kimliği (Temporal: cluster_id). Küme ayarlarına ilk soran düğüm yazar; sonra bütün düğümlerde aynıdır.
    /// </summary>
    public async ValueTask<string> ClusterIdAsync(CancellationToken ct) =>
        _clusterId ??= await settings.GetOrInitAsync("cluster_id", Guid.CreateVersion7().ToString(), ct);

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
            var schemaVerified = new StrongBox<bool>(options.VerifySchemaAfterJoin is null);
            bool ShouldOwn(CellId cell) =>
                Volatile.Read(ref schemaVerified.Value) && Rules.IsLoaded && agent.IsFresh && agent.View.SelfLive
                && agent.View.Ring.OwnerOf(cell)?.NodeId == options.NodeId;

            // Lane'ler cell host'larından önce kurulur (host'lar dispatch'i lane'lere teslim eder); işi başlatırken
            // flow'un motoruna denetleyici üzerinden ulaşılır, flow başka düğümdeyse iş orada başlatılır.
            // Denetleyici kurulana kadar hiçbir host çalışmaz.
            var controller = new StrongBox<CellController?>();
            async ValueTask<StartedTask?> StartRemoteAsync(FlowRef flow, DispatchRecord record, PollRequest poll, CancellationToken ct)
            {
                var owner = agent.View.Ring.OwnerOf(router.Route(flow.Realm, flow.FlowId));
                if (peers is null || owner is not { } o || o.NodeId == options.NodeId)
                {
                    throw new TaskStartUnavailableException(flow); // sahip bilinmiyor ya da cell burada devralınıyor
                }
                return await peers.StartAsync(o.Address, record, poll, ct);
            }
            using var lanes = new LaneRegistry(laneStore,
                new FlowTaskStarter(flow => controller.Value?.HostOf(router.Route(flow.Realm, flow.FlowId))?.EngineIfRunning, StartRemoteAsync),
                options.Lanes with { Time = options.Time, Rules = options.Lanes.Rules ?? Rules });
            LaneRoute Route(LaneKey lane) => RouteLane(agent, lane);
            var laneController = new LaneController(lanes, Route, LaneRecheckInterval, options.Time);
            var dispatchSink = new RoutedDispatchSink(lanes, Route, peers);
            lanes.StickyHandOff = dispatchSink.DispatchAsync; // kapanan sticky lane'in işleri normal kuyruğa
            using var acquireGate = new SemaphoreSlim(AcquireConcurrency);
            // Relay: hedef cell bu düğümdeyse yerel motor, değilse sahibine iç RPC. Devralınmakta olan ya da sahibi
            // bilinmeyen cell'e teslim "yeniden dene"dir (kuyruk tekrar dener, istek kimliği tekrarı engeller).
            async ValueTask<DeliverResponse> DeliverAsync(Delivery delivery, CancellationToken ct)
            {
                var cell = router.Route(new RealmId(Guid.ParseExact(delivery.RealmId, "N")), delivery.FlowId);
                if (controller.Value?.HostOf(cell) is { } host)
                {
                    var engine = host.EngineIfRunning ?? throw new RelayUnavailableException($"Cell {cell.Value} is being acquired.");
                    try
                    {
                        return await RelayTarget.ApplyAsync(engine, delivery, ct);
                    }
                    catch (CellLostException ex)
                    {
                        // Kaybedilen hedefin cell'idir. Kaynağın işleyicisi bunu kendi cell'inin kaybı sanıp durmasın.
                        throw new RelayUnavailableException(ex.Message, ex);
                    }
                }
                var owner = agent.View.Ring.OwnerOf(cell);
                if (peers is null || owner is not { } o || o.NodeId == options.NodeId)
                {
                    throw new RelayUnavailableException($"The owner of cell {cell.Value} is not known yet.");
                }
                return await peers.DeliverAsync(o.Address, delivery, ct);
            }
            var services = new CellHostServices(leases, flows, journal, queue, dispatchSink, new RelayTransport(DeliverAsync), _events,
                EngineOptions(), options.Queues, ShouldOwn, acquireGate, RetryDelayFor(options.HeartbeatInterval), options.Time, catalog,
                SearchAttributes: SearchAttributes, BatchWakes: options.BatchWakes,
                Nexus: NexusEndpoints is { } endpoints ? new NexusTransport(this, endpoints) : null, Breakers: NexusBreakers);
            var cells = new CellController(options.NodeId, cellCount, cell => new CellHost(cell, services));
            controller.Value = cells;

            var runtime = new Runtime(router, lanes, cells, agent);
            _runtime = runtime;
            _lastRuntime = runtime;
            _ready.TrySetResult(runtime);
            IReadOnlyList<FlowEngine> OwnedEngines() =>
                [.. cells.HostedCells().Select(c => cells.HostOf(c)?.EngineIfRunning).OfType<FlowEngine>()];
            _purger = catalog is null ? null : new NamespacePurger(options.NodeId, Namespaces, catalog, laneStore, lanes, OwnedEngines,
                cellCount, options.NamespacePurgeInterval, options.Time, _events);
            using var purgeStop = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
            var purge = _purger?.RunAsync(purgeStop.Token) ?? Task.CompletedTask;
            var scavenge = options.JournalScavengeInterval > TimeSpan.Zero
                ? ScavengeJournalsAsync(OwnedEngines, options.JournalScavengeInterval, purgeStop.Token)
                : Task.CompletedTask;
            // Durdurulan workflow sayısını tek bir düğüm sayar: ilk cell'in sahibi (her düğüm sorgulamasın).
            var heldCount = CountHeldWorkflowsAsync(() => cells.HostOf(new CellId(1))?.IsRunning == true, purgeStop.Token);
            // Heartbeat, denetim ve şema denetimi: biri hatayla biterse temizlikten önce diğerleri durdurulur (heartbeat
            // üyelikten çıktıktan sonra kaydı yeniden yazmasın, denetim kapatılan denetleyicileri çağırmasın).
            using var runStop = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
            Task heartbeat = Task.CompletedTask, control = Task.CompletedTask, verify = Task.CompletedTask, announce = Task.CompletedTask,
                rules = Task.CompletedTask;
            // Ayrılma: önce heartbeat ve denetim (üyelikten çıktıktan sonra kaydı yeniden yazmasın, bırakılan cell'leri
            // yeniden kurmasın), temizlik, sticky teslim, cell'ler, sonra üyelik; en son diğerlerine haber. İstek yolları
            // (_runtime) açık kalır: bırakılmış cell'e gelen istek halkadaki yeni sahibe iletilir.
            // ReSharper disable AccessToModifiedClosure, AccessToDisposedClosure // görevler atandıktan sonra yayımlanır, finally bitmesini bekler
            async Task ReleaseAsync()
            {
                _released = true;
                await runStop.CancelAsync();
                try
                {
                    await Task.WhenAll(heartbeat, control, verify, announce, rules);
                }
                catch (Exception ex) when (ex is not OutOfMemoryException)
                {
                    // hata yukarıda yüzeye çıkar ya da durduruluyor; burada yalnızca bitmeleri beklenir
                }
                await purgeStop.CancelAsync(); // temizlik lane'ler ve cell'ler kapanmadan durur
                await purge;
                await scavenge;
                await heldCount;
                await _closingLanes; // BeginDrain başlattıysa sticky teslimi bitsin
                await lanes.DrainStickyAsync(); // BeginDrain çağrılmadan durduysa: sticky işler normal kuyruğa
                await cells.DisposeAsync(); // önce cell'ler bırakılır...
                await agent.LeaveAsync();   // ...sonra üyelikten çıkılır: diğerleri boşaltma bitmeden devralmaz
                await NotifyPeersAsync(agent.View);
            }
            // ReSharper restore AccessToModifiedClosure, AccessToDisposedClosure
            var release = new Lazy<Task>(ReleaseAsync, LazyThreadSafetyMode.ExecutionAndPublication);
            try
            {
                heartbeat = agent.RunAsync(runStop.Token);
                control = MembershipWatch.RunAsync(agent, options.HeartbeatInterval, (view, fresh) =>
                {
                    cells.Reconcile(view, fresh);
                    laneController.Reconcile(view, fresh);
                }, runStop.Token);
                verify = options.VerifySchemaAfterJoin is { } check
                    ? VerifySchemaAfterJoinAsync(agent, check, schemaVerified, runStop.Token)
                    : Task.CompletedTask;
                announce = AnnounceJoinAsync(agent, runStop.Token);
                rules = WatchRulesAsync(runStop.Token);
                _release = release; // görevler atanmadan yayımlanmaz: HandOffAsync onları beklemeden ayrılmasın
                var first = await Task.WhenAny(heartbeat, control, FailureOf(verify, runStop.Token));
                await first; // istisnayı yüzeye çıkar
                if (_released && !stoppingToken.IsCancellationRequested)
                {
                    // Düzgün kapanış ayrılmayı önceden yaptı (HandOffAsync): istek yolları host durana kadar açık kalır.
                    try
                    {
                        await Task.Delay(Timeout.InfiniteTimeSpan, options.Time, stoppingToken);
                    }
                    catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                    {
                    }
                }
                else if (!stoppingToken.IsCancellationRequested)
                {
                    // Heartbeat döngüsü kendiliğinden bitti: aynı adla daha yeni bir süreç başladı. Bu süreç hiçbir
                    // şey sunmadan cell sahiplenmesin diye host durdurulur (BackgroundService hatası uygulamayı durdurur).
                    throw new MembershipSupersededException(options.NodeId);
                }
                await Task.WhenAll(heartbeat, control, verify, announce, rules);
            }
            finally
            {
                bool handedOff = release.IsValueCreated;
                if (!handedOff)
                {
                    // Düzgün kapanış yolu çalışmadı (testler, hata, süre doldu): istekler hemen reddedilir, sonra ayrılınır.
                    _stopped = true;
                    _runtime = null;
                }
                await release.Value;
                _stopped = true;
                _runtime = null;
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

    /// <summary>
    /// Kümeye katılınca (ilk kez canlı görülünce) diğer düğümlere üyeliği yeniden okumalarını söyler: halkada bu düğüme
    /// düşen cell'leri bir sonraki heartbeat'i beklemeden bırakırlar (aynı adla yeniden başlayan düğümün cell'leri geri
    /// alması sahipsiz kalma süresini uzatmasın).
    /// </summary>
    private async Task AnnounceJoinAsync(MembershipAgent agent, CancellationToken ct)
    {
        try
        {
            var view = agent.View;
            while (!view.SelfLive)
            {
                view = await agent.WaitForChangeAsync(view.Version, ct);
            }
            await NotifyPeersAsync(view);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
        }
    }

    /// <summary>Ayrıldıktan sonra diğer düğümlere üyeliği yeniden okumalarını söyler (en iyi çaba, paralel).</summary>
    private async Task NotifyPeersAsync(MembershipView view)
    {
        if (peers is null)
        {
            return;
        }
        await Task.WhenAll(view.Ring.Members.Where(m => m.NodeId != options.NodeId)
            .Select(m => peers.RefreshMembershipAsync(m.Address, options.NodeId, CancellationToken.None).AsTask()));
    }

    /// <summary>Sahip olunan cell'lerde yetim journal ağaçlarını düzenli siler; hatalar olay olarak bildirilir.</summary>
    private async Task ScavengeJournalsAsync(Func<IReadOnlyList<FlowEngine>> engines, TimeSpan interval, CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            try
            {
                // Düğümler aynı anda taramasın: aralığın %10'u kadar rastgele kayma.
                var jitter = TimeSpan.FromTicks((long)(interval.Ticks * 0.1 * Random.Shared.NextDouble()));
                await Task.Delay(interval + jitter, options.Time, ct);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                return;
            }
            foreach (var engine in engines())
            {
                try
                {
                    int deleted = await engine.ScavengeJournalAsync(ct);
                    if (deleted > 0)
                    {
                        _events.JournalTreesScavenged(options.NodeId, engine.Cell, deleted);
                    }
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    return;
                }
                catch (CellLostException)
                {
                    // cell bu arada bırakıldı
                }
                catch (Exception ex) when (ex is not OutOfMemoryException)
                {
                    _events.JournalScavengeFailed(options.NodeId, ex); // bir cell'in hatası diğerlerini bekletmez
                }
            }
        }
    }

    /// <summary>Yalnızca görev başarısız olursa biter (başarıda durdurulana kadar bekler).</summary>
    private static async Task FailureOf(Task task, CancellationToken ct)
    {
        try
        {
            await task;
            await Task.Delay(Timeout.Infinite, ct);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            // durduruluyor: hata değil
        }
    }

    /// <summary>Üyelik kaydı tazelenince şemayı denetler; geçerse cell sahiplenmenin önü açılır.</summary>
    private async Task VerifySchemaAfterJoinAsync(MembershipAgent agent, Func<CancellationToken, ValueTask> check, StrongBox<bool> verified,
        CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            while (!agent.IsFresh)
            {
                await Task.Delay(TimeSpan.FromMilliseconds(100), options.Time, ct);
            }
            await check(ct);
            Volatile.Write(ref verified.Value, true);
            // Üyelik kaydı tazeliğini yitirirse (veritabanı duraklaması, TTL'den uzun bekleme) başka bir düğüm bu düğümü
            // canlı görmeyip contract adımı uygulamış olabilir: tazelik dönünce cell sahiplenmeden önce yeniden denetlenir.
            while (agent.IsFresh)
            {
                await Task.Delay(TimeSpan.FromMilliseconds(100), options.Time, ct);
            }
            Volatile.Write(ref verified.Value, false);
        }
    }

    /// <summary>Devralınmakta olan bir cell için isteğin en çok bekleyeceği süre.</summary>
    private static readonly TimeSpan HostWaitTimeout = TimeSpan.FromSeconds(5);

    /// <summary>Sahip olunan lane'lerin store'u yeniden okuma aralığı (bayat halkalı düğümlerin yazdıkları için).</summary>
    private static readonly TimeSpan LaneRecheckInterval = TimeSpan.FromSeconds(10);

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

/// <summary>
/// Düğümde host'u olan bir cell; <see cref="Epoch"/> null ise kira henüz alınmadı. <see cref="Stopping"/>: host
/// durduruluyor (kira bırakılmak üzere).
/// </summary>
public readonly record struct HostedCellState(CellId Cell, Epoch? Epoch, bool Stopping);

/// <summary>
/// Düğümün yönetim görüntüsü (<see cref="SeyirNode.Snapshot"/>). <see cref="Ready"/>: bileşenler kurulu (kapanırken de
/// false). <see cref="SessionId"/>: bu başlatılışın üyelik oturumu (hazır değilken boş).
/// </summary>
public sealed record NodeSnapshot(
    string NodeId, Guid SessionId, bool Ready, bool Draining, bool MembershipFresh, int CellCount, IReadOnlyList<HostedCellState> Cells,
    CellRing? Ring, long? RulesVersion = null);

/// <summary>Küme yapılandırması geçersiz (ör. cell sayısı); yeniden denemek düzeltmez, düğüm başlamaz.</summary>
public sealed class ClusterConfigurationException(string message) : Exception(message);

/// <summary>Düğüm istek kabul edemiyor (kapanıyor). Uç noktalar bunu taşıma katmanının "yeniden dene" hatasına çevirir.</summary>
public sealed class NodeUnavailableException(string message) : Exception(message);
