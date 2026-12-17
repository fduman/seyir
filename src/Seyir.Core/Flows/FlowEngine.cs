using System.Buffers;
using System.Runtime.CompilerServices;
using Seyir.Core.Cells;
using Seyir.Core.Ports;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.History.V1;
using Temporalio.Api.Query.V1;

namespace Seyir.Core.Flows;

public sealed record FlowEngineOptions
{
    /// <summary>
    /// Bellekte tutulan en fazla flow (cell başına; aşılınca önce kapanmış, sonra en uzun süredir kullanılmayan boştakiler
    /// atılır). Önbellekteki bir flow yaklaşık 4 KB tutar (activity senaryosu, 2026-12-09 ölçümü): 2000 × 16 cell ≈ 130 MB.
    /// Eski varsayılan 10000 düğümde 160 000 flow (≈ 800 MB) biriktiriyordu; Temporal'ın karşılığı shard başına 512
    /// (history.cacheMaxSize).
    /// </summary>
    public int MaxCachedFlows { get; init; } = 2_000;

    /// <summary>
    /// Önbellekteki flow'ların tuttuğu belleğin tahmini üst sınırı (bayt, cell başına;
    /// <see cref="FlowMachine.EstimateRetainedBytes"/>). Sıradan flow'larda önce <see cref="MaxCachedFlows"/> dolar; bu sınır
    /// bekleyen activity girdisi, heartbeat ayrıntısı ya da signal'ı büyük flow'lar içindir (flow başına megabaytlar).
    /// Kullanımdaki flow'lar ve en son kullanılan çalışan flow atılmaz: sınır bu kadar aşılabilir.
    /// </summary>
    public long MaxCachedBytes { get; init; } = 16L << 20;

    /// <summary>
    /// Önbellekten atılan kapanmış run'lardan en son bu kadarının kimliği (cell başına) hatırlanır: o run'ın bayat alarmları
    /// (zaman aşımları, timer'lar) veritabanından yüklenmeden <see cref="FlowCallStatus.Closed"/> sayılır. Kayıt başına
    /// ≈ 40 bayt (16384 × 16 cell ≈ 10 MB). 0: kapalı.
    /// </summary>
    public int ClosedRunMemory { get; init; } = 16_384;

    /// <summary>Önbellek isabetleri, ıskaları ve atmalar buraya sayılır (küme analizi; düğümün bütün motorları paylaşır).</summary>
    public NodeCounters Counters { get; init; } = new();

    /// <summary>Tek bir journal düğümünün (bir yazının olayları) en büyük boyutu.</summary>
    /// <summary>
    /// Tek journal düğümünün en büyük boyutu. Tek bir olay bundan büyükse yazı reddedilir (LimitExceeded), bu yüzden
    /// payload sınırının (<see cref="FlowMachineLimits.MaxPayloadBytes"/>) bir olaya taşıyabileceğinin (girdi + header,
    /// yaklaşık iki payload) üstünde olmalıdır: sınırın hemen altındaki payload'lar da kalıcı yazılabilsin.
    /// </summary>
    public int MaxEventBatchBytes { get; init; } = 8 * 1024 * 1024;

    /// <summary>Durum makinesinin sınırları (tek kaynak: motor bunları makineye verir).</summary>
    public FlowMachineLimits MachineLimits { get; init; } = FlowMachineLimits.Default;

    /// <summary>Koşul hatasında (önbellek bayat) yeniden yükleyip deneme sayısı.</summary>
    public int MaxConditionRetries { get; init; } = 3;

    /// <summary>
    /// Bilet alındıktan sonraki journal ve flow yazılarının süre sınırı. Bu yazılar çağıranın iptaline bağlı değildir:
    /// gönderilmiş bir yazının iptali sonucu belirsiz bırakır ve cell kirasının yenilenmesini (drain) gerektirirdi.
    /// </summary>
    public TimeSpan WriteTimeout { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>Run başına turn'ü bekleyen en fazla query (Temporal: history.MaxBufferedQueryCount, varsayılan 1).</summary>
    public int MaxBufferedQueries { get; init; } = 1;

    public TimeProvider Time { get; init; } = TimeProvider.System;

    /// <summary>Commit edilmiş işlemlerin gözlemleri (metrik); varsayılan hiçbir şey yapmaz.</summary>
    public IFlowObserver Observer { get; init; } = NullFlowObserver.Instance;
}

/// <summary><see cref="FlowEngine.DeleteRunAsync"/> sonucu.</summary>
public enum FlowDeleteStatus : byte
{
    Deleted = 1,

    /// <summary>Run yok (zaten silinmiş ya da realm'i kapalı).</summary>
    NotFound = 2,

    /// <summary>Run çalışıyor: silinmedi (önce sonlandırılmalı).</summary>
    Running = 3,

    /// <summary>Kapanış işleri (ebeveyne bildirim, kapanış politikası) bitmedi ya da yazı tekrar tekrar çakıştı: sonra yeniden.</summary>
    Busy = 4,

    /// <summary>Cell kaybedildi.</summary>
    CellLost = 5,

    /// <summary>Saklama süresi henüz dolmadı (ya da bilinmiyor): <see cref="FlowDeleteResult.Due"/>'da yeniden.</summary>
    NotDue = 6,
}

/// <summary><see cref="FlowEngine.DeleteRunAsync"/> sonucu; <see cref="Due"/> yalnızca <see cref="FlowDeleteStatus.NotDue"/>'da.</summary>
public readonly record struct FlowDeleteResult(FlowDeleteStatus Status, DateTimeOffset? Due = null);

/// <summary>Realm temizliğinin bir adımının sonucu.</summary>
public enum RealmPurge : byte
{
    /// <summary>Realm'in bu cell'deki run'ları bitti.</summary>
    Done = 1,

    /// <summary>Cell kaybedildi: yeni sahip devam eder.</summary>
    Lost = 2,

    /// <summary>Adımın sınırı doldu, iş sürüyor.</summary>
    More = 3,
}

public enum FlowCallStatus : byte
{
    Ok = 1,

    /// <summary>İstek güncel durumla uyuşmuyor (eski bir turn, bitmiş bir step); hiçbir şey yazılmadı.</summary>
    Stale = 2,

    /// <summary>Flow çalıştırması kapanmış.</summary>
    Closed = 3,

    /// <summary>İstek geçersiz.</summary>
    Invalid = 4,

    NotFound = 5,

    /// <summary>Aynı flow ID'si ile çalışan bir çalıştırma var (farklı istek ID'si).</summary>
    AlreadyRunning = 6,

    /// <summary>Boyut ya da sayı sınırı aşıldı; değişiklikler atıldı (kural 6: sınırsız büyüme yok).</summary>
    LimitExceeded = 7,

    /// <summary>Bu düğüm artık cell'in sahibi değil; istek sahibine yönlendirilmeli.</summary>
    CellLost = 8,

    /// <summary>Tekrarlanan koşul hataları; çağıran yeniden denemeli.</summary>
    Conflict = 9,

    /// <summary>Turn'ün komutları reddedildi; başarısızlık yazıldı (<see cref="FlowCallResult.Rejection"/>).</summary>
    Rejected = 10,

    /// <summary>Kapanmış run'ın ID'si yeniden kullanım politikası gereği kullanılamaz (<see cref="FlowCallResult.RunId"/>: o run).</summary>
    ReuseRejected = 11,

    /// <summary>Yeni başlatmayı bir workflow kuralı engelliyor (<see cref="FlowCallResult.BlockedBy"/>); hiçbir şey yazılmadı.</summary>
    Blocked = 12,

    /// <summary>Workflow duraklatılmış; istek (turn heartbeat'i) kabul edilmedi, hiçbir şey yazılmadı.</summary>
    Paused = 13,
}

/// <summary>
/// <see cref="RunId"/>: başlatmada yeni ya da (tekrar eden istekte) mevcut çalıştırma.
/// <see cref="Rejection"/>: <see cref="FlowCallStatus.Rejected"/> sonucunun nedeni (flow kilidi altında alınır).
/// <see cref="Started"/>: başlatmada yeni run doğdu mu (UseExisting'de false).
/// <see cref="RunStatus"/>: başlatmada dönen run'ın durumu (aynı isteğin tekrarında run kapanmış olabilir).
/// <see cref="StartRequestId"/>: çakışma ya da yeniden kullanım reddinde mevcut run'ın başlatma istek kimliği.
/// </summary>
public readonly record struct FlowCallResult(FlowCallStatus Status, Guid RunId = default, TurnRejection? Rejection = null, bool Started = true,
    string? StartRequestId = null, WorkflowExecutionStatus RunStatus = WorkflowExecutionStatus.Running)
{
    public bool IsOk => Status == FlowCallStatus.Ok;

    /// <summary>Başlatmada dönen run'ın zincirindeki ilk run (continue-as-new öncesi; Temporal: first_execution_run_id).</summary>
    public string? FirstRunId { get; init; }

    /// <summary>Başlatma isteği çalışan run'a eklendi ya da önceden eklenmişti (yanıttaki link istek kimliğini gösterir).</summary>
    public bool Attached { get; init; }

    /// <summary><see cref="FlowCallStatus.Blocked"/>: başlatmayı engelleyen workflow kuralının kimliği.</summary>
    public string? BlockedBy { get; init; }

    /// <summary>
    /// Spekülatif turn atıldı: worker olay sayacını bu olaya geri almalı (Temporal: reset_history_event_id); yoksa 0.
    /// </summary>
    public long ResetHistoryEventId { get; init; }

    /// <summary>Turn tamamlanırken aynı yazıda başlatılan yeni turn (runner'a cevapta döner); yoksa null.</summary>
    public InlineTurn? InlineTurn { get; init; }

    /// <summary>
    /// Turn tamamlanırken aynı yazıda başlatılan eager activity'ler (Temporal: RespondWorkflowTaskCompletedResponse.activity_tasks);
    /// yoksa boş.
    /// </summary>
    public IReadOnlyList<Protocol.Persistence.StepInfo> EagerSteps { get; init; } = [];

    /// <summary><see cref="EagerSteps"/>'in workflow türü (cevaptaki activity task'ları için).</summary>
    public string? WorkflowType { get; init; }

    /// <summary>Run'ın önceliği (eager activity task'larının önceliği bununla birleşir).</summary>
    public Temporalio.Api.Common.V1.Priority? RunPriority { get; init; }
}

/// <summary>
/// Aynı yazıda başlatılmış turn: cevaptaki workflow task bundan kurulur. Geçmiş <see cref="PreviousStartedEventId"/>'den
/// sonrası taşınır (runner run'ı önbelleğinde tutuyor; Temporal: sticky her zaman açık sayılır).
/// </summary>
public sealed record InlineTurn(string WorkflowType, string TaskQueue, long ScheduledEventId, long StartedEventId, int Attempt,
    long PreviousStartedEventId, DateTimeOffset ScheduledTime, DateTimeOffset StartedTime)
{
    /// <summary>Turn uzatıldı (ForceCreateNewWorkflowTask): önceki turn'le gönderilmiş update'ler yeniden gönderilmez.</summary>
    public bool Extending { get; init; }

    /// <summary>Turn başlarken bekleyen query ve update'ler.</summary>
    public TurnCargo Cargo { get; init; }
}

/// <summary>
/// Turn'ün başladığı anda (flow'un kilidi altında) bekleyen query'ler ve o ana kadar kabul edilmiş son update'in sırası.
/// Turn yalnızca bunları taşır (Temporal: recordworkflowtaskstarted ikisini de kilit altında toplar). Sonradan gelen,
/// turn'ün history'sinde olmayan bir signal'ın arkasından gelmiş olabilir; bu turn'le giderse signal'ı görmeden
/// cevaplanırdı. Onu sonraki turn taşır.
/// </summary>
public readonly record struct TurnCargo(IReadOnlyDictionary<string, WorkflowQuery>? Queries, long LastUpdateOrder);

/// <summary>
/// Bir cell'in flow yazma yolu (Temporal: history engine + workflow cache). Her flow için tek yazar: istekler
/// flow başına bir kilitle sıralanır, durum bellekte tutulur. Her işlem:
/// 1. durum makinesinde uygulanır (saf, I/O yok),
/// 2. yeni olaylar journal'a yazılır (kural 4: önce journal; flow yazısı başarısız olursa düğüm sahipsiz kalır ve okumada elenir),
/// 3. flow durumu + parçalar + gelen kutusu + kuyruk task'ları tek transaction'da, cell epoch'u koşuluyla yazılır.
/// İşlem çağrıldıktan sonraki herhangi bir hata, iptal ya da belirsiz sonuçta bellekteki durum atılır ve bir sonraki
/// istekte kayıttan yüklenir (bellekteki durum asla kayıttan ileride kalmaz).
/// </summary>
public sealed partial class FlowEngine
{
    private readonly CellContext _cell;
    private readonly IFlowStore _flows;
    private readonly IJournalStore _journal;
    private readonly FlowEngineOptions _options;
    private readonly Dictionary<FlowRef, Entry> _entries = [];
    private readonly ClosedRunSet _closedRuns; // yalnızca _entriesLock altında
    private readonly Lock _entriesLock = new();
    private long _useClock; // yalnızca _entriesLock altında
    private long _cachedBytes; // kayıtların CountedBytes toplamı; yalnızca _entriesLock altında
    private readonly FlowQueryBuffer _queries = new();
    private readonly FlowUpdates _updates = new();
    private readonly System.Collections.Concurrent.ConcurrentDictionary<ITimer, byte> _speculativeTimers = new();

    public FlowEngine(CellContext cell, IFlowStore flows, IJournalStore journal, FlowEngineOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(cell);
        ArgumentNullException.ThrowIfNull(flows);
        ArgumentNullException.ThrowIfNull(journal);
        _cell = cell;
        _flows = flows;
        _journal = journal;
        _options = options ?? new FlowEngineOptions();
        _closedRuns = new ClosedRunSet(_options.ClosedRunMemory);
    }

    public CellId Cell => _cell.Cell;

    /// <summary>Cell bu düğümdeyse kiranın epoch'u, değilse null (bir işin sürerken sahipliğin değişip değişmediğini anlamak için).</summary>
    public Epoch? OwnedEpoch => _cell.IsOwned ? _cell.Epoch : null;

    /// <summary>
    /// Run depoda duruyor mu (sahiplikten bağımsız, önbelleğe bakmadan). Sahiplik değişmiş olabilecekken yapılan bir yazının
    /// silinmiş bir run'ı geri getirip getirmediğini anlamak için.
    /// </summary>
    public async ValueTask<bool> IsStoredAsync(FlowRef flow, CancellationToken ct) =>
        !_cell.IsRealmClosed(flow.Realm) && (await _flows.FindStoredAsync(_cell.Cell, [flow], ct)).Count > 0;

    /// <summary>Verilen run'lardan depoda duranlar (bkz. <see cref="IsStoredAsync"/>); tek sorgu.</summary>
    internal ValueTask<IReadOnlyList<FlowRef>> FindStoredAsync(IReadOnlyCollection<FlowRef> flows, CancellationToken ct) =>
        _flows.FindStoredAsync(_cell.Cell, flows, ct);

    /// <summary>Realm silindi: run'ları artık yok sayılır.</summary>
    internal bool IsRealmClosed(RealmId realm) => _cell.IsRealmClosed(realm);

    /// <summary>
    /// Spekülatif turn'ü kalıcı dispatch kaydı olmadan doğrudan lane'e verir (Temporal: matching'e doğrudan ekleme).
    /// Verilmemişse ya da teslim başarısızsa turn bellekteki ScheduleToStart zaman aşımıyla normal turn'e çevrilir.
    /// </summary>
    public Func<Protocol.Persistence.DispatchRecord, CancellationToken, ValueTask>? DirectDispatch { get; set; }

    /// <summary>
    /// Bir çalıştırmanın commit edilmiş journal'ı: <paramref name="fromEventId"/>'den <c>NextEventId</c>'ye
    /// kadar (hariç). Çalıştırma yoksa null.
    /// </summary>
    public ValueTask<IReadOnlyList<HistoryEvent>?> ReadHistoryAsync(FlowRef flow, long fromEventId, CancellationToken ct) =>
        ReadHistoryAsync(flow, fromEventId, long.MaxValue, ct);

    /// <summary>
    /// Bir çalıştırmanın commit edilmiş journal'ı: [<paramref name="fromEventId"/>, min(<c>NextEventId</c>,
    /// <paramref name="exclusiveMaxEventId"/>)). Çalıştırma yoksa null.
    /// </summary>
    public async ValueTask<IReadOnlyList<HistoryEvent>?> ReadHistoryAsync(FlowRef flow, long fromEventId, long exclusiveMaxEventId, CancellationToken ct)
    {
        var position = await ReadAsync(flow, m => (Location: JournalLocation.Of(m.Info), Next: m.NextEventId), ct);
        if (position.Next == 0)
        {
            return null;
        }
        long end = Math.Min(position.Next, exclusiveMaxEventId);
        return await JournalReader.ReadAsync(_journal, _cell.Cell, position.Location!, fromEventId, end, ct);
    }

    /// <summary>
    /// İleri history sayfası (Temporal: GetWorkflowExecutionHistory). İlk sayfa 1'den; sonrakiler önceki sayfanın
    /// <see cref="HistoryPage.Next"/>'inden ve <see cref="HistoryPage.NextTxn"/>'ine bağlı olarak okunur (zincir tam
    /// bilinir: başarısız yazıların sahipsiz düğümleri karışmaz). Sayfa bütün düğümlerden oluşur ve en çok
    /// <paramref name="maxEvents"/> olaydır, yalnızca tek bir düğüm ondan büyükse o düğüm bütün döner. Run yoksa null;
    /// başlangıç geçersizse <see cref="HistoryPageStartException"/>. <paramref name="exclusiveMaxEventId"/> verilirse okuma
    /// orada biter (workflow task'ın geçmişi: başlatma olayından sonrası girmez).
    /// </summary>
    public async ValueTask<HistoryPage?> ReadHistoryPageAsync(FlowRef flow, long fromEventId, long? anchorTxnId, int maxEvents, CancellationToken ct,
        long exclusiveMaxEventId = long.MaxValue)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(fromEventId, 1);
        ArgumentOutOfRangeException.ThrowIfLessThan(maxEvents, 1);
        var position = await ReadAsync(flow, m => (Location: JournalLocation.Of(m.Info), Next: m.NextEventId), ct);
        if (position.Next == 0)
        {
            return null;
        }
        long end = Math.Min(position.Next, exclusiveMaxEventId);
        if (fromEventId > 1 && anchorTxnId is null || fromEventId > end)
        {
            throw new HistoryPageStartException(fromEventId);
        }
        long? anchor = fromEventId == 1 ? 0 : anchorTxnId;
        if (fromEventId == end)
        {
            return new HistoryPage([], null) { Resume = end, ResumeTxn = anchor!.Value };
        }
        for (long window = maxEvents; ; window *= 2)
        {
            long to = end - fromEventId <= window ? end : fromEventId + window;
            // Üst sınır çağıranın verdiği sınırsa (workflow task'ın başlatma olayı), onu aşan düğüm kırpılarak alınır:
            // spekülatif turn normal turn'e çevrilirken Scheduled, Started ve tetikleyen olay aynı düğüme yazılır.
            bool bounded = to == end && end < position.Next;
            var nodes = await JournalReader.ReadWholeNodesAsync(_journal, _cell.Cell, position.Location!, fromEventId, to, anchor, ct,
                keepStraddling: bounded);
            if (nodes.Count > 0)
            {
                if (nodes[0].Node.NodeId != fromEventId)
                {
                    throw new HistoryPageStartException(fromEventId);
                }
                var events = Flatten(nodes);
                if (events[^1].EventId >= end)
                {
                    events = [.. events.Where(e => e.EventId < end)]; // üst sınırı aşan düğümün kalanı
                }
                long next = events[^1].EventId + 1;
                return new HistoryPage(events, next < end ? next : null, next < end ? nodes[^1].TxnId : null)
                {
                    Resume = next,
                    ResumeTxn = nodes[^1].TxnId,
                };
            }
            if (to == end)
            {
                throw new HistoryPageStartException(fromEventId); // düğüm başı değil ya da zincire bağlı değil
            }
        }
    }

    /// <summary>
    /// Tersten history sayfası (Temporal: GetWorkflowExecutionHistoryReverse): <paramref name="beforeEventId"/>'den
    /// (hariç; null: son olay dahil) geriye bütün düğümler, en yeni olay başta. Boyut kuralı ileri sayfadaki gibi. Geriye
    /// okumada zincirin başı bilinmez: sayfanın son düğümü bilinen txn'e (ilk sayfada run'ın son yazısı, sonra önceki
    /// sayfanın <see cref="HistoryPage.NextTxn"/>'i) bağlanmıyorsa okuma başlangıcı sahipsiz bir düğüme denk gelmiştir ve
    /// pencere genişletilir. <see cref="HistoryPage.Next"/>: sonraki sayfanın üst sınırı (ilk düğüme varıldıysa null).
    /// </summary>
    public async ValueTask<HistoryPage?> ReadHistoryPageReverseAsync(FlowRef flow, long? beforeEventId, long? expectedTxnId, int maxEvents,
        CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(maxEvents, 1);
        var position = await ReadAsync(flow, m => (Location: JournalLocation.Of(m.Info), Next: m.NextEventId, Tail: m.Info.LastJournalTxnId), ct);
        if (position.Next == 0)
        {
            return null;
        }
        long to = beforeEventId ?? position.Next;
        long expected = beforeEventId is null ? position.Tail : expectedTxnId ?? throw new HistoryPageStartException(to);
        if (to < 1 || to > position.Next)
        {
            throw new HistoryPageStartException(to);
        }
        if (to == 1)
        {
            return new HistoryPage([], null);
        }
        for (long window = maxEvents; ; window *= 2)
        {
            long from = to - 1 <= window ? 1 : to - window;
            var nodes = await JournalReader.ReadWholeNodesAsync(_journal, _cell.Cell, position.Location!, from, to, anchorTxnId: null, ct);
            if (nodes.Count > 0 && nodes[^1].TxnId == expected && nodes[^1].Node.Events[^1].EventId == to - 1)
            {
                var events = Flatten(nodes);
                events.Reverse();
                var first = nodes[0];
                return first.Node.NodeId > 1 ? new HistoryPage(events, first.Node.NodeId, first.PrevTxnId) : new HistoryPage(events, null);
            }
            if (from == 1)
            {
                throw new HistoryPageStartException(to); // 1'den okuma zincire bağlıdır: üst sınır ya da txn geçersiz
            }
        }
    }

    private static List<HistoryEvent> Flatten(List<WholeJournalNode> nodes)
    {
        var events = new List<HistoryEvent>(nodes.Sum(n => n.Node.Events.Count));
        foreach (var node in nodes)
        {
            events.AddRange(node.Node.Events);
        }
        return events;
    }

    /// <summary>
    /// Bir yazı tamamlandıktan sonra, sonucu ne olursa olsun (commit, belirsiz, reddedilmiş) çağrılır: kuyruk işleyicilerini
    /// uyandırmak için. Commit olmayan bir yazı da okuma sınırını tutuyor olabilir; bitince arkasındaki task'lar okunabilir.
    /// Hızlı ve atmayan olmalı.
    /// </summary>
    public Action? AfterWrite { get; set; }

    private readonly Lock _closeLock = new();
    private readonly Dictionary<FlowRef, CloseSignal> _closeSignals = [];
    private readonly Dictionary<FlowRef, CloseSignal> _changeSignals = []; // her commit'te uyanan izleyiciler
    private int _changeWatchers; // _changeSignals boşken commit yolunda kilit alınmasın

    /// <summary>
    /// Run'ın kapanışını bekleyen bir izleyici (GetResult long poll'u). Run bu motorda kapanan bir yazıyla commit edilince
    /// ya da silinince <see cref="FlowCloseWatch.Closed"/> tamamlanır. Önce izleyici alınmalı, sonra durum okunmalı: arada
    /// gelen kapanış kaçmaz. Bildirim yalnızca bu düğümde commit edilen yazılar içindir (cell devri, başka düğüm); çağıran
    /// kısa bir süre sınırıyla bekleyip durumu yeniden okumalıdır.
    /// </summary>
    public FlowCloseWatch WatchClose(FlowRef flow) => Watch(flow, _closeSignals, changes: false);

    /// <summary>
    /// Run'ın bir sonraki commit edilmiş yazısını (yeni olay, kapanış ya da silme) bekleyen izleyici (history long poll'u).
    /// Kurallar <see cref="WatchClose"/> gibi: önce izleyici, sonra durum; bildirim yalnızca bu düğümdeki yazılar içindir.
    /// </summary>
    public FlowCloseWatch WatchChange(FlowRef flow) => Watch(flow, _changeSignals, changes: true);

    private FlowCloseWatch Watch(FlowRef flow, Dictionary<FlowRef, CloseSignal> signals, bool changes)
    {
        lock (_closeLock)
        {
            if (!signals.TryGetValue(flow, out var signal))
            {
                signal = new CloseSignal { Changes = changes };
                signals[flow] = signal;
                if (changes)
                {
                    _changeWatchers++;
                }
            }
            signal.Users++;
            return new FlowCloseWatch(this, flow, signal);
        }
    }

    internal void ReleaseCloseWatch(FlowRef flow, CloseSignal signal)
    {
        lock (_closeLock)
        {
            var signals = signal.Changes ? _changeSignals : _closeSignals;
            if (--signal.Users == 0 && signals.TryGetValue(flow, out var current) && current == signal)
            {
                signals.Remove(flow);
                if (signal.Changes)
                {
                    _changeWatchers--;
                }
            }
        }
    }

    /// <summary>Run'a bir yazı commit edildi: değişiklik izleyicileri uyanır.</summary>
    private void NotifyChanged(FlowRef flow)
    {
        if (Volatile.Read(ref _changeWatchers) == 0)
        {
            return;
        }
        CloseSignal? signal;
        lock (_closeLock)
        {
            if (!_changeSignals.Remove(flow, out signal))
            {
                return;
            }
            _changeWatchers--;
        }
        signal.Done.TrySetResult();
    }

    /// <summary>Run kapandı ya da silindi: bekleyen izleyiciler uyanır (commit edildikten sonra çağrılır).</summary>
    private void NotifyClosed(FlowRef flow)
    {
        CloseSignal? signal;
        lock (_closeLock)
        {
            if (!_closeSignals.Remove(flow, out signal))
            {
                return;
            }
        }
        signal.Done.TrySetResult();
    }

    internal sealed class CloseSignal
    {
        public TaskCompletionSource Done { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        /// <summary>Yalnızca <see cref="_closeLock"/> altında.</summary>
        public int Users { get; set; }

        /// <summary>Her commit'te mi (<see cref="WatchChange"/>) yoksa yalnızca kapanışta mı uyanır.</summary>
        public bool Changes { get; init; }
    }


    /// <summary>Düğüm sayaçları (yapılandırmadan).</summary>
    internal NodeCounters Counters => _options.Counters;

    /// <summary>Düğümde workflow durduran bir kural var mı (yoksa işler kurala bakılmadan başlatılır).</summary>
    public bool HasHolds => _options.MachineLimits.Rules?.HasHolds == true;

    /// <summary>Düğümün workflow kuralları (yoksa null).</summary>
    public Rules.WorkflowRuleBook? Rules => _options.MachineLimits.Rules;

    /// <summary>Flow'un durumu şu an nereden okunur (yalnızca gözlem için: cevap hemen eskiyebilir).</summary>
    internal Queues.AlarmSource SourceOf(FlowRef flow)
    {
        lock (_entriesLock)
        {
            return _entries.TryGetValue(flow, out var entry) && entry.Machine is not null ? Queues.AlarmSource.Cache
                : _closedRuns.Contains(flow.RunId) ? Queues.AlarmSource.ClosedRuns
                : Queues.AlarmSource.Store;
        }
    }

    /// <summary>
    /// Alarmı run'a uygular (<see cref="FlowMachine.FireAlarm"/>). Önbellekten atılmış ama kapandığı bilinen run'da makine
    /// yüklenmeden <see cref="FlowCallStatus.Closed"/> döner (kapanmış run aynı RunId ile yeniden açılmaz; makine de kapanmış
    /// run'da <c>RelayRetry</c> dışındaki her alarma Closed der). Olumsuz cevaptan önce kira sorulmaz: alarmın silinmesi
    /// (<see cref="Ports.ICellQueueStore.RangeCompleteAsync"/>) epoch'la korunur; cell farkında olmadan devredildiyse silme
    /// reddedilir ve yeni sahip alarmı yeniden işler.
    /// </summary>
    internal ValueTask<FlowCallResult> FireAlarmAsync(FlowRef flow, Protocol.Persistence.AlarmRecord record, CancellationToken ct)
    {
        if (record.WorkCase != Protocol.Persistence.AlarmRecord.WorkOneofCase.RelayRetry && IsKnownClosed(flow))
        {
            return ValueTask.FromResult(new FlowCallResult(FlowCallStatus.Closed, flow.RunId));
        }
        return UpdateAsync(flow, (machine, now) => machine.FireAlarm(record, now), null, assertNegative: false, ct);
    }

    private bool IsKnownClosed(FlowRef flow)
    {
        lock (_entriesLock)
        {
            return !(_entries.TryGetValue(flow, out var entry) && entry.Machine is not null) && _closedRuns.Contains(flow.RunId);
        }
    }

    public int CachedFlows
    {
        get
        {
            lock (_entriesLock)
            {
                return _entries.Count;
            }
        }
    }

    /// <summary>Önbellekteki flow'ların tuttuğu belleğin tahmini (<see cref="FlowEngineOptions.MaxCachedBytes"/>).</summary>
    public long CachedBytes
    {
        get
        {
            lock (_entriesLock)
            {
                return _cachedBytes;
            }
        }
    }

    // ------------------------------------------------------------------ başlatma

    /// <summary>
    /// Yeni bir çalıştırma başlatır. Aynı istek ID'siyle tekrar gelirse mevcut çalıştırmayı döner (idempotent).
    /// Kapanmış run'ın ID'si <see cref="FlowStartRequest.ReusePolicy"/>'ye, çalışan run'la çakışma
    /// <see cref="FlowStartRequest.ConflictPolicy"/>'ye göre (Fail, UseExisting, TerminateExisting) ele alınır.
    /// Signal-with-start: UseExisting'de signal çalışan run'a verilir. Karar yazmadan önce verilir: tekrar ya da
    /// çakışma journal'da sahipsiz ağaç bırakmaz.
    /// </summary>
    public async ValueTask<FlowCallResult> StartAsync(FlowStartRequest request, CancellationToken ct) =>
        (await StartCoreAsync(request, update: null, knownAbsent: false, ct)).Start;

    /// <summary>
    /// Çağıran bu kimlikte run olmadığını az önce okuduysa <see cref="StartAsync"/> (aynı okuma tekrarlanmaz). Okumadan sonra
    /// doğmuş bir run'ı yazının koşulu yakalar (current işaretçisi koşulsuz yazılmaz) ve karar ona göre yeniden verilir.
    /// </summary>
    public async ValueTask<FlowCallResult> StartAbsentAsync(FlowStartRequest request, CancellationToken ct) =>
        (await StartCoreAsync(request, update: null, knownAbsent: true, ct)).Start;

    /// <summary>
    /// Update-with-start (Temporal: ExecuteMultiOperation [StartWorkflow, UpdateWorkflow]). Yeni bir run doğarsa update,
    /// run yazılmadan önce o run'a kaydedilir: ilk turn'le runner'a gider (Temporal: update kayıt defterine başlatmadan
    /// önce eklenir). Çalışan run'a (aynı başlatma isteği, aynı update ya da çakışma politikası UseExisting) normal update
    /// gibi verilir; bu update kayıtlı ve tamamlanmışsa başlatma denenmeden sonucu döner. Update, Temporal'daki gibi bellekte
    /// kabul edilir: run yazıldıktan sonra cell kaybedilirse kaybolur, istemci yeniden dener (aynı istek kimliği run'ı
    /// tekrar başlatmaz).
    /// </summary>
    /// <returns>Başlatmanın sonucu ve update'in kabulü (başlatma başarısızsa null: update denenmedi).</returns>
    public ValueTask<(FlowCallResult Start, UpdateAdmission? Update)> StartWithUpdateAsync(FlowStartRequest request,
        Temporalio.Api.Update.V1.Request update, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(update);
        return StartCoreAsync(request, update, knownAbsent: false, ct);
    }

    private async ValueTask<(FlowCallResult Start, UpdateAdmission? Update)> StartCoreAsync(FlowStartRequest request,
        Temporalio.Api.Update.V1.Request? update, bool knownAbsent, CancellationToken ct)
    {
        var (start, admission) = await DecideStartAsync(request, update, knownAbsent, ct);
        if (start.Status == FlowCallStatus.Ok && start.Started)
        {
            start = start with { FirstRunId = start.RunId.ToString() }; // bu istek zinciri başlattı (ya da onun tekrarı)
        }
        else if (start.Status is FlowCallStatus.Ok or FlowCallStatus.AlreadyRunning or FlowCallStatus.ReuseRejected && start.RunId != Guid.Empty)
        {
            // Temporal: first_execution_run_id; var olan run zincirin başını bilir.
            var run = new FlowRef(request.Realm, request.FlowId, start.RunId);
            try
            {
                start = start with { FirstRunId = await ReadAsync(run, static m => m.FirstRunId, ct) };
            }
            catch (Exception ex) when (ex is not OutOfMemoryException and not OperationCanceledException)
            {
                // Karar verildi; alan yalnızca bilgi (istemci yanıtta görmezse run kimliğini kullanır).
            }
        }
        return (start, admission);
    }

    private async ValueTask<(FlowCallResult Start, UpdateAdmission? Update)> DecideStartAsync(FlowStartRequest request,
        Temporalio.Api.Update.V1.Request? update, bool knownAbsent, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(request);
        if (_cell.IsRealmClosed(request.Realm))
        {
            return (new FlowCallResult(FlowCallStatus.NotFound), null); // silinen namespace
        }
        var current = knownAbsent ? null : await _flows.GetCurrentAsync(_cell.Cell, request.Realm, request.FlowId, ct);
        string? updateId = update?.Meta.UpdateId;

        for (int attempt = 0; attempt <= _options.MaxConditionRetries; attempt++)
        {
            var mode = FlowCreateMode.BrandNew;
            Guid? previous = null;
            if (current is not null)
            {
                var currentRef = new FlowRef(request.Realm, request.FlowId, current.RunId);
                var currentStatus = (WorkflowExecutionStatus)current.ExecutionStatus;
                bool knownUpdate = false;
                if (update is not null)
                {
                    // Temporal: önce tamamlanmış update'e bakılır (run kapanmış olsa da sonucu döner, başlatma yok).
                    var recorded = await ReadAsync(currentRef, m => m.Updates.TryGetValue(updateId!, out var r) ? r.Clone() : null, ct);
                    knownUpdate = recorded is not null; // kabul edilmiş (ya da isteği geçmişte) ama kaydı bellekte olmayan update de bu run'a gider
                    if (recorded is { CompletedEventId: > 0 } completed)
                    {
                        return (new FlowCallResult(FlowCallStatus.Ok, current.RunId, Started: false, RunStatus: currentStatus),
                            new UpdateAdmission(UpdateAdmissionKind.Recorded, Record: completed, RunClosed: current.Status != FlowRunStatus.Running));
                    }
                }
                if (current.CreateRequestId == request.RequestId)
                {
                    if (update is not null)
                    {
                        // Aynı update-with-start isteğinin tekrarı: update bu run'a (Temporal: canDedup).
                        return (new FlowCallResult(FlowCallStatus.Ok, current.RunId, Started: false, RunStatus: currentStatus),
                            await AdmitUpdateAsync(currentRef, update, null, ct));
                    }
                    return (new FlowCallResult(FlowCallStatus.Ok, current.RunId, // aynı isteğin tekrarı (Temporal: Started = true)
                        RunStatus: currentStatus), null);
                }
                if ((request.OnConflict is { RequestId: true } || request.Callbacks.Count > 0)
                    && await ReadAsync(currentRef, m => (Known: m.HasAttachedRequest(request.RequestId), Start: m.StartedByRequest(request.RequestId)), ct)
                        is { Known: true } attachedRequest)
                {
                    // Bu run'a eklenmiş isteğin tekrarı, run kapanmış olsa da (Temporal: RequestIds denetimi yeniden kullanım
                    // politikasından önce). Yalnızca ekleme isteyen isteklerde bakılır: diğerlerinin ek okuma maliyeti olmasın.
                    return (new FlowCallResult(FlowCallStatus.Ok, current.RunId, Started: false, RunStatus: currentStatus)
                    {
                        Attached = !attachedRequest.Start,
                    }, update is null ? null : await AdmitUpdateAsync(currentRef, update, null, ct));
                }
                if (current.Status == FlowRunStatus.Running)
                {
                    var running = currentRef;
                    if (update is not null && (request.ConflictPolicy == WorkflowIdConflictPolicy.UseExisting || knownUpdate || _updates.Find(running, updateId!) is not null))
                    {
                        var admission = await AdmitUpdateAsync(running, update, null, ct);
                        if (admission.Kind == UpdateAdmissionKind.Closed)
                        {
                            current = await _flows.GetCurrentAsync(_cell.Cell, request.Realm, request.FlowId, ct); // araya kapanış girdi
                            continue;
                        }
                        return (new FlowCallResult(FlowCallStatus.Ok, current.RunId, Started: false, RunStatus: WorkflowExecutionStatus.Running), admission);
                    }
                    FlowCallResult result;
                    Guid resultRun = current.RunId;
                    FlowUpdate? preRegistered = null;
                    switch (request.ConflictPolicy)
                    {
                        case WorkflowIdConflictPolicy.UseExisting when request.InitialSignal is { } signal:
                            result = await UpdateAsync(running, (m, now) => m.SignalFromStart(signal, now), ct);
                            break;
                        case WorkflowIdConflictPolicy.UseExisting when request.OnConflict is { } attach:
                            string attachedId = attach.RequestId ? request.RequestId : "";
                            result = await UpdateAsync(running, (m, now) => m.AttachToRun(attachedId, attach.Links ? request.Links : [], now,
                                attach.Callbacks ? request.Callbacks : []), ct);
                            if (result.Status == FlowCallStatus.Ok)
                            {
                                return (new FlowCallResult(FlowCallStatus.Ok, current.RunId, Started: false) { Attached = attach.RequestId }, null);
                            }
                            break;
                        case WorkflowIdConflictPolicy.UseExisting:
                            return (new FlowCallResult(FlowCallStatus.Ok, current.RunId, Started: false), null);
                        case WorkflowIdConflictPolicy.TerminateExisting when BlockOf(request) is { } blocking:
                            return (new FlowCallResult(FlowCallStatus.Blocked) { BlockedBy = blocking }, null);
                        case WorkflowIdConflictPolicy.TerminateExisting:
                            resultRun = Guid.CreateVersion7();
                            var newRun = resultRun;
                            // Yeni run'ın ilk turn'ü yazıyla birlikte doğar: update ondan önce kayıtlı olmalı.
                            preRegistered = update is null ? null : PreRegister(running with { RunId = newRun }, update);
                            try
                            {
                                result = await UpdateAsync(running, (m, now) => m.TerminateForStart(request, newRun, now), ct);
                            }
                            catch
                            {
                                Forget(preRegistered);
                                throw;
                            }
                            if (result.Status != FlowCallStatus.Ok)
                            {
                                Forget(preRegistered);
                            }
                            break;
                        default:
                            return (new FlowCallResult(FlowCallStatus.AlreadyRunning, current.RunId, StartRequestId: current.CreateRequestId), null);
                    }
                    if (result.Status is FlowCallStatus.Closed or FlowCallStatus.NotFound)
                    {
                        current = await _flows.GetCurrentAsync(_cell.Cell, request.Realm, request.FlowId, ct); // araya kapanış girdi
                        continue;
                    }
                    return result.Status == FlowCallStatus.Ok
                        ? (new FlowCallResult(FlowCallStatus.Ok, resultRun, Started: request.ConflictPolicy == WorkflowIdConflictPolicy.TerminateExisting),
                            preRegistered is null ? null : new UpdateAdmission(UpdateAdmissionKind.Pending, preRegistered))
                        : (result, null);
                }
                if (!ReuseAllowed(request.ReusePolicy, current))
                {
                    return (new FlowCallResult(FlowCallStatus.ReuseRejected, current.RunId, StartRequestId: current.CreateRequestId), null);
                }
                mode = FlowCreateMode.ReplaceClosed;
                previous = current.RunId;
            }

            if (BlockOf(request) is { } blockedBy)
            {
                return (new FlowCallResult(FlowCallStatus.Blocked) { BlockedBy = blockedBy }, null);
            }
            var created = await TryCreateAsync(request, mode, previous, update, ct);
            switch (created.Status)
            {
                case CreateStatus.Committed:
                    return (new FlowCallResult(FlowCallStatus.Ok, created.RunId),
                        created.Update is null ? null : new UpdateAdmission(UpdateAdmissionKind.Pending, created.Update));
                case CreateStatus.CellLost:
                    return (new FlowCallResult(FlowCallStatus.CellLost), null);
                case CreateStatus.LimitExceeded:
                    return (new FlowCallResult(FlowCallStatus.LimitExceeded), null);
                case CreateStatus.RealmClosed:
                    return (new FlowCallResult(FlowCallStatus.NotFound), null);
                case CreateStatus.Retry:
                    continue; // kendi kira yenilememiz fence'ledi: aynı kararla yeni epoch'ta tekrar
                default:
                    current = created.Existing; // araya başka bir başlatma girdi: kararı yeniden ver
                    continue;
            }
        }
        return (new FlowCallResult(FlowCallStatus.Conflict), null);
    }

    /// <summary>
    /// Yeni bir workflow run'ı doğuracak başlatmayı engelleyen kural (workflow kuralları, BlockStart); yoksa null. Child
    /// başlatmaları engellenmez: ebeveynin komutu reddedilemez, run doğar ve kural onu durdurur. Continue-as-new, retry ve cron
    /// run'ları bu yoldan geçmez (aynı şekilde durdurulurlar). Schedule'ın başlattığı workflow engellenir: schedule o çalışmayı
    /// atlar. Workflow olmayan flow'lar (schedule, batch, standalone activity) engellenmez.
    /// </summary>
    private string? BlockOf(FlowStartRequest request) =>
        Rules is { HasBlocks: true } rules && request.Parent is null && request.Continuation is null && request.Schedule is null
            && request.Batch is null && request.Activity is null
            ? rules.BlockOf(new Rules.RuleSubject(request.Realm, request.WorkflowType, request.FlowId, request.TaskQueue,
                _options.Time.GetUtcNow()))
            : null;

    /// <summary>Henüz yazılmamış bir run için update kaydı (update-with-start); yazı commit olmazsa <see cref="Forget(FlowUpdate?)"/>.</summary>
    private FlowUpdate PreRegister(FlowRef run, Temporalio.Api.Update.V1.Request update)
    {
        ThrowIfLost();
        return _updates.Add(run, update.Meta.UpdateId, update.Clone(), FlowUpdateStage.Admitted);
    }

    private void Forget(FlowUpdate? preRegistered)
    {
        if (preRegistered is not null)
        {
            Abandon(preRegistered, FlowUpdateAbort.Cleared);
        }
    }

    /// <summary>Temporal: kapanmış run'ın ID'si politikaya göre yeniden kullanılabilir mi.</summary>
    private static bool ReuseAllowed(WorkflowIdReusePolicy policy, CurrentRun closed) => policy switch
    {
        WorkflowIdReusePolicy.RejectDuplicate => false,
        WorkflowIdReusePolicy.AllowDuplicateFailedOnly => closed.ExecutionStatus != (int)WorkflowExecutionStatus.Completed,
        _ => true, // Unspecified, AllowDuplicate, TerminateIfRunning (uç noktada TerminateExisting'e çevrilir)
    };

    private enum CreateStatus : byte
    {
        Committed,
        Retry,
        ConditionFailed,
        CellLost,
        LimitExceeded,
        RealmClosed,
    }

    private readonly record struct CreateResult(CreateStatus Status, Guid RunId = default, CurrentRun? Existing = null, FlowUpdate? Update = null);

    /// <param name="update">Update-with-start: yeni run yazılmadan önce ona kaydedilir; commit olmazsa kayıt silinir.</param>
    private async ValueTask<CreateResult> TryCreateAsync(FlowStartRequest request, FlowCreateMode mode, Guid? previous,
        Temporalio.Api.Update.V1.Request? update, CancellationToken ct)
    {
        // Journal ağacı da zamana göre sıralı kimlik alır: journal_node anahtarı (cell, tree_id, ...) olduğundan yeni
        // ağaçların düğümleri indeksin sağ ucuna eklenir; rastgele kimlik eklemeleri indekse dağıtıp checkpoint sonrası tam
        // sayfa yazımlarını ve sayfa bölünmelerini artırıyordu (plan, teşhis 6).
        var machine = FlowMachine.Start(request, Guid.CreateVersion7(), Guid.CreateVersion7(), _options.Time.GetUtcNow(), _options.MachineLimits);
        var changes = machine.TakeChanges();
        if (FlowCodec.SplitEvents(changes.Events, _options.MaxEventBatchBytes) is not { } nodes)
        {
            return new CreateResult(CreateStatus.LimitExceeded);
        }
        var preRegistered = update is null ? null : PreRegister(FlowCodec.RefOf(machine.Info), update);
        bool committed = false;
        try
        {
            var result = await TryWriteNewAsync(request, mode, previous, machine, changes, nodes, ct);
            committed = result.Status == CreateStatus.Committed;
            return committed ? result with { Update = preRegistered } : result;
        }
        finally
        {
            if (!committed)
            {
                Forget(preRegistered);
            }
        }
    }

    private async ValueTask<CreateResult> TryWriteNewAsync(FlowStartRequest request, FlowCreateMode mode, Guid? previous, FlowMachine machine,
        FlowChanges changes, IReadOnlyList<JournalNodeBatch> nodes, CancellationToken ct)
    {

        var ticket = await _cell.BeginWriteAsync(Math.Max(1, nodes.Count + changes.Tasks.Count), FlowCodec.EarliestAlarm(changes.Tasks), ct);
        if (ticket is not { } t)
        {
            return new CreateResult(CreateStatus.CellLost);
        }
        if (_cell.IsRealmClosed(request.Realm)) // biletten sonra: kapanıştan önce başlamış yazılar bitti
        {
            await _cell.CompleteWriteAsync(t, outcomeKnown: true);
            AfterWrite?.Invoke(); // bilet okuma sınırını tutuyordu
            return new CreateResult(CreateStatus.RealmClosed);
        }

        CreateFlowResult created;
        bool outcomeKnown = true;
        IReadOnlyList<QueuedTask> queued = [];
        try
        {
            using var write = new CancellationTokenSource(_options.WriteTimeout, _options.Time);
            var journal = new List<JournalAppend>(nodes.Count);
            AddJournalAppends(journal, machine, nodes, t); // snapshot'tan önce: zincir ucu (FlowInfo) ilerler
            queued = FlowCodec.AssignKeys(changes.Tasks, t, t.Start + nodes.Count);
            var snapshot = FlowCodec.ToSnapshot(machine, queued);
            try
            {
                created = await _flows.CreateAsync(new CreateFlowRequest(_cell.Cell, t.Epoch, mode, snapshot, previous) { Journal = journal }, write.Token);
            }
            catch (Exception ex) when (ex is not (StateTooLargeException or JournalConflictException))
            {
                outcomeKnown = false; // sözleşme dışı bir hata da belirsiz sayılır (kural 1 delinmesin)
                throw;
            }
        }
        catch (StateTooLargeException)
        {
            return new CreateResult(CreateStatus.LimitExceeded);
        }
        finally
        {
            await _cell.CompleteWriteAsync(t, outcomeKnown);
            _cell.NoteQueued(queued);
            AfterWrite?.Invoke();
        }

        switch (created.Outcome)
        {
            case FlowWriteOutcome.Committed:
                var flow = FlowCodec.RefOf(machine.Info);
                Observe(machine, machine.TakeObservations());
                await RememberAsync(flow, machine, stateVersion: 1);
                return new CreateResult(CreateStatus.Committed, flow.RunId);
            case FlowWriteOutcome.LeaseLost when _cell.IsFencedByOwnRenewal(t):
                return new CreateResult(CreateStatus.Retry);
            case FlowWriteOutcome.LeaseLost:
                return await _cell.MarkLostAsync(t) ? new CreateResult(CreateStatus.CellLost) : new CreateResult(CreateStatus.Retry);
            default:
                return new CreateResult(CreateStatus.ConditionFailed, Existing: created.Existing);
        }
    }

    // ------------------------------------------------------------------ güncelleme

    /// <summary>
    /// Bir çalıştırmaya işlem uygular. <paramref name="operation"/> saf olmalı: koşul hatasında durum yeniden
    /// yüklenip tekrar çağrılabilir.
    /// </summary>
    public ValueTask<FlowCallResult> UpdateAsync(FlowRef flow, Func<FlowMachine, DateTimeOffset, FlowOpResult> operation, CancellationToken ct) =>
        UpdateAsync(flow, operation, null, assertNegative: true, ct);

    /// <summary>
    /// <paramref name="committed"/>: yazı commit edildikten sonra, flow'un kilidi bırakılmadan çağrılır (işlemin sonucu ve
    /// makineyle). Hızlı ve atmayan olmalı.
    /// </summary>
    private async ValueTask<FlowCallResult> UpdateAsync(FlowRef flow, Func<FlowMachine, DateTimeOffset, FlowOpResult> operation,
        Action<FlowMachine, FlowOpResult>? committed, bool assertNegative, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(operation);
        var entry = Acquire(flow);
        Protocol.Persistence.DispatchRecord? speculativeDispatch = null;
        IReadOnlyList<SpeculativeTimeout> speculativeTimeouts = [];
        try
        {
            await entry.Lock.WaitAsync(ct);
            try
            {
                for (int attempt = 0; attempt <= _options.MaxConditionRetries; attempt++)
                {
                    if (_cell.IsRealmClosed(flow.Realm))
                    {
                        entry.Forget(); // silinen namespace: önbellekteki durum da atılır
                        return new FlowCallResult(FlowCallStatus.NotFound);
                    }
                    bool cached = entry.Machine is not null;
                    if (attempt == 0)
                    {
                        _options.Counters.FlowCacheLookup(cached);
                    }
                    if (!cached && !await LoadAsync(entry, flow, ct))
                    {
                        return new FlowCallResult(FlowCallStatus.NotFound);
                    }
                    var machine = entry.Machine!;
                    // Spekülatif turn yalnızca bu makinede: işlem onu çevirip yazamazsa (Retry, sınır, cell kaybı, hata)
                    // makine atılınca turn da gider; bekleyen update ve query'ler temizlenmeli (Forget bakar).
                    entry.SpeculativeAtRisk = machine.HasSpeculativeTurn;
                    try
                    {
                        var now = _options.Time.GetUtcNow();
                        bool wasClosed = !machine.IsRunning;
                        var result = operation(machine, now);
                        var changes = machine.TakeChanges();
                        var observations = machine.TakeObservations(); // yalnızca commit edilirse bildirilir
                        // Kapanışla aynı yazıda doğan ardıl run (continue-as-new, retry, cron ya da TerminateExisting).
                        var successor = machine.TakeSuccessor();
                        // Reset'in yeni run'ı hazır kurulmuş gelir (yeniden kurma, işlemin içinde).
                        var next = machine.TakeResetSuccessor() is { } reset ? reset
                            : successor is not null
                            ? FlowMachine.Start(await CompleteSuccessorAsync(machine, successor, ct), successor.RunId, Guid.CreateVersion7() /* journal ağacı: bkz. TryCreateAsync */, now, _options.MachineLimits)
                            : null;
                        // Zincir sürüyor mu (TerminateExisting'in yeni run'ı bağımsız bir zincirdir; Temporal'da kapanıştır).
                        bool continuing = successor?.Request.Continuation is not null;
                        bool writes = result is FlowOpResult.Ok or FlowOpResult.Rejected; // reddedilen turn de yazılır
                        if (!writes || (changes.IsEmpty && next is null)) // reset kapanmış run'da yalnızca current'ı taşır
                        {
                            if (!changes.IsEmpty)
                            {
                                entry.Forget(); // yazılmayan sonuç durumu değiştirmemeli; değiştirdiyse güvenme
                            }
                            if (assertNegative && cached && !writes && result is FlowOpResult.Stale or FlowOpResult.Closed
                                && !await _cell.AssertOwnedAsync(ct))
                            {
                                // Önbellekteki durumla verilen olumsuz cevap: cell farkında olmadan devredilmişse yeni
                                // sahibin durumu farklıdır (Temporal: AssertOwnership). Çağıran yeni sahibe yönlenir.
                                entry.Forget();
                                throw new CellLostException(_cell.Cell);
                            }
                            if (changes.IsEmpty && writes && next is null)
                            {
                                // Yazılacak bir şey yok ama işlem oldu (ör. spekülatif turn açıldı, başladı ya da atıldı).
                                // Bırakılmış cell'in bayat durumuyla karar verilmesin (yazı olmadığı için epoch denetimi yok).
                                ThrowIfLost();
                                committed?.Invoke(machine, result);
                                UnblockQueriesIfIdle(flow, machine);
                                (speculativeDispatch, speculativeTimeouts) = TakeSpeculative(machine, now);
                                Observe(machine, observations); // ör. spekülatif turn yazılmadan atıldı
                            }
                            entry.SpeculativeAtRisk = false;
                            return new FlowCallResult(Map(result), flow.RunId);
                        }

                        var rejection = result == FlowOpResult.Rejected ? machine.LastRejection : null;
                        // Kapanmış run'a yazı (kapanış işleri): run artık current olmayabilir (continue-as-new, retry,
                        // TerminateExisting, ID'nin yeniden kullanımı); o zaman current'a dokunmadan yazılır.
                        var mode = FlowUpdateMode.UpdateCurrent;
                        if (wasClosed && (await _flows.GetCurrentAsync(_cell.Cell, flow.Realm, flow.FlowId, ct))?.RunId != flow.RunId)
                        {
                            if (next is not null)
                            {
                                // Reset kapanmış run'dan current'ı taşıyamaz: araya yeni bir run girdi; çağıran yeniden karar verir.
                                if (!changes.IsEmpty)
                                {
                                    entry.Forget();
                                }
                                entry.SpeculativeAtRisk = false;
                                return new FlowCallResult(FlowCallStatus.Stale);
                            }
                            mode = FlowUpdateMode.BypassCurrent;
                        }
                        WriteResult written;
                        try
                        {
                            written = await WriteAsync(entry, machine, changes, next, mode, ct);
                        }
                        catch
                        {
                            // Yazının sonucu bilinmiyor: belki işlendi ve turn'ü bitirdi ya da update'i kabul etti.
                            // Bekleyen query ve update'ler hiç sonuç almayabilir; Temporal gibi (context temizlenince
                            // ErrBufferedQueryCleared, registryClearedErr) çağıranlar hemen yeniden denesin.
                            _queries.Clear(flow);
                            _updates.Clear(flow);
                            throw;
                        }
                        switch (written)
                        {
                            case WriteResult.Committed:
                                entry.SpeculativeAtRisk = false;
                                committed?.Invoke(machine, result);
                                UnblockQueriesIfIdle(flow, machine);
                                _updates.AfterCommit(flow, machine, continuing);
                                (speculativeDispatch, speculativeTimeouts) = TakeSpeculative(machine, now);
                                if (!wasClosed && !machine.IsRunning)
                                {
                                    NotifyClosed(flow);
                                }
                                NotifyChanged(flow);
                                // Gözlemler en sonda: yazı commit edildi, bildirim hiçbir commit sonrası işi engellemez.
                                Observe(machine, observations);
                                if (next is not null)
                                {
                                    // Ardıl run'ın doğuşundaki gözlemler (ör. geçmiş sınırıyla hemen sonlandırma) da bu yazıda.
                                    Observe(next, next.TakeObservations());
                                    await RememberAsync(FlowCodec.RefOf(next.Info), next, stateVersion: 1);
                                }
                                return new FlowCallResult(Map(result), flow.RunId, rejection);
                            case WriteResult.CellLost:
                                return new FlowCallResult(FlowCallStatus.CellLost);
                            case WriteResult.LimitExceeded:
                                return new FlowCallResult(FlowCallStatus.LimitExceeded);
                            case WriteResult.RealmClosed:
                                return new FlowCallResult(FlowCallStatus.NotFound);
                            default:
                                entry.Forget(); // bayat önbellek ya da kendi kira yenilememiz: yeniden yükle, tekrar dene
                                continue;
                        }
                    }
                    catch
                    {
                        // İşlem ya da yazı yarıda kaldı (iptal dahil): bellekteki durum kayıttan ileride olabilir.
                        entry.Forget();
                        throw;
                    }
                }
                return new FlowCallResult(FlowCallStatus.Conflict);
            }
            finally
            {
                entry.Lock.Release();
            }
        }
        finally
        {
            Release(flow, entry);
            ScheduleSpeculative(flow, speculativeDispatch, speculativeTimeouts); // kilit bırakıldıktan sonra
        }
    }

    /// <summary>
    /// Bekleyen ya da çalışan turn kalmadı (ve ilk turn gecikmesinde değil): turn'ü bekleyen query'ler doğrudan
    /// gönderilsin (Temporal: turn'ün tamamlanmasında Unblocked).
    /// </summary>
    private void UnblockQueriesIfIdle(FlowRef flow, FlowMachine machine)
    {
        if (machine.Info.Turn is null && (machine.Info.LastCompletedTurnStartedId > 0 || !machine.IsRunning) && _queries.Has(flow))
        {
            _queries.Unblock(flow);
        }
    }

    // ------------------------------------------------------------------ spekülatif turn

    /// <summary>Yazıdan (ya da yazısız işlemden) sonra: bekleyen spekülatif turn açılır, teslimi ve zaman aşımları alınır.</summary>
    private static (Protocol.Persistence.DispatchRecord?, IReadOnlyList<SpeculativeTimeout>) TakeSpeculative(FlowMachine machine, DateTimeOffset now)
    {
        machine.OpenSpeculativeAfterCommit(now);
        return (machine.TakeSpeculativeDispatch(), machine.TakeSpeculativeTimeouts());
    }

    private void ScheduleSpeculative(FlowRef flow, Protocol.Persistence.DispatchRecord? dispatch, IReadOnlyList<SpeculativeTimeout> timeouts)
    {
        if (dispatch is not null && DirectDispatch is { } direct)
        {
            // Ayrı görevde: eşleşen poller turn'ü başlatmak için bu flow'un kilidini ister; çağıran da beklemesin.
            _ = Task.Run(async () =>
            {
                // RPC'den kopar: teslim, yazıyı yapan isteğin span'ına değil kendi span'ına bağlanır.
                using var span = SeyirTracing.StartDetachedTask("TransferWorkflowTask", dispatch.FlowId, dispatch.RunId);
                try
                {
                    await direct(dispatch, CancellationToken.None);
                }
                catch (Exception ex) when (ex is not OutOfMemoryException)
                {
                    // Teslim edilemedi: ScheduleToStart zaman aşımı turn'ü normal turn'e çevirir.
                }
            });
        }
        foreach (var timeout in timeouts)
        {
            var due = timeout.FireAt - _options.Time.GetUtcNow();
            var holder = new StrongBox<ITimer?>();
            var timer = _options.Time.CreateTimer(state =>
            {
                if (holder.Value is { } fired && _speculativeTimers.TryRemove(fired, out byte _))
                {
                    fired.Dispose();
                }
                _ = FireSpeculativeTimeoutAsync(flow, timeout);
            }, null, Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
            holder.Value = timer;
            _speculativeTimers[timer] = 0; // zamanlayıcı kökte tutulsun (çöp toplanmasın)
            timer.Change(due > TimeSpan.Zero ? due : TimeSpan.Zero, Timeout.InfiniteTimeSpan);
        }
    }

    private async Task FireSpeculativeTimeoutAsync(FlowRef flow, SpeculativeTimeout timeout)
    {
        // Zamanlayıcı, turn'ü açan isteğin (çoktan bitmiş) bağlamını taşır: kendi kök span'ı.
        using var span = SeyirTracing.StartDetachedTask("WorkflowTaskTimeout", flow.FlowId, flow.RunId.ToString());
        bool cached;
        lock (_entriesLock)
        {
            cached = _entries.TryGetValue(flow, out var entry) && entry.Machine?.IsSpeculative(timeout.Generation) == true;
        }
        if (!cached)
        {
            return; // turn bitti ya da makine düştü (o zaman update'ler zaten temizlendi): yüklemeye değmez
        }
        try
        {
            await UpdateAsync(flow, (m, now) => m.TimeOutSpeculativeTurn(timeout, now), CancellationToken.None);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            // Cell gitti ya da yazı başarısız: makine önbellekten düştüyse spekülatif turn da düştü (update'ler temizlendi).
        }
    }

    /// <summary>
    /// Commit edilmiş işlemin gözlemlerini bildirir. Gözlemcinin hatası yutulur: yazı commit edildi, metrik hatası onu
    /// başarısız göstermemeli. Sonucu belirsiz kalan yazının (hata fırlatan ama işlenmiş olabilecek) gözlemleri
    /// bildirilmez; o sonuçlar eksik sayılır, iki kez sayılmaz.
    /// </summary>
    private void Observe(FlowMachine machine, IReadOnlyList<FlowObservation> observations)
    {
        if (observations.Count == 0)
        {
            return;
        }
        try
        {
            _options.Observer.Observed(machine.Info.RealmName, machine.Info.WorkflowType, machine.Info.TaskQueue, observations);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            // Bilerek yutulur (port uygulamaları istisna fırlatmamalı; fırlatırsa çekirdek işi bozulmasın).
        }
    }

    /// <summary>Spekülatif turn'ü olan makine önbellekten düştü: turn'ü bekleyen query ve update'ler yeniden denensin.</summary>
    private void SpeculativeLost(FlowRef flow, string ns)
    {
        _queries.Clear(flow);
        _updates.Clear(flow);
        try
        {
            _options.Observer.SpeculativeTurnLost(ns);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            // Bilerek yutulur: bkz. Observe.
        }
    }

    /// <summary>
    /// Retry ve cron ardılı: girdi, header ve (verilmemişse) son tamamlanma sonucu kapanan run'ın başlangıç olayından
    /// (journal'ın ilk olayı, çoktan commit edilmiş) alınır.
    /// </summary>
    private async ValueTask<FlowStartRequest> CompleteSuccessorAsync(FlowMachine closing, FlowSuccessor successor, CancellationToken ct)
    {
        if (!successor.CopyStartPayloads)
        {
            return successor.Request;
        }
        var info = closing.Info;
        var first = await JournalReader.ReadAsync(_journal, _cell.Cell, JournalLocation.Of(info), 1, 2, ct);
        var started = first.Count > 0 ? first[0].WorkflowExecutionStartedEventAttributes : null;
        if (started is null)
        {
            throw new InvalidOperationException($"Run {info.RunId} has no WorkflowExecutionStarted event.");
        }
        var continuation = successor.Request.Continuation;
        if (continuation is not null && successor.CopyLastCompletionResult)
        {
            continuation = continuation with { LastCompletionResult = started.LastCompletionResult };
        }
        // Ardılın Started olayı tek journal düğümüne sığmalı (aksi halde kapanış hiç yazılamaz): önce önceki hatanın
        // ayrıntısı, sonra son tamamlanma sonucu kırpılır. Girdi, header ve memo başlatmada tek tek sınırlandı.
        long budget = _options.MaxEventBatchBytes - 64 * 1024;
        long Size(FlowContinuation c) => (started.Input?.CalculateSize() ?? 0) + (started.Header?.CalculateSize() ?? 0)
            + (successor.Request.Memo?.CalculateSize() ?? 0) + (started.SearchAttributes?.CalculateSize() ?? 0)
            + (c.ContinuedFailure?.CalculateSize() ?? 0)
            + successor.Request.Callbacks.Sum(callback => callback.CalculateSize())
            + (c.LastCompletionResult?.CalculateSize() ?? 0);
        if (continuation is not null && Size(continuation) > budget && continuation.ContinuedFailure is { } failure)
        {
            continuation = continuation with
            {
                ContinuedFailure = new Temporalio.Api.Failure.V1.Failure
                {
                    Message = failure.Message.Length > 4096 ? failure.Message[..4096] : failure.Message,
                    Source = failure.Source,
                    ApplicationFailureInfo = failure.ApplicationFailureInfo is { } app
                        ? new Temporalio.Api.Failure.V1.ApplicationFailureInfo { Type = app.Type, NonRetryable = app.NonRetryable }
                        : null,
                },
            };
        }
        if (continuation is not null && Size(continuation) > budget)
        {
            continuation = continuation with { LastCompletionResult = null };
        }
        return successor.Request with
        {
            Input = started.Input,
            Header = started.Header,
            SearchAttributes = started.SearchAttributes, // Temporal: retry/cron başlangıçtaki search attribute'ları taşır
            Continuation = continuation,
        };
    }

    // ------------------------------------------------------------------ query

    /// <summary>
    /// Turn'ü tamamlar ve turn'le gelen query cevaplarını (Temporal: RespondWorkflowTaskCompleted.query_results)
    /// yazı commit edildikten sonra bekletilmiş query'lere verir. Komutları reddedilen turn'ün cevapları da kullanılır
    /// (Temporal: başarısız yazılan turn'de de handleBufferedQueries).
    /// </summary>
    public async ValueTask<FlowCallResult> CompleteTurnAsync(FlowRef flow, long startedEventId, TurnCompletion completion,
        IReadOnlyDictionary<string, WorkflowQueryResult>? queryResults, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(completion);
        long reset = 0;
        InlineTurn? inline = null;
        IReadOnlyList<Protocol.Persistence.StepInfo> eager = [];
        string? workflowType = null;
        Temporalio.Api.Common.V1.Priority? runPriority = null;
        // Mesajlar bellekteki update'lere göre doğrulanır; gönderilmemiş update varsa turn'ün arkasından yeni turn açılır.
        var outcome = await UpdateAsync(flow, (m, now) => m.CompleteTurn(startedEventId, completion with
            {
                InFlightUpdates = _updates.Unaccepted(flow),
                HasPendingUpdates = _updates.HasUnsent(flow),
            }, now),
            (m, result) =>
            {
                if (queryResults is { Count: > 0 } && result is FlowOpResult.Ok or FlowOpResult.Rejected)
                {
                    _queries.Answer(flow, queryResults, _options.MachineLimits.MaxPayloadBytes);
                }
                if (result == FlowOpResult.Ok)
                {
                    _updates.ApplyTurn(flow, startedEventId, m.LastUpdateOutcomes, m.IsRunning, extending: completion.ForceNewTurn);
                    reset = m.LastTurnDiscarded ? m.Info.LastCompletedTurnStartedId : 0;
                    eager = m.LastEagerSteps;
                    workflowType = m.Info.WorkflowType;
                    runPriority = m.Info.Priority;
                    if (m.LastTurnStartedInline && m.Info.Turn is { } next)
                    {
                        inline = new InlineTurn(m.Info.WorkflowType, m.Info.TaskQueue, next.ScheduledEventId, next.StartedEventId, next.Attempt,
                            m.Info.LastCompletedTurnStartedId, next.ScheduledTime.ToDateTimeOffset(), next.StartedTime.ToDateTimeOffset())
                        {
                            Extending = completion.ForceNewTurn,
                            Cargo = CargoOf(flow),
                        };
                    }
                }
                else if (result == FlowOpResult.Rejected && m.IsRunning)
                {
                    // Sunucu turn'ü reddetti (geçersiz komut ya da mesaj): bu turn'le gönderilen update'ler Temporal gibi
                    // biter (workflowTaskFailErr); turn'ü görmemiş olanlar yeniden denenen turn'le gider.
                    _updates.AbortSent(flow, startedEventId);
                }
            },
            assertNegative: true, ct);
        return outcome with
        {
            ResetHistoryEventId = reset, InlineTurn = outcome.IsOk ? inline : null,
            EagerSteps = outcome.IsOk ? eager : [], WorkflowType = workflowType, RunPriority = runPriority,
        };
    }

    // ------------------------------------------------------------------ update

    /// <summary>
    /// Update isteğini kabul eder (Temporal: history UpdateWorkflowExecution, normal turn'le). Aynı kimlikli update
    /// zaten bekliyorsa onu, kabul edilmiş ve bitmişse kaydını döner. Yeni update bellekte bekler; bekleyen ya da çalışan
    /// turn yoksa onu taşıyacak turn açılır.
    /// </summary>
    public async ValueTask<UpdateAdmission> AdmitUpdateAsync(FlowRef flow, Temporalio.Api.Update.V1.Request request, string? firstRunId, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(request);
        string id = request.Meta.UpdateId;
        var admission = await ReadAsync(flow, m => Admit(m, flow, id, request, firstRunId), ct) ?? new UpdateAdmission(UpdateAdmissionKind.NotFound);
        if (admission is not { Kind: UpdateAdmissionKind.Pending, NeedsTurn: true, Update: { } update })
        {
            return admission;
        }
        FlowCallResult opened;
        try
        {
            opened = await UpdateAsync(flow, (m, now) => m.RequestTurnForUpdate(now), ct);
        }
        catch
        {
            Abandon(update, FlowUpdateAbort.Cleared);
            throw;
        }
        switch (opened.Status)
        {
            case FlowCallStatus.Ok or FlowCallStatus.Stale:
                return admission; // turn açıldı ya da arada başka biri açtı
            case FlowCallStatus.Closed or FlowCallStatus.NotFound:
                Abandon(update, FlowUpdateAbort.Closed);
                return admission;
            default:
                Abandon(update, FlowUpdateAbort.Cleared); // cell gitti, yazı çakıştı: istemci yeniden dener
                return admission;
        }
    }

    private void Abandon(FlowUpdate update, FlowUpdateAbort reason)
    {
        _updates.Remove(update);
        update.Abort(reason);
    }

    private UpdateAdmission Admit(FlowMachine m, FlowRef flow, string id, Temporalio.Api.Update.V1.Request request, string? firstRunId)
    {
        if (firstRunId is { Length: > 0 } && m.FirstRunId != firstRunId)
        {
            return new UpdateAdmission(UpdateAdmissionKind.NotFound);
        }
        if (_updates.Find(flow, id) is { } pending)
        {
            return new UpdateAdmission(UpdateAdmissionKind.Pending, pending);
        }
        if (m.Updates.TryGetValue(id, out var record))
        {
            if (record.AcceptedEventId == 0 && !m.IsRunning)
            {
                return new UpdateAdmission(UpdateAdmissionKind.Closed); // geçmişteki istek kabul edilmeden run kapandı
            }
            if (record.CompletedEventId > 0 || !m.IsRunning)
            {
                return new UpdateAdmission(UpdateAdmissionKind.Recorded, Record: record.Clone(), RunClosed: !m.IsRunning);
            }
            ThrowIfLost();
            // Kaydı bellekte olmayan (motor yeniden yüklendi ya da istek geçmişte) update: sonucunu beklemek için kayıt.
            return new UpdateAdmission(UpdateAdmissionKind.Pending, PendingOf(flow, id, record));
        }
        if (!m.IsRunning)
        {
            return new UpdateAdmission(UpdateAdmissionKind.Closed);
        }
        if (m.IsPaused)
        {
            return new UpdateAdmission(UpdateAdmissionKind.Paused); // Temporal: "Workflow is paused. Cannot update the workflow."
        }
        if (m.HeldBy is { } rule)
        {
            return new UpdateAdmission(UpdateAdmissionKind.Held) { HeldBy = rule }; // turn açılmayacak: update beklemesin
        }
        if (m.TurnAttempt >= 3)
        {
            return new UpdateAdmission(UpdateAdmissionKind.NotReady);
        }
        var limits = _options.MachineLimits;
        int inFlight = _updates.InFlight(flow) + m.AdmittedInHistoryCount; // Temporal: geçmiştekiler de registry'de
        if (inFlight >= limits.MaxInFlightUpdates)
        {
            return new UpdateAdmission(UpdateAdmissionKind.InFlightLimit);
        }
        if (_updates.PendingBytes(flow) + request.CalculateSize() >= limits.MaxInFlightUpdateBytes)
        {
            return new UpdateAdmission(UpdateAdmissionKind.InFlightSizeLimit);
        }
        // Kabul edilmişler ve isteği geçmişte olanlar run'ın kaydında; bellekteki kabul edilmemişler onlara eklenir (iki kez sayılmaz).
        if (m.Updates.Count + _updates.Unaccepted(flow).Count >= limits.MaxUpdatesPerRun)
        {
            return new UpdateAdmission(UpdateAdmissionKind.TotalLimit);
        }
        ThrowIfLost(); // bırakılmış cell'de kayıt açılmasın
        var update = _updates.Add(flow, id, request.Clone(), FlowUpdateStage.Admitted);
        return new UpdateAdmission(UpdateAdmissionKind.Pending, update, NeedsTurn: m.Info.Turn is null && !m.IsWaitingFirstTurn);
    }

    private FlowUpdate PendingOf(FlowRef flow, string id, Protocol.Persistence.UpdateRecord record) => record.AcceptedEventId > 0
        ? _updates.Add(flow, id, null, FlowUpdateStage.Accepted, record.AcceptedEventId)
        : _updates.Add(flow, id, null, FlowUpdateStage.InHistory);

    /// <summary>
    /// Bekleyen ya da kabul edilmiş update (Temporal: PollWorkflowExecutionUpdate'in Find'ı): bellekteki kaydı, yoksa
    /// run'ın kaydı. Hiçbiri yoksa <see cref="UpdateAdmissionKind.NotFound"/>.
    /// </summary>
    public async ValueTask<UpdateAdmission> FindUpdateAsync(FlowRef flow, string id, CancellationToken ct) =>
        await ReadAsync(flow, m =>
        {
            if (_updates.Find(flow, id) is { } pending)
            {
                return new UpdateAdmission(UpdateAdmissionKind.Pending, pending);
            }
            if (!m.Updates.TryGetValue(id, out var record) || (record.AcceptedEventId == 0 && !m.IsRunning))
            {
                return new UpdateAdmission(UpdateAdmissionKind.NotFound);
            }
            if (record.CompletedEventId > 0 || !m.IsRunning)
            {
                return new UpdateAdmission(UpdateAdmissionKind.Recorded, Record: record.Clone(), RunClosed: !m.IsRunning);
            }
            ThrowIfLost();
            return new UpdateAdmission(UpdateAdmissionKind.Pending, PendingOf(flow, id, record));
        }, ct) ?? new UpdateAdmission(UpdateAdmissionKind.NotFound);

    /// <summary>
    /// Kaydı olan update'in sonucu: tamamlanma olayından okunur; kabul edilip run sonuç vermeden kapandıysa Temporal'daki
    /// hata. Olay okunamazsa null.
    /// </summary>
    public async ValueTask<Temporalio.Api.Update.V1.Outcome?> ReadUpdateOutcomeAsync(FlowRef flow, Protocol.Persistence.UpdateRecord record, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(record);
        if (record.CompletedEventId == 0)
        {
            return new Temporalio.Api.Update.V1.Outcome { Failure = FlowUpdates.AcceptedUpdateCompletedWorkflowFailure() };
        }
        long batch = record.CompletedBatchId is > 0 and var b && b <= record.CompletedEventId ? b : record.CompletedEventId;
        var events = await ReadHistoryAsync(flow, batch, record.CompletedEventId + 1, ct);
        return events is { Count: > 0 } && events[^1].EventId == record.CompletedEventId
            ? events[^1].WorkflowExecutionUpdateCompletedEventAttributes?.Outcome
            : null;
    }

    /// <summary>
    /// Başlatılan turn'le gidecek update mesajları (gönderildi olarak işaretlenir); yoksa null.
    /// <paramref name="lastOrder"/>: turn başlarken kabul edilmiş son update (<see cref="TurnCargo.LastUpdateOrder"/>);
    /// sonrakiler gönderilmez, turn'ün arkasından açılan turn'le gider.
    /// </summary>
    public IReadOnlyList<Temporalio.Api.Protocol.V1.Message>? SendUpdates(FlowRef flow, long turnStartedEventId, bool includeAlreadySent = true,
        long lastOrder = long.MaxValue) => _updates.Send(flow, turnStartedEventId, includeAlreadySent, lastOrder);

    /// <summary>Başlatılan turn'ün taşıyacakları. Flow'un kilidi altında (turn'ü başlatan işlemin içinde) çağrılmalıdır.</summary>
    internal TurnCargo CargoOf(FlowRef flow) => new(_queries.Pending(flow), _updates.LastOrder);

    /// <summary>Motor bırakılıyor: bellekteki update'ler <see cref="FlowUpdateAbort.Cleared"/> ile biter.</summary>
    public void ReleaseUpdates() => _updates.ClearAll();

    /// <summary>
    /// Query'nin nasıl cevaplanacağına karar verir (Temporal: history QueryWorkflow). Turn bekliyor ya da çalışıyorsa
    /// query bekletilir ve <see cref="QueryPlan.Buffered"/> döner: çağıran sonucu bekler, sonra
    /// <see cref="RemoveQuery"/> ile kaydı siler. <paramref name="direct"/>: serbest bırakılmış query yeniden
    /// bekletilmez (Temporal: Unblocked sonrası doğrudan gönderim). <paramref name="deadline"/>: çağıranın son anı
    /// (yoksa null); ilk turn gecikmesi bu ana kadar bitmeyecekse query reddedilir.
    /// </summary>
    public async ValueTask<QueryPlan> PlanQueryAsync(FlowRef flow, WorkflowQuery query, QueryRejectCondition reject, DateTimeOffset? deadline,
        bool direct, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(query);
        return await ReadAsync(flow, m => PlanQuery(m, flow, query, reject, deadline, direct), ct);
    }

    private QueryPlan PlanQuery(FlowMachine m, FlowRef flow, WorkflowQuery query, QueryRejectCondition reject, DateTimeOffset? deadline, bool direct)
    {
        var info = m.Info;
        var status = (WorkflowExecutionStatus)info.Status;
        bool running = m.IsRunning;
        if (!running && (reject == QueryRejectCondition.NotOpen || (reject == QueryRejectCondition.NotCompletedCleanly && status != WorkflowExecutionStatus.Completed)))
        {
            return new QueryPlan(QueryPlanKind.Rejected, Status: status);
        }
        if (m.IsPaused)
        {
            // Temporal: duraklatılmış workflow'un query'si hata değil, QueryRejected (status PAUSED) döner.
            return new QueryPlan(QueryPlanKind.Rejected, Status: WorkflowExecutionStatus.Paused);
        }
        if (m.HeldBy is { } rule)
        {
            // Durdurulan workflow'un işi worker'a verilmez: query de verilmez (Temporal'ın duraklatılmış workflow'u gibi).
            return new QueryPlan(QueryPlanKind.NotReady, Message: $"Workflow is held by workflow rule '{rule}'; queries are rejected until the rule is removed.");
        }
        bool completedAnyTurn = info.LastCompletedTurnStartedId > 0;
        if (!running && !completedAnyTurn)
        {
            return new QueryPlan(QueryPlanKind.NotReady, Message: "Workflow execution closed before WorkflowTaskStarted event");
        }
        var turn = info.Turn;
        if (running && turn is null && !completedAnyTurn
            && (deadline is null || info.FirstTurnTime is null || info.FirstTurnTime.ToDateTimeOffset() > deadline))
        {
            // İlk turn gecikmesi (başlatma gecikmesi ya da zincirdeki geri çekilme) çağıranın süresinden uzun.
            return new QueryPlan(QueryPlanKind.NotReady, Message: "Workflow task is not scheduled yet.");
        }
        if (turn is { Attempt: >= 3 })
        {
            return new QueryPlan(QueryPlanKind.NotReady, Message: "Unable to query workflow due to Workflow Task in failed state.");
        }
        if (completedAnyTurn && (direct || !running || turn is null))
        {
            return new QueryPlan(QueryPlanKind.Direct, new QueryTarget(flow, info.TaskQueue)
            {
                StickyQueue = m.IsSticky ? m.StickyTaskQueue : null,
                StickyTimeout = m.StickyScheduleToStart,
                WorkflowType = info.WorkflowType,
                PreviousStartedEventId = info.LastCompletedTurnStartedId,
            });
        }
        ThrowIfLost(); // bırakılmış cell'de kayıt açılmasın (çağıran onu hiç almaz, tek yer dolu kalırdı)
        var buffered = _queries.TryAdd(flow, query, _options.MaxBufferedQueries);
        return buffered is null ? new QueryPlan(QueryPlanKind.BufferFull) : new QueryPlan(QueryPlanKind.Buffered, Buffered: buffered);
    }

    /// <summary>
    /// Query görevi için run'ın bütün history'si (görev bir poller'a verilirken okunur; Temporal: matching'in
    /// GetMutableState ve history okuması). Run yoksa null.
    /// </summary>
    public async ValueTask<QueryHistory?> ReadQueryHistoryAsync(FlowRef flow, CancellationToken ct)
    {
        var position = await ReadAsync(flow, m => (Type: m.Info.WorkflowType, Previous: m.Info.LastCompletedTurnStartedId,
            Location: JournalLocation.Of(m.Info), Next: m.NextEventId), ct);
        if (position.Next == 0)
        {
            return null;
        }
        var events = await JournalReader.ReadAsync(_journal, _cell.Cell, position.Location!, 1, position.Next, ct);
        return new QueryHistory(position.Type, position.Previous, events);
    }

    /// <summary>Flow'un bekletilmiş query'leri (kimlik → query); yoksa null. Turn'e eklenecekler: <see cref="CargoOf"/>.</summary>
    public IReadOnlyDictionary<string, WorkflowQuery>? BufferedQueries(FlowRef flow) => _queries.Pending(flow);

    /// <summary>Sonucu beklenen (ya da beklenmekten vazgeçilen) query'nin kaydını siler.</summary>
    public void RemoveQuery(BufferedQuery query)
    {
        ArgumentNullException.ThrowIfNull(query);
        _queries.Remove(query);
    }

    /// <summary>
    /// Motor bırakılıyor (cell başka düğüme geçti ya da düğüm kapanıyor): bekletilmiş query'ler
    /// <see cref="BufferedQueryState.Cleared"/> ile biter, yenileri hemen öyle döner.
    /// </summary>
    public void ReleaseQueries() => _queries.Clear();

    /// <summary>Flow ID'sinin güncel çalıştırması (yoksa null).</summary>
    public ValueTask<CurrentRun?> GetCurrentAsync(RealmId realm, string flowId, CancellationToken ct) =>
        _flows.GetCurrentAsync(_cell.Cell, realm, flowId, ct);

    /// <summary>Flow ID'sinin güncel çalıştırmasına işlem uygular (signal gibi run ID'siz istekler).</summary>
    /// <remarks>
    /// Okunan current ile yazı arasında run kapanıp ardılı doğabilir (continue-as-new): sonuç <see cref="FlowCallStatus.Closed"/>
    /// ve current değişmişse işlem yeni run'a yeniden uygulanır (sınırlı sayıda).
    /// </remarks>
    public async ValueTask<FlowCallResult> UpdateCurrentAsync(RealmId realm, string flowId, Func<FlowMachine, DateTimeOffset, FlowOpResult> operation, CancellationToken ct)
    {
        FlowCallResult result = new(FlowCallStatus.NotFound);
        Guid? tried = null;
        for (int attempt = 0; attempt <= _options.MaxConditionRetries; attempt++)
        {
            var current = await _flows.GetCurrentAsync(_cell.Cell, realm, flowId, ct);
            if (current is null || current.RunId == tried)
            {
                return result; // yok ya da current değişmedi: sonuç kesin
            }
            tried = current.RunId;
            result = await UpdateAsync(new FlowRef(realm, flowId, current.RunId), operation, ct);
            if (result.Status != FlowCallStatus.Closed)
            {
                return result;
            }
        }
        return result;
    }

    /// <summary>Okuma: işlem bellekteki durumu değiştirmemeli (ör. turn için yanıt hazırlama).</summary>
    private void ThrowIfLost()
    {
        if (!_cell.IsOwned)
        {
            throw new CellLostException(_cell.Cell);
        }
    }

    /// <summary>
    /// Çalıştırmanın durumundan bir değer okur (yazmaz). Cell bırakıldıysa <see cref="CellLostException"/>: okuma
    /// yeni sahipten yapılmalı.
    /// </summary>
    public ValueTask<T?> ReadAsync<T>(FlowRef flow, Func<FlowMachine, T> read, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(read);
        return ReadAsync(flow, (machine, _) => read(machine), ct);
    }

    /// <summary>
    /// <see cref="ReadAsync{T}(FlowRef, Func{FlowMachine, T}, CancellationToken)"/> gibi; okuyucu run'ın kalıcı durum
    /// sürümünü de alır (her commit edilen yazıda artar; görünürlük kaydının sırası için).
    /// </summary>
    public async ValueTask<T?> ReadAsync<T>(FlowRef flow, Func<FlowMachine, long, T> read, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(read);
        var entry = Acquire(flow);
        try
        {
            await entry.Lock.WaitAsync(ct);
            try
            {
                // Bırakılmış bir cell'in önbelleği bayattır (yeni sahip yazıyor olabilir): okuma reddedilir.
                ThrowIfLost();
                if (_cell.IsRealmClosed(flow.Realm))
                {
                    entry.Forget(); // silinen namespace: kayıtları siliniyor olabilir
                    return default;
                }
                if (entry.Machine is null && !await LoadAsync(entry, flow, ct))
                {
                    ThrowIfLost();
                    return default;
                }
                var value = read(entry.Machine!, entry.StateVersion);
                ThrowIfLost();
                return value;
            }
            finally
            {
                entry.Lock.Release();
            }
        }
        finally
        {
            Release(flow, entry);
        }
    }

    // ------------------------------------------------------------------ yazma

    private enum WriteResult : byte
    {
        Committed,
        Retry,
        CellLost,
        LimitExceeded,
        RealmClosed,
    }

    /// <summary>
    /// Çağıran, herhangi bir istisnada önbelleği atar. <paramref name="next"/>: aynı yazıda doğan ardıl run; journal'ı
    /// kendi ağacına yazılır, kaydı ve task'ları flow yazısıyla aynı transaction'dadır, current ona taşınır.
    /// </summary>
    private async ValueTask<WriteResult> WriteAsync(Entry entry, FlowMachine machine, FlowChanges changes, FlowMachine? next, FlowUpdateMode mode,
        CancellationToken ct)
    {
        var nextChanges = next?.TakeChanges();
        IReadOnlyList<JournalNodeBatch>? nextNodes = nextChanges is null ? [] : FlowCodec.SplitEvents(nextChanges.Events, _options.MaxEventBatchBytes);
        if (FlowCodec.SplitEvents(changes.Events, _options.MaxEventBatchBytes) is not { } nodes || nextNodes is null)
        {
            entry.Forget();
            return WriteResult.LimitExceeded;
        }
        IReadOnlyList<PendingTask> nextTasks = nextChanges?.Tasks ?? [];
        int ids = nodes.Count + nextNodes.Count + changes.Tasks.Count + nextTasks.Count;
        var earliest = FlowCodec.EarliestAlarm(changes.Tasks.Concat(nextTasks));
        var ticket = await _cell.BeginWriteAsync(Math.Max(1, ids), earliest, ct);
        if (ticket is not { } t)
        {
            entry.Forget();
            return WriteResult.CellLost;
        }
        if (_cell.IsRealmClosed(entry.Flow.Realm)) // biletten sonra: kapanıştan önce başlamış yazılar bitti
        {
            await _cell.CompleteWriteAsync(t, outcomeKnown: true);
            AfterWrite?.Invoke(); // bilet okuma sınırını tutuyordu
            entry.Forget();
            return WriteResult.RealmClosed;
        }

        FlowWriteOutcome outcome;
        bool outcomeKnown = true;
        long written = 0;
        IReadOnlyList<QueuedTask> queued = [], nextQueued = [];
        try
        {
            using var write = new CancellationTokenSource(_options.WriteTimeout, _options.Time);
            // Mutation ve ardıl snapshot'tan önce: zincir ucu (FlowInfo) ilerler.
            var journal = new List<JournalAppend>(nodes.Count + nextNodes.Count);
            AddJournalAppends(journal, machine, nodes, t);
            if (next is not null)
            {
                AddJournalAppends(journal, next, nextNodes, t, firstNode: nodes.Count);
            }
            long firstTask = t.Start + nodes.Count + nextNodes.Count;
            queued = FlowCodec.AssignKeys(changes.Tasks, t, firstTask);
            var mutation = FlowCodec.ToMutation(machine, changes, entry.StateVersion, queued);
            written = FlowCodec.PartBytes(mutation);
            if (next is not null)
            {
                nextQueued = FlowCodec.AssignKeys(nextTasks, t, firstTask + changes.Tasks.Count);
            }
            var nextSnapshot = next is null ? null : FlowCodec.ToSnapshot(next, nextQueued);
            try
            {
                var update = new UpdateFlowRequest(_cell.Cell, t.Epoch, mode, mutation, nextSnapshot)
                {
                    NewRunBase = next?.ResetBaseRunId is { } resetBase ? entry.Flow with { RunId = resetBase } : null,
                    Journal = journal,
                };
                outcome = await _flows.UpdateAsync(update, write.Token);
            }
            catch (Exception ex) when (ex is not (StateTooLargeException or JournalConflictException))
            {
                outcomeKnown = false; // sözleşme dışı bir hata da belirsiz sayılır (kural 1 delinmesin)
                throw;
            }
        }
        catch (StateTooLargeException)
        {
            entry.Forget();
            return WriteResult.LimitExceeded;
        }
        finally
        {
            await _cell.CompleteWriteAsync(t, outcomeKnown);
            _cell.NoteQueued(queued);
            _cell.NoteQueued(nextQueued);
            AfterWrite?.Invoke();
        }

        switch (outcome)
        {
            case FlowWriteOutcome.Committed:
                entry.StateVersion++;
                entry.Resize(written);
                return WriteResult.Committed;
            case FlowWriteOutcome.LeaseLost when !_cell.IsFencedByOwnRenewal(t):
                entry.Forget();
                return await _cell.MarkLostAsync(t) ? WriteResult.CellLost : WriteResult.Retry;
            default:
                return WriteResult.Retry;
        }
    }

    /// <summary>
    /// Yazının journal düğümlerini sırayla hazırlar (her biri biletten kendi txn'ini alır ve bir öncekine bağlanır) ve flow
    /// bilgisindeki zincir ucunu ilerletir. Düğümler flow yazısıyla aynı transaction'da gider (<see cref="CreateFlowRequest.Journal"/>,
    /// <see cref="UpdateFlowRequest.Journal"/>): yazı başına tek commit, başarısız yazı sahipsiz düğüm bırakmaz.
    /// </summary>
    private void AddJournalAppends(List<JournalAppend> into, FlowMachine machine, IReadOnlyList<JournalNodeBatch> nodes, WriteTicket ticket, int firstNode = 0)
    {
        if (nodes.Count == 0)
        {
            return;
        }
        var info = machine.Info;
        var tree = new Guid(info.JournalTreeId.Span);
        var branch = new Guid(info.JournalBranchId.Span);
        for (int i = 0; i < nodes.Count; i++)
        {
            long txn = FlowCodec.TxnIdOf(ticket, firstNode + i);
            into.Add(new JournalAppend(_cell.Cell, tree, branch, nodes[i].NodeId, txn, info.LastJournalTxnId, info.LastWriteVersion, nodes[i].Events));
            info.LastJournalNodeId = nodes[i].NodeId;
            info.LastJournalTxnId = txn;
        }
    }

    private static FlowCallStatus Map(FlowOpResult result) => result switch
    {
        FlowOpResult.Ok => FlowCallStatus.Ok,
        FlowOpResult.Stale => FlowCallStatus.Stale,
        FlowOpResult.Closed => FlowCallStatus.Closed,
        FlowOpResult.Rejected => FlowCallStatus.Rejected,
        FlowOpResult.LimitExceeded => FlowCallStatus.LimitExceeded,
        FlowOpResult.Paused => FlowCallStatus.Paused,
        _ => FlowCallStatus.Invalid,
    };

    // ------------------------------------------------------------------ run silme

    /// <summary>
    /// Kapanmış run'ı kalıcı olarak siler (saklama süresi ya da DeleteWorkflowExecution; Temporal: DeleteExecutionTask).
    /// Aynı yazıda görünürlük kaydının silinmesi (catalog) ve journal ağacının temizliği (hemen ateşlenen alarm) kuyruğa
    /// girer: ağaç büyük olabilir, parça parça ve kullanılmıyorsa silinir. Çalışan run silinmez; kapanış işleri (ebeveyne
    /// bildirim, child'lara kapanış politikası, tamamlanma geri çağrıları) bitmediyse <see cref="FlowDeleteStatus.Busy"/>. <paramref name="requested"/>
    /// değilse (saklama süresi) süre yeniden hesaplanır; dolmadıysa <see cref="FlowDeleteStatus.NotDue"/> ve zamanı.
    /// </summary>
    public async ValueTask<FlowDeleteResult> DeleteRunAsync(FlowRef flow, bool requested, CancellationToken ct)
    {
        var entry = Acquire(flow);
        try
        {
            await entry.Lock.WaitAsync(ct);
            try
            {
                for (int attempt = 0; attempt <= _options.MaxConditionRetries; attempt++)
                {
                    if (_cell.IsRealmClosed(flow.Realm))
                    {
                        entry.Forget();
                        return new FlowDeleteResult(FlowDeleteStatus.NotFound);
                    }
                    if (entry.Machine is null && !await LoadAsync(entry, flow, ct))
                    {
                        return new FlowDeleteResult(FlowDeleteStatus.NotFound);
                    }
                    var machine = entry.Machine!;
                    if (machine.IsRunning)
                    {
                        return new FlowDeleteResult(FlowDeleteStatus.Running);
                    }
                    // Kapanış işi ya da türü tanınmayan (daha yeni bir düğümün) bekleyen bağlantı varsa run silinmez.
                    if (machine.HasPendingCallbacks || machine.Links.Values.Any(l => l.Kind == Protocol.Persistence.LinkKind.Close || !Queues.FlowRelayHandler.IsKnownKind(l.Kind)))
                    {
                        return new FlowDeleteResult(FlowDeleteStatus.Busy);
                    }
                    var now = _options.Time.GetUtcNow();
                    if (!requested && !machine.Info.DeletionRequested && _options.MachineLimits.Retention is { } retentionOf)
                    {
                        // Kapanışta süre bilinmiyor olabilirdi (liste yüklenmemişti): şimdi bilinenle denetle.
                        var due = retentionOf(flow.Realm) is { } retention
                            ? (machine.Info.CloseTime?.ToDateTimeOffset() ?? now) + retention + FlowMachine.RetentionJitterOf(machine.Info.RunId, retention)
                            : now + FlowMachine.UnknownRetentionRecheck;
                        if (due > now)
                        {
                            return new FlowDeleteResult(FlowDeleteStatus.NotDue, due);
                        }
                    }
                    PendingTask[] tasks =
                    [
                        new(Queues.CellQueueKind.Catalog, default, new Protocol.Persistence.CatalogRecord
                        {
                            RealmId = machine.Info.RealmId,
                            FlowId = machine.Info.FlowId,
                            RunId = machine.Info.RunId,
                            Deleted = true,
                        }),
                        new(Queues.CellQueueKind.Alarm, now, new Protocol.Persistence.AlarmRecord
                        {
                            RealmId = machine.Info.RealmId,
                            FlowId = machine.Info.FlowId,
                            RunId = machine.Info.RunId,
                            JournalCleanup = new Protocol.Persistence.JournalCleanup { TreeId = machine.Info.JournalTreeId },
                        }),
                    ];
                    var ticket = await _cell.BeginWriteAsync(tasks.Length, now, ct);
                    if (ticket is not { } t)
                    {
                        entry.Forget();
                        return new FlowDeleteResult(FlowDeleteStatus.CellLost);
                    }
                    if (_cell.IsRealmClosed(flow.Realm))
                    {
                        await _cell.CompleteWriteAsync(t, outcomeKnown: true);
                        AfterWrite?.Invoke(); // bilet okuma sınırını tutuyordu
                        entry.Forget();
                        return new FlowDeleteResult(FlowDeleteStatus.NotFound);
                    }
                    FlowWriteOutcome outcome;
                    bool outcomeKnown = false;
                    IReadOnlyList<QueuedTask> queued = [];
                    try
                    {
                        using var write = new CancellationTokenSource(_options.WriteTimeout, _options.Time);
                        queued = FlowCodec.AssignKeys(tasks, t, t.Start);
                        outcome = await _flows.DeleteRunAsync(new DeleteRunRequest(_cell.Cell, t.Epoch, flow, entry.StateVersion, queued), write.Token);
                        outcomeKnown = true;
                    }
                    catch
                    {
                        entry.Forget();
                        throw;
                    }
                    finally
                    {
                        await _cell.CompleteWriteAsync(t, outcomeKnown);
                        _cell.NoteQueued(queued);
                        AfterWrite?.Invoke();
                    }
                    switch (outcome)
                    {
                        case FlowWriteOutcome.Committed:
                            entry.Forget();
                            _queries.Clear(flow);
                            _updates.Clear(flow);
                            NotifyClosed(flow);
                            NotifyChanged(flow);
                            return new FlowDeleteResult(FlowDeleteStatus.Deleted);
                        case FlowWriteOutcome.LeaseLost when !_cell.IsFencedByOwnRenewal(t):
                            entry.Forget();
                            if (await _cell.MarkLostAsync(t))
                            {
                                return new FlowDeleteResult(FlowDeleteStatus.CellLost);
                            }
                            continue;
                        default:
                            entry.Forget(); // bayat önbellek: yeniden yükle, tekrar dene
                            continue;
                    }
                }
                return new FlowDeleteResult(FlowDeleteStatus.Busy);
            }
            finally
            {
                entry.Lock.Release();
            }
        }
        finally
        {
            Release(flow, entry);
        }
    }

    /// <summary>
    /// Task queue'nun sahibine ulaşılamayan dağıtımı alarmla erteler (<see cref="Queues.DispatchProcessor"/>'ın erteleyicisi).
    /// true: ertelendi ya da artık gerekmiyor; false: cell kaybedildi. Yazı çakışırsa ya da geçici bir sınıra takılırsa atar
    /// (aralık yeniden işlenir).
    /// </summary>
    public async ValueTask<bool> DeferDispatchAsync(Protocol.Persistence.DispatchRecord record, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(record);
        if (record.WorkCase == Protocol.Persistence.DispatchRecord.WorkOneofCase.None)
        {
            // Bu sürümün tanımadığı tür: makine "beklenmiyor" sayıp düşürürdü. Flow'a dokunmadan DispatchRetry alarmıyla
            // (içerik ve bilinmeyen alanlar korunur) ertelenir; yeni sürümlü düğüm o alarmı tanır ve işi dağıtır.
            return await Queues.FlowAlarmHandler.PostponeAsync(this, new Protocol.Persistence.AlarmRecord
            {
                RealmId = record.RealmId,
                FlowId = record.FlowId,
                RunId = record.RunId,
                DispatchRetry = new Protocol.Persistence.DispatchRetry { Record = record },
            }, ct);
        }
        var result = await UpdateAsync(Lanes.FlowTaskStarter.FlowOf(record), (m, now) => m.DeferDispatch(record, now), ct);
        return result.Status switch
        {
            FlowCallStatus.Ok or FlowCallStatus.Stale or FlowCallStatus.Closed or FlowCallStatus.NotFound or FlowCallStatus.Invalid => true,
            FlowCallStatus.CellLost => false,
            _ => throw new InvalidOperationException($"Dispatch to {record.TaskQueue} could not be deferred: {result.Status}."),
        };
    }

    /// <summary>
    /// Silinen run'ın journal ağacını, cell'de onu kullanan başka run (reset) yoksa işi sınırlı transaction'larla siler.
    /// </summary>
    public async ValueTask PurgeJournalTreeAsync(Guid tree, CancellationToken ct)
    {
        while (await PurgeJournalTreeStepAsync(tree, ct) > 0)
        {
        }
    }

    /// <summary>
    /// <see cref="PurgeJournalTreeAsync"/>'in tek transaction'lık adımı (en çok <see cref="PurgeBatchJournalNodes"/> düğüm);
    /// silinen düğüm sayısı. 0: ağaç bitti ya da başka run kullanıyor (sınırdan az silinmesi bitiş sayılmaz: eşzamanlı
    /// başka bir silici aynı ağacın satırlarını almış olabilir).
    /// </summary>
    public ValueTask<int> PurgeJournalTreeStepAsync(Guid tree, CancellationToken ct) =>
        _flows.DeleteJournalTreeAsync(_cell.Cell, tree, PurgeBatchJournalNodes, ct);

    /// <summary>
    /// Run'a bağlı olmayan bir alarmı şimdiye (ya da <paramref name="delay"/> sonraya) yazar: büyük journal ağacının
    /// silinmesinin devamı, bu sürümün tanımadığı alarmın ertelenmesi. Alarm kuyruğu sırası öbür alarmlara geçer, iş kalıcı
    /// kalır (kayıt bilinmeyen alanlarıyla yeniden yazılır). true: yazıldı; false: cell kaybedildi.
    /// </summary>
    public async ValueTask<bool> EnqueueAlarmAsync(Protocol.Persistence.AlarmRecord record, CancellationToken ct, TimeSpan delay = default)
    {
        ArgumentNullException.ThrowIfNull(record);
        for (int attempt = 0; attempt < 3; attempt++)
        {
            var fireAt = _options.Time.GetUtcNow() + delay;
            PendingTask[] tasks = [new(Queues.CellQueueKind.Alarm, fireAt, record)];
            var ticket = await _cell.BeginWriteAsync(tasks.Length, fireAt, ct);
            if (ticket is not { } t)
            {
                return false;
            }
            FlowWriteOutcome outcome;
            bool outcomeKnown = false;
            IReadOnlyList<QueuedTask> queued = [];
            try
            {
                using var write = new CancellationTokenSource(_options.WriteTimeout, _options.Time);
                queued = FlowCodec.AssignKeys(tasks, t, t.Start);
                outcome = await _flows.EnqueueAsync(_cell.Cell, t.Epoch, queued, write.Token);
                outcomeKnown = true;
            }
            finally
            {
                await _cell.CompleteWriteAsync(t, outcomeKnown);
                _cell.NoteQueued(queued);
                AfterWrite?.Invoke();
            }
            if (outcome == FlowWriteOutcome.Committed)
            {
                return true;
            }
            if (outcome == FlowWriteOutcome.LeaseLost && !_cell.IsFencedByOwnRenewal(t) && await _cell.MarkLostAsync(t))
            {
                return false;
            }
        }
        throw new InvalidOperationException("The alarm could not be written.");
    }

    /// <summary>
    /// Yetim journal ağaçlarını siler (Temporal: history scavenger): continue-as-new, retry ve cron ardılının ağacı flow
    /// yazısından önce yazılır; yazı düşerse ağacı hiçbir run kullanmaz. Yalnızca önceki epoch'larda yazılmış ağaçlar
    /// silinir (o yazılar artık commit edilemez). Silinen ağaç sayısını döner.
    /// </summary>
    public async ValueTask<int> ScavengeJournalAsync(CancellationToken ct)
    {
        long before = _cell.EpochFirstTaskId;
        Guid? after = null;
        int deleted = 0;
        do
        {
            var scan = await _flows.ScanOrphanJournalTreesAsync(_cell.Cell, after, before, ScavengeScanBatch, ct);
            foreach (var tree in scan.Orphans)
            {
                await PurgeJournalTreeAsync(tree, ct);
                deleted++;
            }
            after = scan.Next;
        }
        while (after is not null && _cell.IsOwned);
        return deleted;
    }

    /// <summary>Yetim ağaç taramasında bir sorgunun baktığı en çok ağaç.</summary>
    private const int ScavengeScanBatch = 200;

    // ------------------------------------------------------------------ namespace silme

    /// <summary>Bir transaction'da silinen en fazla run sayısı.</summary>
    public const int PurgeBatchRuns = 100;

    /// <summary>
    /// Bir transaction'da silinen en fazla journal düğümü: silme kira yenilemesini (cell satırı kilidi) uzun süre bekletmesin.
    /// </summary>
    public const int PurgeBatchJournalNodes = 1000;

    /// <summary>
    /// Realm'i bu cell'de kalıcı olarak kapatır (silinen namespace): uçuştaki yazılar biter, sonraki her yazı, başlatma
    /// ve okuma NotFound alır; önbellekteki run'lar, bekleyen query ve update'ler bırakılır. Cell kaybedildiyse false.
    /// </summary>
    public async ValueTask<bool> CloseRealmAsync(RealmId realm, CancellationToken ct)
    {
        if (!await _cell.CloseRealmAsync(realm, ct))
        {
            return false;
        }
        List<FlowRef> flows;
        lock (_entriesLock)
        {
            flows = [.. _entries.Keys.Where(f => f.Realm == realm)];
            foreach (var flow in flows)
            {
                if (_entries.TryGetValue(flow, out var entry) && entry.Users == 0)
                {
                    RemoveLocked(entry);
                }
            }
        }
        foreach (var flow in flows)
        {
            _queries.Clear(flow);
            _updates.Clear(flow);
        }
        return true;
    }

    /// <summary>
    /// Kapatılmış realm'in run'larını bu cell'den siler (durum, current, journal ağaçları), işi sınırlı
    /// (<see cref="PurgeBatchRuns"/>, <see cref="PurgeBatchJournalNodes"/>) transaction'larla. Hepsi silinince true; cell kaybedilirse false (yeni sahip baştan devam eder).
    /// </summary>
    public async ValueTask<bool> PurgeRealmAsync(RealmId realm, CancellationToken ct) =>
        await PurgeRealmStepAsync(realm, int.MaxValue, ct) == RealmPurge.Done;

    /// <summary>
    /// <see cref="PurgeRealmAsync"/>'in en çok <paramref name="maxBatches"/> transaction'lık bir adımı: temizleyici birçok
    /// namespace'i ve cell'i sırayla ilerletebilsin (büyük bir namespace diğerlerini saatlerce bekletmesin).
    /// </summary>
    public async ValueTask<RealmPurge> PurgeRealmStepAsync(RealmId realm, int maxBatches, CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(maxBatches, 1);
        if (!_cell.IsRealmClosed(realm))
        {
            throw new InvalidOperationException($"Realm {realm} must be closed in cell {_cell.Cell.Value} before it is purged.");
        }
        for (int batches = 0; ; batches++)
        {
            if (batches == maxBatches)
            {
                return RealmPurge.More;
            }
            var epoch = _cell.Epoch;
            if (!_cell.IsOwned)
            {
                return RealmPurge.Lost;
            }
            var (outcome, deleted) = await _flows.DeleteRealmRunsAsync(new DeleteRealmRunsRequest(_cell.Cell, epoch, realm, PurgeBatchRuns, PurgeBatchJournalNodes), ct);
            if (outcome == FlowWriteOutcome.LeaseLost)
            {
                if (await _cell.MarkLostAsync(epoch))
                {
                    return RealmPurge.Lost;
                }
                continue; // kendi kira yenilememiz araya girdi
            }
            if (deleted == 0)
            {
                return RealmPurge.Done;
            }
        }
    }

    // ------------------------------------------------------------------ önbellek

    private async ValueTask<bool> LoadAsync(Entry entry, FlowRef flow, CancellationToken ct)
    {
        var record = await _flows.GetAsync(_cell.Cell, flow, ct);
        if (record is null)
        {
            return false;
        }
        entry.Machine = FlowCodec.Load(record, _options.MachineLimits);
        entry.StateVersion = record.Snapshot.StateVersion;
        entry.Measure();
        return true;
    }

    /// <summary>Commit edilmiş yeni çalıştırmayı önbelleğe koyar; iptal edilemez (commit zaten oldu).</summary>
    private async ValueTask RememberAsync(FlowRef flow, FlowMachine machine, long stateVersion)
    {
        var entry = Acquire(flow);
        try
        {
            await entry.Lock.WaitAsync(CancellationToken.None);
            try
            {
                if (entry.Machine is null)
                {
                    entry.Machine = machine;
                    entry.StateVersion = stateVersion;
                    entry.Measure();
                }
            }
            finally
            {
                entry.Lock.Release();
            }
        }
        finally
        {
            Release(flow, entry);
        }
    }

    private Action<FlowRef, string>? _speculativeLost; // yalnızca sözlük kilidi altında atanır

    private Entry Acquire(FlowRef flow)
    {
        lock (_entriesLock)
        {
            if (!_entries.TryGetValue(flow, out var entry))
            {
                entry = new Entry(flow, _speculativeLost ??= SpeculativeLost); // tek delegate: kayıt başına ayrı nesne yok
                _entries[flow] = entry;
            }
            entry.Users++;
            return entry;
        }
    }

    private void Release(FlowRef flow, Entry entry)
    {
        lock (_entriesLock)
        {
            entry.Users--;
            entry.LastUsed = ++_useClock;
            // Boyut flow'un kilidi altında ölçüldü. Başka kullanıcı varsa o an ölçüyor olabilir: son bırakan günceller.
            if (entry.Users == 0)
            {
                _cachedBytes += entry.Bytes - entry.CountedBytes;
                entry.CountedBytes = entry.Bytes;
                if (entry.Machine is null)
                {
                    RemoveLocked(entry); // boş kayıt tutma
                }
            }
            if (_entries.Count > _options.MaxCachedFlows || _cachedBytes > _options.MaxCachedBytes)
            {
                EvictIdleLocked();
            }
        }
    }

    private void RemoveLocked(Entry entry)
    {
        _entries.Remove(entry.Flow);
        _cachedBytes -= entry.CountedBytes;
        entry.Dispose();
    }

    /// <summary>
    /// Kullanılmayan kayıtların bir kısmını atar (sınırın onda biri kadar yer açar): önce kapanmış run'lar, sonra en uzun
    /// süredir kullanılmayanlar. Sözlük sırasıyla atmak, boşalan yuvaları yeni girişler doldurduğu için en sıcak flow'ları
    /// atıp store'dan yeniden yükletiyordu. Sıralama sınırın onda biri kadar bırakmada bir kez yapılır. Bayt sınırı aşıldıysa
    /// aynı sırayla bayt için de onda bir yer açılır; en son kullanılan çalışan flow bayt için atılmaz (tek başına sınırdan
    /// büyük bir flow her işlemde yeniden yüklenmesin).
    /// </summary>
    private void EvictIdleLocked()
    {
        int target = _options.MaxCachedFlows - Math.Max(1, _options.MaxCachedFlows / 10);
        int excess = _entries.Count > _options.MaxCachedFlows ? _entries.Count - target : 0;
        long bytesTarget = _cachedBytes > _options.MaxCachedBytes ? _options.MaxCachedBytes - _options.MaxCachedBytes / 10 : long.MaxValue;
        // Sıra: önce kapanmışlar, sonra en uzun süredir kullanılmayan (çalışanlar en üst bitle arkaya düşer). Dizi havuzdan:
        // binlerce kayıtlık liste her atmada LOH'a düşüyordu. Kilit altında ve eşzamanlı (await yok).
        const long runningBit = 1L << 62;
        var idle = ArrayPool<(Entry Entry, long Order)>.Shared.Rent(_entries.Count);
        int count = 0, evicted = 0, evictedForBytes = 0;
        try
        {
            foreach (var value in _entries.Values)
            {
                if (value.Users == 0 && value.Machine?.HasSpeculativeTurn != true) // spekülatif turn yalnızca bellekte
                {
                    idle[count++] = (value, value.Machine?.IsRunning == true ? value.LastUsed | runningBit : value.LastUsed);
                }
            }
            idle.AsSpan(0, count).Sort(static (a, b) => a.Order.CompareTo(b.Order));
            for (int i = 0; i < count && (i < excess || _cachedBytes > bytesTarget); i++)
            {
                var removed = idle[i].Entry;
                bool forBytes = i >= excess;
                if (forBytes && removed.LastUsed == _useClock && removed.Machine is { IsRunning: true })
                {
                    break; // sıranın sonu: geriye yalnızca bu kaldı
                }
                if (removed.Machine is { IsRunning: false })
                {
                    _closedRuns.Add(removed.Flow.RunId); // kapanmış: bayat alarmları yüklemeden düşsün (FireAlarmAsync)
                }
                RemoveLocked(removed);
                evicted++;
                evictedForBytes += forBytes ? 1 : 0;
            }
        }
        finally
        {
            idle.AsSpan(0, count).Clear(); // havuz atılan flow'ları bellekte tutmasın
            ArrayPool<(Entry Entry, long Order)>.Shared.Return(idle);
        }
        _options.Counters.FlowCacheEvicted(evicted, evictedForBytes);
    }

    /// <summary>Kullanıcısı (<see cref="Users"/>) kalmayınca sözlükten çıkarılır ve atılır; bekleyen yoktur.</summary>
    private sealed class Entry(FlowRef flow, Action<FlowRef, string> speculativeLost) : IDisposable
    {
        public FlowRef Flow => flow;
        public SemaphoreSlim Lock { get; } = new(1, 1);
        public FlowMachine? Machine { get; set; }
        public long StateVersion { get; set; }

        /// <summary>Yalnızca sözlük kilidi altında değişir.</summary>
        public int Users { get; set; }

        /// <summary>Son bırakılışın sırası (önbellekten atma sırası); yalnızca sözlük kilidi altında değişir.</summary>
        public long LastUsed { get; set; }

        /// <summary>Makinenin tahmini boyutu; flow'un kilidi altında ölçülür.</summary>
        public long Bytes { get; private set; }

        /// <summary><see cref="Bytes"/>'ın toplama girmiş hâli; yalnızca sözlük kilidi altında değişir.</summary>
        public long CountedBytes { get; set; }

        private int _writesSinceMeasure;

        /// <summary>Boyutu bütün parçaları gezerek ölçer.</summary>
        public void Measure()
        {
            Bytes = Machine!.EstimateRetainedBytes();
            _writesSinceMeasure = 0;
        }

        /// <summary>
        /// Yazıdan sonra boyutu günceller. Binlerce parçalı flow'da her yazıda hepsini gezmemek için tam ölçüm parça sayısıyla
        /// orantılı seyrektir (<see cref="PartsPerWrite"/>); arada yazılan parçalar eklenir, silinenler düşülmez (tahmin yukarı sapar).
        /// </summary>
        public void Resize(long written)
        {
            if (++_writesSinceMeasure * (long)PartsPerWrite >= Machine!.PartCount)
            {
                Measure();
            }
            else
            {
                Bytes += written;
            }
        }

        private const int PartsPerWrite = 64;

        /// <summary>İşlem başlarken makinede spekülatif turn vardı; işlem yazılamadan biterse turn kaybolur.</summary>
        public bool SpeculativeAtRisk { get; set; }

        public void Forget()
        {
            if (Machine?.HasSpeculativeTurn == true || SpeculativeAtRisk)
            {
                speculativeLost(flow, Machine?.Info.RealmName ?? "");
            }
            SpeculativeAtRisk = false;
            Machine = null;
            StateVersion = 0;
            Bytes = 0;
        }

        public void Dispose() => Lock.Dispose();
    }
}

/// <summary><see cref="FlowEngine.WatchClose"/>'un döndürdüğü izleyici; bırakılınca paylaşılan sinyalin kullanıcısı azalır.</summary>
public sealed class FlowCloseWatch : IDisposable
{
    private readonly FlowEngine _engine;
    private readonly FlowRef _flow;
    private readonly FlowEngine.CloseSignal _signal;
    private int _disposed;

    internal FlowCloseWatch(FlowEngine engine, FlowRef flow, FlowEngine.CloseSignal signal)
    {
        _engine = engine;
        _flow = flow;
        _signal = signal;
    }

    /// <summary>Run kapanınca ya da silinince (<see cref="FlowEngine.WatchChange"/>: bir sonraki commit'te) tamamlanır.</summary>
    public Task Closed => _signal.Done.Task;

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            _engine.ReleaseCloseWatch(_flow, _signal);
        }
    }
}

/// <summary>Cell bu düğümde artık devralınmış değil; işlem yeni sahibinde yapılmalı (istemci yeniden dener).</summary>
public sealed class CellLostException(CellId cell) : Exception($"Cell {cell.Value} is no longer owned by this node.")
{
    public CellId Cell { get; } = cell;
}

/// <summary>
/// Bir history sayfası: olaylar, sonraki sayfanın başlangıcı (son sayfada null) ve sonraki okumanın bağlanacağı txn
/// (ileri: bu sayfanın son düğümü; tersten: bu sayfanın ilk düğümünün öncesi).
/// </summary>
public sealed record HistoryPage(IReadOnlyList<HistoryEvent> Events, long? Next, long? NextTxn = null)
{
    /// <summary>İleri okumada sayfadan sonraki ilk olay (son sayfada da; yeni olayları beklemek için).</summary>
    public long Resume { get; init; }

    /// <summary><see cref="Resume"/>'dan okumanın bağlanacağı txn.</summary>
    public long ResumeTxn { get; init; }
}

/// <summary>History sayfasının başlangıcı geçersiz: bir journal düğümünün başı değil ya da history'nin dışında.</summary>
public sealed class HistoryPageStartException(long eventId) : Exception($"History page cannot start at event {eventId}.")
{
    public long EventId { get; } = eventId;
}
