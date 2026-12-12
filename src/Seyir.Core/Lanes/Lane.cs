using Seyir.Core.Flows;
using Seyir.Core.Ports;
using Seyir.Core.Rules;
using Seyir.Protocol.Node;
using Seyir.Protocol.Persistence;
using Temporalio.Api.Query.V1;

namespace Seyir.Core.Lanes;

/// <summary>Bir poll isteği (Temporal: PollWorkflowTaskQueueRequest / PollActivityTaskQueueRequest'in eşleşme kısmı).</summary>
/// <param name="RequestId">Sunucunun poll başına ürettiği kimlik; aynı poll'un yeniden denemesi idempotenttir.</param>
/// <param name="Deadline">
/// Poll'un yanıt vermesi gereken son an (UTC; <c>default</c>: sınır yok). Başka düğümde başlatma bu süreyi aşmamalı:
/// aşarsa iş sahibinde başlar ama poller gitmiştir, iş zaman aşımına kadar kimseye verilmez.
/// </param>
public sealed record PollRequest(string Identity, string RequestId, DateTime Deadline = default)
{
    /// <summary>Worker'ın bildirdiği en yüksek iş hızı (Temporal: TaskQueueMetadata.MaxTasksPerSecond; 0: bildirilmedi).</summary>
    public double RatePerSecond { get; init; }

    /// <summary>Kalan süre; sınır yoksa null.</summary>
    public TimeSpan? Remaining => Deadline == default ? null : Deadline - DateTime.UtcNow;
}

/// <summary>Bir runner'a verilen ve motorda başlatılmış iş (yanıt hazırlamak için gereken her şey).</summary>
public abstract record StartedTask(FlowRef Flow)
{
    /// <summary>
    /// Worker'a poller sayısı önerisi (Temporal: PollerScalingDecision.poll_request_delta_suggestion): +1 artır, -1 azalt,
    /// 0 öneri yok. Lane poll yanıtında doldurur; SDK yalnızca poller ölçekleme açıksa dikkate alır.
    /// </summary>
    public int ScalingDelta { get; init; }
}

/// <summary>
/// Dispatch kaydını motorda başlatır (turn için RecordTurnStarted, step için RecordStepStarted). Eşleşme, işi
/// runner'a vermeden ÖNCE başlatır: böylece verilen her iş motorda kayıtlıdır (Temporal: matching içinden
/// RecordWorkflowTaskStarted). null: iş bayat (zaten başladı, bitti ya da flow kapandı); atılır.
/// Aynı kayıt aynı <see cref="PollRequest"/> ile yeniden denenirse idempotent olmalıdır.
/// </summary>
public interface ITaskStarter
{
    ValueTask<StartedTask?> TryStartAsync(DispatchRecord record, PollRequest poll, CancellationToken ct);
}

/// <summary>
/// Query'yi alacak poller yok ve task queue'da yakın zamanda poll görülmedi (Temporal: errNoRecentPoller,
/// FailedPrecondition "no poller seen for task queue recently, worker may be down").
/// </summary>
public sealed class NoRecentPollerException(string message) : Exception(message);

/// <summary>Lane'de cevap bekleyen query sınırı dolu (<see cref="LaneOptions.MaxPendingQueries"/>).</summary>
public sealed class QueryLimitExceededException(string message) : Exception(message);

/// <summary>Query görevi poller'a hazırlanamadı (ör. history okunamadı); çağıran yeniden denemeli.</summary>
public sealed class QueryTaskFailedException(string message, Exception? inner = null) : Exception(message, inner);

/// <summary>Lane'in sahipliği kaybedildi (başka bir düğüm devraldı); bellekteki durum sıfırlandı.</summary>
public sealed class LaneLostException(string message) : Exception(message);

/// <summary>Sticky lane işi almıyor (yok ya da yakın zamanda poll görmedi): iş normal kuyruğa verilmeli.</summary>
public sealed class StickyUnavailableException(string message) : Exception(message);

/// <summary>
/// Lane'in sahibi şu an bilinmiyor ya da ulaşılamıyor (üyelik yakınsıyor, sahip düğüm kapandı). Geçicidir: dispatch
/// kaydı kuyrukta kalır ve yeniden denenir, park edilmez.
/// </summary>
public class LaneUnavailableException(string message, Exception? inner = null) : Exception(message, inner);

/// <summary>
/// Lane'in sahibi var ama backlog yazarı dolu (Temporal: ResourceExhausted). Sahibe ulaşılamaması değildir: dispatch yalnızca
/// bu işi kısa süre erteler, task queue'yu bekleme süresine almaz.
/// </summary>
public sealed class LaneBusyException(string message, Exception? inner = null) : LaneUnavailableException(message, inner);

public sealed record LaneOptions
{
    /// <summary>Bellekte tutulan en fazla backlog işi; fazlası yalnızca store'da durur ve sırası gelince okunur.</summary>
    public int MaxInMemoryBacklog { get; init; } = 1_000;

    /// <summary>Store'dan tek seferde okunan backlog işi.</summary>
    public int BacklogReadBatch { get; init; } = 100;

    /// <summary>
    /// Workflow kuralları (Hold): uyan workflow'ların işleri poller'lara verilmez, lane'de park edilir (store'da kalır,
    /// bellekte tutulmaz, her poll'da yeniden taranmaz) ve kural kalkınca yeniden okunur. Yoksa kural uygulanmaz.
    /// </summary>
    public WorkflowRuleBook? Rules { get; init; }

    /// <summary>Başlatma belirsiz sonuçla hata verirse aynı poll kimliğiyle yeniden deneme sayısı.</summary>
    public int StartAttempts { get; init; } = 2;

    /// <summary>
    /// Lane'in tek bir store yazısının (toplu ekleme ya da toplu silme; <c>Lane._io</c> beklemesi dahil, yazılmayı bekleyen
    /// işler kuyruğundaki bekleme hariç) süre sınırı; çağıranın iptaline bağlı değildir.
    /// </summary>
    public TimeSpan StoreWriteTimeout { get; init; } = TimeSpan.FromSeconds(10);

    /// <summary>
    /// Yazılmayı bekleyen en çok backlog işi (Temporal: matching'in task writer kanalı, toplu yazının 2,5 katı). Doluyken gelen
    /// iş reddedilir (<see cref="LaneBusyException"/>): dispatch yalnızca o işi kısa bir geri çekilmeyle erteler, store
    /// yetişemezken bellek büyümez ve kuyruğun sonundaki iş birkaç yazıdan fazla beklemez.
    /// </summary>
    public int MaxPendingAppends { get; init; } = 250;

    /// <summary>
    /// Silici, bir yazıdan az iş biriktiyse yazmadan önce bu kadar bekler (Temporal: task GC'si ack'leri biriktirir): her
    /// teslim için ayrı bir küçük transaction yerine birkaçı birlikte silinir.
    /// </summary>
    public TimeSpan DeleteCoalesceDelay { get; init; } = TimeSpan.FromMilliseconds(50);

    /// <summary>Tek store yazısında backlog'a eklenen en çok iş (aynı anda gelen işler birlikte yazılır).</summary>
    public int MaxAppendBatch { get; init; } = 100;

    /// <summary>Tek store yazısında silinen en çok teslim edilmiş iş.</summary>
    public int MaxDeleteBatch { get; init; } = 500;

    /// <summary>Kabul edilen en uzun long poll.</summary>
    public TimeSpan MaxPollTimeout { get; init; } = TimeSpan.FromMinutes(5);

    /// <summary>Lane'de cevap bekleyen en fazla query; fazlası <see cref="QueryLimitExceededException"/>.</summary>
    public int MaxPendingQueries { get; init; } = 1_000;

    /// <summary>
    /// Query, çağıranın süresinin bitmesine bir saniye kala hâlâ bir poller'a verilmediyse ve bu süre içinde lane'de
    /// poll görülmediyse <see cref="NoRecentPollerException"/> ile biter (Temporal: matching.queryPollerUnavailableWindow).
    /// </summary>
    public TimeSpan QueryPollerUnavailableWindow { get; init; } = TimeSpan.FromSeconds(20);

    /// <summary>Poll eden worker'ın gözlemde görünme süresi (Temporal: matching.pollerHistoryTTL).</summary>
    public TimeSpan PollerHistoryTtl { get; init; } = TimeSpan.FromMinutes(5);

    /// <summary>Lane başına hatırlanan en çok worker kimliği; dolunca en eskisi unutulur.</summary>
    public int MaxPollerHistory { get; init; } = 1_000;

    /// <summary>
    /// Poll yanıtlarına poller ölçekleme kararı eklenir mi (Temporal: PollerScalingDecision). SDK'nın poller ölçeklemesi
    /// (PollerBehavior.Autoscaling) bu önerilerle poller ekler ya da azaltır; kapalıysa yanıtlar öneri taşımaz.
    /// </summary>
    public bool PollerScaling { get; init; } = true;

    /// <summary>
    /// Fairness (Temporal: <c>matching.enableFairness</c>, varsayılan kapalı): aynı öncelik seviyesinde işler fairness
    /// anahtarları arasında ağırlıklarıyla orantılı paylaştırılır (stride scheduling). Kapalıyken seviye içi sıra geliş sırasıdır.
    /// </summary>
    public bool Fairness { get; init; }

    /// <summary>
    /// Fairness'ta seviye başına bellekte izlenen en fazla anahtar. Dolunca sırası geçmiş anahtarlar unutulur; yine dolu
    /// kalırsa bütün sayaç sıfırlanır ve bilinmeyen anahtarlar o ana kadar verilen en büyük pass'ten başlar (sıra bozulmaz,
    /// yalnızca adalet azalır).
    /// </summary>
    public int MaxFairnessKeys { get; init; } = 10_000;

    /// <summary>
    /// Öncelik ve fairness sıralaması açık mı (küme biçim düzeyi <c>RecordFormats.LanePriority</c>; null: açık). Kapalıyken
    /// her iş varsayılan seviyeye pass 0 ile yazılır: kademeli yükseltmede eski sürüm düğümler işleri eski biçimde görür.
    /// </summary>
    public Func<bool>? PriorityEnabled { get; init; }

    /// <summary>
    /// Backlog'dan verilen iş lane'e girdiğinden beri en az bu kadar beklemişse poller artırma önerilir (Temporal:
    /// matching.pollerScalingMinimumBacklog, backlog yaşı).
    /// </summary>
    public TimeSpan PollerScalingTaskAge { get; init; } = TimeSpan.FromMilliseconds(200);

    /// <summary>
    /// Senkron eşleşen bir iş için poll en az bu kadar beklemişse (poller'lar boşta) poller azaltma önerilir (Temporal:
    /// matching.pollerScalingWaitTime).
    /// </summary>
    public TimeSpan PollerScalingWaitTime { get; init; } = TimeSpan.FromSeconds(1);

    /// <summary>
    /// Lane'in saniyede verdiği en çok artırma kararı, poll eden worker başına (Temporal: matching.pollerScalingDecisionsPerSecond):
    /// poller sayısı birden fırlamasın.
    /// </summary>
    public double PollerScalingDecisionsPerSecond { get; init; } = 10;

    /// <summary>
    /// Son 30 sn'de eklenen işin verilen işe oranı bunu aşarsa poller artırma önerilir (Temporal:
    /// matching.pollerScalingTaskAddToDispatchRatio).
    /// </summary>
    public double PollerScalingAddToDispatchRatio { get; init; } = 1.2;

    public TimeProvider Time { get; init; } = TimeProvider.System;

    /// <summary>
    /// Run'ın sahibinin durdurulmuş bulduğu ama bu düğümün kurallarının durdurmadığı işler bu süre sonra yeniden okunur
    /// (kural değişikliği düğümlere farklı anlarda ulaşır; bkz. <c>Seyir:Rules:PollInterval</c>).
    /// </summary>
    public TimeSpan OwnerHoldRecheck { get; init; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Flow'unun sahibine ulaşılamadığı için başlatılamayan backlog işi en az bu kadar beklenip yeniden denenir: tek
    /// başına kalan öncelikli bir iş poll'ları kendine bağlayıp daha düşük öncelikli işleri bekletmesin.
    /// </summary>
    public TimeSpan UnavailableRetryDelay { get; init; } = TimeSpan.FromMilliseconds(500);
}

/// <summary>Lane'e yakın zamanda poll eden bir worker (Temporal: PollerInfo).</summary>
public sealed record LanePoller(string Identity, DateTimeOffset LastAccess, double RatePerSecond);

/// <summary>
/// Bir lane'in gözlemi (Temporal: DescribeTaskQueue): yakın zamanda poll eden worker'lar, store'daki iş sayısı (en çok
/// bir üst sınıra kadar sayılır) ve son 30 saniyenin eklenen ve verilen iş hızları. Teşhis için ayrıca: şu an iş bekleyen
/// poll sayısı, son poll'dan ve son verilen işten bu yana geçen süre (lane bu düğümde açıldığından beri hiç olmadıysa
/// null) ve yazma kuyruğu dolduğu için reddedilen işler (<see cref="LaneBusyException"/>; son 30 sn'nin hızı ve toplam).
/// </summary>
public sealed record LaneDescription(IReadOnlyList<LanePoller> Pollers, long BacklogCount, double AddRate, double DispatchRate,
    int WaitingPollers = 0, TimeSpan? SinceLastPoll = null, TimeSpan? SinceLastDispatch = null, double BusyRate = 0, long BusyTotal = 0)
{
    /// <summary>
    /// Öncelik seviyesi başına sayılar (Temporal: <c>stats_by_priority_key</c>): varsayılan seviye ve backlog'u ya
    /// da son 30 sn'de işi olan seviyeler, küçükten büyüğe. Boşsa bütün sayılar varsayılan seviyenindir.
    /// </summary>
    public IReadOnlyList<LaneLevelStats> Levels { get; init; } = [];

    public static LaneDescription Empty(IReadOnlyDictionary<short, long> backlog)
    {
        ArgumentNullException.ThrowIfNull(backlog);
        return new([], backlog.Values.Sum(), 0, 0)
        {
            Levels = [.. backlog.Where(b => b.Value > 0 || b.Key == LaneSubqueues.Default)
                .Append(new(LaneSubqueues.Default, 0)).DistinctBy(b => b.Key).OrderBy(b => b.Key)
                .Select(b => new LaneLevelStats(b.Key, b.Value, 0, 0))],
        };
    }
}

/// <summary>Bir öncelik seviyesinin backlog'u ve son 30 saniyenin eklenen ve verilen iş hızları.</summary>
public sealed record LaneLevelStats(short Level, long BacklogCount, double AddRate, double DispatchRate);

/// <summary>Son 30 saniyede saniye başına olay (Temporal: task queue stats'ın 30 sn ortalaması). Kilidi çağıran tutar.</summary>
internal sealed class RateWindow(TimeProvider time)
{
    public const int WindowSeconds = 30;
    private const int Seconds = WindowSeconds;
    private readonly long[] _counts = new long[Seconds];
    private readonly long[] _second = new long[Seconds]; // her kovanın ait olduğu saniye

    public void Add(long timestamp)
    {
        long second = timestamp / time.TimestampFrequency;
        int i = (int)(second % Seconds);
        if (_second[i] != second)
        {
            _second[i] = second;
            _counts[i] = 0;
        }
        _counts[i]++;
    }

    public double Rate(long timestamp)
    {
        long second = timestamp / time.TimestampFrequency;
        long sum = 0;
        for (int i = 0; i < Seconds; i++)
        {
            if (_second[i] <= second && second - _second[i] < Seconds)
            {
                sum += _counts[i];
            }
        }
        return sum / (double)Seconds;
    }
}

/// <summary>
/// Bir lane'in eşleştiricisi (Temporal: matching task queue partition manager, tek bölüm).
/// - Senkron eşleşme: iş geldiğinde bekleyen bir poller varsa iş store'a yazılmadan doğrudan ona verilir.
/// - Query: kalıcı değildir; bekleyen bir poller'a verilir (yoksa ilk gelen poller'a, backlog'dan önce) ve runner'ın
///   cevabı (<see cref="AnswerQuery"/>) beklenir (Temporal: matching QueryWorkflow ve RespondQueryTaskCompleted).
/// - Backlog: bekleyen poller yoksa iş önce kalıcı olarak yazılır (ancak ondan sonra dispatch kaydı silinir), sonra
///   poll'lara sırayla verilir; verilen ya da bayat çıkan iş silinir. Aynı anda gelen işler tek yazıda eklenir (Temporal:
///   matching'in task writer'ı); teslim edilen işler poll'u bekletmeden arka planda toplu silinir (Temporal: ack seviyesiyle
///   aralık silme). Silinmeden önce cell ya da lane el değiştirirse iş yeniden okunur ve teslimde bayat çıkıp silinir.
/// - Long poll: poller iş gelene, süre dolana ya da iptal edilene kadar bekler.
/// Bellekteki durum <see cref="_lock"/> altındadır (yalnızca senkron yardımcılarda alınır); store erişimi
/// <see cref="_io"/> ile sıralanır (arka plan silicisi hariç: silmeyi store epoch'la korur). Sıra her zaman _io sonra _lock.
/// </summary>
public sealed class Lane : IDisposable
{
    private const int TaskSeqBits = 32;

    /// <summary>Bir poll'un, sahibine ulaşılamadığı için sona aldığı en çok iş; sonra Unavailable döner.</summary>
    private const int MaxUnavailableSkips = 3;

    /// <summary>
    /// Bu sürümün tanımadığı türde iş (karışık sürümlü kümede daha yeni bir düğüm yazdı) bu kadar süre poll'lara verilmez:
    /// başlatılamaz, silinmemeli (iş kaybolur) ve her poll'u "ulaşılamıyor" sayacına sokmamalı. Store'da kalır; lane yeni
    /// sürümlü düğüme geçince oradan yüklenip başlatılır.
    /// </summary>
    internal static readonly TimeSpan UnknownKindHold = TimeSpan.FromSeconds(30);

    private readonly LaneKey _key;
    private readonly ILaneStore _store;
    private readonly ITaskStarter _starter;
    private readonly LaneOptions _options;
    private readonly Lock _lock = new();
    private readonly SemaphoreSlim _io = new(1, 1);

    private readonly LinkedList<Waiter> _waiters = new();
    // Öncelik seviyesi başına backlog, okuma konumu ve park bilgisi (_lock altında; indeks = subqueue - 1). Poll en küçük
    // seviyeden alır (Temporal: priority subqueue'ları).
    private readonly Subqueue[] _subqueues = [.. Enumerable.Range(0, LaneSubqueues.Levels).Select(_ => new Subqueue())];
    private readonly LinkedList<PendingQuery> _queries = new(); // poller bekleyen query'ler
    private readonly Dictionary<string, PendingQuery> _queriesById = []; // cevabı beklenen bütün query'ler
    // Teslim edilmiş ya da bayat bulunmuş, store'dan henüz silinmemiş işler: yeniden okunursa belleğe alınmaz.
    private readonly Dictionary<long, LaneTaskId> _pendingDeletes = []; // iş numarasından store kimliğine
    private bool _deleting; // arka plan silicisi çalışıyor
    private bool _loading; // store'dan okuma sürüyor (_io altında, tek seferde bir tane)
    private readonly HashSet<long> _deletedDuringLoad = []; // okuma sürerken silinenler: okunan anlık görüntüde olabilirler
    private readonly List<(DispatchRecord Record, TaskCompletionSource Done)> _appends = []; // yazılmayı bekleyen işler
    private bool _appending; // bir çağıran bekleyen işleri yazıyor
    private long _lastPoll = long.MinValue; // son poll'un başladığı an (TimeProvider zaman damgası); hiç yoksa MinValue
    private long _lastDispatch = long.MinValue; // son verilen işin anı (gözlem için); hiç yoksa MinValue
    private long _busyTotal; // yazma kuyruğu dolu olduğu için reddedilen işler (gözlem için)
    private long _scalingTokens; // poller ölçekleme kararları için jeton kovası, milyonda bir jeton (_lock altında)
    private long _scalingRefill = long.MinValue; // kovanın son dolduğu an
    // Backlog işinin lane'e girdiği an (backlog yaşı için; _lock altında). Lane'in kendi saati: düğümler arası saat farkı
    // ve dispatch hattının gecikmesi yaşa girmez. Store'dan okunan, burada kaydı olmayan iş okunduğu anı alır.
    private readonly Dictionary<long, long> _acceptedAt = [];
    // Başlatılamayıp sona alınan işlerin yeniden denenebileceği an (_lock altında): o ana kadar poll onları atlar.
    private readonly Dictionary<long, long> _notBefore = [];
    private readonly RateWindow _drained; // backlog'da bayat bulunup atılan işler (eklenen/verilen oranının paydasına)
    // Kimlik başına son poll, en yeni başta (Temporal: pollerHistory). Sınır dolunca ve süresi geçenler sondan atılır.
    private readonly Dictionary<string, LinkedListNode<PollerSeen>> _pollers = [];
    private readonly LinkedList<PollerSeen> _pollerOrder = new();
    private readonly RateWindow _added;
    private readonly RateWindow _dispatched;
    private readonly RateWindow _busy;
    private readonly long _created;
    // Türü tanınmayan, süre dolana kadar bekletilen işler ve backlog'a dönecekleri an (_lock altında; bellekte, store'da kalır).
    private readonly List<(LaneTask Task, long Until)> _held = [];
    // Workflow kuralıyla park edilen işler (store'da kalır, bellekte tutulmaz; _lock altında): kural kalkınca her seviyede
    // en küçüğünden yeniden okunur (Subqueue.ParkedMin). _releases her kural kalkışında artar: o sırada süren bir okuma park
    // bilgisini ezmesin diye atılır.
    private long _parkedCount;
    private int _releases;
    private Epoch? _epoch; // yazılar _io ve _lock altında; okumalar ikisinden biri altında
    private long _nextSeq;
    private bool _disposed;

    // Tazeleme nesilleri: istenen (_lock altında artar) ve uygulanan. Süren bir okuma ya da epoch alma, kendisi
    // başladıktan sonra gelen tazelemeyi ezmesin diye bayrak yerine sayaç.
    private int _reloadWanted;
    private int _fenceWanted;
    private int _fenceDone; // yalnızca _io altında

    public Lane(LaneKey key, ILaneStore store, ITaskStarter starter, LaneOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(store);
        ArgumentNullException.ThrowIfNull(starter);
        _key = key;
        _store = store;
        _starter = starter;
        _options = options ?? new LaneOptions();
        _created = _options.Time.GetTimestamp();
        _added = new RateWindow(_options.Time);
        _dispatched = new RateWindow(_options.Time);
        _drained = new RateWindow(_options.Time);
        _busy = new RateWindow(_options.Time);
    }

    /// <summary>
    /// Gözlem (Temporal: DescribeTaskQueue): son <see cref="LaneOptions.PollerHistoryTtl"/> içinde poll eden worker'lar
    /// (en yeni başta) ve iş hızları. Backlog sayısını çağıran store'dan okur.
    /// </summary>
    public LaneDescription Describe(IReadOnlyDictionary<short, long> backlog)
    {
        ArgumentNullException.ThrowIfNull(backlog);
        var time = _options.Time;
        lock (_lock)
        {
            long now = time.GetTimestamp();
            ForgetExpiredPollersLocked(now);
            var pollers = _pollerOrder.Select(p => new LanePoller(p.Identity, p.At, p.Rate)).ToList();
            var levels = new List<LaneLevelStats>();
            for (short s = 1; s <= LaneSubqueues.Levels; s++)
            {
                var q = _subqueues[s - 1];
                long count = backlog.GetValueOrDefault(s);
                double added = q.Added?.Rate(now) ?? 0, dispatched = q.Dispatched?.Rate(now) ?? 0;
                if (count > 0 || added > 0 || dispatched > 0 || s == LaneSubqueues.Default) // varsayılan seviye hep (Temporal da)
                {
                    levels.Add(new LaneLevelStats(s, count, added, dispatched));
                }
            }
            return new LaneDescription(pollers, backlog.Values.Sum(), _added.Rate(now), _dispatched.Rate(now), _waiters.Count,
                _lastPoll == long.MinValue ? null : time.GetElapsedTime(_lastPoll, now),
                _lastDispatch == long.MinValue ? null : time.GetElapsedTime(_lastDispatch, now),
                _busy.Rate(now), _busyTotal)
            {
                Levels = levels,
            };
        }
    }

    /// <summary>Worker'ın poll'unu gözlem için kaydeder (Temporal: pollerHistory). Kilit altında çağrılır.</summary>
    private void NotePollLocked(PollRequest poll, long now)
    {
        var seen = new PollerSeen(poll.Identity, now, _options.Time.GetUtcNow(), poll.RatePerSecond);
        if (_pollers.TryGetValue(poll.Identity, out var node))
        {
            node.Value = seen;
            _pollerOrder.Remove(node);
            _pollerOrder.AddFirst(node);
            return;
        }
        ForgetExpiredPollersLocked(now);
        if (_pollers.Count >= _options.MaxPollerHistory && _pollerOrder.Last is { } oldest)
        {
            _pollerOrder.RemoveLast();
            _pollers.Remove(oldest.Value.Identity);
        }
        _pollers[poll.Identity] = _pollerOrder.AddFirst(seen);
    }

    private void ForgetExpiredPollersLocked(long now)
    {
        while (_pollerOrder.Last is { } last && _options.Time.GetElapsedTime(last.Value.Stamp, now) > _options.PollerHistoryTtl)
        {
            _pollerOrder.RemoveLast();
            _pollers.Remove(last.Value.Identity);
        }
    }

    private readonly record struct PollerSeen(string Identity, long Stamp, DateTimeOffset At, double Rate);

    public LaneKey Key => _key;

    /// <summary>
    /// Lane kapanırken (cell kaybı, düğüm kapanışı) bekleyen poller'lar boş yanıtla bırakılır; sonraki poll'lar hemen
    /// boş döner. Semafor, devam eden bir store işlemi bitmeden atılmasın diye bırakılır (GC toplar).
    /// </summary>
    public void Dispose()
    {
        List<Waiter> released = [];
        List<PendingQuery> queries;
        lock (_lock)
        {
            _disposed = true;
            _recheck?.Dispose();
            _recheck = null;
            while (_waiters.First is { } node)
            {
                _waiters.Remove(node);
                released.Add(node.Value);
            }
            queries = [.. _queriesById.Values];
            _queriesById.Clear();
            _queries.Clear();
        }
        foreach (var w in released)
        {
            w.Complete(null);
        }
        foreach (var q in queries)
        {
            q.Answer.TrySetException(new LaneUnavailableException($"Lane {_key} is no longer hosted on this node."));
        }
    }

    /// <summary>Gözlem: bekleyen poller sayısı (UI "lane'de kimse yok" görünümü).</summary>
    public int WaitingPollers
    {
        get
        {
            lock (_lock)
            {
                return _waiters.Count;
            }
        }
    }

    /// <summary>Gözlem: bellekteki backlog (store'da daha fazlası olabilir).</summary>
    public int BacklogInMemory
    {
        get
        {
            lock (_lock)
            {
                return InMemoryLocked();
            }
        }
    }

    /// <summary>
    /// Lane'in sahipliği yeniden doğrulansın (üyelik değişti): sonraki store işlemi epoch'u yeniden alır (başka bir
    /// düğüm arada devraldıysa onu fence'ler) ve backlog store'dan yeniden okunur.
    /// </summary>
    public void Refresh() => Recheck(fence: true);

    /// <summary>
    /// Store'u yeniden okut, epoch'a dokunma (düzenli yoklama): bayat halkalı bir düğüm bu arada lane'e yazdıysa iş
    /// burada boşta beklemesin. O düğüm epoch'u almışsa bu lane'in ilk silmesi reddedilir ve lane kendini sıfırlar.
    /// </summary>
    public void Recheck() => Recheck(fence: false);

    private void Recheck(bool fence)
    {
        List<Waiter> kicked = [];
        lock (_lock)
        {
            _reloadWanted++;
            if (fence)
            {
                _fenceWanted++;
            }
            MarkStoreMayHaveMoreLocked();
            while (TakeWaiterLocked() is { } w)
            {
                kicked.Add(w); // her bekleyen yeniden baksın: store'da birden çok iş olabilir
            }
        }
        foreach (var w in kicked)
        {
            w.Kick();
        }
    }

    // ------------------------------------------------------------------ dispatch tarafı

    /// <summary>
    /// Dispatch kuyruğundan gelen işi teslim eder. Döndüğünde iş ya bir poller'a verilmiş ve motorda başlatılmış,
    /// ya bayat bulunup atılmış, ya da kalıcı backlog'a yazılmıştır; her durumda dispatch kaydı silinebilir.
    /// </summary>
    public async ValueTask OfferAsync(DispatchRecord record, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(record);
        ThrowIfClosed();
        if (_options.Rules.IsHeld(record))
        {
            await AppendToBacklogAsync(record, ct); // durdurulan workflow'un işi: kimseye verilmez, park edilir
            return;
        }
        if (TakeWaiter() is { } waiter)
        {
            StartedTask? started;
            try
            {
                started = await StartAsync(record, waiter.Request, ct);
            }
            catch (TaskHeldException)
            {
                // Run'ın sahibi onu durdurulmuş buldu (kayıtta bilgi yok ya da kurallar burada geride): backlog'a yazılır.
                waiter.Complete(null);
                await AppendToBacklogAsync(record, ct);
                return;
            }
            catch
            {
                waiter.Complete(null); // poller boş döner ve yeniden poll eder; iş dispatch'te yeniden denenir
                throw;
            }
            if (started is not null)
            {
                // poller'ın ölçekleme kararından önce: eklenen/verilen oranı bu işi de görsün
                NoteAdded(Priorities.Level(record.Priority), dispatched: true);
            }
            waiter.Complete(started); // bayatsa (null) poller boş döner; SDK hemen yeniden poll eder
            return;
        }
        await AppendToBacklogAsync(record, ct);
        NoteAdded(Priorities.Level(record.Priority), dispatched: false);
    }

    /// <summary>
    /// Eklenen iş hızı: yalnızca kabul edilen iş (senkron eşleşen ya da backlog'a yazılan) sayılır. Senkron eşleşen iş
    /// seviyesinin verilen hızına da girer (lane'in toplamına poll sayar).
    /// </summary>
    private void NoteAdded(short level, bool dispatched)
    {
        lock (_lock)
        {
            long now = _options.Time.GetTimestamp();
            _added.Add(now);
            var q = _subqueues[level - 1];
            (q.Added ??= new RateWindow(_options.Time)).Add(now);
            if (dispatched)
            {
                (q.Dispatched ??= new RateWindow(_options.Time)).Add(now);
            }
        }
    }

    // ------------------------------------------------------------------ query

    /// <summary>
    /// Query'yi bir poller'a verir ve runner'ın cevabını bekler. Kalıcı değildir: cevap gelmezse iptale (çağıranın
    /// süresi) kadar bekler. <paramref name="deadline"/> verilmişse ve query o andan bir saniye öncesine kadar hiçbir
    /// poller'a verilmediyse, lane'de yakın zamanda poll görülmediyse <see cref="NoRecentPollerException"/>
    /// (Temporal ile aynı). Lane kapanırsa <see cref="LaneUnavailableException"/>; görev hazırlanamazsa
    /// <see cref="QueryTaskFailedException"/>.
    /// </summary>
    public async ValueTask<WorkflowQueryResult> QueryAsync(FlowRef flow, QueryTask task, DateTime? deadline, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(task);
        var pending = new PendingQuery(new StartedQuery(flow, _key, task));
        Waiter? waiter;
        lock (_lock)
        {
            if (_disposed)
            {
                throw new LaneUnavailableException($"Lane {_key} is no longer hosted on this node.");
            }
            if (_queriesById.Count >= _options.MaxPendingQueries)
            {
                throw new QueryLimitExceededException($"Too many pending queries on task queue {_key.Name}.");
            }
            if (!_queriesById.TryAdd(task.QueryId, pending))
            {
                throw new InvalidOperationException($"Query {task.QueryId} is already pending.");
            }
            waiter = TakeWaiterLocked();
            if (waiter is null)
            {
                _queries.AddLast(pending.Node);
            }
        }
        waiter?.Complete(pending.Task);
        try
        {
            if (waiter is null && deadline is { } d)
            {
                var beforeDeadline = d - DateTime.UtcNow - TimeSpan.FromSeconds(1);
                if (beforeDeadline > TimeSpan.Zero)
                {
                    try
                    {
                        return await pending.Answer.Task.WaitAsync(beforeDeadline, _options.Time, ct);
                    }
                    catch (TimeoutException)
                    {
                    }
                }
                if (IsQueuedWithoutRecentPoller(pending))
                {
                    throw new NoRecentPollerException("no poller seen for task queue recently, worker may be down");
                }
            }
            return await pending.Answer.Task.WaitAsync(ct);
        }
        finally
        {
            lock (_lock)
            {
                _queriesById.Remove(task.QueryId);
                if (pending.Node.List is not null)
                {
                    _queries.Remove(pending.Node);
                }
            }
        }
    }

    private bool IsQueuedWithoutRecentPoller(PendingQuery pending)
    {
        lock (_lock)
        {
            return pending.Node.List is not null
                && (_lastPoll == long.MinValue || _options.Time.GetElapsedTime(_lastPoll) > _options.QueryPollerUnavailableWindow);
        }
    }

    /// <summary>Runner'ın query cevabı. Query bilinmiyorsa (süresi doldu, lane el değiştirdi) false.</summary>
    public bool AnswerQuery(string queryId, WorkflowQueryResult result)
    {
        ArgumentNullException.ThrowIfNull(result);
        return TakeDelivered(queryId)?.Answer.TrySetResult(result) == true;
    }

    /// <summary>Poller'a verilen query'nin görevi hazırlanamadı: çağıran <see cref="QueryTaskFailedException"/> alır.</summary>
    public void FailQuery(string queryId, string message, Exception? inner = null) =>
        TakeDelivered(queryId)?.Answer.TrySetException(new QueryTaskFailedException(message, inner));

    /// <summary>
    /// Poller'a verilen ama ona ulaşmayan (poller gitti) query'yi sıranın başına geri koyar; bekleyen poller varsa ona
    /// verir. Query artık beklenmiyorsa bir şey yapmaz.
    /// </summary>
    public void ReturnQuery(StartedQuery query)
    {
        ArgumentNullException.ThrowIfNull(query);
        Waiter? waiter;
        PendingQuery? pending;
        lock (_lock)
        {
            if (!_queriesById.TryGetValue(query.Task.QueryId, out pending) || pending.Node.List is not null)
            {
                return;
            }
            waiter = TakeWaiterLocked();
            if (waiter is null)
            {
                _queries.AddFirst(pending.Node);
            }
        }
        waiter?.Complete(pending.Task);
    }

    /// <summary>Bir poller'a verilmiş ve cevabı beklenen query'yi kayıttan çıkarır (henüz verilmemişse null).</summary>
    private PendingQuery? TakeDelivered(string queryId)
    {
        lock (_lock)
        {
            if (!_queriesById.TryGetValue(queryId, out var pending) || pending.Node.List is not null)
            {
                return null;
            }
            _queriesById.Remove(queryId);
            return pending;
        }
    }

    /// <summary>Bekleyen bir poller var ya da son poll <paramref name="window"/> içinde (Temporal: HasPollerAfter).</summary>
    public bool HasRecentPoller(TimeSpan window)
    {
        lock (_lock)
        {
            return _waiters.Count > 0 || (_lastPoll != long.MinValue && _options.Time.GetElapsedTime(_lastPoll) <= window);
        }
    }

    /// <summary>Bekleyen poller ya da query yok ve <paramref name="window"/> boyunca poll görülmedi.</summary>
    public bool IsIdle(TimeSpan window)
    {
        lock (_lock)
        {
            return _waiters.Count == 0 && _queriesById.Count == 0
                && (_lastPoll == long.MinValue ? _options.Time.GetElapsedTime(_created) > window : _options.Time.GetElapsedTime(_lastPoll) > window);
        }
    }

    /// <summary>Gözlem: cevabı beklenen query sayısı.</summary>
    public int PendingQueries
    {
        get
        {
            lock (_lock)
            {
                return _queriesById.Count;
            }
        }
    }

    private sealed class PendingQuery
    {
        public PendingQuery(StartedQuery task)
        {
            Task = task;
            Node = new LinkedListNode<PendingQuery>(this);
        }

        public StartedQuery Task { get; }
        public LinkedListNode<PendingQuery> Node { get; }
        public TaskCompletionSource<WorkflowQueryResult> Answer { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    // ------------------------------------------------------------------ poll tarafı

    /// <summary>
    /// Long poll: bir iş başlatılıp verilene, <paramref name="timeout"/> dolana (null döner) ya da iptale kadar bekler.
    /// </summary>
    public async ValueTask<StartedTask?> PollAsync(PollRequest poll, TimeSpan timeout, CancellationToken ct)
    {
        long pollStart = _options.Time.GetTimestamp();
        var (started, backlogSince, level) = await PollCoreAsync(poll, timeout, ct);
        if (started is not null and not StartedQuery)
        {
            int delta;
            lock (_lock)
            {
                _lastDispatch = _options.Time.GetTimestamp();
                _dispatched.Add(_lastDispatch);
                if (level != 0)
                {
                    var q = _subqueues[level - 1];
                    (q.Dispatched ??= new RateWindow(_options.Time)).Add(_lastDispatch); // senkron eşleşmeyi teklif eden sayar
                }
                delta = DecideScalingLocked(pollStart, backlogSince, _lastDispatch);
            }
            if (delta != 0)
            {
                started = started with { ScalingDelta = delta };
            }
        }
        return started;
    }

    /// <summary>
    /// Poller ölçekleme kararı (Temporal: physicalTaskQueueManager.makePollerScalingDecisionImpl, sırası aynı):
    /// 1. Senkron eşleşen iş için poll <see cref="LaneOptions.PollerScalingWaitTime"/>'dan uzun beklediyse poller'lar boşta:
    ///    -1 (sınırsız; backlog'dan gelen işte bekleme okumadan olabilir, sayılmaz).
    /// 2. Karar hızı sınırı: saniyede <see cref="LaneOptions.PollerScalingDecisionsPerSecond"/> × worker sayısı.
    /// 3. Backlog'dan verilen iş lane'e girdiğinden beri <see cref="LaneOptions.PollerScalingTaskAge"/>'dan uzun beklediyse +1
    ///    (Temporal'ın backlog yaşı sinyali; lane'in kendi saatiyle).
    /// 4. Son 30 sn'de eklenen / (verilen + bayat atılan) > <see cref="LaneOptions.PollerScalingAddToDispatchRatio"/> ise +1;
    ///    pencerede en az <see cref="MinRatioSamples"/> iş varsa (birkaç işlik patlama oranı şişirmesin).
    /// </summary>
    private int DecideScalingLocked(long pollStart, long? backlogSince, long now)
    {
        if (!_options.PollerScaling)
        {
            return 0;
        }
        var time = _options.Time;
        if (backlogSince is null && time.GetElapsedTime(pollStart, now) >= _options.PollerScalingWaitTime)
        {
            return -1;
        }
        long capacity = (long)(_options.PollerScalingDecisionsPerSecond * TokenScale);
        _scalingTokens = _scalingRefill == long.MinValue
            ? capacity
            : Math.Min(capacity, _scalingTokens + (long)(time.GetElapsedTime(_scalingRefill, now).TotalSeconds * capacity));
        _scalingRefill = now;
        long cost = TokenScale / Math.Max(1, _pollers.Count);
        if (_scalingTokens < cost)
        {
            return 0;
        }
        _scalingTokens -= cost;
        if (backlogSince is { } since && time.GetElapsedTime(since, now) > _options.PollerScalingTaskAge)
        {
            return 1;
        }
        double consumed = _dispatched.Rate(now) + _drained.Rate(now);
        return consumed * RateWindow.WindowSeconds >= MinRatioSamples
            && _added.Rate(now) / consumed > _options.PollerScalingAddToDispatchRatio ? 1 : 0;
    }

    /// <summary>Jeton kovasının ölçeği (Temporal: karar başına 1e6 / poller sayısı).</summary>
    private const long TokenScale = 1_000_000;

    /// <summary>Eklenen/verilen oranı için son 30 sn'de en az bu kadar iş verilmiş ya da atılmış olmalı.</summary>
    internal const int MinRatioSamples = 10;

    /// <summary>
    /// Poll'un sonucu ve iş backlog'dan geldiyse lane'e girdiği an (yaş için); senkron eşleşmede ve boş sonuçta null.
    /// </summary>
    private async ValueTask<(StartedTask? Started, long? BacklogSince, short Level)> PollCoreAsync(PollRequest poll, TimeSpan timeout, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(poll);
        lock (_lock)
        {
            NotePollLocked(poll, _options.Time.GetTimestamp()); // poll başında ve sonunda (Temporal: UpdatePollerInfo)
        }
        var time = _options.Time;
        if (timeout < TimeSpan.Zero || timeout > _options.MaxPollTimeout)
        {
            timeout = timeout < TimeSpan.Zero ? TimeSpan.Zero : _options.MaxPollTimeout; // sonsuz (-1) dahil
        }
        long deadline = time.GetTimestamp() + (long)(timeout.TotalSeconds * time.TimestampFrequency);

        int unavailable = 0;
        try
        {
            while (true)
            {
                if (TakeQuery(poll) is { } query)
                {
                    return (query, null, 0); // query'ler backlog'dan önce (Temporal: query senkron eşleşir, beklemez)
                }
                await EnsureBacklogLoadedAsync(ct);
                var (task, queued, waiter, reload, wakeAt) = TakeTaskOrWait(poll, ct);
                if (queued is not null)
                {
                    return (queued, null, 0);
                }
                if (reload)
                {
                    if (time.GetTimestamp() >= deadline)
                    {
                        return (null, null, 0); // park edilen işlerle dolu store taranıyor: poll süresi doldu
                    }
                    continue; // bellek boş ama store'da iş olabilir: önce yükle
                }

                if (task is { } t)
                {
                    var record = FlowCodec.Decode(t.Payload, DispatchRecord.Parser);
                    if (record.WorkCase == DispatchRecord.WorkOneofCase.None)
                    {
                        Hold(t); // poll'a verilmez, sayaca girmez, kimseyi uyandırmaz
                        continue;
                    }
                    int releases = ReleaseCount();
                    if (_options.Rules.IsHeld(record))
                    {
                        Park(t, releases); // backlog'a girdikten sonra kural eklendi
                        continue;
                    }
                    if (poll.Remaining is { } left && left <= TimeSpan.Zero)
                    {
                        ReturnToBacklog(t, front: true); // poller gitmek üzere: başlatılıp kimseye verilmeyen iş olmasın
                        return (null, null, 0);
                    }
                    long since = AcceptedAt(t.TaskNo);
                    StartedTask? delivered;
                    try
                    {
                        delivered = await TryDeliverFromBacklogAsync(t, record, poll, ct);
                    }
                    catch (TaskHeldException)
                    {
                        Park(t, releases); // run'ın sahibi onu durdurulmuş buldu: sayaca girmez
                        if (!_options.Rules.IsHeld(record))
                        {
                            RecheckOwnerHold(); // bu düğümün kuralları başka diyor: sahip geride ya da ileride
                        }
                        continue;
                    }
                    catch (TaskStartUnavailableException) when (++unavailable < MaxUnavailableSkips)
                    {
                        continue; // flow'un sahibine şu an ulaşılamıyor: iş sona alındı, sıradakine bak
                    }
                    if (delivered is not null)
                    {
                        return (delivered, since, t.Subqueue);
                    }
                    lock (_lock)
                    {
                        _drained.Add(time.GetTimestamp()); // bayattı: oran için tüketilmiş sayılır
                    }
                    if (time.GetTimestamp() >= deadline)
                    {
                        return (null, null, 0);
                    }
                    continue; // bayattı: sıradakine bak
                }

                if (waiter is null)
                {
                    return (null, null, 0); // lane kapandı
                }
                long until = wakeAt != 0 && wakeAt < deadline ? wakeAt : deadline; // bekletilen iş denenebilir olunca bak
                var remaining = TimeSpan.FromSeconds((double)(until - time.GetTimestamp()) / time.TimestampFrequency);
                var outcome = await waiter.WaitAsync(remaining, time, this, ct);
                if (outcome.Kicked || outcome.TimedOut && until != deadline)
                {
                    continue; // backlog'a iş geldi ya da bekletilen iş artık denenebilir
                }
                return (outcome.TimedOut ? null : outcome.Started, null, 0); // null: senkron eşleşen iş bayattı
            }
        }
        catch
        {
            KickOne(); // bu poll'un üstlendiği uyandırma kaybolmasın
            throw;
        }
        finally
        {
            if (!ct.IsCancellationRequested)
            {
                // Temporal: poll bitince de "son poll" güncellenir (UpdatePollerInfo); yoksa uzun poll dönüp worker
                // yeniden poll edene kadar lane poller'sız görünür (sticky iş gereksiz yere normal kuyruğa düşer).
                lock (_lock)
                {
                    _lastPoll = _options.Time.GetTimestamp();
                    NotePollLocked(poll, _lastPoll);
                }
            }
        }
    }

    /// <summary>Backlog işini başlatır; başarılı ya da bayatsa siler. Başlatma hata verirse iş backlog'un başına döner.</summary>
    private async ValueTask<StartedTask?> TryDeliverFromBacklogAsync(LaneTask task, DispatchRecord record, PollRequest poll, CancellationToken ct)
    {
        StartedTask? started;
        try
        {
            started = await StartAsync(record, poll, ct);
        }
        catch (TaskHeldException)
        {
            throw; // çağıran park eder
        }
        catch (TaskStartUnavailableException)
        {
            // Flow'un sahibi yok ya da ulaşılamıyor (ör. düğüm öldü, kira henüz devralınmadı): iş sona gider ki o
            // cell'in tek işi bütün lane'in başını tıkamasın.
            ReturnToBacklog(task, front: false, skip: true);
            throw;
        }
        catch
        {
            ReturnToBacklog(task, front: true);
            throw;
        }

        // Başlatılmış ya da bayat: silinir, ama poll beklemez (arka planda toplu).
        QueueDelete(task);
        return started;
    }

    /// <summary>Başlatma belirsiz sonuçla hata verirse aynı poll kimliğiyle yeniden dener (motor bunu idempotent işler).</summary>
    private async ValueTask<StartedTask?> StartAsync(DispatchRecord record, PollRequest poll, CancellationToken ct)
    {
        for (int attempt = 1; ; attempt++)
        {
            try
            {
                return await _starter.TryStartAsync(record, poll, ct);
            }
            catch (Exception ex) when (attempt < _options.StartAttempts && ex is not OperationCanceledException
                and not OutOfMemoryException and not TaskStartUnavailableException)
            {
                // aynı PollRequest ile tekrar: yazı işlemişse turn/step "zaten bu poll'a başlatılmış" olarak döner
            }
        }
    }

    // ------------------------------------------------------------------ store

    /// <summary>
    /// İşi backlog'a yazar. Aynı anda gelenler tek yazıda (group commit; Temporal: matching'in task writer'ı): bekleyen
    /// işleri ayrı bir yazar görevi toplu yazar, her çağıran yalnızca kendi işinin sonucunu bekler. Döndüğünde iş kalıcıdır.
    /// İptal edilen çağıranın işi henüz yazıma alınmadıysa kuyruktan çıkar; alındıysa yazının (süre sınırlı) sonucu beklenir.
    /// </summary>
    private async ValueTask AppendToBacklogAsync(DispatchRecord record, CancellationToken ct)
    {
        var entry = (record, new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously));
        bool start;
        lock (_lock)
        {
            if (_appends.Count >= _options.MaxPendingAppends)
            {
                _busy.Add(_options.Time.GetTimestamp());
                _busyTotal++;
                throw new LaneBusyException($"Lane {_key} has {_appends.Count} tasks waiting to be written; try again later.");
            }
            _appends.Add(entry);
            start = !_appending;
            _appending = true;
        }
        if (start)
        {
            _ = Task.Run(WriteAppendsAsync, CancellationToken.None);
        }
        try
        {
            await entry.Item2.Task.WaitAsync(ct);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            lock (_lock)
            {
                if (_appends.Remove(entry))
                {
                    throw;
                }
            }
            await entry.Item2.Task;
        }
    }

    /// <summary>Yazar görevi: bekleyen işleri <see cref="LaneOptions.MaxAppendBatch"/>'lik yazılarla, kuyruk boşalana kadar.</summary>
    private async Task WriteAppendsAsync()
    {
        while (true)
        {
            List<(DispatchRecord Record, TaskCompletionSource Done)> batch;
            lock (_lock)
            {
                if (_appends.Count == 0)
                {
                    _appending = false;
                    return;
                }
                int n = Math.Min(_appends.Count, _options.MaxAppendBatch);
                batch = _appends.GetRange(0, n);
                _appends.RemoveRange(0, n);
            }
            List<Waiter> kicked = [];
            try
            {
                using var timeout = new CancellationTokenSource(_options.StoreWriteTimeout, _options.Time);
                await _io.WaitAsync(timeout.Token);
                try
                {
                    ThrowIfClosed(); // kapanmış lane'e yazılan iş kimsenin belleğine girmez; dispatch yeni sahibe yeniden denesin
                    var epoch = await EnsureEpochIoAsync(timeout.Token, batch.Count);
                    // Küme biçimi öncelik sırasını desteklemiyorsa (eski düğüm var) her iş varsayılan seviyeye pass 0 ile.
                    bool ordered = _options.PriorityEnabled?.Invoke() ?? true;
                    if (ordered)
                    {
                        await LoadFairnessFloorsIoAsync(batch, timeout.Token);
                    }
                    var tasks = new List<LaneTask>(batch.Count);
                    lock (_lock)
                    {
                        foreach (var (r, _) in batch)
                        {
                            short level = ordered ? Priorities.Level(r.Priority) : LaneSubqueues.Default;
                            var q = _subqueues[level - 1];
                            // Fairness kapalıyken iş seviyedeki bütün işlerin arkasına (geliş sırası): fairness açıkken yazılmış
                            // pass'li işler yeni işlerin arkasında aç kalmasın.
                            long pass = !ordered ? 0 : _options.Fairness ? NextPassLocked(q, r.Priority) : q.Floor ?? 0;
                            tasks.Add(new LaneTask((epoch.Value << TaskSeqBits) | _nextSeq++, FlowCodec.Encode(r), level, pass));
                        }
                    }
                    bool written;
                    try
                    {
                        written = await _store.AppendAsync(_key, epoch, tasks, timeout.Token);
                    }
                    catch
                    {
                        // Sonucu belirsiz: yazılmış olabilir, sırası gelince store'dan okunsun. Okuma konumunun altına yazılmış
                        // olabilecek (fairness) işler için konum geri çekilir, yoksa hiç okunmazlardı.
                        lock (_lock)
                        {
                            foreach (var t in tasks)
                            {
                                var q = SubqueueOf(t);
                                if (t.Cursor <= q.LoadedUpTo)
                                {
                                    RewindLocked(q, Before(t.Cursor));
                                }
                            }
                            MarkStoreMayHaveMoreLocked();
                        }
                        throw;
                    }
                    if (!written)
                    {
                        ResetIo();
                        throw new LaneLostException($"Lane {_key} was taken over by another owner.");
                    }
                    // _io altında: arada bir yükleme aynı işleri store'dan okumuş olmasın
                    var rules = _options.Rules;
                    for (int i = 0; i < tasks.Count; i++)
                    {
                        int releases = ReleaseCount(); // karardan önce: arada kural kalkarsa park edilmez
                        if (AddAppended(tasks[i], rules.IsHeld(batch[i].Record), releases) is { } w)
                        {
                            kicked.Add(w);
                        }
                    }
                }
                finally
                {
                    _io.Release();
                }
                foreach (var (_, d) in batch)
                {
                    d.TrySetResult();
                }
            }
            catch (Exception ex)
            {
                foreach (var (_, d) in batch)
                {
                    d.TrySetException(ex);
                }
            }
            foreach (var w in kicked)
            {
                w.Kick(); // bu arada gelen poller'lar backlog'a baksın
            }
        }
    }

    /// <summary>
    /// Fairness: sayacı henüz olmayan seviyelerin başlangıcını (store'daki en büyük pass) okur (<see cref="_io"/> altında,
    /// epoch alındıktan sonra: önceki sahiplerin yazdıkları dahil).
    /// </summary>
    private async ValueTask LoadFairnessFloorsIoAsync(List<(DispatchRecord Record, TaskCompletionSource Done)> batch, CancellationToken ct)
    {
        foreach (var (r, _) in batch)
        {
            short level = Priorities.Level(r.Priority);
            lock (_lock)
            {
                if (_subqueues[level - 1].Floor is not null)
                {
                    continue;
                }
            }
            long max = await _store.MaxPassAsync(_key, level, ct);
            lock (_lock)
            {
                var q = _subqueues[level - 1];
                q.Floor ??= max;
                q.MaxAssigned = Math.Max(q.MaxAssigned, max);
            }
        }
    }

    /// <summary>Fairness'ta pass adımının ağırlık katsayısı ve en küçük ağırlık (Temporal: <c>strideFactor</c>, <c>minWeight</c>).</summary>
    private const int StrideFactor = 1_000;
    private const float MinFairnessWeight = 0.001f;

    /// <summary>
    /// Yeni işin pass'i (Temporal: stride scheduling, <c>pass = max(base, önceki + max(1, 1000 / ağırlık))</c>). Base
    /// seviyenin henüz verilmemiş en küçük pass'idir: uzun süre işi olmayan anahtar sıranın başına girer ama birikmiş
    /// avans kazanmaz. Ağırlık 0 ya da negatifse 1'dir. Sayacı bilinmeyen anahtarın önceki pass'i seviyenin başlangıcıdır
    /// (<see cref="Subqueue.Floor"/>): yeni sahipte ya da sayaç sıfırlanınca aynı anahtarın yeni işi eskilerinin önüne
    /// geçmez (Temporal bilinmeyen anahtarı 0'dan başlatır).
    /// </summary>
    private long NextPassLocked(Subqueue q, Temporalio.Api.Common.V1.Priority? priority)
    {
        string key = priority?.FairnessKey ?? "";
        float weight = priority?.FairnessWeight ?? 0;
        weight = weight > 0 ? Math.Max(weight, MinFairnessWeight) : 1;
        long inc = Math.Max(1, (long)(StrideFactor / weight));
        long @base = BaseLocked(q);
        q.Passes ??= [];
        if (!q.Passes.TryGetValue(key, out long prev))
        {
            if (q.Passes.Count >= _options.MaxFairnessKeys)
            {
                ForgetKeysLocked(q, @base);
            }
            prev = q.Floor ?? 0;
        }
        long pass = Math.Max(@base, prev + inc);
        q.Passes[key] = pass;
        q.MaxAssigned = Math.Max(q.MaxAssigned, pass);
        return pass;
    }

    /// <summary>Seviyenin henüz verilmemiş en küçük pass'i (store'da okunmamışlar okunanlardan büyüktür).</summary>
    private static long BaseLocked(Subqueue q) => Math.Max(0, q.Backlog.First is { } first ? Math.Min(first.Value.Pass, q.LoadedUpTo.Pass) : q.LoadedUpTo.Pass);

    /// <summary>
    /// Anahtar sayacı doldu: sırası geçmiş (pass'i base'in altında) anahtarlar unutulur, bunların sonraki işi zaten base'den
    /// başlar. Yer açılmazsa sayaç sıfırlanır ve bilinmeyen anahtarlar verilen en büyük pass'ten başlar.
    /// </summary>
    private void ForgetKeysLocked(Subqueue q, long @base)
    {
        var passes = q.Passes!;
        foreach (var (key, pass) in passes)
        {
            if (pass <= @base)
            {
                passes.Remove(key);
            }
        }
        if (passes.Count >= _options.MaxFairnessKeys)
        {
            passes.Clear();
            q.Floor = q.MaxAssigned;
        }
    }

    private void MarkStoreMayHaveMore()
    {
        lock (_lock)
        {
            MarkStoreMayHaveMoreLocked();
        }
    }

    private void MarkStoreMayHaveMoreLocked()
    {
        foreach (var q in _subqueues)
        {
            q.StoreMayHaveMore = true;
        }
    }

    private async ValueTask EnsureBacklogLoadedAsync(CancellationToken ct)
    {
        if (!NeedsLoad())
        {
            return;
        }
        await _io.WaitAsync(ct);
        try
        {
            await EnsureEpochIoAsync(ct);
            StartDeleterIfPending(); // epoch yokken birikmiş silmeler (poll'u bekletmeden)
            // Konum tek kilitte okunur: NeedsLoad'dan sonra _io'suz bir yol (ReturnToBacklog, park, bekletilenler) backlog'u
            // doldurmuş olabilir, o zaman okunacak seviye kalmaz.
            if (LoadPosition() is not var (subqueue, after, generation, releases))
            {
                return;
            }
            lock (_lock)
            {
                _loading = true;
            }
            try
            {
                var loaded = await _store.ReadAsync(_key, subqueue, after, _options.BacklogReadBatch, ct);
                AddLoaded(subqueue, loaded, generation, releases, HeldOf(loaded));
            }
            finally
            {
                lock (_lock)
                {
                    _loading = false;
                    _deletedDuringLoad.Clear();
                }
            }
        }
        finally
        {
            _io.Release();
        }
    }

    /// <summary>Teslim edilen işi silinecekler arasına alır ve silici çalışmıyorsa başlatır.</summary>
    private void QueueDelete(LaneTask task)
    {
        lock (_lock)
        {
            _pendingDeletes[task.TaskNo] = task.Id;
            _acceptedAt.Remove(task.TaskNo);
        }
        StartDeleterIfPending();
    }

    /// <summary>Silinecek iş varsa ve silici çalışmıyorsa başlatır (lane kapandıysa başlatmaz).</summary>
    private void StartDeleterIfPending()
    {
        lock (_lock)
        {
            if (_deleting || _disposed || _pendingDeletes.Count == 0)
            {
                return;
            }
            _deleting = true;
        }
        _ = Task.Run(DeletePendingAsync, CancellationToken.None);
    }

    /// <summary>
    /// Arka plan silicisi: bekleyen silmeleri <see cref="LaneOptions.MaxDeleteBatch"/>'lik yazılarla siler. <see cref="_io"/>
    /// tutulmaz (ekleme ve yüklemeyle sıra beklemez): store silmeyi epoch'la korur. Epoch tutmazsa <see cref="_io"/> alınıp,
    /// lane hâlâ o epoch'taysa sıfırlanır; bekleyenler kalır (aynı düğüm lane'i yeniden alırsa yeni epoch'la silinir, o arada
    /// yeniden okunurlarsa belleğe alınmaz). Kalmayınca, lane kapanınca ya da epoch yokken (sahiplik yeniden doğrulanıyor)
    /// durur; epoch'u yeniden alan yükleme onu tekrar başlatır. Hata verirse geri çekilip yeniden dener. Silinmeden kalan
    /// işleri yeni sahip bayat bulup siler.
    /// </summary>
    private async Task DeletePendingAsync()
    {
        int failures = 0;
        bool stopped = false;
        try
        {
            while (true)
            {
                bool small;
                lock (_lock)
                {
                    small = _pendingDeletes.Count < _options.MaxDeleteBatch;
                }
                if (small && _options.DeleteCoalesceDelay > TimeSpan.Zero)
                {
                    await Task.Delay(_options.DeleteCoalesceDelay, _options.Time);
                }
                LaneTaskId[] batch;
                Epoch epoch;
                lock (_lock)
                {
                    // Karar ve bayrak aynı kilit altında: arada eklenen silme kaybolmaz.
                    if (_pendingDeletes.Count == 0 || _disposed || _epoch is null)
                    {
                        _deleting = false;
                        stopped = true;
                        return;
                    }
                    epoch = _epoch.Value;
                    batch = [.. _pendingDeletes.Values.Take(_options.MaxDeleteBatch)];
                }
                try
                {
                    using var timeout = new CancellationTokenSource(_options.StoreWriteTimeout, _options.Time);
                    if (await _store.CompleteAsync(_key, epoch, batch, timeout.Token))
                    {
                        lock (_lock)
                        {
                            foreach (var done in batch)
                            {
                                _pendingDeletes.Remove(done.TaskNo);
                                if (_loading)
                                {
                                    _deletedDuringLoad.Add(done.TaskNo);
                                }
                            }
                        }
                    }
                    else if (CurrentEpochIs(epoch))
                    {
                        using var wait = new CancellationTokenSource(_options.StoreWriteTimeout, _options.Time);
                        await _io.WaitAsync(wait.Token);
                        try
                        {
                            if (_epoch == epoch)
                            {
                                ResetIo(); // başka bir sahip devraldı
                            }
                        }
                        finally
                        {
                            _io.Release();
                        }
                    }
                    failures = 0;
                }
                catch (Exception ex) when (ex is not OutOfMemoryException)
                {
                    failures++;
                    await Task.Delay(TimeSpan.FromMilliseconds(Math.Min(5_000, 100 << Math.Min(failures - 1, 6))), _options.Time);
                }
            }
        }
        finally
        {
            if (!stopped)
            {
                lock (_lock)
                {
                    _deleting = false; // beklenmedik çıkış (OOM): sonraki teslim siliciyi yeniden başlatabilsin
                }
            }
        }
    }

    /// <summary>Lane hâlâ bu epoch'ta mı (aynı düğüm arada yeniden aldıysa sıfırlamak gerekmez).</summary>
    private bool CurrentEpochIs(Epoch epoch)
    {
        lock (_lock)
        {
            return _epoch == epoch;
        }
    }

    /// <summary><see cref="_io"/> tutulurken çağrılır.</summary>
    private async ValueTask<Epoch> EnsureEpochIoAsync(CancellationToken ct, int taskCount = 1)
    {
        int fence = Volatile.Read(ref _fenceWanted);
        if (_epoch is { } epoch && _nextSeq + taskCount <= (1L << TaskSeqBits) && fence == _fenceDone)
        {
            return epoch;
        }
        ThrowIfClosed(); // kapanmış lane devralmasın: yenisinin epoch'unu fence'lerdi ya da sahipsiz sticky kaydı açardı
        var acquired = await _store.AcquireAsync(_key, ct);
        _fenceDone = fence; // ancak başarıdan sonra: alma hata verirse yeniden doğrulama kaybolmasın
        bool reacquired;
        lock (_lock)
        {
            reacquired = _epoch is not null;
            _epoch = acquired; // silici _io'suz, kilit altında okur
        }
        if (reacquired && _options.Fairness)
        {
            // Arada lane'i alan başka bir sahip okuma konumumuzun altına iş yazmış olabilir (fairness pass'i): baştan okunur.
            ResetMemory();
        }
        _nextSeq = 0;
        return acquired;
    }

    // ------------------------------------------------------------------ bellekteki durum (yalnızca senkron, _lock altında)

    private bool NeedsLoad()
    {
        lock (_lock)
        {
            return LoadTargetLocked() != 0;
        }
    }

    /// <summary>
    /// Store'dan okunacak seviye (yoksa 0). Seviyeler sırayla: verilebilir işi olan seviyeden önce gelen, okunması gereken
    /// ilk seviye (<see cref="MustLoadLocked"/>). Daha öncelikli işler okunmadan daha düşük öncelikli bir iş verilmez.
    /// <see cref="TakeTaskOrWait"/> aynı kurala uyar: biri "oku" derken öbürü okunacak seviye bulamazsa poll boşa döner.
    /// </summary>
    private short LoadTargetLocked()
    {
        long now = _options.Time.GetTimestamp();
        for (short s = 1; s <= LaneSubqueues.Levels; s++)
        {
            var q = _subqueues[s - 1];
            if (HasReadyLocked(q, now))
            {
                return 0;
            }
            if (MustLoadLocked(q))
            {
                return s;
            }
        }
        return 0;
    }

    /// <summary>
    /// Seviyede verilebilir iş yok ve store'da okunmamış iş olabilir: okunur. Belleği yalnızca bekletilen işlerle doluysa
    /// (sahibine ulaşılamayan flow'lar) arkalarındaki işler de okunur, ama bellek sınırına kadar: sınırda bekletilenlerin
    /// yeniden denenme anı beklenir.
    /// </summary>
    private bool MustLoadLocked(Subqueue q) =>
        q.StoreMayHaveMore && (q.Backlog.Count == 0 || InMemoryLocked() < _options.MaxInMemoryBacklog);

    /// <summary>Seviyede bekletilmeyen (ya da yeniden denenme anı gelmiş) bir iş var mı.</summary>
    private bool HasReadyLocked(Subqueue q, long now)
    {
        if (_notBefore.Count == 0)
        {
            return q.Backlog.Count > 0;
        }
        foreach (var task in q.Backlog)
        {
            if (!_notBefore.TryGetValue(task.TaskNo, out long until) || until <= now)
            {
                return true;
            }
        }
        return false;
    }

    private (short Subqueue, LaneCursor After, int Generation, int Releases)? LoadPosition()
    {
        lock (_lock)
        {
            short s = LoadTargetLocked();
            return s == 0 ? null : (s, _subqueues[s - 1].LoadedUpTo, _reloadWanted, _releases);
        }
    }

    private int InMemoryLocked()
    {
        int n = 0;
        foreach (var q in _subqueues)
        {
            n += q.Backlog.Count;
        }
        return n;
    }

    private Subqueue SubqueueOf(LaneTask task) => _subqueues[task.Subqueue - 1];

    /// <summary>Konumdan hemen önceki konum: ondan sonrasını okumak o konumdaki işi de getirir.</summary>
    private static LaneCursor Before(LaneCursor c) => new(c.Pass, c.TaskNo - 1);

    /// <summary>Okunan işlerden durdurulan workflow'larınkiler (kilit dışında çözülür; kural yoksa null).</summary>
    private bool[]? HeldOf(IReadOnlyList<LaneTask> loaded)
    {
        if (_options.Rules is not { HasHolds: true } rules || loaded.Count == 0)
        {
            return null;
        }
        var held = new bool[loaded.Count];
        for (int i = 0; i < loaded.Count; i++)
        {
            held[i] = rules.IsHeld(FlowCodec.Decode(loaded[i].Payload, DispatchRecord.Parser));
        }
        return held;
    }

    /// <summary>Okunan işleri belleğe alır ve iş başına bir bekleyeni (okuyan poller dışında) dürter.</summary>
    private void AddLoaded(short subqueue, IReadOnlyList<LaneTask> loaded, int generation, int releases, bool[]? held)
    {
        List<Waiter> kicked = [];
        lock (_lock)
        {
            if (releases != _releases)
            {
                // Okuma sürerken bir kural kalktı ve park edilenler yeniden okunacak: bu okuma (eski kurallarla
                // değerlendirildi) atılır, konum ilerlemez.
                _subqueues[subqueue - 1].StoreMayHaveMore = true;
                return;
            }
            for (int i = 0; i < loaded.Count; i++)
            {
                var task = loaded[i];
                var q = SubqueueOf(task);
                if (task.Cursor <= q.LoadedUpTo)
                {
                    continue; // sonraki bir seviyenin zaten okunmuş (bellekte, teslim edilmiş ya da park edilmiş) işi
                }
                // teslim edilmiş: silinmeyi bekliyor ya da okuma sürerken silindi
                if (!_pendingDeletes.ContainsKey(task.TaskNo) && !_deletedDuringLoad.Contains(task.TaskNo))
                {
                    if (held is not null && held[i])
                    {
                        ParkLocked(task);
                    }
                    else
                    {
                        q.Backlog.AddLast(task);
                    }
                }
                q.LoadedUpTo = task.Cursor;
            }
            // Okuma (subqueue, pass, task_no) sırasıyla sonraki seviyelere de geçer: son okunan işin seviyesinden önceki
            // seviyeler (okuma kısa kaldıysa hepsi) tamamen okundu. Okuma sürerken gelen tazeleme ezilmesin: o durumda
            // store'a yeniden bakılır.
            bool refreshed = generation != _reloadWanted;
            int partial = loaded.Count == _options.BacklogReadBatch ? loaded[^1].Subqueue : LaneSubqueues.Levels + 1;
            for (int s = subqueue; s <= LaneSubqueues.Levels; s++)
            {
                if (s < partial)
                {
                    _subqueues[s - 1].StoreMayHaveMore = refreshed;
                }
                else if (s == partial)
                {
                    _subqueues[s - 1].StoreMayHaveMore = true;
                }
            }
            for (int i = 1; i < loaded.Count && TakeWaiterLocked() is { } w; i++)
            {
                kicked.Add(w);
            }
        }
        foreach (var w in kicked)
        {
            w.Kick();
        }
    }

    /// <summary>Backlog işinin lane'e girdiği an; kaydı yoksa (önceki sahipten kalan, store'dan okunan) şimdi.</summary>
    private long AcceptedAt(long taskNo)
    {
        lock (_lock)
        {
            long now = _options.Time.GetTimestamp();
            return _acceptedAt.TryAdd(taskNo, now) ? now : _acceptedAt[taskNo];
        }
    }

    /// <summary>Yaş kaydı en çok bu kadar iş için tutulur; fazlası okunduğu anı alır (bellek sınırlı kalsın).</summary>
    private const int MaxAcceptedStamps = 100_000;

    /// <summary>Yeni yazılan işi belleğe alır (yer varsa) ve dürtülecek bir poller döner.</summary>
    private Waiter? AddAppended(LaneTask task, bool held, int releases)
    {
        lock (_lock)
        {
            held &= releases == _releases; // karar verilirken bir kural kalktı: iş normal yoldan (poll yeniden bakar)
            if (_acceptedAt.Count < MaxAcceptedStamps && !held)
            {
                _acceptedAt.TryAdd(task.TaskNo, _options.Time.GetTimestamp());
            }
            var q = SubqueueOf(task);
            if (task.Cursor <= q.LoadedUpTo)
            {
                // Okuma konumunun altına yazıldı (yalnızca fairness'ta: yeni anahtarın işi sıranın başına girer). Yazı _io
                // altında olduğundan arada bir yükleme onu okumuş olamaz: store okuması da ona dönmeyeceği için bellekte
                // yerine konur ya da konum ona geri çekilir.
                if (held)
                {
                    ParkLocked(task);
                    return null;
                }
                if (InMemoryLocked() < _options.MaxInMemoryBacklog)
                {
                    InsertSortedLocked(q, task);
                }
                else
                {
                    RewindLocked(q, Before(task.Cursor));
                }
            }
            else if (held && !q.StoreMayHaveMore)
            {
                // Durdurulan workflow'un işi: kimse uyandırılmaz. Okunacak bir şey yoksa konum ilerler (iş yeniden taranmaz).
                ParkLocked(task);
                q.LoadedUpTo = task.Cursor;
                return null;
            }
            else if (held)
            {
                return null; // sırası gelince store'dan okunur ve orada park edilir
            }
            else if (!q.StoreMayHaveMore && InMemoryLocked() < _options.MaxInMemoryBacklog)
            {
                q.Backlog.AddLast(task);
                q.LoadedUpTo = task.Cursor;
            }
            else
            {
                q.StoreMayHaveMore = true; // sırası gelince store'dan okunur (sıra korunur)
            }
            return TakeWaiterLocked();
        }
    }

    /// <summary>İşi seviyenin belleğinde (pass, task_no) sırasındaki yerine koyar.</summary>
    private static void InsertSortedLocked(Subqueue q, LaneTask task)
    {
        if (q.Backlog.Last is not { } last || last.Value.Cursor <= task.Cursor)
        {
            q.Backlog.AddLast(task);
            return;
        }
        for (var node = q.Backlog.First; node is not null; node = node.Next)
        {
            if (node.Value.Cursor > task.Cursor)
            {
                q.Backlog.AddBefore(node, task);
                return;
            }
        }
    }

    /// <summary>
    /// Seviyenin okuma konumunu geri çeker: bellekteki daha büyük işler atılır ve store'dan yeniden okunur. Teslim edilip
    /// silinmeyi bekleyenler yeniden alınmaz; yeniden okunan park edilmiş ya da başlatılmakta olan işler bayat sayılır
    /// (<see cref="ReleaseParked"/> ile aynı).
    /// </summary>
    private void RewindLocked(Subqueue q, LaneCursor to)
    {
        for (var node = q.Backlog.First; node is not null;)
        {
            var next = node.Next;
            if (node.Value.Cursor > to)
            {
                _notBefore.Remove(node.Value.TaskNo);
                q.Backlog.Remove(node);
            }
            node = next;
        }
        if (to < q.LoadedUpTo)
        {
            q.LoadedUpTo = to;
        }
        q.StoreMayHaveMore = true;
    }

    /// <summary>
    /// Poller bekleyen ilk query (yoksa null). Süresi dolmak üzere olan poll'a query verilmez: yanıtı istemciye
    /// ulaşmazsa query çağıranın süresi bitene kadar boşta beklerdi.
    /// </summary>
    private StartedQuery? TakeQuery(PollRequest poll)
    {
        lock (_lock)
        {
            _lastPoll = _options.Time.GetTimestamp();
            if (_queries.First is not { } first || poll.Remaining is { } left && left <= TimeSpan.Zero)
            {
                return null;
            }
            _queries.RemoveFirst();
            return first.Value.Task;
        }
    }

    /// <summary>Backlog'dan bir iş alır; yoksa (ve yüklenecek bir şey yoksa) poller'ı bekleyenlere ekler.</summary>
    /// <remarks>Query kuyruğu aynı kilit altında bakılır: poller bekleyenlere eklenirken gelen query kaçmaz.</remarks>
    private void Hold(LaneTask task)
    {
        long until = _options.Time.GetTimestamp() + (long)(UnknownKindHold.TotalSeconds * _options.Time.TimestampFrequency);
        lock (_lock)
        {
            _held.Add((task, until));
        }
    }

    /// <summary>Süresi dolan bekletilen işleri backlog'un sonuna döndürür (_lock altında).</summary>
    private void ReleaseHeldLocked()
    {
        if (_held.Count == 0)
        {
            return;
        }
        long now = _options.Time.GetTimestamp();
        for (int i = _held.Count - 1; i >= 0; i--)
        {
            if (_held[i].Until <= now)
            {
                SubqueueOf(_held[i].Task).Backlog.AddLast(_held[i].Task);
                _held.RemoveAt(i);
            }
        }
    }

    private (LaneTask? Task, StartedQuery? Query, Waiter? Waiter, bool Reload, long WakeAt) TakeTaskOrWait(PollRequest poll, CancellationToken ct)
    {
        lock (_lock)
        {
            ReleaseHeldLocked();
            if (_queries.First is { } query && (poll.Remaining is not { } left || left > TimeSpan.Zero))
            {
                _queries.RemoveFirst();
                return (null, query.Value.Task, null, false, 0);
            }
            bool reload = false;
            long wakeAt = 0;
            foreach (var q in _subqueues)
            {
                if (TakeReadyLocked(q, ref wakeAt) is { } task)
                {
                    return (task, null, null, false, 0);
                }
                if (MustLoadLocked(q))
                {
                    reload = true; // önce bu seviye okunur: daha düşük öncelikli bir iş verilmez (LoadTargetLocked ile aynı kural)
                    break;
                }
            }
            if (_disposed)
            {
                return (null, null, null, false, 0); // kapandı: boş dön
            }
            if (reload)
            {
                return (null, null, null, true, 0);
            }
            var waiter = new Waiter(poll, ct);
            _waiters.AddLast(waiter.Node);
            return (null, null, waiter, false, wakeAt);
        }
    }

    /// <summary>
    /// Seviyenin ilk denenebilir işini çıkarır (yoksa null). Bekletilen işler atlanır; en erken yeniden denenme anı
    /// <paramref name="wakeAt"/>'e yazılır.
    /// </summary>
    private LaneTask? TakeReadyLocked(Subqueue q, ref long wakeAt)
    {
        if (q.Backlog.First is not { } node)
        {
            return null;
        }
        if (_notBefore.Count == 0)
        {
            q.Backlog.RemoveFirst();
            return node.Value;
        }
        long now = _options.Time.GetTimestamp();
        for (; node is not null; node = node.Next)
        {
            if (!_notBefore.TryGetValue(node.Value.TaskNo, out long until) || until <= now)
            {
                _notBefore.Remove(node.Value.TaskNo);
                q.Backlog.Remove(node);
                return node.Value;
            }
            if (wakeAt == 0 || until < wakeAt)
            {
                wakeAt = until;
            }
        }
        return null;
    }

    private void ReturnToBacklog(LaneTask task, bool front, bool skip = false)
    {
        Waiter? kick;
        lock (_lock)
        {
            if (skip)
            {
                long delay = (long)(_options.UnavailableRetryDelay.TotalSeconds * _options.Time.TimestampFrequency);
                _notBefore[task.TaskNo] = _options.Time.GetTimestamp() + delay;
            }
            var backlog = SubqueueOf(task).Backlog;
            if (front)
            {
                backlog.AddFirst(task);
            }
            else
            {
                backlog.AddLast(task);
            }
            kick = TakeWaiterLocked();
        }
        kick?.Kick();
    }

    /// <summary>Teslim edilmiş ama store'dan henüz silinmemiş işler (sticky lane kapanırken devredilmesinler).</summary>
    internal IReadOnlySet<long> UndeletedDeliveries()
    {
        lock (_lock)
        {
            return new HashSet<long>(_pendingDeletes.Keys);
        }
    }

    /// <summary>Teslim edilmiş ama store'dan henüz silinmemiş işlerin seviye başına sayısı (gözlemde düşülür).</summary>
    internal Dictionary<short, long> UndeletedBySubqueue()
    {
        lock (_lock)
        {
            var counts = new Dictionary<short, long>();
            foreach (var id in _pendingDeletes.Values)
            {
                counts[id.Subqueue] = counts.GetValueOrDefault(id.Subqueue) + 1;
            }
            return counts;
        }
    }

    private int ReleaseCount()
    {
        lock (_lock)
        {
            return _releases;
        }
    }

    /// <summary>
    /// Poll'un aldığı işi park eder. Arada bir kural kalktıysa (park edilenler yeniden okunacak; bu iş o okumaya girmeyebilir)
    /// iş backlog'un başına döner, sıradaki poll yeniden bakar.
    /// </summary>
    private void Park(LaneTask task, int releases)
    {
        lock (_lock)
        {
            if (releases != _releases)
            {
                SubqueueOf(task).Backlog.AddFirst(task);
                return;
            }
            ParkLocked(task);
        }
    }

    private void ParkLocked(LaneTask task)
    {
        _parkedCount++;
        var q = SubqueueOf(task);
        if (task.Cursor < q.ParkedMin)
        {
            q.ParkedMin = task.Cursor;
        }
        _acceptedAt.Remove(task.TaskNo);
    }

    /// <summary>
    /// Run'ın sahibi işi durdurulmuş buldu ama bu düğümün kuralları öyle demiyor (kural değişikliği düğümlere farklı anlarda
    /// ulaşır; süre dolumu her düğümün saatiyle). Bu düğümde kural kalkmayacağı için park edilen işler
    /// <see cref="LaneOptions.OwnerHoldRecheck"/> sonra yeniden okunur; hâlâ durdurulanlar yeniden park edilir.
    /// </summary>
    private void RecheckOwnerHold()
    {
        lock (_lock)
        {
            if (_recheck is not null || _disposed)
            {
                return;
            }
            _recheck = _options.Time.CreateTimer(_ =>
            {
                lock (_lock)
                {
                    _recheck?.Dispose();
                    _recheck = null;
                    if (_disposed)
                    {
                        return;
                    }
                }
                ReleaseParked();
            }, null, _options.OwnerHoldRecheck, Timeout.InfiniteTimeSpan);
        }
    }

    private ITimer? _recheck;

    /// <summary>Gözlem: workflow kuralıyla park edilmiş iş sayısı (bu lane'in son taramasında; kural kalkınca sıfırlanır).</summary>
    public long ParkedCount
    {
        get
        {
            lock (_lock)
            {
                return _parkedCount;
            }
        }
    }

    /// <summary>
    /// Bir workflow kuralı kalktı: park edilen işler (ve bellekteki backlog) en küçüğünden store'dan yeniden okunur; hâlâ
    /// durdurulanlar yeniden park edilir. Bekleyen poller'lar uyandırılır.
    /// </summary>
    public void ReleaseParked()
    {
        List<Waiter> kicked = [];
        lock (_lock)
        {
            _releases++;
            if (_parkedCount == 0)
            {
                return;
            }
            foreach (var (t, _) in _held)
            {
                var held = SubqueueOf(t);
                if (t.Cursor < held.ParkedMin)
                {
                    held.ParkedMin = t.Cursor; // yeniden okunacak
                }
            }
            _held.Clear();
            _notBefore.Clear();
            foreach (var q in _subqueues)
            {
                var from = q.ParkedMin;
                foreach (var t in q.Backlog)
                {
                    if (t.Cursor < from)
                    {
                        from = t.Cursor;
                    }
                }
                q.Backlog.Clear();
                if (from != Subqueue.NoneParked && Before(from) < q.LoadedUpTo)
                {
                    q.LoadedUpTo = Before(from);
                }
                q.ParkedMin = Subqueue.NoneParked;
                q.StoreMayHaveMore = true;
            }
            _parkedCount = 0;
            while (TakeWaiterLocked() is { } w)
            {
                kicked.Add(w);
            }
        }
        foreach (var w in kicked)
        {
            w.Kick();
        }
    }

    /// <summary>Sahiplik kaybında: bellekteki backlog atılır ve bekleyenler dürtülür (store'dan yeniden yüklenir).</summary>
    private void ResetIo()
    {
        lock (_lock)
        {
            _epoch = null;
        }
        ResetMemory();
    }

    /// <summary>Bellekteki backlog ve okuma konumları atılır, bekleyenler dürtülür: her şey store'dan yeniden okunur.</summary>
    private void ResetMemory()
    {
        List<Waiter> kicked = [];
        lock (_lock)
        {
            foreach (var q in _subqueues)
            {
                q.Backlog.Clear();
                q.ParkedMin = Subqueue.NoneParked;
                q.StoreMayHaveMore = true;
                q.LoadedUpTo = LaneCursor.Start;
                q.ForgetFairness();
            }
            _held.Clear(); // store'dan yeniden yüklenecekler
            _notBefore.Clear();
            _parkedCount = 0;
            _releases++; // süren okuma atılsın
            while (TakeWaiterLocked() is { } w)
            {
                kicked.Add(w);
            }
        }
        foreach (var w in kicked)
        {
            w.Kick();
        }
    }

    /// <summary>Lane kapandıysa (sahiplik başka düğüme geçti) <see cref="LaneUnavailableException"/>.</summary>
    private void ThrowIfClosed()
    {
        lock (_lock)
        {
            if (_disposed)
            {
                throw new LaneUnavailableException($"Lane {_key} is no longer hosted on this node.");
            }
        }
    }

    /// <summary>Bir öncelik seviyesinin bellekteki durumu (Temporal: subqueue). Bütün alanlar <see cref="_lock"/> altında.</summary>
    private sealed class Subqueue
    {
        public static readonly LaneCursor NoneParked = new(long.MaxValue, long.MaxValue);

        /// <summary>Bellekteki işler, okunma sırasıyla.</summary>
        public readonly LinkedList<LaneTask> Backlog = new();

        /// <summary>Store'dan bu konuma kadar okundu (ya da yazılıp belleğe alındı).</summary>
        public LaneCursor LoadedUpTo = LaneCursor.Start;

        /// <summary>Store'da okunmamış iş olabilir (ilk kullanımda store'dan yüklenir).</summary>
        public bool StoreMayHaveMore = true;

        /// <summary>Bu seviyede park edilen en küçük iş: kural kalkınca oradan yeniden okunur.</summary>
        public LaneCursor ParkedMin = NoneParked;

        /// <summary>Seviyenin eklenen ve verilen iş hızları (gözlem; seviye ilk kullanıldığında oluşur).</summary>
        public RateWindow? Added, Dispatched;

        /// <summary>Fairness: anahtarın son verilen pass'i (seviye ilk fairness işini aldığında oluşur).</summary>
        public Dictionary<string, long>? Passes;

        /// <summary>
        /// Fairness: sayacı olmayan anahtarın önceki pass'i sayılan değer (store'daki en büyük pass ya da sayaç sıfırlanırken
        /// verilen en büyük pass). Null: henüz okunmadı.
        /// </summary>
        public long? Floor;

        /// <summary>Fairness: bu sahipliğin verdiği en büyük pass.</summary>
        public long MaxAssigned;

        /// <summary>Sahiplik değişince fairness sayacı unutulur (yeni sahip store'dan başlar).</summary>
        public void ForgetFairness()
        {
            Passes = null;
            Floor = null;
            MaxAssigned = 0;
        }
    }

    private Waiter? TakeWaiter()
    {
        lock (_lock)
        {
            return TakeWaiterLocked();
        }
    }

    private void KickOne() => TakeWaiter()?.Kick();

    /// <summary>İptal edilmiş poller'ları atlar (onlara iş verilmez; kendi beklemeleri iptalle biter).</summary>
    private Waiter? TakeWaiterLocked()
    {
        while (_waiters.First is { } node)
        {
            _waiters.Remove(node);
            if (!node.Value.IsCanceled)
            {
                return node.Value;
            }
            node.Value.Complete(null);
        }
        return null;
    }

    /// <summary>Bekleyen poller listede değilse (bir teklif onu aldıysa) false.</summary>
    private bool TryRemoveWaiter(Waiter waiter)
    {
        lock (_lock)
        {
            if (waiter.Node.List is null)
            {
                return false;
            }
            _waiters.Remove(waiter.Node);
            return true;
        }
    }

    // ------------------------------------------------------------------ bekleyen poller

    private readonly record struct WaitOutcome(StartedTask? Started, bool Kicked, bool TimedOut);

    private sealed class Waiter
    {
        private readonly TaskCompletionSource<WaitOutcome> _done = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly CancellationToken _ct;

        public Waiter(PollRequest request, CancellationToken ct)
        {
            Request = request;
            _ct = ct;
            Node = new LinkedListNode<Waiter>(this);
        }

        public PollRequest Request { get; }
        public LinkedListNode<Waiter> Node { get; }
        public bool IsCanceled => _ct.IsCancellationRequested;

        public void Complete(StartedTask? started) => _done.TrySetResult(new WaitOutcome(started, Kicked: false, TimedOut: false));

        public void Kick() => _done.TrySetResult(new WaitOutcome(null, Kicked: true, TimedOut: false));

        /// <summary>
        /// Süre dolar ya da iptal edilirse kendini listeden çıkarmayı dener. Çıkaramazsa bir teklif onu almıştır:
        /// teklifin sonucunu bekler (teklif her yolda Complete ya da Kick çağırır), iş kaybolmaz.
        /// </summary>
        public async ValueTask<WaitOutcome> WaitAsync(TimeSpan timeout, TimeProvider time, Lane lane, CancellationToken ct)
        {
            try
            {
                if (timeout <= TimeSpan.Zero)
                {
                    throw new TimeoutException();
                }
                return await _done.Task.WaitAsync(timeout, time, ct);
            }
            catch (Exception ex) when (ex is TimeoutException or OperationCanceledException)
            {
                if (lane.TryRemoveWaiter(this))
                {
                    if (ex is OperationCanceledException)
                    {
                        throw;
                    }
                    return new WaitOutcome(null, Kicked: false, TimedOut: true);
                }
                var outcome = await _done.Task; // teklif sürüyor: sonucu iptal edilse bile al (başlatılmış iş kaybolmasın)
                if (outcome.Kicked)
                {
                    lane.KickOne(); // bu poller gidiyor: uyandırmayı bir başkasına devret
                    if (ex is OperationCanceledException)
                    {
                        throw;
                    }
                    return new WaitOutcome(null, Kicked: false, TimedOut: true);
                }
                return outcome;
            }
        }
    }
}
