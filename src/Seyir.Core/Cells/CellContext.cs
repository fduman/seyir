using Seyir.Core.Flows;
using Seyir.Core.Ports;
using Seyir.Core.Queues;

namespace Seyir.Core.Cells;

public sealed record CellContextOptions
{
    /// <summary>Bir epoch'un task ID bloğunun boyutu (2^bits). Testler küçük blokla drain yollarını sınar.</summary>
    public int TaskIdBlockBits { get; init; } = 20;

    /// <summary>Kira yenilemeden önce uçuştaki yazıların bitmesi için beklenecek en uzun süre (kural 7: sonsuz bekleme yok).</summary>
    public TimeSpan DrainTimeout { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>Sonucu belirsiz bir kira yazısı için en fazla deneme sayısı.</summary>
    public int MaxLeaseAttempts { get; init; } = 3;

    /// <summary>
    /// Tek bir kira yazısı ya da sonuç okuması için süre sınırı. Kira yazısı çağıranın iptaline bağlı değildir:
    /// gönderildikten sonra iptal edilen bir yazı belirsizlik yaratır, cell'in bellekteki epoch'u geride kalırdı.
    /// </summary>
    public TimeSpan LeaseWriteTimeout { get; init; } = TimeSpan.FromSeconds(10);

    /// <summary>Drain süre sınırı için saat; testlerde sahte saat verilir.</summary>
    public TimeProvider Time { get; init; } = TimeProvider.System;

    /// <summary>Kira yenileme hataları buraya bildirilir (log ve metrik).</summary>
    public INodeEvents Events { get; init; } = NullNodeEvents.Instance;

    /// <summary>Yazı bileti beklemesi buraya sayılır (küme analizi).</summary>
    public NodeCounters Counters { get; init; } = new();
}

/// <summary>
/// Bir cell'in süreç içi sahibi (Temporal: shard context). Kira, epoch, task ID bloğu ve bekleyen yazılar burada.
///
/// Doğruluk kuralları:
/// 1. Okuma sınırı: dispatch okuyucusu commit'i bekleyen yazıların en küçük anahtarını geçemez.
///    Sonucu belirsiz bir yazının anahtarı, kira yenilenip o yazı fence'e takılana kadar sınırı tutar.
/// 3. Kira yenileme: beklenen epoch her zaman bellekteki değerdir. Yenilemeden önce sağlıklı uçuştaki yazılar
///    boşaltılır; yenileme sırasında yeni yazı başlamaz. Tutmazsa ya da sonuç çözülemezse cell bırakılır.
///
/// Bütün durum <see cref="_gate"/> altında değişir. Bekleyen taraflar kapıyı bırakıp değişiklik sinyalini bekler,
/// sonra kapıyı geri alıp koşulu yeniden kontrol eder.
/// </summary>
public sealed class CellContext : IAsyncDisposable
{
    private readonly ICellLeaseStore _leases;
    private readonly CellContextOptions _options;
    private readonly SemaphoreSlim _gate = new(1, 1);
    private readonly PendingWriteTracker _pending = new();
    private readonly PendingWriteTracker _pendingAlarms = new();
    private long _alarmFloorTicks;
    private TaskCompletionSource _changed = NewSignal();
    private TaskIdBlock _taskIds;
    private Blob _state;
    private volatile HashSet<RealmId> _closedRealms;
    private int _ambiguousCount;
    private bool _renewing;
    private long _dispatchLimit;

    private CellContext(CellId cell, ICellLeaseStore leases, CellContextOptions options, Epoch epoch, Guid owner, Blob state)
    {
        Cell = cell;
        _leases = leases;
        _options = options;
        Epoch = epoch;
        Owner = owner;
        _state = state;
        _closedRealms = ClosedRealmsOf(state);
        _taskIds = new TaskIdBlock(epoch, options.TaskIdBlockBits);
        PublishDispatchLimit();
    }

    public CellId Cell { get; }
    public Epoch Epoch { get; private set; }

    /// <summary>
    /// Bu epoch'un ilk task/txn kimliği: daha küçük kimlikle yazılmış bir journal düğümü önceki bir epoch'a aittir ve
    /// o yazının flow kaydı artık commit edilemez (epoch koşulu).
    /// </summary>
    public long EpochFirstTaskId => Epoch.Value << _options.TaskIdBlockBits;

    /// <summary>Bu sahipliğin jetonu; her devralma ve yenilemede yeniden üretilir.</summary>
    public Guid Owner { get; private set; }

    private volatile bool _owned = true;
    private readonly TaskCompletionSource _released = new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>Cell bırakılınca (kira kaybı, yenilenemedi ya da dispose) tamamlanır; işleyiciler beklemeden durabilsin.</summary>
    public Task Released => _released.Task;

    /// <summary>Düğümün iç sayaçları (yazı bileti, kuyruk okumaları).</summary>
    public NodeCounters Counters => _options.Counters;

    /// <summary>İşleyiciler bunu kilitsiz okuyup durur; bu yüzden volatile.</summary>
    public bool IsOwned
    {
        get => _owned;
        private set => _owned = value;
    }

    /// <summary>
    /// Dispatch okuyucusunun okuyabileceği üst sınır (hariç). Kapı altında hesaplanıp yayımlanır; okuyucu
    /// kilitsiz okur. Cell bırakıldıysa sınır donar, bir daha ilerlemez.
    /// </summary>
    public QueueKey DispatchReadLimit => new(0, Volatile.Read(ref _dispatchLimit));

    private readonly long[] _queuedHigh = new long[8]; // kuyruk türüne göre (CellQueueKind byte değeri)
    private long _earliestAlarm = NoAlarm; // NoteQueued ile bildirilen, henüz alınmamış en erken alarm (UTC tick)

    /// <summary><see cref="TakeEarliestAlarm"/>: bildirilmiş alarm yok.</summary>
    public const long NoAlarm = long.MaxValue;

    /// <summary>
    /// Bu sahiplikte yazılan task'ların türlerine göre en yüksek task ID'si. Yazı tamamlandıktan sonra (commit, belirsiz ya
    /// da reddedilmiş; fazladan bir okuma zararsızdır) ve işleyiciler uyandırılmadan önce çağrılır. İşleyiciler kendi
    /// türlerinde okuma konumlarının üstünde task yoksa okumayı atlar: her commit bütün kuyrukları okutmasın. Konumu
    /// ilerletmezler; buraya bildirilmemiş bir task (önceki sahip, unutulmuş bir yazma yolu) boşta bekleme süresi dolunca
    /// okunur, kaybolmaz. Alarmların en erken zamanı ayrıca tutulur (<see cref="TakeEarliestAlarm"/>).
    /// </summary>
    public void NoteQueued(IReadOnlyList<QueuedTask> tasks)
    {
        ArgumentNullException.ThrowIfNull(tasks);
        foreach (var t in tasks)
        {
            if (t.Kind == CellQueueKind.Alarm)
            {
                NoteAlarm(t.Key.FireAtTicks);
            }
            ref long high = ref _queuedHigh[(byte)t.Kind & 7];
            long seen = Volatile.Read(ref high);
            while (t.Key.TaskId > seen)
            {
                long previous = Interlocked.CompareExchange(ref high, t.Key.TaskId, seen);
                if (previous == seen)
                {
                    break;
                }
                seen = previous;
            }
        }
    }

    /// <summary><see cref="NoteQueued"/> ile bildirilen, türün en yüksek task ID'si (hiç yoksa 0).</summary>
    public long QueuedHigh(CellQueueKind kind) => Volatile.Read(ref _queuedHigh[(byte)kind & 7]);

    private void NoteAlarm(long fireAtTicks)
    {
        long seen = Volatile.Read(ref _earliestAlarm);
        while (fireAtTicks < seen)
        {
            long previous = Interlocked.CompareExchange(ref _earliestAlarm, fireAtTicks, seen);
            if (previous == seen)
            {
                break;
            }
            seen = previous;
        }
    }

    /// <summary>
    /// Son çağrıdan beri <see cref="NoteQueued"/> ile bildirilen alarmların en erken zamanını (UTC tick) alır ve sıfırlar;
    /// yoksa <see cref="NoAlarm"/>. Yalnızca alarm işleyicisi çağırır ve kuyruğu okumadan ÖNCE alır: bildirim commit'ten
    /// sonra geldiği için alınmış bir alarm okumada görünür, okuma sırasında commit edilen ise bir sonraki çağrıya kalır.
    /// Okumadan sonra almak, okumanın görmediği bir alarmın bildirimini silerdi.
    /// </summary>
    public long TakeEarliestAlarm() => Interlocked.Exchange(ref _earliestAlarm, NoAlarm);

    /// <summary>
    /// Realm bu cell'de kapatıldı mı (silinen namespace). Kapalı realm'e yazılmaz ve okunmaz. Bir yazı biletini aldıktan
    /// sonra bakan, kapanıştan önce başlamış yazıların bittiğinden ve sonrakilerin kapanışı gördüğünden emin olur:
    /// kapatma kira yenilemesidir (uçuştaki yazıları bekler, epoch'u artırır) ve bu sırada bilet verilmez.
    /// </summary>
    public bool IsRealmClosed(RealmId realm) => _closedRealms.Contains(realm);

    /// <summary>
    /// Realm'i bu cell'de kalıcı olarak kapatır: kira durumuna yazılır, sonraki her sahip devralır. Zaten kapalıysa bir
    /// şey yapmaz. Cell bırakıldıysa (ya da yenileme başarısızsa) false.
    /// </summary>
    public async ValueTask<bool> CloseRealmAsync(RealmId realm, CancellationToken ct)
    {
        await _gate.WaitAsync(ct);
        try
        {
            while (true)
            {
                if (!IsOwned)
                {
                    return false;
                }
                if (_closedRealms.Contains(realm))
                {
                    return true;
                }
                if (_renewing)
                {
                    await WaitForChangeAsync(ct);
                    continue;
                }
                var state = DecodeState(_state);
                state.ClosedRealms.Add(Google.Protobuf.ByteString.CopyFrom(realm.Value.ToByteArray()));
                return await RenewLockedAsync(ct, FlowCodec.Encode(state));
            }
        }
        finally
        {
            _gate.Release();
        }
    }

    private static Protocol.Persistence.CellState DecodeState(Blob state) =>
        state.Data.Length == 0 ? new Protocol.Persistence.CellState() : FlowCodec.Decode(state, Protocol.Persistence.CellState.Parser);

    private static HashSet<RealmId> ClosedRealmsOf(Blob state) =>
        state.Data.Length == 0 ? [] : [.. DecodeState(state).ClosedRealms.Select(b => new RealmId(new Guid(b.Span)))];

    /// <summary>
    /// Cell'i devralır: kayıttaki epoch'u okur ve bir artırır. Kayıttaki değeri beklenen olarak kullanan TEK yer
    /// burasıdır; devralma bilinçli olarak eski sahibi fence'ler. Başka bir düğüm aynı anda devraldıysa null döner.
    /// </summary>
    public static async ValueTask<CellContext?> AcquireAsync(
        CellId cell, ICellLeaseStore leases, Func<Blob> initialState, CellContextOptions? options, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(leases);
        options ??= new CellContextOptions();
        var current = await leases.GetOrCreateAsync(cell, initialState, ct);
        var next = current.Epoch.Next();
        var owner = Guid.CreateVersion7();
        var result = await UpdateResolvingUnknownAsync(leases, options, cell, current.Epoch, next, owner, current.State);
        return result.IsHeld ? new CellContext(cell, leases, options, next, owner, current.State) : null;
    }

    /// <summary>
    /// Bir yazı için ardışık task ID'leri ayırır ve yazıyı bekleyenlere ekler. Dönen bilet için
    /// <see cref="CompleteWriteAsync"/> mutlaka çağrılmalı. Cell bırakıldıysa null döner.
    /// </summary>
    public ValueTask<WriteTicket?> BeginWriteAsync(int taskCount, CancellationToken ct) => BeginWriteAsync(taskCount, earliestAlarm: null, ct);

    /// <summary>
    /// <paramref name="earliestAlarm"/>: yazının alarm kuyruğuna ekleyeceği en erken ateşleme zamanı (yoksa null).
    /// Doğruluk kuralı 2: alarm okuyucusu bu yazı commit edilene kadar o zamanı geçmez; okuyucu zaten daha ileri
    /// okuduysa yazı, alarmlarını <see cref="WriteTicket.AlarmFloorTicks"/>'e öteler (geçmişe yazılan alarm kaybolmaz).
    /// </summary>
    public ValueTask<WriteTicket?> BeginWriteAsync(int taskCount, DateTimeOffset? earliestAlarm, CancellationToken ct)
    {
        // Hızlı yol (kapı boş, ID bloğunda yer var): bekleme yok, ölçülmez ve sayılmaz. Yalnızca gerçekten beklenen yazılar
        // (kapı, kira yenilemesi) NodeCounters'a yazılır: sıcak yolda zaman damgası, ikinci durum makinesi ve paylaşılan sayaç yok.
        var pending = ReserveAsync(taskCount, earliestAlarm, ct);
        return pending.IsCompleted ? pending : WaitedAsync(pending, _options.Time.GetTimestamp());
    }

    private async ValueTask<WriteTicket?> WaitedAsync(ValueTask<WriteTicket?> pending, long started)
    {
        try
        {
            return await pending;
        }
        finally
        {
            _options.Counters.WriteTicketWaited(_options.Time.GetElapsedTime(started));
        }
    }

    private async ValueTask<WriteTicket?> ReserveAsync(int taskCount, DateTimeOffset? earliestAlarm, CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(taskCount, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(taskCount, 1 << _options.TaskIdBlockBits);
        await _gate.WaitAsync(ct);
        try
        {
            while (true)
            {
                if (!IsOwned)
                {
                    return null;
                }
                if (_renewing)
                {
                    await WaitForChangeAsync(ct);
                    continue;
                }
                if (_taskIds.TryReserve(taskCount, out long start))
                {
                    var minKey = new QueueKey(0, start);
                    _pending.Begin(minKey);
                    QueueKey? alarmKey = null;
                    if (earliestAlarm is { } alarm)
                    {
                        // (zaman, 0): aynı zamanlı bütün alarm anahtarlarından küçük ya da eşit; okuyucu bunu geçemez.
                        alarmKey = new QueueKey(Math.Max(alarm.UtcTicks, _alarmFloorTicks), 0);
                        _pendingAlarms.Begin(alarmKey.Value);
                    }
                    PublishDispatchLimit();
                    return new WriteTicket(Epoch, start, start + taskCount, minKey, _alarmFloorTicks, alarmKey);
                }
                if (!await RenewLockedAsync(ct))
                {
                    return null;
                }
            }
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>
    /// Yazının sonucu belli oldu ya da belirsiz kaldı. İptal edilemez: bir bilet asla açık kalmamalıdır.
    /// Sonuç belirsizse yazının anahtarı okuma sınırını tutmaya devam eder; kira yenilenir (önce diğer sağlıklı
    /// yazılar boşaltılır) ve geciken yazı artık eski epoch'u taşıdığı için fence'e takılır. Ancak ondan sonra
    /// bilet kapanır ve okuma sınırı ilerler.
    /// </summary>
    public async ValueTask CompleteWriteAsync(WriteTicket ticket, bool outcomeKnown)
    {
        await _gate.WaitAsync(CancellationToken.None);
        try
        {
            if (!outcomeKnown)
            {
                await FenceAmbiguousWriteLockedAsync(ticket);
            }

            // Sonuç belli, ya da epoch ilerledi (geciken yazı fence'e takılır), ya da cell bırakıldı (sınır donmuş).
            _pending.Complete(ticket.MinKey);
            if (ticket.AlarmMinKey is { } alarmKey)
            {
                _pendingAlarms.Complete(alarmKey);
            }
            PublishDispatchLimit();
            Signal();
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>
    /// Alarm okuyucusunun bu turda okuyabileceği üst sınırı (hariç) hesaplar ve yayımlar: zamanı gelmiş
    /// (<paramref name="now"/> dahil) alarmlar, commit'i bekleyen yazıların en erken alarmını geçmeden.
    /// Sınır hiç geri gitmez; bundan sonra başlayan yazılar alarmlarını en az bu zamana öteler.
    /// Cell bırakıldıysa null döner (okuyucu durmalı).
    /// </summary>
    public async ValueTask<QueueKey?> AdvanceAlarmReadLimitAsync(DateTimeOffset now, CancellationToken ct)
    {
        await _gate.WaitAsync(ct);
        try
        {
            if (!IsOwned)
            {
                return null;
            }
            var limit = _pendingAlarms.ExclusiveReadLimit(new QueueKey(now.UtcTicks + 1, 0));
            if (limit.FireAtTicks > _alarmFloorTicks)
            {
                _alarmFloorTicks = limit.FireAtTicks;
            }
            return new QueueKey(_alarmFloorTicks, 0);
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>
    /// Store, eski epoch'lu bir bilet için "kira kaybı" döndürdüyse bu gerçek bir kayıp değildir: bilet, cell'in
    /// kendi yenilemesiyle fence'lenmiştir. Çağıran yalnızca güncel epoch'lu biletlerde kaybı ciddiye alır.
    /// </summary>
    public bool IsFencedByOwnRenewal(WriteTicket ticket) => IsOwned && ticket.Epoch < Epoch;

    private async ValueTask FenceAmbiguousWriteLockedAsync(WriteTicket ticket)
    {
        _ambiguousCount++;
        Signal(); // drain bekleyen bir yenileme varsa: bu yazı artık beklenmeyecek, koşulu yeniden kontrol etsin
        try
        {
            // Yazı bu epoch'la gönderildiyse onu fence'lemek için epoch artmalı. Başka bir yenileme sürüyorsa onu bekle.
            while (IsOwned && ticket.Epoch == Epoch)
            {
                if (_renewing)
                {
                    await WaitForChangeAsync(CancellationToken.None);
                    continue;
                }
                await RenewLockedAsync(CancellationToken.None);
            }
        }
        finally
        {
            _ambiguousCount--;
        }
    }

    /// <summary>
    /// Gate tutulurken çağrılır; dönüşte gate yine tutulur. <paramref name="newState"/>: kira durumu bu yenilemeyle
    /// değişir (verilmezse aynı kalır).
    /// </summary>
    private async ValueTask<bool> RenewLockedAsync(CancellationToken ct, Blob? newState = null)
    {
        _renewing = true;
        try
        {
            // Sağlıklı uçuştaki yazılar eski epoch'u koşul olarak taşıyor; önce bitmelerini bekle.
            // Belirsiz yazılar beklenmez: onları fence'lemek yenilemenin amacıdır.
            long started = _options.Time.GetTimestamp();
            while (HealthyInFlight > 0)
            {
                var remaining = _options.DrainTimeout - _options.Time.GetElapsedTime(started);
                if (remaining > TimeSpan.Zero && await WaitForChangeAsync(ct, remaining))
                {
                    continue;
                }
                if (HealthyInFlight > 0) // süre doldu ve hâlâ bekleyen var
                {
                    ReleaseCell();
                    return false;
                }
            }

            var next = Epoch.Next();
            var owner = Guid.CreateVersion7();
            LeaseResult result;
            try
            {
                // Çağıranın iptali buraya taşınmaz (bkz. LeaseWriteTimeout).
                result = await UpdateResolvingUnknownAsync(_leases, _options, Cell, Epoch, next, owner, newState ?? _state);
            }
            catch (Exception ex)
            {
                // Sonuç çözülemedi: kiranın bizde olduğundan emin değiliz, cell'i bırak.
                _options.Events.LeaseRenewalFailed(Cell, Epoch, ex);
                ReleaseCell();
                return false;
            }

            if (!result.IsHeld)
            {
                _options.Events.LeaseRenewalFailed(Cell, Epoch, null); // başka bir sahip devraldı
                ReleaseCell();
                return false;
            }
            Epoch = next;
            Owner = owner;
            if (newState is { } changed)
            {
                _state = changed;
                _closedRealms = ClosedRealmsOf(changed);
            }
            _taskIds = new TaskIdBlock(next, _options.TaskIdBlockBits);
            PublishDispatchLimit();
            return true;
        }
        finally
        {
            _renewing = false;
            Signal();
        }
    }

    /// <summary>
    /// Kira yazısının sonucu bilinmiyorsa bunu asla "kira kaybı" saymaz; kayıttaki epoch ve jetona bakar.
    /// Epoch + jeton bizimse yazı işlemiştir. Epoch hâlâ beklenen değerse yazı işlememiştir, yeniden denenir.
    /// Başka bir değerse kira başkasına geçmiştir. Denemeler biterse kayıp sayılır (cell bırakılır).
    /// </summary>
    private static async ValueTask<LeaseResult> UpdateResolvingUnknownAsync(
        ICellLeaseStore leases, CellContextOptions options, CellId cell, Epoch expected, Epoch next, Guid owner, Blob state)
    {
        for (int attempt = 1; attempt <= options.MaxLeaseAttempts; attempt++)
        {
            try
            {
                using var write = new CancellationTokenSource(options.LeaseWriteTimeout, options.Time);
                return await leases.UpdateAsync(cell, expected, next, owner, state, write.Token);
            }
            catch (CommitOutcomeUnknownException)
            {
                using var read = new CancellationTokenSource(options.LeaseWriteTimeout, options.Time);
                var probe = await leases.AssertLeaseAsync(cell, next, owner, read.Token);
                if (probe.IsHeld)
                {
                    return probe;
                }
                if (probe.Actual != expected)
                {
                    return LeaseResult.Lost(probe.Actual);
                }
            }
        }
        return LeaseResult.Lost(expected);
    }

    /// <summary>Drain'in beklediği yazılar: belirsiz olanlar hariç uçuştaki yazılar.</summary>
    private int HealthyInFlight => _pending.Count - _ambiguousCount;

    private void ReleaseCell()
    {
        IsOwned = false; // okuma sınırı bundan sonra yayımlanmaz, donar
        _released.TrySetResult();
    }

    private void PublishDispatchLimit()
    {
        if (IsOwned)
        {
            var limit = _pending.ExclusiveReadLimit(new QueueKey(0, _taskIds.Next));
            Volatile.Write(ref _dispatchLimit, limit.TaskId);
        }
    }

    private void Signal()
    {
        var previous = _changed;
        _changed = NewSignal();
        previous.TrySetResult();
    }

    /// <summary>Gate'i bırakır, bir değişiklik sinyali (ya da süre dolumu) bekler, gate'i geri alır.</summary>
    private async ValueTask<bool> WaitForChangeAsync(CancellationToken ct, TimeSpan? timeout = null)
    {
        var changed = _changed.Task;
        _gate.Release();
        try
        {
            if (timeout is { } t)
            {
                using var delayCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
                var delay = Task.Delay(t, _options.Time, delayCts.Token);
                bool signalled = await Task.WhenAny(changed, delay) == changed;
                await delayCts.CancelAsync(); // sinyal önce geldiyse zamanlayıcı yaşamaya devam etmesin
                ct.ThrowIfCancellationRequested(); // iptal, süre dolumu sayılıp cell bırakılmasın
                return signalled;
            }
            await changed.WaitAsync(ct);
            return true;
        }
        finally
        {
            await _gate.WaitAsync(CancellationToken.None);
        }
    }

    private static TaskCompletionSource NewSignal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>
    /// Store bu düğümün epoch'unu reddetti ve bu kendi yenilememiz değil: kira başkasına geçmiş. Cell bırakılır;
    /// okuma sınırları donar, işleyiciler durur (eski sahip yeni sahibin task'larını işleyip silmesin).
    /// </summary>
    /// <returns>false: araya kendi yenilememiz girmiş (bilet artık eski epoch'lu); çağıran yeniden denemeli.</returns>
    public ValueTask<bool> MarkLostAsync(WriteTicket rejected) => MarkLostAsync(rejected.Epoch);

    /// <summary>
    /// <paramref name="rejected"/> epoch'uyla yapılan bir fence'li işlem (ör. kuyruk silmesi) reddedildi. Kendi
    /// yenilememiz araya girdiyse false (yeni epoch'la yeniden denenmeli; yenileme kapıyı tutarken epoch'u
    /// güncellediği için kapı alındığında görülür); değilse cell bırakılır ve true.
    /// </summary>
    public async ValueTask<bool> MarkLostAsync(Epoch rejected)
    {
        await _gate.WaitAsync(CancellationToken.None);
        try
        {
            if (rejected != Epoch && IsOwned)
            {
                return false;
            }
            ReleaseCell();
            Signal();
            return true;
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>
    /// Kiranın hâlâ bu sahiplikte olduğunu store'dan doğrular (Temporal: shard AssertOwnership). Bellekteki duruma dayanan
    /// ama yazmayan bir sonuç (ör. "bayat") dönülmeden önce kullanılır: bu düğüm farkında olmadan devredilmişse yeni
    /// sahibin durumu yerine eskisiyle cevap verilmesin. Kira başkasındaysa cell bırakılır ve false.
    /// </summary>
    public async ValueTask<bool> AssertOwnedAsync(CancellationToken ct)
    {
        for (int attempt = 0; attempt < 2; attempt++)
        {
            Epoch epoch;
            Guid owner;
            await _gate.WaitAsync(ct);
            try
            {
                if (!IsOwned)
                {
                    return false;
                }
                (epoch, owner) = (Epoch, Owner);
            }
            finally
            {
                _gate.Release();
            }
            var result = await _leases.AssertLeaseAsync(Cell, epoch, owner, ct);
            if (result.IsHeld)
            {
                return true;
            }
            if (await MarkLostAsync(epoch))
            {
                return false;
            }
            // Arada kendi yenilememiz epoch'u ilerletti: yeni değerlerle bir kez daha.
        }
        return IsOwned;
    }

    public async ValueTask DisposeAsync()
    {
        await _gate.WaitAsync(CancellationToken.None);
        try
        {
            ReleaseCell();
            Signal();
        }
        finally
        {
            _gate.Release();
        }
    }
}

/// <summary>
/// Bir yazı için ayrılan task ID aralığı [Start, End) ve yazının taşıyacağı epoch koşulu.
/// <see cref="AlarmFloorTicks"/>: bu yazının alarmları en erken bu zamana yazılır (kural 2);
/// <see cref="AlarmMinKey"/>: yazının alarm okuyucusunu tuttuğu anahtar (alarm yoksa null).
/// </summary>
public readonly record struct WriteTicket(Epoch Epoch, long Start, long End, QueueKey MinKey, long AlarmFloorTicks = 0, QueueKey? AlarmMinKey = null);
