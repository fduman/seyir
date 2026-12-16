using System.Collections.Concurrent;
using Seyir.Core.Cells;
using Seyir.Core.Flows;
using Seyir.Core.Lanes;
using Seyir.Core.Ports;
using Seyir.Protocol.Persistence;

namespace Seyir.Core.Queues;

/// <summary>Bir giden çağrının nasıl bittiği. Her durumda sonuç (ya da yeniden deneme alarmı) flow'a yazılmıştır ve task silinebilir.</summary>
public enum OutboundResult : byte
{
    /// <summary>Hedef cevap verdi (işlemin kendisi başarısız olsa da).</summary>
    Answered,
    /// <summary>Hedefin hatası: zaman aşımı ya da yeniden denenebilir handler hatası. Kesici sayar.</summary>
    TargetFailed,
    /// <summary>Hedefe gidilmedi: kayıt bayat, flow kapalı ya da endpoint yok.</summary>
    NotCalled,
    /// <summary>Cell kaybedildi; işleyici durmalı.</summary>
    CellLost,
}

/// <summary>Task'ın neden alarma ertelendiği.</summary>
public enum OutboundDeferral : byte
{
    /// <summary>Hedefin bellekteki sırası dolu.</summary>
    QueueFull,
    /// <summary>Hedefin devre kesicisi açık.</summary>
    BreakerOpen,
    /// <summary>Hedefin lane'ine ulaşılamıyor ya da lane dolu; pencerede birkaç kez denendi.</summary>
    Unreachable,
}

/// <summary>Giden çağrıları yapan yer (motor ve iletim). En az bir kez çağrılır; aynı çağrı düğüm değişince yinelenebilir.</summary>
public interface IOutboundHandler
{
    /// <summary>
    /// Çağrıyı yapar ve sonucunu flow'a yazar. İstisna: sonuç yazılamadı ya da çağrının hedefe ulaşıp ulaşmadığı bilinmiyor;
    /// task yapılmamış sayılır ve geri çekilerek yeniden denenir. <paramref name="ct"/>'yi gözetmelidir: cell bırakılırken beklenir.
    /// </summary>
    ValueTask<OutboundResult> CallAsync(OutboundRecord record, CancellationToken ct);

    /// <summary>Çağrıyı bir alarmla erteler (bkz. <see cref="OutboundProcessor.DeferDelay"/>); kayıt bayatsa bir şey yazmaz. false: cell kaybedildi.</summary>
    ValueTask<bool> DeferAsync(OutboundRecord record, OutboundDeferral reason, CancellationToken ct);
}

/// <summary>Giden çağrı kuyruğunun sınırları (hepsi cell başına).</summary>
public sealed record OutboundOptions
{
    /// <summary>Aynı anda açık en çok çağrı.</summary>
    public int MaxOpen { get; init; } = 256;

    /// <summary>Açık çağrıların girdilerinin toplamı. Tek başına bundan büyük bir girdi, başka açık çağrı yokken geçer.</summary>
    public long MaxOpenInputBytes { get; init; } = 64L * 1024 * 1024;

    /// <summary>Silinmemiş en çok task (en eski bitmemiş task ile okuma konumu arası); dolunca okuma durur.</summary>
    public int MaxSpan { get; init; } = 4096;

    /// <summary>Bir hedefe aynı anda açık en çok çağrı.</summary>
    public int MaxOpenPerDestination { get; init; } = 32;

    /// <summary>Bir hedefin bellekte bekleyen en çok task'ı; taşanlar alarma ertelenir.</summary>
    public int MaxWaitingPerDestination { get; init; } = 256;

    /// <summary>Aynı anda yazılan en çok erteleme.</summary>
    public int MaxDeferrals { get; init; } = 8;

    /// <summary>
    /// Bildirim gelmeden kuyruğa yeniden bakma aralığı. Öbür kuyruklarınkinden uzundur: Nexus kullanmayan kümede bu kuyruk
    /// yalnızca bu emniyet okumasıyla yük getirir.
    /// </summary>
    public TimeSpan IdleDelay { get; init; } = TimeSpan.FromSeconds(60);
}

/// <summary>
/// Giden çağrı (Nexus) kuyruğunun işleyicisi (Temporal: outbound queue processor). Task'lar saniyelerce sürebildiği için sayfa
/// sayfa değil, <b>kayan pencereyle</b> işlenir: okunan ve henüz silinmemiş task'lar bellekte durur, açık çağrılar sürerken yenileri
/// okunur ve bir task'ın hatası öbürlerini durdurmaz.
/// <para>
/// Yalıtım: task'lar hedeflerine (<see cref="OutboundDestination"/>) göre sıraya girer; hedef başına açık çağrı sınırlıdır ve
/// hedefler sırayla seçilir. Sırası dolan, kesicisi açık (<see cref="OutboundBreakers"/>) ya da lane'ine birkaç denemede
/// ulaşılamayan hedefin task'ları alarma ertelenir: yavaş bir hedef pencereyi dolduramaz, baştaki task'ı da tutamaz. Task'lar arasında sıra garantisi yoktur.
/// </para>
/// <para>
/// Silme yalnızca baştan kesintisiz biten önek için yapılır (<see cref="PageProcessor"/>'daki gibi ertelenip birleştirilir). Düğüm
/// ölürse önekten sonra bitenler yeni sahipte yeniden okunur; işleyici onları flow durumundan tanıyıp çağırmaz.
/// </para>
/// <para>Bütün durum tek döngüye aittir; çağrılar sonuçlarını <see cref="_finished"/> ile döngüye verir.</para>
/// </summary>
public sealed class OutboundProcessor
{
    /// <summary>Deneme çağrısının sonucu başka bir cell'den gelebilir: beklenirken bu aralıkla bakılır.</summary>
    private static readonly TimeSpan ProbeRecheck = TimeSpan.FromSeconds(1);

    /// <summary>Hedef düzeldikten sonra ertelenmiş bir çağrının en çok bekleyeceği süre (Temporal: yeniden zamanlamanın üst sınırı 3 dk).</summary>
    private static readonly TimeSpan MaxDeferDelay = TimeSpan.FromMinutes(3);

    /// <summary>Ulaşılamayan lane genellikle saniyeler içinde yeni sahibine kavuşur: ertelemesi uzamaz.</summary>
    private static readonly TimeSpan MaxUnreachableDelay = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Lane'ine ulaşılamayan çağrı bu kadar denemeden sonra alarma ertelenir. Daha azı, lane'in olağan el değiştirmesinde her
    /// çağrıya iki yazı ekletirdi.
    /// </summary>
    public const int UnreachableAttempts = 3;

    /// <summary>Kapanışta biten çağrılar için en uzun tek bekleme: bildirim kaçsa bile kapanış takılmaz.</summary>
    private static readonly TimeSpan DrainRecheck = TimeSpan.FromSeconds(1);

    private readonly CellContext _cell;
    private readonly ICellQueueStore _queue;
    private readonly IOutboundHandler _handler;
    private readonly OutboundBreakers _breakers;
    private readonly QueueProcessorOptions _options;
    private readonly OutboundOptions _limits;
    private readonly WakeSignal _wake = new();
    private readonly ConcurrentQueue<Finished> _finished = new();
    private readonly long _origin;

    // Okunmuş, silinmemiş task'lar, anahtar sırasıyla. Baştaki bitmemiştir (bitince önek ilerler).
    private readonly Queue<Entry> _span = new();
    private readonly Dictionary<OutboundDestination, Destination> _destinations = [];
    private readonly Queue<Destination> _ready = new(); // bekleyeni ve boş kotası olan hedefler; her biri en çok bir kez
    private readonly Queue<Entry> _deferrals = new();
    private readonly PriorityQueue<Entry, TimeSpan> _delayed = new(); // hata sonrası geri çekilenler
    private int _open;
    private int _deferring;
    private long _openInputBytes;
    private QueueKey _readFrom = QueueKey.Min;
    private TimeSpan _forceReadAt; // zorunlu okuma anı (ilk tur, dolu sayfanın devamı, emniyet)
    private TimeSpan _readRetryAt;
    private int _readFailures;
    private TimeSpan _lastHandled = TimeSpan.MinValue; // park kanıtı: son başarıyla işlenen task
    private readonly List<Entry> _toPark = [];
    private bool _stopping;
    private TimeSpan? _recheckAt;

    // Bitmiş ama silinmemiş önek: [_deletedTo, _doneTo).
    private QueueKey _deletedTo = QueueKey.Min;
    private QueueKey _doneTo = QueueKey.Min;
    private int _undeleted;
    private TimeSpan _undeletedSince;
    private TimeSpan _deleteRetryAt;
    private int _deleteFailures;

    public OutboundProcessor(CellContext cell, ICellQueueStore queue, IOutboundHandler handler, OutboundBreakers breakers,
        QueueProcessorOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(cell);
        ArgumentNullException.ThrowIfNull(queue);
        ArgumentNullException.ThrowIfNull(handler);
        ArgumentNullException.ThrowIfNull(breakers);
        _cell = cell;
        _queue = queue;
        _handler = handler;
        _breakers = breakers;
        _options = options ?? new QueueProcessorOptions();
        _limits = _options.Outbound;
        _origin = _options.Time.GetTimestamp();
        Lag = new QueueLag(_options.Time);
    }

    /// <summary>
    /// İşleyici ne kadar geride: okunmamış iş var (pencere dolu ya da okuma hata veriyor). Hedefini bekleyen çağrı geride kalmak
    /// sayılmaz: yavaşlık hedefindir.
    /// </summary>
    public QueueLag Lag { get; }

    /// <summary>Açık çağrı sayısı (gözlem).</summary>
    public int Open => Volatile.Read(ref _open);

    /// <summary>Yeni bir yazı commit edildi.</summary>
    public void Notify() => _wake.Set();

    /// <summary>
    /// Ertelenen task'ın alarmının gecikmesi: kesici açıksa açık kalma süresinden, yoksa 1 sn'den başlar; her ertelemede iki
    /// katına çıkar, en çok 3 dk (lane'e ulaşılamıyorsa 30 sn). Sapma yalnızca yukarıdır (%20'ye kadar): kesici açılmadan dönülmez.
    /// </summary>
    public static TimeSpan DeferDelay(OutboundDeferral reason, int previousDeferrals, TimeSpan openDuration, double jitter)
    {
        var first = reason == OutboundDeferral.BreakerOpen ? openDuration : TimeSpan.FromSeconds(1);
        var delay = first * (1L << Math.Clamp(previousDeferrals, 0, 20));
        var max = reason == OutboundDeferral.Unreachable ? MaxUnreachableDelay : MaxDeferDelay;
        return (delay < max ? delay : max) * (1 + 0.2 * Math.Clamp(jitter, 0, 1));
    }

    public async Task RunAsync(CancellationToken ct)
    {
        using var calls = CancellationTokenSource.CreateLinkedTokenSource(ct);
        try
        {
            await LoopAsync(calls.Token);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
        }
        catch (CellLostException)
        {
        }
        finally
        {
            _stopping = true;
            await calls.CancelAsync(); // açık çağrılar bırakılır; yeni sahip aynı istekleri yineler
            TakeFinished(); // döngü son bildirimi tüketip çıkmış olabilir: beklemeden önce bakılır
            while (_open + _deferring > 0)
            {
                await _wake.WaitAsync(DrainRecheck, _options.Time, CancellationToken.None);
                TakeFinished();
            }
            await DeleteOnExitAsync();
            Lag.Idle();
        }
    }

    private TimeSpan Now => _options.Time.GetElapsedTime(_origin);

    private async Task LoopAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested && _cell.IsOwned)
        {
            try
            {
                if (!TakeFinished())
                {
                    return; // cell kaybedildi
                }
                await ParkAsync(ct);
                await DeleteDoneAsync(ct);
                await ReadAsync(ct);
                ReleaseDelayed();
                _recheckAt = null;
                StartCalls(ct);
                StartDeferrals(ct);
                var wait = NextWake() - Now;
                if (wait > TimeSpan.Zero)
                {
                    // En az 1 ms: 0'a yuvarlanıp anında dönen bekleme sıcak döngü yapmasın.
                    await _wake.WaitAsync(Later(wait, TimeSpan.FromMilliseconds(1)), _options.Time, ct);
                }
            }
            catch (Exception ex) when (IsRetryable(ex, ct))
            {
                // Beklenen hatalar yerinde ele alınır; beklenmeyen biri işleyiciyi öldürmesin.
                _options.Events.QueueProcessorFailed(_cell.Cell, CellQueueKind.Outbound, 1, ex);
                await Task.Delay(_options.ErrorDelay, _options.Time, ct);
            }
        }
    }

    /// <summary>Beklemeden yapılacak iş yoksa uyanılacak an. Biten çağrı, erteleme ve yeni yazı ayrıca uyandırır.</summary>
    private TimeSpan NextWake()
    {
        var at = TimeSpan.MaxValue;
        if (_span.Count < _limits.MaxSpan)
        {
            at = Later(_forceReadAt, _readRetryAt);
            if (_readFailures == 0 && HasUnread)
            {
                return TimeSpan.Zero;
            }
        }
        if (_undeleted > 0)
        {
            at = Earlier(at, Later(_undeletedSince + _options.CompleteDelay, _deleteRetryAt));
        }
        if (_delayed.TryPeek(out _, out var due))
        {
            at = Earlier(at, due);
        }
        return _recheckAt is { } recheck ? Earlier(at, recheck) : at == TimeSpan.MaxValue ? Now + _limits.IdleDelay : at;
    }

    private static TimeSpan Earlier(TimeSpan a, TimeSpan b) => a < b ? a : b;

    private static TimeSpan Later(TimeSpan a, TimeSpan b) => a > b ? a : b;

    private bool HasUnread => _cell.QueuedHigh(CellQueueKind.Outbound) >= _readFrom.TaskId && _cell.DispatchReadLimit > _readFrom;

    private async ValueTask ReadAsync(CancellationToken ct)
    {
        int room = Math.Min(_options.BatchSize, _limits.MaxSpan - _span.Count);
        var now = Now;
        bool force = now >= _forceReadAt;
        var limit = _cell.DispatchReadLimit;
        if (now < _readRetryAt || !(force || _cell.QueuedHigh(CellQueueKind.Outbound) >= _readFrom.TaskId))
        {
            return;
        }
        if (room <= 0)
        {
            Lag.Busy(); // pencere dolu: en eski çağrı bitene kadar okunamaz
            return;
        }
        if (limit <= _readFrom)
        {
            if (force)
            {
                _forceReadAt = now + _limits.IdleDelay; // sınırın altındaki her şey okundu
            }
            return;
        }
        QueuePage page;
        try
        {
            page = await _queue.ReadAsync(_cell.Cell, CellQueueKind.Outbound, _readFrom, limit, room, ct);
        }
        catch (Exception ex) when (IsRetryable(ex, ct))
        {
            Lag.Busy();
            _options.Events.QueueProcessorFailed(_cell.Cell, CellQueueKind.Outbound, ++_readFailures, ex);
            _readRetryAt = Now + QueueProcessorDelay.Backoff(_options, _readFailures);
            _forceReadAt = TimeSpan.Zero;
            return;
        }
        _readFailures = 0;
        _cell.Counters.QueueReads.Record(CellQueueKind.Outbound, force ? QueueReadReason.Forced : QueueReadReason.Notified, page.Tasks.Count);
        foreach (var task in page.Tasks)
        {
            var entry = new Entry(task);
            _span.Enqueue(entry);
            Admit(entry);
        }
        _readFrom = page.NextKey ?? limit; // dolmayan sayfa: sınırın altında başka task yok
        _forceReadAt = page.NextKey is null ? Now + _limits.IdleDelay : TimeSpan.Zero;
        if (page.NextKey is null)
        {
            Lag.Idle();
        }
        else
        {
            Lag.Busy();
        }
    }

    /// <summary>Yeni okunan task hedefinin sırasına girer; sıra doluysa alarma ertelenir.</summary>
    private void Admit(Entry entry)
    {
        BeginAttempt(entry);
        try
        {
            entry.Record = FlowCodec.Decode(entry.Payload, OutboundRecord.Parser);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            Retry(entry, ex); // çözülemeyen kayıt: kimseyi bekletmeden park kuralına girer
            return;
        }
        var key = new OutboundDestination(entry.Record.RealmId, entry.Record.EndpointId);
        if (!_destinations.TryGetValue(key, out var destination))
        {
            _destinations[key] = destination = new Destination(key);
        }
        entry.Destination = destination;
        if (destination.Waiting.Count + destination.Delayed >= _limits.MaxWaitingPerDestination)
        {
            Defer(entry, OutboundDeferral.QueueFull);
            return;
        }
        destination.Waiting.Enqueue(entry);
        MarkReady(destination);
    }

    private void MarkReady(Destination destination)
    {
        if (!destination.Ready && destination.Waiting.Count > 0 && destination.Open < _limits.MaxOpenPerDestination)
        {
            destination.Ready = true;
            _ready.Enqueue(destination);
        }
    }

    private void Forget(Destination destination)
    {
        if (!destination.Ready && destination.Waiting.Count == 0 && destination.Open == 0 && destination.Delayed == 0)
        {
            _destinations.Remove(destination.Key);
        }
    }

    private void Defer(Entry entry, OutboundDeferral reason)
    {
        entry.Deferral = reason;
        entry.Destination = null; // artık hedefin kotasına dahil değil; hedef kaydı unutulup yeniden kurulabilir
        _deferrals.Enqueue(entry);
    }

    /// <summary>Hedefler sırayla: her turda hedef başına bir çağrı; biri kotasını ya da kesicisini beklerken öbürleri ilerler.</summary>
    private void StartCalls(CancellationToken ct)
    {
        List<Destination>? skipped = null;
        while (_open < _limits.MaxOpen && _ready.TryDequeue(out var destination))
        {
            destination.Ready = false;
            if (!destination.Waiting.TryPeek(out var entry))
            {
                Forget(destination);
                continue;
            }
            long bytes = Math.Max(0, entry.Record!.InputBytes);
            if (_openInputBytes > 0 && _openInputBytes + bytes > _limits.MaxOpenInputBytes)
            {
                (skipped ??= []).Add(destination); // bir çağrı bitince (döngü uyanır) yeniden bakılır
                continue;
            }
            var decision = _breakers.TryAcquire(destination.Key, out long permit);
            if (decision == BreakerDecision.Wait)
            {
                (skipped ??= []).Add(destination);
                _recheckAt = Now + ProbeRecheck;
                continue;
            }
            if (decision == BreakerDecision.Reject)
            {
                while (destination.Waiting.TryDequeue(out var waiting))
                {
                    Defer(waiting, OutboundDeferral.BreakerOpen);
                }
                Forget(destination);
                continue;
            }
            destination.Waiting.Dequeue();
            destination.Open++;
            Volatile.Write(ref _open, _open + 1);
            _openInputBytes += bytes;
            BeginAttempt(entry);
            _ = CallAsync(entry, permit, ct);
            MarkReady(destination);
        }
        foreach (var destination in skipped ?? [])
        {
            MarkReady(destination);
        }
    }

    private async Task CallAsync(Entry entry, long permit, CancellationToken ct)
    {
        OutboundResult result = default;
        Exception? error = null;
        var record = entry.Record!;
        using (var span = SeyirTracing.Source.HasListeners()
            ? SeyirTracing.StartDetachedTask(record.Cancel is null ? "NexusOperationInvocation" : "NexusOperationCancelation", record.FlowId, record.RunId, entry.Key.TaskId) : null)
        {
            try
            {
                result = await _handler.CallAsync(record, ct);
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                error = ex;
                SeyirTracing.Fail(span, ex, PageProcessor.IsTransient(ex));
            }
        }
        _finished.Enqueue(new Finished(entry, permit, result, error));
        _wake.Set();
    }

    private void StartDeferrals(CancellationToken ct)
    {
        while (_deferring < _limits.MaxDeferrals && _deferrals.TryDequeue(out var entry))
        {
            _deferring++;
            BeginAttempt(entry);
            _ = DeferAsync(entry, ct);
        }
    }

    private async Task DeferAsync(Entry entry, CancellationToken ct)
    {
        OutboundResult result = OutboundResult.NotCalled;
        Exception? error = null;
        try
        {
            if (!await _handler.DeferAsync(entry.Record!, entry.Deferral!.Value, ct))
            {
                result = OutboundResult.CellLost;
            }
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            error = ex;
        }
        _finished.Enqueue(new Finished(entry, 0, result, error));
        _wake.Set();
    }

    /// <summary>Biten çağrı ve ertelemeleri işler, öneki ilerletir. false: cell kaybedildi.</summary>
    private bool TakeFinished()
    {
        bool owned = true;
        while (_finished.TryDequeue(out var finished))
        {
            var entry = finished.Entry;
            if (entry.Deferral is null)
            {
                var destination = entry.Destination!;
                destination.Open--;
                Volatile.Write(ref _open, _open - 1);
                _openInputBytes -= Math.Max(0, entry.Record!.InputBytes);
                _breakers.Report(destination.Key, finished.Permit, finished switch
                {
                    { Error: null, Result: OutboundResult.Answered } => BreakerReport.Success,
                    { Error: null, Result: OutboundResult.TargetFailed } => BreakerReport.Failure,
                    _ => BreakerReport.Neutral,
                });
                MarkReady(destination);
            }
            else
            {
                _deferring--;
            }
            if (finished.Error is { } error)
            {
                if (error is CellLostException)
                {
                    owned = false;
                }
                else
                {
                    Retry(entry, error);
                }
            }
            else if (finished.Result == OutboundResult.CellLost)
            {
                owned = false;
            }
            else
            {
                _lastHandled = Now;
                Complete(entry);
            }
            if (entry.Destination is { } done)
            {
                Forget(done);
            }
        }
        AdvancePrefix();
        return owned;
    }

    private void AdvancePrefix()
    {
        while (_span.TryPeek(out var head) && head.Done)
        {
            _span.Dequeue();
            _doneTo = PageProcessor.After(head.Key);
            if (_undeleted++ == 0)
            {
                _undeletedSince = Now;
            }
        }
    }

    /// <summary>Park kanıtı deneme <b>başlarken</b> alınır: sistemik bir arıza geçerken sürmekte olan deneme kanıt sayılmasın.</summary>
    private void BeginAttempt(Entry entry) => entry.OthersWorked = entry.FirstHardFailure is { } first && _lastHandled > first;

    private static void Complete(Entry entry)
    {
        entry.Done = true;
        entry.Record = null; // önek ilerleyene kadar yalnızca anahtarı gerekir
        entry.Payload = default;
    }

    /// <summary>
    /// Task yapılmamış kalır, geri çekilir; pencere sürer. Eşiği dolduran (<see cref="QueueProcessorOptions.MaxTaskAttempts"/> ve
    /// <see cref="QueueProcessorOptions.MinParkAge"/>) task, ilk hatasından sonra başka bir task işlenebildiyse park edilir: sorun
    /// ondadır. Kanıt yoksa sorun sistemiktir, kimse park edilmez.
    /// </summary>
    private void Retry(Entry entry, Exception error)
    {
        if (_stopping)
        {
            return;
        }
        entry.Failures++;
        if (!PageProcessor.IsTransient(error))
        {
            entry.Error = error;
            entry.HardFailures++;
            entry.FirstHardFailure ??= Now;
            if (entry.OthersWorked && entry.HardFailures >= _options.MaxTaskAttempts && Now - entry.FirstHardFailure >= _options.MinParkAge)
            {
                _toPark.Add(entry);
            }
        }
        _options.Events.QueueProcessorFailed(_cell.Cell, CellQueueKind.Outbound, entry.Failures, error);
        if (entry.Destination is { } destination)
        {
            if (error is LaneUnavailableException && entry.Failures >= UnreachableAttempts)
            {
                Defer(entry, OutboundDeferral.Unreachable); // pencerede kalsa önek ilerlemez, öbür hedefler de dururdu
                Forget(destination);
                return;
            }
            destination.Delayed++;
        }
        _delayed.Enqueue(entry, Now + QueueProcessorDelay.Backoff(_options, entry.Failures));
    }

    private void ReleaseDelayed()
    {
        var now = Now;
        while (_delayed.TryPeek(out var entry, out var due) && due <= now)
        {
            _delayed.Dequeue();
            if (entry.Done)
            {
                continue; // park edildi
            }
            if (entry.Deferral is not null)
            {
                _deferrals.Enqueue(entry);
            }
            else if (entry.Destination is not { } destination)
            {
                Admit(entry); // çözülemeyen kayıt yeniden denenir
            }
            else
            {
                destination.Delayed--;
                destination.Waiting.Enqueue(entry);
                MarkReady(destination);
            }
        }
    }

    private async ValueTask ParkAsync(CancellationToken ct)
    {
        foreach (var entry in _toPark)
        {
            try
            {
                await PageProcessor.FencedAsync(_cell, epoch => _queue.ParkAsync(_cell.Cell, epoch, CellQueueKind.Outbound, entry.Key, ct));
            }
            catch (Exception ex) when (IsRetryable(ex, ct))
            {
                continue; // yazılamadı: task bir sonraki hatasında yeniden ele alınır
            }
            _options.Events.TaskParked(_cell.Cell, CellQueueKind.Outbound, entry.Key, entry.Error!);
            if (entry.Destination is { } destination)
            {
                destination.Delayed--;
                Forget(destination);
            }
            Complete(entry); // _delayed'deki kaydı zamanı gelince atlanır
        }
        _toPark.Clear();
        AdvancePrefix();
    }

    private async ValueTask DeleteDoneAsync(CancellationToken ct)
    {
        if (_undeleted == 0 || Now < _deleteRetryAt
            || (_undeleted < _options.CompleteBatch && Now - _undeletedSince < _options.CompleteDelay))
        {
            return;
        }
        try
        {
            await DeleteAsync(ct);
        }
        catch (Exception ex) when (IsRetryable(ex, ct))
        {
            // Aralık bellekte kalır; çağrılar sürer.
            _options.Events.QueueProcessorFailed(_cell.Cell, CellQueueKind.Outbound, ++_deleteFailures, ex);
            _deleteRetryAt = Now + QueueProcessorDelay.Backoff(_options, _deleteFailures);
        }
    }

    private async ValueTask DeleteAsync(CancellationToken ct)
    {
        var (from, to) = (_deletedTo, _doneTo);
        await PageProcessor.FencedAsync(_cell, epoch => _queue.RangeCompleteAsync(_cell.Cell, epoch, CellQueueKind.Outbound, from, to, ct));
        _deletedTo = to;
        _undeleted = 0;
        _deleteFailures = 0;
    }

    private async ValueTask DeleteOnExitAsync()
    {
        if (_undeleted == 0 || !_cell.IsOwned)
        {
            return;
        }
        try
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            await DeleteAsync(timeout.Token);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            // Yeni sahip bu task'ları yeniden okur; zararsız.
        }
    }

    private static bool IsRetryable(Exception ex, CancellationToken ct) =>
        ex is not (OutOfMemoryException or CellLostException) && !(ex is OperationCanceledException && ct.IsCancellationRequested);

    private readonly record struct Finished(Entry Entry, long Permit, OutboundResult Result, Exception? Error);

    private sealed class Entry(QueuedTask task)
    {
        public readonly QueueKey Key = task.Key;
        public Blob Payload = task.Payload;
        public OutboundRecord? Record;
        public Destination? Destination;
        public OutboundDeferral? Deferral; // dolu: çağrılmayacak, alarma yazılacak
        public bool Done;
        public int Failures; // geri çekilme için (geçici hatalar dahil)
        public int HardFailures; // park için
        public TimeSpan? FirstHardFailure;
        public bool OthersWorked; // bu deneme başlarken: ilk hatasından sonra başka task işlenmişti
        public Exception? Error; // son geçici olmayan hata
    }

    private sealed class Destination(OutboundDestination key)
    {
        public readonly OutboundDestination Key = key;
        public readonly Queue<Entry> Waiting = new();
        public int Open;
        public int Delayed; // hata sonrası geri çekilmiş, sıraya dönecek
        public bool Ready; // _ready'de
    }
}
