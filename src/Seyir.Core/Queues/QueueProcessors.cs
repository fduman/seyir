using Seyir.Core.Cells;
using Seyir.Core.Flows;
using Seyir.Core.Ports;
using Seyir.Core.Rules;
using Seyir.Core.Visibility;
using Seyir.Protocol.Node;
using Seyir.Protocol.Persistence;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.History.V1;

namespace Seyir.Core.Queues;

/// <summary>Dispatch kuyruğundan çıkan işin gideceği yer (Faz 1c: matching). En az bir kez teslim edilir; tekrarlar zararsız olmalı.</summary>
public interface IDispatchSink
{
    ValueTask DispatchAsync(DispatchRecord record, CancellationToken ct);
}

/// <summary>Relay kaydının (başka bir flow'a teslim) işleneceği yer. En az bir kez teslim edilir.</summary>
public interface IRelayHandler
{
    /// <summary>false: cell kaybedildi, işleyici durmalı.</summary>
    ValueTask<bool> HandleAsync(RelayRecord record, CancellationToken ct);
}

/// <summary>Catalog kaydının (görünürlük güncellemesi) işleneceği yer. En az bir kez teslim edilir.</summary>
public interface ICatalogHandler
{
    /// <summary>false: cell kaybedildi, işleyici durmalı (ya da <see cref="CellLostException"/>).</summary>
    ValueTask<bool> HandleAsync(CatalogRecord record, CancellationToken ct);

    /// <summary>
    /// Bir sayfanın kayıtları <see cref="HandleAsync"/>'ten önce toplu hazırlanır (ör. görünürlük satırları tek commit'te
    /// yazılır). İsteğe bağlıdır: hata verirse yok sayılır ve kayıtlar tek tek işlenir (silme ve park kuralları değişmez).
    /// </summary>
    ValueTask PrepareAsync(IReadOnlyList<CatalogRecord> records, CancellationToken ct) => ValueTask.CompletedTask;
}

/// <summary>Zamanı gelen alarmın işleneceği yer (motor). En az bir kez teslim edilir.</summary>
public interface IAlarmHandler
{
    /// <summary>false: cell kaybedildi, işleyici durmalı.</summary>
    ValueTask<bool> HandleAsync(AlarmRecord record, CancellationToken ct);

    /// <summary>
    /// Alarm bir workflow kuralıyla ertelenir mi (kayıttaki bilgiden, flow yüklenmeden): ertelenen alarm işlenmez ve
    /// silinmez, kuyrukta kalır; kural kalkınca (<see cref="HoldReleases"/> değişince) yeniden okunur.
    /// </summary>
    bool IsHeld(AlarmRecord record) => false;

    /// <summary>Kural kalkışlarının sayacı: değişince ertelenen alarmlar yeniden okunur.</summary>
    int HoldReleases => 0;

    /// <summary>
    /// Kural kalkınca ertelenmiş bir alarmın işlenmesi için hız sınırından jeton alır (bkz.
    /// <see cref="Rules.WorkflowRuleBook.TryRelease"/>); false: <paramref name="retryIn"/> sonra yeniden denenir.
    /// </summary>
    bool TryRelease(out TimeSpan retryIn)
    {
        retryIn = TimeSpan.Zero;
        return true;
    }

    /// <summary>Jeton harcamadan: bir salıverme jetonu için beklenecek süre (bkz. <see cref="Rules.WorkflowRuleBook.ReleaseWait"/>).</summary>
    TimeSpan ReleaseWait() => TimeSpan.Zero;
}

public sealed record QueueProcessorOptions
{
    public int BatchSize { get; init; } = 256;

    /// <summary>Bildirim gelmezse kuyruğa yeniden bakma aralığı (kayıp bildirime karşı güvence).</summary>
    public TimeSpan IdleDelay { get; init; } = TimeSpan.FromSeconds(1);

    /// <summary>
    /// Catalog kuyruğunda bildirimle gelen okuma bu kadar geciktirilir: kısa ömürlü bir run'ın başlangıç ve kapanış kaydı
    /// aynı sayfaya düşer ve tek satır yazısına iner. Bedeli görünürlüğün bu kadar gecikmesi (Temporal'da da eventual).
    /// Zorunlu okumalar (ilk tur, dolu sayfanın devamı, hata sonrası) beklemez. Sıfır: beklemez (testler).
    /// </summary>
    public TimeSpan CatalogLinger { get; init; } = TimeSpan.Zero;

    /// <summary>
    /// Dispatch kuyruğunda bir cell'in aynı anda işlediği en çok task (sınırlı eşzamanlılık). Aynı flow'un task'ları yine
    /// sırayla işlenir; farklı flow'larınkiler aynı anda. Her task bir commit beklediği için seri işleme cell'i commit
    /// gecikmesiyle sınırlar (plan P9). 1: sırayla (testler).
    /// </summary>
    public int DispatchConcurrency { get; init; } = 1;

    /// <summary>
    /// Relay kuyruğunda bir cell'in aynı anda işlediği en çok task. Aynı kaynak flow'un task'ları (ör. aynı hedefe iki
    /// signal) yine sırayla teslim edilir. 1: sırayla (testler).
    /// </summary>
    public int RelayConcurrency { get; init; } = 1;

    /// <summary>Giden çağrı (Nexus) kuyruğunun penceresi ve kotaları.</summary>
    public OutboundOptions Outbound { get; init; } = new();

    /// <summary>Hata sonrası bekleme (sonsuz sıcak döngü yok).</summary>
    public TimeSpan ErrorDelay { get; init; } = TimeSpan.FromSeconds(1);

    /// <summary>
    /// Aynı task art arda en az bu kadar kez (ve <see cref="MinParkAge"/> boyunca) işlenemezse ve arkasındaki task'lar
    /// işlenebiliyorsa park kuyruğuna taşınır: tek bir zehirli task bütün cell'in kuyruğunu durdurmasın.
    /// </summary>
    public int MaxTaskAttempts { get; init; } = 10;

    /// <summary>Park için en kısa başarısızlık süresi (kısa bir kesinti task park ettirmesin).</summary>
    public TimeSpan MinParkAge { get; init; } = TimeSpan.FromMinutes(10);

    /// <summary>
    /// İşlenen task'ların silinmesi en fazla bu kadar ertelenip tek aralık silmesinde birleştirilir (Temporal: ack seviyesi
    /// periyodik yazılır). Dayanıklılığa etkisi yok: silinmeden çökülürse yeni sahip bu task'ları yeniden işler, işleyiciler
    /// tekrara dayanıklıdır (en az bir kez). Sıfır: her sayfadan sonra hemen silinir.
    /// </summary>
    public TimeSpan CompleteDelay { get; init; } = TimeSpan.FromMilliseconds(500);

    /// <summary>
    /// En az bu kadar işlenmiş task birikince <see cref="CompleteDelay"/> beklenmeden silinir (sayfa sonunda denetlenir:
    /// biriken en fazla CompleteBatch + BatchSize). Biriken silme varken boşta güvence okuması silmeden sonraya kalır.
    /// </summary>
    public int CompleteBatch { get; init; } = 128;

    /// <summary>Art arda hatalarda en uzun bekleme (geri çekilme ErrorDelay'den başlayıp ikiye katlanır).</summary>
    public TimeSpan MaxErrorDelay { get; init; } = TimeSpan.FromMinutes(1);

    /// <summary>İşleyici hataları ve park edilen task'lar buraya bildirilir (log ve metrik).</summary>
    public INodeEvents Events { get; init; } = NullNodeEvents.Instance;

    public TimeProvider Time { get; init; } = TimeProvider.System;
}

/// <summary>Kayıpsız uyandırma: bekleyen yokken gelen bildirim bir sonraki beklemeyi hemen bitirir.</summary>
public sealed class WakeSignal
{
    private TaskCompletionSource _tcs = New();

    public void Set() => Volatile.Read(ref _tcs).TrySetResult();

    /// <summary>
    /// Bildirim ya da süre dolumu. Süre dolması normal yoldur ve istisnasız döner: eskiden <see cref="TimeoutException"/>
    /// fırlatılıp yakalanıyordu, yükte saniyede binlerce kez (profilde CPU'nun ~%2'si). İptalde (bildirim gelmediyse)
    /// <see cref="OperationCanceledException"/> fırlatılır. Eski davranıştan farklar: iptal ile bildirim yarışırsa
    /// bildirim kazanır (true); süre dolup hemen ardından iptal gelirse false yerine istisna; istisnanın türü
    /// <see cref="TaskCanceledException"/> değil <see cref="OperationCanceledException"/>.
    /// </summary>
    /// <returns>true: bildirimle uyanıldı (sinyal sıfırlanır); false: süre doldu.</returns>
    public async ValueTask<bool> WaitAsync(TimeSpan timeout, TimeProvider time, CancellationToken ct)
    {
        var current = Volatile.Read(ref _tcs);
        if (!current.Task.IsCompleted && timeout != TimeSpan.Zero)
        {
            // Task.WaitAsync süreyi milisaniyeye keser: 1 ms'den kısa süre 0 olur ve bekleme hemen biter, çağıran döngü süre
            // gerçekten dolana kadar uyumadan döner. Kesirli süre yukarı yuvarlanır (en çok 1 ms geç uyanılır).
            long partial = timeout.Ticks % TimeSpan.TicksPerMillisecond;
            if (partial > 0)
            {
                timeout += TimeSpan.FromTicks(TimeSpan.TicksPerMillisecond - partial);
            }
            // SuppressThrowing: süre dolumu ve iptal istisna fırlatmaz (görevin istisnası görülmüş sayılır); sonuç aşağıda
            // sinyalden ve belirteçten okunur.
            await current.Task.WaitAsync(timeout, time, ct).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }
        if (current.Task.IsCompleted)
        {
            Interlocked.CompareExchange(ref _tcs, New(), current);
            return true;
        }
        ct.ThrowIfCancellationRequested();
        return false;
    }

    private static TaskCompletionSource New() => new(TaskCreationOptions.RunContinuationsAsynchronously);
}

/// <summary>
/// Dispatch kuyruğu işleyicisi (Temporal: transfer queue processor'ın matching'e giden kısmı). Okuma sınırı
/// CellContext'in yayımladığı <see cref="CellContext.DispatchReadLimit"/>'tir (kural 1): commit'i bekleyen bir yazının
/// task'ı atlanmaz. İşlenen aralık silinir; yeniden başlatmada kuyruğun başından okunur (silinmemiş = işlenmemiş).
/// </summary>
public sealed class DispatchProcessor
{
    /// <summary>
    /// Sahibine ulaşılamayan task queue bu süreden başlayarak (her başarısızlıkta iki katı, en çok
    /// <see cref="MaxUnreachableCooldown"/>) denenmeden ertelenir: her iş için yeniden beklenmesin. Başarısız deneme uzun
    /// sürdüyse (yanıt vermeyen sahip, peer zaman aşımı) bekleme en az onun iki katıdır: döngü o task queue için zamanının
    /// en çok üçte birini harcar.
    /// </summary>
    internal static readonly TimeSpan UnreachableCooldown = TimeSpan.FromSeconds(5);

    internal static readonly TimeSpan MaxUnreachableCooldown = TimeSpan.FromMinutes(5);

    private const int MaxUnreachableEntries = 1024;

    private readonly ImmediateQueueLoop _loop;
    private readonly IDispatchSink _sink;
    private readonly Func<DispatchRecord, CancellationToken, ValueTask<bool>>? _defer;
    private readonly TimeProvider _time;
    // Ulaşılamayan (realm, task queue, iş türü): yeniden denenecekleri an ve art arda başarısızlık (yalnızca işleyici
    // döngüsünden, tek iş parçacığı). Lane sahibi türe de bağlıdır (turn ve step lane'leri ayrı düğümlerde olabilir).
    private readonly Dictionary<(string Realm, string Queue, bool Step), (long Until, int Failures, long Marked)> _unreachable = [];
    private readonly Lock _unreachableLock = new(); // task'lar aynı anda işlenebilir (DispatchConcurrency)

    /// <param name="defer">
    /// Task queue'nun sahibine ulaşılamayan işi erteler (Temporal: transfer task'ın kendi geri çekilmesi; motor alarmla
    /// kuyruğa yeniden koyar). true: ertelendi ya da artık gerekmiyor; false: cell kaybedildi. Verilmezse iş başarısız
    /// sayılır ve aralık yeniden işlenir (arkasındakiler bekler).
    /// </param>
    public DispatchProcessor(CellContext cell, ICellQueueStore queue, IDispatchSink sink, QueueProcessorOptions? options = null,
        Func<DispatchRecord, CancellationToken, ValueTask<bool>>? defer = null)
    {
        ArgumentNullException.ThrowIfNull(sink);
        _sink = sink;
        _defer = defer;
        _time = options?.Time ?? TimeProvider.System;
        _loop = new ImmediateQueueLoop(cell, queue, CellQueueKind.Dispatch, options, (task, ct) =>
        {
            var record = FlowCodec.Decode(task.Payload, DispatchRecord.Parser);
            if (Guid.TryParseExact(record.RealmId, "N", out var realm) && cell.IsRealmClosed(new RealmId(realm)))
            {
                return ValueTask.FromResult(true); // silinen namespace: lane'e yazılmaz
            }
            return SeyirTracing.Source.HasListeners()
                ? SeyirTracing.TraceQueueTaskAsync(record.WorkCase == DispatchRecord.WorkOneofCase.Step ? "TransferActivityTask" : "TransferWorkflowTask",
                    record.FlowId, record.RunId, task.Key, (this, record, ct), static s => s.Item1.DispatchAsync(s.record, s.ct))
                : DispatchAsync(record, ct);
        }, concurrency: options?.DispatchConcurrency ?? 1, orderKey: OrderKeyOf);
    }

    /// <summary>Aynı flow'un dispatch'leri sırayla işlenir (continue-as-new'in yeni run'ı da aynı sırada).</summary>
    private static string OrderKeyOf(QueuedTask task)
    {
        var record = FlowCodec.Decode(task.Payload, DispatchRecord.Parser);
        return string.Concat(record.RealmId, "/", record.FlowId);
    }

    private async ValueTask<bool> DispatchAsync(DispatchRecord record, CancellationToken ct)
    {
        if (record.WorkCase == DispatchRecord.WorkOneofCase.None)
        {
            // Bu sürümün tanımadığı iş türü (karışık sürümlü kümede daha yeni bir düğüm yazdı): lane'e verilemez (anahtarı
            // bilinmez), silinemez (iş kaybolur). Erteleyici kaydı içeriğiyle alarmla erteler; yeni sürüm işler.
            return _defer is not null
                ? await _defer(record, ct)
                : throw new InvalidOperationException($"Dispatch for {record.FlowId}/{record.RunId} has a kind this server does not know.");
        }
        if (record.Sticky)
        {
            // Sticky sahibine (worker'ın düğümü) ulaşılamazsa iş normal kuyruğa düşer (Temporal: StickyWorkerUnavailable).
            var sticky = KeyOf(record, record.TaskQueue);
            if (!IsCoolingDown(sticky))
            {
                if (await TryOfferAsync(record, sticky, ct))
                {
                    return true;
                }
            }
            record = Lanes.LaneRegistry.Unstick(record);
        }
        var key = KeyOf(record, record.TaskQueue);
        if (_defer is null)
        {
            await _sink.DispatchAsync(record, ct);
            return true;
        }
        if (IsCoolingDown(key))
        {
            return await _defer(record, ct); // az önce ulaşılamadı: bekleme süresince denemeden ertelenir
        }
        // Sahip bilinmiyor ya da yanıt vermiyor: arkadaki işler (başka task queue'lar) beklemesin.
        return await TryOfferAsync(record, key, ct) || await _defer(record, ct);
    }

    /// <summary>Teslim eder; sahibe ulaşılamazsa task queue'yu bekleme süresine alır ve false döner.</summary>
    private async ValueTask<bool> TryOfferAsync(DispatchRecord record, (string, string, bool) key, CancellationToken ct)
    {
        long started = _time.GetTimestamp();
        try
        {
            await _sink.DispatchAsync(record, ct);
            lock (_unreachableLock)
            {
                _unreachable.Remove(key);
            }
            return true;
        }
        catch (Lanes.LaneBusyException)
        {
            return false; // yazar dolu: yalnızca bu iş ertelenir, task queue bekleme süresine alınmaz
        }
        catch (Lanes.LaneUnavailableException)
        {
            lock (_unreachableLock)
            {
                MarkUnreachable(key, started);
            }
            return false;
        }
    }

    private void MarkUnreachable((string, string, bool) key, long started)
    {
        if (_unreachable.TryGetValue(key, out var marked) && started <= marked.Marked)
        {
            return; // aynı kesintiyi eşzamanlı bir task zaten işaretledi: başarısızlık bir kez sayılır
        }
        int failures = _unreachable.TryGetValue(key, out var previous) ? previous.Failures + 1 : 1;
        var cooldown = UnreachableCooldown * (1 << Math.Min(failures - 1, 10));
        var spent = _time.GetElapsedTime(started) * 2;
        if (cooldown < spent)
        {
            cooldown = spent;
        }
        if (cooldown > MaxUnreachableCooldown)
        {
            cooldown = MaxUnreachableCooldown;
        }
        if (_unreachable.Count >= MaxUnreachableEntries)
        {
            long now = _time.GetTimestamp();
            foreach (var expired in _unreachable.Where(e => e.Value.Until <= now).Select(e => e.Key).ToList())
            {
                _unreachable.Remove(expired);
            }
        }
        long markedAt = _time.GetTimestamp();
        _unreachable[key] = (markedAt + (long)(cooldown.TotalSeconds * _time.TimestampFrequency), failures, markedAt);
    }

    private bool IsCoolingDown((string, string, bool) key)
    {
        lock (_unreachableLock)
        {
            return _unreachable.TryGetValue(key, out var entry) && _time.GetTimestamp() < entry.Until;
        }
    }

    private static (string Realm, string Queue, bool Step) KeyOf(DispatchRecord record, string queue) =>
        (record.RealmId, queue, record.WorkCase == DispatchRecord.WorkOneofCase.Step);

    /// <summary>Yeni bir yazı commit edildi.</summary>
    /// <summary>İşleyici ne kadar geride (yazılmış ama işlenmemiş iş varken geçen süre).</summary>
    public QueueLag Lag => _loop.Lag;

    public void Notify() => _loop.Notify();

    public Task RunAsync(CancellationToken ct) => _loop.RunAsync(ct);
}

/// <summary>
/// Relay kuyruğu işleyicisi (Temporal: transfer queue'nun signal ve iptal task'ları). Dispatch ile aynı okuma sınırını
/// kullanır (task ID'leri aynı diziden gelir) ama ayrı döngüdedir: hedef cell'e ulaşılamadığında dispatch beklemez.
/// </summary>
public sealed class RelayProcessor
{
    private readonly ImmediateQueueLoop _loop;

    public RelayProcessor(CellContext cell, ICellQueueStore queue, IRelayHandler handler, QueueProcessorOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(handler);
        _loop = new ImmediateQueueLoop(cell, queue, CellQueueKind.Relay, options, (task, ct) =>
        {
            var record = FlowCodec.Decode(task.Payload, RelayRecord.Parser);
            // Temporal'da sinyal, iptal, child başlatma ve kapanış bildirimi ayrı transfer task'larıdır; burada tür
            // kaydın kendisinde değil başlatan olayda: span kategori adıyla (Temporal: CHASM task'ları gibi).
            return SeyirTracing.Source.HasListeners()
                ? SeyirTracing.TraceQueueTaskAsync("OutboundTask", record.FlowId, record.RunId, task.Key, (handler, record, ct),
                    static s => s.handler.HandleAsync(s.record, s.ct))
                : handler.HandleAsync(record, ct);
        }, concurrency: options?.RelayConcurrency ?? 1, orderKey: OrderKeyOf);
    }

    /// <summary>Aynı kaynak flow'un dış komutları sırayla teslim edilir.</summary>
    private static string OrderKeyOf(QueuedTask task)
    {
        var record = FlowCodec.Decode(task.Payload, RelayRecord.Parser);
        return string.Concat(record.RealmId, "/", record.FlowId);
    }

    /// <summary>Yeni bir yazı commit edildi.</summary>
    /// <summary>İşleyici ne kadar geride (yazılmış ama işlenmemiş iş varken geçen süre).</summary>
    public QueueLag Lag => _loop.Lag;

    public void Notify() => _loop.Notify();

    public Task RunAsync(CancellationToken ct) => _loop.RunAsync(ct);
}

/// <summary>
/// Catalog kuyruğu işleyicisi (Temporal: visibility queue). Dispatch ile aynı okuma sınırını kullanır ama ayrı
/// döngüdedir: görünürlük deposu yavaşsa worker'lara iş dağıtımı beklemez.
/// </summary>
public sealed class CatalogProcessor
{
    private readonly ImmediateQueueLoop _loop;

    public CatalogProcessor(CellContext cell, ICellQueueStore queue, ICatalogHandler handler, QueueProcessorOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(handler);
        _loop = new ImmediateQueueLoop(cell, queue, CellQueueKind.Catalog, options, (task, ct) =>
        {
            var record = FlowCodec.Decode(task.Payload, CatalogRecord.Parser);
            return SeyirTracing.Source.HasListeners()
                ? SeyirTracing.TraceQueueTaskAsync("VisibilityUpsertExecution", record.FlowId, record.RunId, task.Key, (handler, record, ct),
                    static s => s.handler.HandleAsync(s.record, s.ct))
                : handler.HandleAsync(record, ct);
        },
        handler is DiscardCatalogHandler ? null : (tasks, ct) => handler.PrepareAsync(DecodeAll(tasks), ct),
        (options ?? new QueueProcessorOptions()).CatalogLinger);
    }

    /// <summary>Yeni bir yazı commit edildi.</summary>
    /// <summary>İşleyici ne kadar geride (yazılmış ama işlenmemiş iş varken geçen süre).</summary>
    public QueueLag Lag => _loop.Lag;

    public void Notify() => _loop.Notify();

    public Task RunAsync(CancellationToken ct) => _loop.RunAsync(ct);

    /// <summary>Hazırlık için çözülebilen kayıtlar; çözülemeyen task hazırlıktan çıkarılır (task başına yolda işlenir ya da park edilir).</summary>
    private static List<CatalogRecord> DecodeAll(IReadOnlyList<QueuedTask> tasks)
    {
        var records = new List<CatalogRecord>(tasks.Count);
        foreach (var task in tasks)
        {
            try
            {
                records.Add(FlowCodec.Decode(task.Payload, CatalogRecord.Parser));
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                // Bozuk kayıt: hazırlık geri kalanını yine yapar.
            }
        }
        return records;
    }
}

/// <summary>Hemen işlenen (task_id sıralı) bir kuyruğun okuma döngüsü; işleyici false dönerse cell kaybedilmiştir.</summary>
internal sealed class ImmediateQueueLoop
{
    private readonly CellContext _cell;
    private readonly ICellQueueStore _queue;
    private readonly CellQueueKind _kind;
    private readonly Func<QueuedTask, CancellationToken, ValueTask<bool>> _handle;
    private readonly Func<IReadOnlyList<QueuedTask>, CancellationToken, ValueTask>? _prepare;
    private readonly TimeSpan _linger;
    private readonly QueueProcessorOptions _options;
    private readonly PageProcessor _pages;
    private readonly WakeSignal _wake = new();

    public QueueLag Lag { get; }

    /// <param name="prepare">Okunan sayfa işlenmeden önce bir kez çağrılır (toplu hazırlık); hatası yok sayılır.</param>
    /// <param name="linger">Bildirimle gelen okumadan önce beklenecek süre (bkz. <see cref="QueueProcessorOptions.CatalogLinger"/>).</param>
    /// <param name="concurrency">Sayfadan aynı anda işlenen en çok task (1: sırayla).</param>
    /// <param name="orderKey">Aynı anahtarlı task'lar sırayla işlenir; <paramref name="concurrency"/> > 1 iken gerekir.</param>
    public ImmediateQueueLoop(CellContext cell, ICellQueueStore queue, CellQueueKind kind, QueueProcessorOptions? options,
        Func<QueuedTask, CancellationToken, ValueTask<bool>> handle,
        Func<IReadOnlyList<QueuedTask>, CancellationToken, ValueTask>? prepare = null, TimeSpan linger = default,
        int concurrency = 1, Func<QueuedTask, string>? orderKey = null)
    {
        ArgumentNullException.ThrowIfNull(cell);
        _cell = cell;
        _queue = queue;
        _kind = kind;
        _handle = handle;
        _prepare = prepare;
        _linger = linger;
        _options = options ?? new QueueProcessorOptions();
        _pages = new PageProcessor(cell, queue, kind, _options)
        {
            Concurrency = orderKey is null ? 1 : Math.Max(1, concurrency),
            OrderKey = orderKey,
        };
        Lag = new QueueLag(_options.Time);
    }

    public void Notify() => _wake.Set();

    public async Task RunAsync(CancellationToken ct)
    {
        try
        {
            await LoopAsync(ct);
        }
        finally
        {
            Lag.Idle();
        }
    }

    private async Task LoopAsync(CancellationToken ct)
    {
        var from = QueueKey.Min;
        // Zorunlu okuma: ilk tur (önceki sahibin task'ları), süre dolumu, dolu sayfanın devamı ve hata sonrası. Bildirimle
        // uyanınca yalnızca bu türde konumun üstünde task yazıldıysa okunur (CellContext.NoteQueued).
        bool force = true;
        while (!ct.IsCancellationRequested && _cell.IsOwned)
        {
            try
            {
                await _pages.FlushIfDueAsync(ct);
                var limit = _cell.DispatchReadLimit;
                if (limit > from && (force || _cell.QueuedHigh(_kind) >= from.TaskId))
                {
                    var reason = force ? QueueReadReason.Forced : QueueReadReason.Notified;
                    if (!force && _linger > TimeSpan.Zero)
                    {
                        // Bildirimle gelen okuma kısa süre geciktirilir: ardışık yazıların task'ları aynı sayfaya düşsün.
                        await Task.Delay(_linger, _options.Time, ct);
                        limit = _cell.DispatchReadLimit;
                    }
                    var page = await _queue.ReadAsync(_cell.Cell, _kind, from, limit, _options.BatchSize, ct);
                    _cell.Counters.QueueReads.Record(_kind, reason, page.Tasks.Count);
                    force = page.NextKey is not null; // dolu sayfa: devamı bildirimsiz de okunur
                    if (page.Tasks.Count > 0)
                    {
                        Lag.Busy();
                        if (_prepare is not null)
                        {
                            await PrepareAsync(page.Tasks, ct);
                        }
                        (from, bool keepGoing) = await _pages.ProcessAsync(page.Tasks, from, task => _handle(task, ct), ct);
                        if (!keepGoing)
                        {
                            return; // cell kaybedildi
                        }
                        if (page.NextKey is null)
                        {
                            Lag.Idle(); // okuma sınırına yetişildi: sürekli yazı alan sağlıklı cell geride sayılmasın
                        }
                        // Sayfanın sonuna gelinmediyse (bir task park edildi, arkasındakiler kaldı; önceki sahibinkiler
                        // bildirilmemiş olabilir) bir sonraki tur da okur.
                        force |= from.CompareTo(page.Tasks[^1].Key) <= 0;
                        continue;
                    }
                    from = limit; // sınırın altındaki her şey commit edildi ya da hiç yazılmadı
                }
                // Biriken silmenin süresi dolunca uyanılır; boşa düşmek tek başına silme tetiklemez.
                Lag.Idle();
                force = !await _wake.WaitAsync(_pages.CapWait(_options.IdleDelay), _options.Time, ct) && !_pages.HasPending;
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                force = true;
                Lag.Busy(); // hata sonrası geri çekilme de geride kalmaktır
                // Aynı aralık yeniden işlenir (en az bir kez).
                _options.Events.QueueProcessorFailed(_cell.Cell, _kind, _pages.ConsecutiveFailures, ex);
                if (!await QueueProcessorDelay.TryWaitAsync(QueueProcessorDelay.Backoff(_options, _pages.ConsecutiveFailures), _options.Time, ct))
                {
                    break;
                }
            }
        }
        await _pages.FlushOnExitAsync();
    }

    private async ValueTask PrepareAsync(IReadOnlyList<QueuedTask> tasks, CancellationToken ct)
    {
        try
        {
            await _prepare!(tasks, ct);
        }
        catch (CellLostException)
        {
            throw; // cell kaybedildi: döngünün hata yolu durdurur
        }
        catch (Exception ex) when (ex is not OutOfMemoryException && !(ex is OperationCanceledException && ct.IsCancellationRequested))
        {
            // Hazırlık yalnızca bir kısa yol: task'lar tek tek işlenir (kalıcı bir hata orada da görünür ve park kuralları
            // uygulanır). Bildirilir: her sayfada boşa giden toplu yazı sessiz kalmasın.
            _options.Events.QueuePrepareFailed(_cell.Cell, _kind, ex);
        }
    }
}

/// <summary>
/// Alarm kuyruğu işleyicisi (Temporal: timer queue processor). Okuma sınırı
/// <see cref="CellContext.AdvanceAlarmReadLimitAsync"/>'ten gelir (kural 2): zamanı gelmiş ve commit'i bekleyen yazıların
/// en erken alarmını geçmeyen sınır. Bir sonraki alarmın zamanına kadar (ya da bildirime kadar) uyur.
/// </summary>
public sealed class AlarmProcessor
{
    private readonly CellContext _cell;
    private readonly ICellQueueStore _queue;
    private readonly IAlarmHandler _handler;
    private readonly QueueProcessorOptions _options;
    private readonly PageProcessor _pages;
    private readonly WakeSignal _wake = new();

    /// <summary>Zamanı gelmiş ama okunamayan (bir yazının tuttuğu) alarma yeniden bakma aralığı.</summary>
    private static readonly TimeSpan HeldRetryDelay = TimeSpan.FromMilliseconds(10);

    // Workflow kuralıyla ertelenen (atlanan, silinmeyen) en küçük alarm ve görülen kural kalkışı sayacı.
    private QueueKey? _heldMin;
    private int _releases;
    private readonly Func<QueuedTask, bool> _keep;

    // Salıverme geçişi: kural kalkınca ertelenen alarmların bölgesi [_releaseFrom, _releaseTo) ana konumdan ayrı, hız
    // sınırıyla (IAlarmHandler.TryRelease) okunur; ana konum geri alınmaz, yeni alarmlar beklemez. Kendi silme aralığı var.
    private readonly PageProcessor _releasePages;
    private QueueKey? _releaseFrom;
    private QueueKey _releaseTo;
    private DateTimeOffset _releaseAt = DateTimeOffset.MinValue;

    public AlarmProcessor(CellContext cell, ICellQueueStore queue, IAlarmHandler handler, QueueProcessorOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(cell);
        ArgumentNullException.ThrowIfNull(handler);
        _cell = cell;
        _queue = queue;
        _handler = handler;
        _options = options ?? new QueueProcessorOptions();
        _pages = new PageProcessor(cell, queue, CellQueueKind.Alarm, _options);
        _releasePages = new PageProcessor(cell, queue, CellQueueKind.Alarm, _options);
        Lag = new QueueLag(_options.Time);
        _releases = handler.HoldReleases;
        _keep = Keep;
    }

    /// <summary>Gözlem: ertelenen alarm var mı (kural kalkınca yeniden okunacak).</summary>
    public bool HasHeldAlarms => _heldMin is not null;

    /// <summary>Gözlem: kalkan kuralın ertelediği alarmlar hâlâ salınıyor mu.</summary>
    public bool IsReleasing => _releaseFrom is not null;

    private bool Keep(QueuedTask task)
    {
        if (!_handler.IsHeld(FlowCodec.Decode(task.Payload, AlarmRecord.Parser)))
        {
            return false;
        }
        if (_heldMin is not { } min || task.Key < min)
        {
            _heldMin = task.Key;
        }
        return true;
    }

    /// <summary>İşleyici ne kadar geride: zamanı gelmiş alarmları işlemeye başladığından ya da ilk alarmın zamanından beri.</summary>
    public QueueLag Lag { get; }

    /// <summary>Yeni bir yazı commit edildi (yeni ve belki daha erken bir alarm).</summary>
    public void Notify() => _wake.Set();

    public async Task RunAsync(CancellationToken ct)
    {
        try
        {
            await LoopAsync(ct);
        }
        finally
        {
            Lag.Idle();
        }
    }

    private async Task LoopAsync(CancellationToken ct)
    {
        var from = QueueKey.Min;
        // Sıradaki alarm bellekte izlenir: son yoklamanın gördüğü ya da ondan sonra bildirilen (CellContext.NoteQueued) en
        // erken zaman. O zamana kadar hiçbir yazı kuyruğu okutmaz. Veritabanı yalnızca ilk turda (önceki sahibin
        // alarmları), zamanı gelmiş bir sayfadan sonra, hatadan sonra ve IdleDelay'de bir (güvence) yoklanır.
        long nextDue = CellContext.NoAlarm;
        var peekAt = DateTimeOffset.MinValue;
        while (!ct.IsCancellationRequested && _cell.IsOwned)
        {
            try
            {
                await _pages.FlushIfDueAsync(ct);
                await _releasePages.FlushIfDueAsync(ct);
                if (_handler.HoldReleases != _releases)
                {
                    // Bir workflow kuralı kalktı: ertelenen alarmların bölgesi (en küçüğünden ana konuma kadar) salıverme
                    // geçişine verilir; ana konum geri alınmaz. Süren bir geçiş varsa bölgeyle birleşir.
                    int releases = _handler.HoldReleases;
                    if (_heldMin is { } heldMin)
                    {
                        // Bölgeye giren, işlenmiş ama silinmemiş alarmlar önce silinir: yoksa salıverme onları yeniden
                        // işler (jeton harcar). Süren geçişin bekleyen aralığı da kapatılır: geçiş geri giderse aralık
                        // yeni başlangıçla bitişik sayılmasın (geri gelen alarm silinmeden kalırdı).
                        await _pages.FlushPendingAsync(ct);
                        await _releasePages.FlushPendingAsync(ct);
                        _releaseFrom = _releaseFrom is { } running && running < heldMin ? running : heldMin;
                        _releaseTo = from;
                        _releaseAt = DateTimeOffset.MinValue;
                        _heldMin = null;
                    }
                    _releases = releases;
                }
                var now = _options.Time.GetUtcNow();
                if (_releaseFrom is not null && now >= _releaseAt)
                {
                    await ReleaseAsync(now, ct); // sonra ana konum da ilerler: yeni alarmlar salıvermeyi beklemez
                }
                nextDue = Math.Min(nextDue, _cell.TakeEarliestAlarm()); // okumalardan önce (bkz. TakeEarliestAlarm)
                if (now >= peekAt)
                {
                    nextDue = await PeekAsync(from, ct);
                    peekAt = now + _options.IdleDelay;
                }
                if (now.UtcTicks < nextDue)
                {
                    Lag.Idle();
                    long until = Math.Min(nextDue, peekAt.UtcTicks);
                    if (_releaseFrom is not null)
                    {
                        until = Math.Min(until, _releaseAt.UtcTicks);
                    }
                    var wait = _pages.CapWait(_releasePages.CapWait(WaitUntil(until, now)));
                    await _wake.WaitAsync(wait, _options.Time, ct);
                    continue;
                }
                if (await _cell.AdvanceAlarmReadLimitAsync(now, ct) is not { } limit)
                {
                    break; // cell bırakıldı
                }
                if (limit > from)
                {
                    var page = await _queue.ReadAsync(_cell.Cell, CellQueueKind.Alarm, from, limit, _options.BatchSize, ct);
                    _cell.Counters.QueueReads.Record(CellQueueKind.Alarm, QueueReadReason.Due, page.Tasks.Count);
                    if (page.Tasks.Count > 0)
                    {
                        Lag.Busy(page.Tasks[0].Key.FireAtTicks);
                        (from, bool keepGoing) = await _pages.ProcessAsync(page.Tasks, from,
                            task => HandleAsync(task, ct), ct, _keep);
                        if (!keepGoing)
                        {
                            return; // cell kaybedildi
                        }
                        if (page.NextKey is null)
                        {
                            Lag.Idle(); // zamanı gelmiş alarmlara yetişildi
                            peekAt = DateTimeOffset.MinValue; // sıradaki alarm bilinmiyor
                        }
                        continue; // dolu sayfa: nextDue hâlâ geçmişte, devamı okunur
                    }
                    from = limit;
                }
                // Zamanı gelen alarm okunamadı: commit'i bekleyen bir yazı sınırı tutuyor ya da alarm hiç yazılmadı
                // (reddedilen yazının bildirimi). Kısa süre sonra yeniden yoklanır; yeni bir bildirim beklemeyi kısaltır.
                nextDue = CellContext.NoAlarm;
                peekAt = now + HeldRetryDelay;
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                peekAt = DateTimeOffset.MinValue;
                Lag.Busy();
                _options.Events.QueueProcessorFailed(_cell.Cell, CellQueueKind.Alarm, _pages.ConsecutiveFailures, ex);
                if (!await QueueProcessorDelay.TryWaitAsync(QueueProcessorDelay.Backoff(_options, _pages.ConsecutiveFailures), _options.Time, ct))
                {
                    break;
                }
            }
        }
        await _pages.FlushOnExitAsync();
        await _releasePages.FlushOnExitAsync();
    }

    /// <summary>
    /// Salıverme geçişinin bir adımı: bölgeden bir sayfa okur. Hâlâ durdurulan alarm atlanır (yine ertelenir); diğerleri
    /// hız sınırından jeton alarak işlenir. Jeton biterse sayfa orada kesilir ve geçiş bir sonraki jetonda kaldığı yerden
    /// sürer. Bölge biterse geçiş kapanır.
    /// </summary>
    private async ValueTask ReleaseAsync(DateTimeOffset now, CancellationToken ct)
    {
        var from = _releaseFrom!.Value;
        if (from >= _releaseTo)
        {
            await _releasePages.FlushPendingAsync(ct);
            _releaseFrom = null;
            return;
        }
        // Jeton yoksa okunmaz: kova düğümün bütün cell'lerince paylaşılır; her cell'in jetonsuz sayfa okuması veritabanını
        // boşuna yorar.
        if (_handler.ReleaseWait() is var wait && wait > TimeSpan.Zero)
        {
            _releaseAt = now + (wait < HeldRetryDelay ? HeldRetryDelay : wait);
            return;
        }
        var page = await _queue.ReadAsync(_cell.Cell, CellQueueKind.Alarm, from, _releaseTo, _options.BatchSize, ct);
        _cell.Counters.QueueReads.Record(CellQueueKind.Alarm, QueueReadReason.Due, page.Tasks.Count);
        var take = new List<QueuedTask>(page.Tasks.Count);
        var held = new HashSet<QueueKey>();
        bool cut = false;
        foreach (var task in page.Tasks)
        {
            if (_handler.IsHeld(FlowCodec.Decode(task.Payload, AlarmRecord.Parser)))
            {
                held.Add(task.Key);
            }
            else if (!_handler.TryRelease(out var retryIn))
            {
                _releaseAt = now + (retryIn < HeldRetryDelay ? HeldRetryDelay : retryIn);
                cut = true;
                break;
            }
            take.Add(task);
        }
        if (take.Count > 0)
        {
            (var next, bool keepGoing) = await _releasePages.ProcessAsync(take, from, task => HandleAsync(task, ct), ct,
                task => held.Contains(task.Key) && KeepHeld(task.Key));
            if (!keepGoing)
            {
                _releaseFrom = null;
                return;
            }
            from = next;
        }
        if (!cut && page.NextKey is null)
        {
            await _releasePages.FlushPendingAsync(ct);
            _releaseFrom = null; // bölge bitti
            return;
        }
        _releaseFrom = from;
    }

    private bool KeepHeld(QueueKey key)
    {
        if (_heldMin is not { } min || key < min)
        {
            _heldMin = key;
        }
        return true;
    }

    private ValueTask<bool> HandleAsync(QueuedTask task, CancellationToken ct)
    {
        var record = FlowCodec.Decode(task.Payload, AlarmRecord.Parser);
        return SeyirTracing.Source.HasListeners()
            ? SeyirTracing.TraceQueueTaskAsync(TaskTypeOf(record.WorkCase), record.FlowId, record.RunId, task.Key, (_handler, record, ct),
                static s => s._handler.HandleAsync(s.record, s.ct))
            : _handler.HandleAsync(record, ct);
    }

    /// <summary>Temporal'ın timer task türü adı; karşılığı olmayanlar Seyir önekiyle.</summary>
    public static string TaskTypeOf(AlarmRecord.WorkOneofCase work) => work switch
    {
        AlarmRecord.WorkOneofCase.Timer => "UserTimer",
        AlarmRecord.WorkOneofCase.TurnTimeout => "WorkflowTaskTimeout",
        AlarmRecord.WorkOneofCase.StepTimeout => "ActivityTimeout",
        AlarmRecord.WorkOneofCase.RunTimeout => "WorkflowRunTimeout",
        AlarmRecord.WorkOneofCase.StepRetry => "ActivityRetryTimer",
        AlarmRecord.WorkOneofCase.FirstTurn => "WorkflowBackoffTimer",
        AlarmRecord.WorkOneofCase.TurnRetry => "SeyirWorkflowTaskRetryTimer",
        AlarmRecord.WorkOneofCase.RelayRetry => "SeyirOutboundRetryTimer",
        AlarmRecord.WorkOneofCase.Retention => "DeleteHistoryEvent",
        AlarmRecord.WorkOneofCase.JournalCleanup => "SeyirDeleteHistoryBranch",
        AlarmRecord.WorkOneofCase.DispatchRetry => "SeyirDispatchRetryTimer",
        AlarmRecord.WorkOneofCase.NexusTimeout => "NexusOperationTimeout",
        AlarmRecord.WorkOneofCase.NexusRetry => "NexusOperationBackoff",
        _ => "SeyirUnknownTimer",
    };

    /// <summary>Kuyruktaki ilk alarmın zamanı (UTC tick); kuyruk boşsa <see cref="CellContext.NoAlarm"/>.</summary>
    private async ValueTask<long> PeekAsync(QueueKey from, CancellationToken ct)
    {
        var peek = await _queue.ReadAsync(_cell.Cell, CellQueueKind.Alarm, from, QueueKey.Max, 1, ct);
        _cell.Counters.QueueReads.Record(CellQueueKind.Alarm, QueueReadReason.NextAlarm, peek.Tasks.Count);
        return peek.Tasks.Count == 0 ? CellContext.NoAlarm : peek.Tasks[0].Key.FireAtTicks;
    }

    /// <summary>Verilen zamana kalan süre; en az 1 ms (0'a yuvarlanıp anında dönen bekleme sıcak döngü yapmasın).</summary>
    private static TimeSpan WaitUntil(long ticks, DateTimeOffset now) =>
        TimeSpan.FromTicks(Math.Max(ticks - now.UtcTicks, TimeSpan.TicksPerMillisecond));
}

/// <summary>
/// Bir sayfanın task'larını sırayla işler ve işlenen öneki siler. Silme ertelenebilir (<see cref="QueueProcessorOptions.CompleteDelay"/>):
/// işlenmiş ama silinmemiş aralık [_pendingFrom, _pendingTo) bellekte tutulur; okuma döngüsü konumunu ProcessAsync'in
/// döndürdüğü yerden sürdürdüğü için bu aralık yeniden okunmaz. Değişmez: döngünün konumunun altındaki her task işlendi,
/// park edildi ya da hiç yoktu; bu yüzden biriken aralık bitişik bir silmeyle yazılabilir. Bir task hata verirse
/// biriken aralık ve işlenen önek silinir ve hata yeniden atılır (döngü eski konumundan okur; aralık geri çekilmeyle
/// yeniden denenir). Park kararı sistemik hatalardan ayrılır:
/// - geçici hatalar (iptal, zaman aşımı, belirsiz commit, sahiplik kaybı, lane ya da flow sahibine ulaşılamaması) sayılmaz;
/// - bir task en az <see cref="QueueProcessorOptions.MaxTaskAttempts"/> kez ve <see cref="QueueProcessorOptions.MinParkAge"/>
///   boyunca başarısız olduysa, arkasındaki task'lar denenir: biri bile başarılıysa sorun o task'tadır ve park edilir
///   (silinmez, park kuyruğuna taşınır); hepsi başarısızsa sorun sistemiktir, kimse park edilmez.
/// </summary>
internal sealed class PageProcessor(CellContext cell, ICellQueueStore queue, CellQueueKind kind, QueueProcessorOptions options)
{
    private QueueKey? _failingKey;
    private int _failures;
    private long _firstFailure;

    /// <summary>Sayfadan aynı anda işlenen en çok task; 1: sırayla (<see cref="ProcessAsync"/>'in eski yolu).</summary>
    public int Concurrency { get; init; } = 1;

    /// <summary>Aynı anahtarlı task'lar sırayla işlenir (<see cref="Concurrency"/> > 1 iken).</summary>
    public Func<QueuedTask, string>? OrderKey { get; init; }

    // Tamamlanmış önekten ileride işlenip bitmiş task'lar (pencere): hata sonrası yeniden okununca atlanır. Önek onlara
    // yetişince silinecek aralığa katılırlar ve buradan çıkarlar. Aynı sahiplikte geçerli (işleyici cell başına kurulur).
    private readonly HashSet<QueueKey> _doneAhead = [];

    // Pencerede park kanıtı: başarısız adayın sıra anahtarı ve o hata verirken başka anahtarlı bir task'ın başarılı olup
    // olmadığı (aday değişince sıfırlanır).
    private string? _failingOrderKey;
    private bool _othersWorkedWhileFailing;

    // İşlenmiş, silinmesi ertelenmiş aralık.
    private QueueKey? _pendingFrom;
    private QueueKey _pendingTo;
    private int _pendingCount;
    private long _pendingSince;

    public bool HasPending => _pendingFrom is not null;

    /// <summary>Bekleme süresini biriken silmenin son tarihiyle sınırlar.</summary>
    public TimeSpan CapWait(TimeSpan wait)
    {
        if (_pendingFrom is null)
        {
            return wait;
        }
        var left = options.CompleteDelay - options.Time.GetElapsedTime(_pendingSince);
        return left <= TimeSpan.Zero ? TimeSpan.Zero : left < wait ? left : wait;
    }

    /// <summary>Biriken silmenin süresi ya da sayısı dolduysa yazar.</summary>
    public async ValueTask FlushIfDueAsync(CancellationToken ct)
    {
        if (_pendingFrom is not null
            && (_pendingCount >= options.CompleteBatch || options.Time.GetElapsedTime(_pendingSince) >= options.CompleteDelay))
        {
            await FlushAsync(ct);
        }
    }

    /// <summary>
    /// Döngü biterken (cell bırakılıyor ya da düğüm kapanıyor) biriken silme denenir; olmazsa yeni sahip bu task'ları
    /// yeniden işler (zararsız).
    /// </summary>
    public async ValueTask FlushOnExitAsync()
    {
        if (_pendingFrom is null || !cell.IsOwned)
        {
            return;
        }
        try
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            await FlushAsync(timeout.Token);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            // Yeniden işleme zararsız.
        }
    }

    /// <summary>Biriken silmeyi hemen yazar (okuma konumu geri alınmadan önce).</summary>
    public ValueTask FlushPendingAsync(CancellationToken ct) => FlushAsync(ct);

    private async ValueTask FlushAsync(CancellationToken ct)
    {
        if (_pendingFrom is { } pendingFrom)
        {
            await CompleteAsync(pendingFrom, _pendingTo, ct);
            _pendingFrom = null;
            _pendingCount = 0;
        }
    }

    /// <returns>Yeni başlangıç ve devam edilip edilmeyeceği (false: işleyici cell'i kaybettiğini bildirdi).</returns>
    /// <param name="keep">
    /// Yalnızca sıralı yolda: true dönen task işlenmez ve silinmez (kuyrukta kalır; konum onu geçer). Biriken silme o
    /// task'ın önünde yazılır ve arkasından yeniden başlar: silinen aralıklar hiçbir zaman ertelenen bir task'ı kapsamaz.
    /// </param>
    public ValueTask<(QueueKey Next, bool KeepGoing)> ProcessAsync(IReadOnlyList<QueuedTask> tasks, QueueKey from,
        Func<QueuedTask, ValueTask<bool>> handle, CancellationToken ct, Func<QueuedTask, bool>? keep = null) =>
        Concurrency > 1 && OrderKey is not null
            ? ProcessWindowedAsync(tasks, from, handle, OrderKey, ct)
            : ProcessSequentialAsync(tasks, from, handle, ct, keep);

    private async ValueTask<(QueueKey Next, bool KeepGoing)> ProcessSequentialAsync(IReadOnlyList<QueuedTask> tasks, QueueKey from,
        Func<QueuedTask, ValueTask<bool>> handle, CancellationToken ct, Func<QueuedTask, bool>? keep = null)
    {
        // Biriken aralık yoksa from'dan başlar; varsa değişmez gereği from'a kadar bitişiktir ve uzatılır.
        if (_pendingFrom is null)
        {
            _pendingFrom = from;
            _pendingTo = from;
            _pendingCount = 0;
            _pendingSince = options.Time.GetTimestamp();
        }
        var done = from;
        for (int i = 0; i < tasks.Count; i++)
        {
            var task = tasks[i];
            if (keep is not null && keep(task))
            {
                // Ertelenen task: önündeki işlenmiş aralık yazılır, aralık arkasından yeniden başlar.
                if (_pendingCount > 0)
                {
                    await FlushAsync(ct);
                }
                done = After(task.Key);
                _pendingFrom = done;
                _pendingTo = done;
                _pendingCount = 0;
                _pendingSince = options.Time.GetTimestamp();
                continue;
            }
            bool keepGoing;
            try
            {
                keepGoing = await handle(task);
            }
            catch (Exception ex) when (ex is not OperationCanceledException || !ct.IsCancellationRequested)
            {
                await FlushAsync(ct); // biriken aralık ve işlenen önek (yazılamazsa bellekte kalır)
                if (IsTransient(ex) || !RecordFailure(task.Key))
                {
                    throw;
                }
                // Eşik doldu: sorun bu task'ta mı? Arkasındakileri dene.
                bool othersWork = false;
                for (int j = i + 1; j < tasks.Count; j++)
                {
                    if (keep is not null && keep(tasks[j]))
                    {
                        continue; // ertelenen: denenmez, silinmez
                    }
                    try
                    {
                        if (!await handle(tasks[j]))
                        {
                            return (task.Key, false);
                        }
                    }
                    catch (Exception other) when (other is not OperationCanceledException || !ct.IsCancellationRequested)
                    {
                        continue;
                    }
                    othersWork = true;
                    var completed = tasks[j].Key;
                    await FencedAsync(epoch => queue.RangeCompleteAsync(cell.Cell, epoch, kind, completed, After(completed), ct));
                }
                if (!othersWork)
                {
                    throw; // sistemik: kimseyi park etme
                }
                await FencedAsync(epoch => queue.ParkAsync(cell.Cell, epoch, kind, task.Key, ct));
                options.Events.TaskParked(cell.Cell, kind, task.Key, ex);
                ResetFailure();
                return (After(task.Key), true); // arkadaki başarısızlar kuyrukta kaldı, yeniden okunur
            }
            if (!keepGoing)
            {
                await FlushAsync(ct);
                return (done, false);
            }
            done = After(task.Key);
            if (done > _pendingTo)
            {
                _pendingTo = done; // hata sonrası yeniden okunan task'lar aralığı daraltmaz
            }
            _pendingCount++;
            if (_failingKey == task.Key)
            {
                ResetFailure();
            }
        }
        if (_pendingCount == 0)
        {
            _pendingFrom = null; // işlenen yok
            return (done, true);
        }
        try
        {
            if (options.CompleteDelay <= TimeSpan.Zero)
            {
                await FlushAsync(ct);
            }
            else
            {
                await FlushIfDueAsync(ct);
            }
        }
        catch (Exception ex) when (ex is not (OutOfMemoryException or CellLostException or OperationCanceledException))
        {
            // Silme yazılamadı: aralık bellekte kalır, döngü başında yeniden denenir. Konum ilerler; sayfa yeniden işlenmez.
        }
        return (done, true);
    }

    /// <summary>
    /// Pencereli işleme: sayfanın task'ları sırayla başlatılır, en çok <see cref="Concurrency"/> tanesi aynı anda; aynı
    /// anahtarlı bir task, kendinden önceki aynı anahtarlılar bitmeden başlamaz. Silinecek aralık ve döngünün konumu yalnızca
    /// baştan kesintisiz bitenlerle ilerler (değişmez korunur); ileride bitenler <see cref="_doneAhead"/>'de bekler ve
    /// yeniden okununca atlanır.
    /// Hata: yeni task başlatılmaz, uçuştakiler bitirilir. Aday, en küçük sıradaki geçici olmayan hatalı task'tır (sıralı
    /// yoldaki "baştaki task" ile aynı; hangisinin önce bittiğine bağlı değil). Eşik dolmadıysa önek silinir ve hata atılır
    /// (döngü önekten yeniden okur). Park kanıtı: aday hata verirken başka anahtarlı bir task başarılı oldu (bu çağrıda ya da
    /// önceki turlarda); başka anahtarlıların yalnızca düştüğü bir çağrı kanıtı siler. Eşik dolduğunda kanıt yoksa
    /// başlatılmamış başka anahtarlı task'lar denenir; yine yoksa sorun sistemiktir. Cell kaybında uçuştakiler beklenir.
    /// </summary>
    private async ValueTask<(QueueKey Next, bool KeepGoing)> ProcessWindowedAsync(IReadOnlyList<QueuedTask> tasks, QueueKey from,
        Func<QueuedTask, ValueTask<bool>> handle, Func<QueuedTask, string> orderKey, CancellationToken ct)
    {
        if (_pendingFrom is null)
        {
            _pendingFrom = from;
            _pendingTo = from;
            _pendingCount = 0;
            _pendingSince = options.Time.GetTimestamp();
        }
        int n = tasks.Count;
        var state = new TaskState[n];
        var errors = new Exception?[n];
        var keys = new string[n];
        for (int i = 0; i < n; i++)
        {
            try
            {
                keys[i] = orderKey(tasks[i]);
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                // Çözülemeyen kayıt: kendine özgü anahtar; işleyici aynı hatayı verir ve park kuralına girer.
                keys[i] = "#" + tasks[i].Key.TaskId.ToString(System.Globalization.CultureInfo.InvariantCulture);
            }
            if (_doneAhead.Contains(tasks[i].Key))
            {
                state[i] = TaskState.Skipped; // hata öncesi turda bitti
            }
        }
        var done = from;
        int prefix = 0;
        AdvancePrefix(tasks, state, ref prefix, ref done); // baştaki atlananlar
        var running = new List<Task<(int Index, bool KeepGoing, Exception? Error)>>(Concurrency);
        var blocked = new HashSet<string>(StringComparer.Ordinal);
        bool stop = false, lost = false, canceled = false;

        await RunWindowAsync(_ => true);

        if (lost)
        {
            await FlushAsync(ct);
            ForgetDoneBefore(done);
            return (done, false);
        }
        if (canceled)
        {
            throw new OperationCanceledException(ct);
        }
        int failed = -1, transient = -1;
        for (int i = 0; i < n; i++)
        {
            if (errors[i] is { } error)
            {
                if (!IsTransient(error))
                {
                    failed = i;
                    break;
                }
                transient = transient < 0 ? i : transient;
            }
        }
        if (failed < 0 && transient >= 0)
        {
            await FlushAsync(ct); // geçici: park sayılmaz
            ForgetDoneBefore(done);
            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Throw(errors[transient]!);
        }
        if (failed >= 0)
        {
            var failure = errors[failed]!;
            string failedKey = keys[failed];
            bool threshold = RecordFailure(tasks[failed].Key);
            _failingOrderKey = failedKey;
            NoteEvidence();
            if (threshold)
            {
                // Kanıt yoksa başka anahtarlı, başlatılmamış task'lar denenir (sıralı yoldaki "arkadakileri dene").
                while (!_othersWorkedWhileFailing && !lost && !canceled
                    && Enumerable.Range(prefix, n - prefix).Any(i => state[i] == TaskState.Waiting && keys[i] != failedKey))
                {
                    stop = false;
                    await RunWindowAsync(i => keys[i] != failedKey);
                    NoteEvidence();
                }
                if (lost)
                {
                    await FlushAsync(ct);
                    ForgetDoneBefore(done);
                    return (done, false);
                }
                if (canceled)
                {
                    throw new OperationCanceledException(ct);
                }
                if (_othersWorkedWhileFailing)
                {
                    // Sorun bu task'ta: park edilir; önek onu geçebilir (park kuyruğuna taşındı, aralık silmesi ona dokunmaz).
                    await FencedAsync(epoch => queue.ParkAsync(cell.Cell, epoch, kind, tasks[failed].Key, ct));
                    options.Events.TaskParked(cell.Cell, kind, tasks[failed].Key, failure);
                    ResetFailure();
                    state[failed] = TaskState.Done;
                    AdvancePrefix(tasks, state, ref prefix, ref done);
                    await FlushAsync(ct);
                    ForgetDoneBefore(done);
                    return (done, true); // arkadaki başarısızlar kuyrukta kaldı, yeniden okunur (bitenler atlanır)
                }
            }
            await FlushAsync(ct); // önek (yazılamazsa bellekte kalır)
            ForgetDoneBefore(done);
            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Throw(failure);
        }
        ForgetDoneBefore(done);
        if (_pendingCount == 0)
        {
            _pendingFrom = null;
            return (done, true);
        }
        try
        {
            if (options.CompleteDelay <= TimeSpan.Zero)
            {
                await FlushAsync(ct);
            }
            else
            {
                await FlushIfDueAsync(ct);
            }
        }
        catch (Exception ex) when (ex is not (OutOfMemoryException or CellLostException or OperationCanceledException))
        {
            // Silme yazılamadı: aralık bellekte kalır, döngü başında yeniden denenir.
        }
        return (done, true);

        // Kanıt: aday hata verirken başka anahtarlı bir task başarılı oldu (bu çağrıda ya da önceki turlarda; sıralı yoldaki
        // "arkadakilerden biri başarılı" ile aynı). Bir çağrıda başka anahtarlı task'lar geçici olmayan hatayla düştüyse ve
        // hiçbiri başarılı olmadıysa ya da daha önce bitmiş değilse sorun sistemik görünür: kanıt silinir.
        void NoteEvidence()
        {
            bool othersFailed = false, othersWork = false, othersDoneBefore = false;
            for (int i = 0; i < n; i++)
            {
                if (keys[i] == _failingOrderKey)
                {
                    continue;
                }
                othersFailed |= errors[i] is { } e && !IsTransient(e);
                othersWork |= state[i] == TaskState.Done;
                othersDoneBefore |= state[i] == TaskState.Skipped;
            }
            _othersWorkedWhileFailing = othersFailed && !othersWork && !othersDoneBefore
                ? false
                : _othersWorkedWhileFailing || othersWork;
        }

        // ReSharper disable AccessToModifiedClosure // yalnızca await ile çağrılır: değişkenlere aynı anda dışarıdan dokunulmaz
        async Task RunWindowAsync(Func<int, bool> eligible)
        {
            while (true)
            {
                // Başlatılabilecekleri başlat: bitmemiş her task kendi anahtarını sonrakilere kapatır.
                if (!stop && !lost && !ct.IsCancellationRequested && running.Count < Concurrency)
                {
                    blocked.Clear();
                    for (int i = prefix; i < n && running.Count < Concurrency; i++)
                    {
                        if (state[i] is TaskState.Done or TaskState.Skipped)
                        {
                            continue;
                        }
                        if (!blocked.Add(keys[i]))
                        {
                            continue; // önünde aynı anahtarlı bitmemiş task var
                        }
                        if (state[i] == TaskState.Waiting && eligible(i))
                        {
                            state[i] = TaskState.Running;
                            running.Add(RunAsync(i));
                        }
                    }
                }
                if (running.Count == 0)
                {
                    return;
                }
                var finished = await Task.WhenAny(running);
                running.Remove(finished);
                var (index, keepGoing, error) = await finished;
                if (error is not null)
                {
                    state[index] = TaskState.Failed;
                    if (error is OperationCanceledException && ct.IsCancellationRequested)
                    {
                        canceled = true;
                    }
                    else
                    {
                        errors[index] = error;
                    }
                    stop = true; // hata: yeni task başlatılmaz, uçuştakiler bitirilir
                    continue;
                }
                if (!keepGoing)
                {
                    state[index] = TaskState.Failed;
                    lost = true;
                    continue;
                }
                state[index] = TaskState.Done;
                if (_failingKey == tasks[index].Key)
                {
                    ResetFailure();
                }
                else if (_failingKey is not null && keys[index] != _failingOrderKey)
                {
                    _othersWorkedWhileFailing = true; // aday hata verirken başkası çalıştı
                }
                if (_doneAhead.Count < MaxDoneAhead)
                {
                    _doneAhead.Add(tasks[index].Key);
                }
                AdvancePrefix(tasks, state, ref prefix, ref done);
            }
        }
        // ReSharper restore AccessToModifiedClosure

        async Task<(int Index, bool KeepGoing, Exception? Error)> RunAsync(int i)
        {
            try
            {
                return (i, await handle(tasks[i]), null);
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                return (i, false, ex);
            }
        }
    }

    /// <summary>Baştan kesintisiz bitenlerle önek, silinecek aralık ve konum ilerler.</summary>
    private void AdvancePrefix(IReadOnlyList<QueuedTask> tasks, TaskState[] state, ref int prefix, ref QueueKey done)
    {
        while (prefix < tasks.Count && state[prefix] is TaskState.Done or TaskState.Skipped)
        {
            done = After(tasks[prefix].Key);
            if (done > _pendingTo)
            {
                _pendingTo = done;
            }
            if (state[prefix] == TaskState.Done)
            {
                _pendingCount++;
            }
            prefix++;
        }
    }

    private void ForgetDoneBefore(QueueKey done) => _doneAhead.RemoveWhere(k => k < done);

    /// <summary>İleride bitmiş task kaydının üst sınırı; dolunca kaydedilmez (yeniden okununca yeniden işlenir).</summary>
    private int MaxDoneAhead => Math.Max(1024, options.BatchSize * 4);

    private enum TaskState : byte
    {
        Waiting,
        Running,
        Done,
        Failed,
        Skipped,
    }

    /// <summary>Ardışık başarısızlık sayısı (geri çekilme için).</summary>
    public int ConsecutiveFailures => _failures;

    internal static bool IsTransient(Exception ex) => ex is OperationCanceledException or TimeoutException
        or CommitOutcomeUnknownException or CellLostException or Lanes.LaneLostException or Lanes.LaneUnavailableException
        or Lanes.TaskStartUnavailableException or RelayUnavailableException;

    /// <summary>true: eşik doldu (deneme sayısı ve süre).</summary>
    private bool RecordFailure(QueueKey key)
    {
        long now = options.Time.GetTimestamp();
        if (_failingKey != key)
        {
            _failingKey = key;
            _failures = 0;
            _firstFailure = now;
            _othersWorkedWhileFailing = false;
        }
        _failures++;
        return _failures >= options.MaxTaskAttempts && options.Time.GetElapsedTime(_firstFailure, now) >= options.MinParkAge;
    }

    private void ResetFailure()
    {
        _failingKey = null;
        _failures = 0;
        _failingOrderKey = null;
        _othersWorkedWhileFailing = false;
    }

    private async ValueTask CompleteAsync(QueueKey from, QueueKey to, CancellationToken ct)
    {
        if (to > from)
        {
            await FencedAsync(epoch => queue.RangeCompleteAsync(cell.Cell, epoch, kind, from, to, ct));
        }
    }

    /// <summary>
    /// Cell epoch'uyla fence'li kuyruk işlemi. Reddedilirse: kendi kira yenilememiz araya girdiyse yeni epoch'la
    /// yeniden dener; değilse cell bırakılır ve <see cref="CellLostException"/> (işleyici durur).
    /// </summary>
    private ValueTask FencedAsync(Func<Epoch, ValueTask<bool>> operation) => FencedAsync(cell, operation);

    /// <inheritdoc cref="FencedAsync(Func{Epoch, ValueTask{bool}})"/>
    internal static async ValueTask FencedAsync(CellContext cell, Func<Epoch, ValueTask<bool>> operation)
    {
        while (true)
        {
            var epoch = cell.Epoch;
            if (await operation(epoch))
            {
                return;
            }
            if (await cell.MarkLostAsync(epoch))
            {
                throw new CellLostException(cell.Cell);
            }
        }
    }

    internal static QueueKey After(QueueKey key) => new(key.FireAtTicks, key.TaskId + 1);
}

/// <summary>
/// Bir kuyruk işleyicisinin ne kadar geride olduğu (küme analizi): işlenecek iş görüldüğünden (ya da işlenen ilk alarmın
/// zamanından) bu yana geçen süre; işleyici boşa düşünce sıfırlanır. Sağlıklı bir işleyicide milisaniyelerdir; hata
/// sonrası geri çekilme, yavaş işleyici ya da biriken iş bu süreyi büyütür. İşleyici döngüsü yazar, okuyan herhangi bir
/// thread olabilir.
/// </summary>
public sealed class QueueLag(TimeProvider time)
{
    private long _since; // iş görüldüğü an (zaman damgası); 0: boşta
    private long _dueTicks; // işlenen ilk alarmın zamanı (UTC tick); 0: yok

    public void Busy(long dueTicks = 0)
    {
        if (Volatile.Read(ref _since) == 0)
        {
            Volatile.Write(ref _since, Math.Max(1, time.GetTimestamp()));
        }
        if (dueTicks > 0 && Volatile.Read(ref _dueTicks) == 0)
        {
            Volatile.Write(ref _dueTicks, dueTicks);
        }
    }

    public void Idle()
    {
        Volatile.Write(ref _since, 0);
        Volatile.Write(ref _dueTicks, 0);
    }

    public TimeSpan Behind
    {
        get
        {
            long since = Volatile.Read(ref _since);
            if (since == 0)
            {
                return TimeSpan.Zero;
            }
            var busy = time.GetElapsedTime(since);
            long due = Volatile.Read(ref _dueTicks);
            var overdue = due > 0 ? time.GetUtcNow() - new DateTimeOffset(due, TimeSpan.Zero) : TimeSpan.Zero;
            return busy > overdue ? busy : overdue;
        }
    }
}

internal static class QueueProcessorDelay
{
    /// <summary>ErrorDelay, 2x, 4x, ... en fazla MaxErrorDelay.</summary>
    public static TimeSpan Backoff(QueueProcessorOptions options, int failures)
    {
        int exponent = Math.Clamp(failures - 1, 0, 16);
        var delay = options.ErrorDelay * (1 << exponent);
        return delay < options.MaxErrorDelay ? delay : options.MaxErrorDelay;
    }

    /// <summary>Hata sonrası bekleme; iptal edilirse false (işleyici temiz çıkar).</summary>
    public static async ValueTask<bool> TryWaitAsync(TimeSpan delay, TimeProvider time, CancellationToken ct)
    {
        try
        {
            await Task.Delay(delay, time, ct).ConfigureAwait(false);
            return true;
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            return false;
        }
    }
}

/// <summary>Alarm işlenemedi; aralık silinmez, daha sonra yeniden denenir.</summary>
public sealed class AlarmNotHandledException(string message) : Exception(message);

/// <summary>Alarmları motora iletir: kayıt kendi çalıştırmasını adresler.</summary>
/// <param name="batchWake">Batch işinin güncel uyanması işlendi: düğüm yürütücüyü başlatsın (zaten çalışıyorsa bir şey olmaz).</param>
public sealed class FlowAlarmHandler(FlowEngine engine, Action<FlowRef>? batchWake = null) : IAlarmHandler
{
    /// <summary>Kapanış işleri bitmemiş run'ın silinmesi bu kadar sonraya ertelenir.</summary>
    public static readonly TimeSpan DeletionRetryDelay = TimeSpan.FromMinutes(1);

    /// <summary>
    /// Bir journal temizleme alarmında en çok bu kadar transaction (<see cref="FlowEngine.PurgeBatchJournalNodes"/>
    /// düğümlük): büyük ağaç alarm kuyruğunu (timer'lar, zaman aşımları) tıkamasın; kalanı yeni bir alarmla sürer
    /// (Temporal'da silme task'ı paralel yürütücüde, tek aralık silmesiyle; burada kuyruk sıralı).
    /// </summary>
    public const int JournalCleanupBatchesPerAlarm = 5;

    /// <summary>Bu sürümün tanımadığı alarm türü bu kadar sonraya ertelenir (yeni sürüm işlesin).</summary>
    public static readonly TimeSpan UnknownAlarmDelay = TimeSpan.FromMinutes(1);

    /// <summary>
    /// Kaydı içeriğiyle (bilinmeyen alanları korunarak) <see cref="UnknownAlarmDelay"/> + en çok 10 sn jitter sonraya
    /// yeniden yazar; bu kopya silinebilir. Jitter: aynı anda ertelenenler aynı dakikaya yığılmasın.
    /// </summary>
    internal static ValueTask<bool> PostponeAsync(FlowEngine engine, AlarmRecord record, CancellationToken ct) =>
        engine.EnqueueAlarmAsync(record, ct, UnknownAlarmDelay + TimeSpan.FromMilliseconds(Random.Shared.Next(0, 10_000)));

    private ValueTask<bool> PostponeUnknownAsync(AlarmRecord record, CancellationToken ct) => PostponeAsync(engine, record, ct);

    /// <inheritdoc/>
    public bool IsHeld(AlarmRecord record) =>
        engine.Rules is { HasHolds: true } rules && HoldGate.Defers(record) && HoldGate.IsHeldByFacts(rules, record) == true;

    /// <inheritdoc/>
    public int HoldReleases => engine.Rules?.Releases ?? 0;

    /// <inheritdoc/>
    public TimeSpan ReleaseWait() => engine.Rules?.ReleaseWait() ?? TimeSpan.Zero;

    /// <inheritdoc/>
    public bool TryRelease(out TimeSpan retryIn)
    {
        if (engine.Rules is { } rules)
        {
            return rules.TryRelease(out retryIn);
        }
        retryIn = TimeSpan.Zero;
        return true;
    }

    public async ValueTask<bool> HandleAsync(AlarmRecord record, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(record);
        long started = System.Diagnostics.Stopwatch.GetTimestamp();
        var source = record.WorkCase == AlarmRecord.WorkOneofCase.None ? AlarmSource.Cache : engine.SourceOf(FlowOf(record));
        var outcome = AlarmOutcome.Other;
        try
        {
            (bool done, outcome) = await HandleCoreAsync(record, ct);
            return done;
        }
        finally
        {
            engine.Counters.AlarmOutcomes.Record(record.WorkCase, outcome, source, System.Diagnostics.Stopwatch.GetElapsedTime(started));
        }
    }

    private static FlowRef FlowOf(AlarmRecord record) =>
        new(new RealmId(Guid.ParseExact(record.RealmId, "N")), record.FlowId, Guid.Parse(record.RunId, System.Globalization.CultureInfo.InvariantCulture));

    private static AlarmOutcome OutcomeOf(FlowCallStatus status) => status switch
    {
        FlowCallStatus.Ok => AlarmOutcome.Handled,
        FlowCallStatus.Stale => AlarmOutcome.Stale,
        FlowCallStatus.Closed => AlarmOutcome.Closed,
        FlowCallStatus.NotFound => AlarmOutcome.NotFound,
        _ => AlarmOutcome.Other,
    };

    private async ValueTask<(bool Done, AlarmOutcome Outcome)> HandleCoreAsync(AlarmRecord record, CancellationToken ct)
    {
        if (record.WorkCase == AlarmRecord.WorkOneofCase.None)
        {
            // Bu sürümün tanımadığı alarm türü (karışık sürümlü kümede daha yeni bir düğüm yazdı). Hata atılsaydı sıralı
            // kuyrukta cell'in arkasındaki bütün alarmlar beklerdi, sonunda alarm park edilir ve yeni sürüm onu hiç
            // işlemezdi. Bunun yerine aynı kayıt (bilinmeyen alanlarıyla) ertelenip yeniden yazılır, bu kopya silinir:
            // kuyruk akar, cell yeni sürümlü bir düğüme geçince alarm en çok bir erteleme süresi gecikmeyle işlenir.
            return (await PostponeUnknownAsync(record, ct), AlarmOutcome.Other);
        }
        var flow = FlowOf(record);
        if (record.Facts is null && engine.HasHolds && HoldGate.Defers(record)
            && await engine.ReadAsync(flow, m => m.HeldBy is not null ? m.CurrentHoldFacts : null, ct) is { } facts)
        {
            // Bilgisi olmayan (eski sürümün yazdığı) alarm durdurulan bir run'ın: bilgiyle yeniden yazılır, işleyici onu
            // kural kalkana kadar atlar. Bu kopya silinir.
            var copy = record.Clone();
            copy.Facts = facts;
            return (await engine.EnqueueAlarmAsync(copy, ct), AlarmOutcome.Other);
        }
        switch (record.WorkCase)
        {
            case AlarmRecord.WorkOneofCase.DispatchRetry when record.DispatchRetry.Record is null or { WorkCase: DispatchRecord.WorkOneofCase.None }:
                // Ertelenen dağıtımın türü tanınmıyor: makineye verilirse "bayat" sayılıp düşerdi. Yeni sürüm işlesin.
                return (await PostponeUnknownAsync(record, ct), AlarmOutcome.Other);
            case AlarmRecord.WorkOneofCase.RelayRetry:
                // Kapanmış run'da makine Close dışındaki bağlantıyı düşürür: türü tanınmayan bağlantı (daha yeni bir düğüm
                // yazdı) düşmemeli. Bağlantı okunamıyorsa (run yok) makine yine karar verir.
                if (await engine.ReadAsync(flow, m => m.Links.TryGetValue(record.RelayRetry.InitiatedEventId, out var link)
                        && !FlowRelayHandler.IsKnownKind(link.Kind), ct))
                {
                    return (await PostponeUnknownAsync(record, ct), AlarmOutcome.Other);
                }
                break;
            case AlarmRecord.WorkOneofCase.Retention:
                return await DeleteAsync(flow, record.Retention.Requested, ct);
            case AlarmRecord.WorkOneofCase.JournalCleanup:
                if (record.JournalCleanup.TreeId.Length == 16)
                {
                    var tree = new Guid(record.JournalCleanup.TreeId.Span);
                    for (int batch = 0; batch < JournalCleanupBatchesPerAlarm; batch++)
                    {
                        if (await engine.PurgeJournalTreeStepAsync(tree, ct) == 0)
                        {
                            return (true, AlarmOutcome.Handled);
                        }
                    }
                    return (await engine.EnqueueAlarmAsync(record, ct), AlarmOutcome.Other); // kalan: sıra öbür alarmlara geçer
                }
                return (true, AlarmOutcome.Stale);
        }
        var result = await engine.FireAlarmAsync(flow, record, ct);
        if (result.Status == FlowCallStatus.Ok && record.WorkCase == AlarmRecord.WorkOneofCase.BatchWake)
        {
            batchWake?.Invoke(flow);
        }
        return result.Status switch
        {
            // İşlendi ya da artık geçersiz: alarm silinebilir.
            FlowCallStatus.Ok or FlowCallStatus.Stale or FlowCallStatus.Closed or FlowCallStatus.NotFound or FlowCallStatus.Invalid => (true, OutcomeOf(result.Status)),
            FlowCallStatus.CellLost => (false, AlarmOutcome.Other),
            // Conflict, LimitExceeded vb.: silinirse timer ya da timeout kaybolur; aralık yeniden işlensin.
            _ => throw new AlarmNotHandledException($"Alarm for {record.FlowId}/{record.RunId} was not handled: {result.Status}."),
        };
    }

    /// <summary>
    /// Saklama süresi doldu ya da silme istendi. Çalışan run'da bayattır (silme isteği önce sonlandırır). Kapanış işleri
    /// bitmediyse ya da saklama süresi (yeniden hesaplanınca) dolmadıysa silme yeni bir alarmla ertelenir (alarm aralığı
    /// bekletilmez).
    /// </summary>
    private async ValueTask<(bool, AlarmOutcome)> DeleteAsync(FlowRef flow, bool requested, CancellationToken ct)
    {
        var result = await engine.DeleteRunAsync(flow, requested, ct);
        switch (result.Status)
        {
            case FlowDeleteStatus.CellLost:
                return (false, AlarmOutcome.Other);
            case FlowDeleteStatus.Busy or FlowDeleteStatus.NotDue:
                var postponed = await engine.UpdateAsync(flow,
                    (machine, now) => machine.PostponeDeletion(result.Due ?? now + DeletionRetryDelay, requested), ct);
                return postponed.Status switch
                {
                    FlowCallStatus.Ok or FlowCallStatus.NotFound => (true, AlarmOutcome.Other),
                    FlowCallStatus.CellLost => (false, AlarmOutcome.Other),
                    _ => throw new AlarmNotHandledException($"Deletion of {flow.FlowId}/{flow.RunId} could not be postponed: {postponed.Status}."),
                };
            default:
                return (true, AlarmOutcome.Handled);
        }
    }
}

/// <summary>
/// Relay kaydını işler (Temporal: transferQueueActiveTaskExecutor'ın signal, iptal, child başlatma ve kapanış task'ları):
/// iş hâlâ bekliyorsa başlatan olay journal'dan okunur, hedefe teslim edilir ve sonuç kaynak run'a yazılır. Kaynak
/// kapandıysa yalnızca kapanış işleri (ebeveyne bildirim, child'lara kapanış politikası) sürer, diğerleri atılır.
/// </summary>
public sealed class FlowRelayHandler(FlowEngine engine, IRelayTransport transport) : IRelayHandler
{
    // Kaynak başına son okunan yazı (journal düğümü) ve olayları: bir turn'ün N dış komutu aynı yazıyı N kez okumasın.
    // Relay task'ları farklı kaynaklar için aynı anda işlenebilir (RelayConcurrency); aynı kaynağınkiler sırayla.
    private readonly System.Collections.Concurrent.ConcurrentDictionary<FlowRef, BatchCache> _batches = new();

    private sealed record BatchCache(long Batch, long End, IReadOnlyList<HistoryEvent> Events);

    /// <summary>Önbellekte tutulan en çok kaynak; aşılınca temizlenir (önbellek, doğruluk değil).</summary>
    private const int MaxCachedBatches = 32;

    /// <summary>Bu sürümün bildiği bağlantı türleri (<see cref="RecordFormats.Links"/>).</summary>
    internal static bool IsKnownKind(LinkKind kind) => RecordFormats.IsKnown(kind);

    /// <summary>Kaynak run'dan bir işin teslimi için gereken anlık görüntü (kilit altında kopyalanır).</summary>
    private sealed record Work(LinkInfo Link, long End, bool Running, string RealmName, string FirstRunId, FlowParent? Parent,
        IReadOnlyList<LinkInfo> Children, string RootFlowId, string RootRunId, CloseWatcher? Watcher = null,
        Temporalio.Api.Common.V1.Payloads? LastCompletionResult = null, Temporalio.Api.Failure.V1.Failure? ContinuedFailure = null,
        HistoryEvent? ScheduleEvent = null, string OriginalRunId = "", long ResetPoint = 0,
        Temporalio.Api.Common.V1.Priority? Priority = null);

    public async ValueTask<bool> HandleAsync(RelayRecord record, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(record);
        var source = new FlowRef(new RealmId(Guid.ParseExact(record.RealmId, "N")), record.FlowId,
            Guid.Parse(record.RunId, System.Globalization.CultureInfo.InvariantCulture));
        if (record.CallbackIndex > 0)
        {
            return await HandleCallbackAsync(source, record, ct);
        }
        long id = record.InitiatedEventId;
        Work? work;
        HistoryEvent? initiated;
        try
        {
            work = await engine.ReadAsync(source, m => Snapshot(m, id), ct);
            if (work is not null && !IsKnownKind(work.Link.Kind))
            {
                // Bu sürümün tanımadığı bağlantı türü (daha yeni bir düğüm yazdı): türü olaydan çıkarmak eski anlamla
                // teslim edebilir, kapanmış run'da düşürmek işi kaybeder. RelayRetry alarmıyla ertelenir; yeni sürüm işler.
                return await FlowAlarmHandler.PostponeAsync(engine, new AlarmRecord
                {
                    RealmId = record.RealmId,
                    FlowId = record.FlowId,
                    RunId = record.RunId,
                    RelayRetry = new RelayRetry { InitiatedEventId = id, Attempt = work.Link.Attempt },
                }, ct);
            }
            // Kaynak kapandıysa yalnızca kapanış işleri sürer (Temporal: kapanmış run'ın signal, iptal ve child başlatması atılır).
            if (work is null || (!work.Running && work.Link.Kind != LinkKind.Close))
            {
                return true;
            }
            // Schedule'ın bağlantıları olaysızdır: "başlatan olay" kayıttaki durumdan kurulur.
            initiated = FlowMachine.IsScheduleLinkId(id) ? work.ScheduleEvent : await InitiatedEventAsync(source, work.Link, id, work.End, ct);
        }
        catch (CellLostException)
        {
            return false;
        }
        if (initiated is null)
        {
            // Schedule: çalışan kaydı artık yok (kapanışı başlatma sonucundan önce yazıldı): bağlantı kapatılır.
            return !FlowMachine.IsScheduleLinkId(id)
                || Recorded(await engine.UpdateAsync(source, (m, _) => m.DropScheduleLink(id), ct), record);
        }

        var link = work.Link;
        if (link.Kind == LinkKind.Child && link.StartedRunId.Length > 0)
        {
            // Başlama zaten yazıldı: yeniden başlatılmaz. Reset run'ının devraldığı child doğrulanır.
            return link.InitiatedEventId >= work.ResetPoint || await VerifyChildAsync(source, work, link, record, ct);
        }
        DeliverResponse response;
        try
        {
            // Yalnızca teslim: hedefe şu an ulaşılamıyorsa iş ertelenir. Sonucun kaynak run'a yazılamaması ayrı bir durumdur.
            response = link.Kind switch
            {
                LinkKind.Close => await CloseAsync(source, work, initiated, ct),
                // Kendine gönderilen signal ya da iptal, Temporal'daki gibi hedefe gitmeden "bulunamadı" (run ID'si farklı olsa bile).
                LinkKind.Signal or LinkKind.Cancel when link.NamespaceId == source.Realm.ToString() && link.Execution.WorkflowId == source.FlowId =>
                    new DeliverResponse { Outcome = DeliverOutcome.NotFound },
                _ => await transport.DeliverAsync(DeliveryOf(source, work, link, initiated), ct),
            };
        }
        catch (RelayUnavailableException)
        {
            // Hedefe şu an ulaşılamıyor: iş geri çekilmeyle yeniden kuyruğa alınır, arkadaki teslimler beklemez.
            return Recorded(await engine.UpdateAsync(source, (m, now) => m.DeferLink(id, now), ct), record);
        }

        var header = initiated.StartChildWorkflowExecutionInitiatedEventAttributes?.Header;
        bool recorded = Recorded(await engine.UpdateAsync(source, (m, now) => link.Kind switch
        {
            LinkKind.ScheduledStart => m.RecordScheduledStart(id, response.Outcome, response.RunId, now, response.BlockedBy),
            LinkKind.Child when response.Outcome == DeliverOutcome.Delivered => m.RecordChildStarted(id, response.RunId, header, now),
            _ => m.RecordLinkOutcome(id, response.Outcome, now),
        }, ct), record);
        // Temporal teslim yazıldıktan sonra hedefteki tekilleştirme kimliğini siler (RemoveSignalMutableState). Seyir silmez:
        // kira kaybını henüz fark etmemiş eski sahip aynı kaydı bayat önbellekten okuyup sonradan teslim edebilir; kimlik
        // silinmiş olsaydı signal ikinci kez yazılırdı. Kimlikler run başına signal sınırıyla sınırlı, run'la birlikte gider.
        return recorded;
    }

    private sealed record CallbackWork(CompletionCallbackInfo Callback, long LastNode, string RealmName, Google.Protobuf.WellKnownTypes.Timestamp StartTime, bool Attached);

    /// <summary>
    /// Biten zincirin sonucunu geri çağrıya bildirir (Temporal: callback InvocationTask). Kaynak run kapalıdır. Teslim en az bir
    /// kezdir: teslim edilip sonucu yazılamayan geri çağrı yinelenir, hedef ikincisini tanımaz ve kayıt Failed görünebilir.
    /// </summary>
    private async ValueTask<bool> HandleCallbackAsync(FlowRef source, RelayRecord record, CancellationToken ct)
    {
        long index = record.CallbackIndex;
        try
        {
            var work = await engine.ReadAsync(source, m => m.CallbackToDeliver(index) is { } c
                ? new CallbackWork(c.Clone(), m.Info.LastJournalNodeId, m.Info.RealmName, m.Info.StartTime, m.HasAttachedRequest(c.RequestId) && !m.StartedByRequest(c.RequestId))
                : null, ct);
            if (work is null)
            {
                return true; // sonucu yazıldı ya da run silindi
            }
            string? refused;
            if (Nexus.NexusCallbacks.TargetOf(work.Callback.Callback) is not { } target)
            {
                refused = "invalid callback token";
            }
            else
            {
                var events = await engine.ReadHistoryAsync(source, work.LastNode, ct); // kapanış son yazının düğümünde
                if (events is null)
                {
                    return true; // run bu arada silindi
                }
                var link = Nexus.NexusCallbacks.StartLink(work.RealmName, source, work.Attached ? work.Callback.RequestId : null);
                var completion = events.Count > 0 && events[^1] is { } close
                    ? Nexus.NexusCallbacks.CompletionOf(close, target, work.Callback.Callback, (work.StartTime, link))
                    : null;
                if (completion is null)
                {
                    throw new InvalidOperationException($"Run {source.FlowId}/{source.RunId} has no close event.");
                }
                var response = await transport.DeliverAsync(new Delivery
                {
                    RealmId = target.RealmId,
                    FlowId = target.FlowId,
                    RunId = target.RunId,
                    Source = new Temporalio.Api.Common.V1.WorkflowExecution { WorkflowId = source.FlowId, RunId = source.RunId.ToString() },
                    SourceRealmId = source.Realm.ToString(),
                    SourceRealmName = work.RealmName,
                    RequestId = target.RequestId,
                    NexusCompletion = completion,
                }, ct);
                refused = response.Outcome == DeliverOutcome.Delivered ? null : "operation not found";
            }
            var failure = refused is null ? null : CallbackFailure(refused, retryable: false);
            return Recorded(await engine.UpdateAsync(source, (m, now) => m.RecordCallbackOutcome(index, failure, now), ct), record);
        }
        catch (CellLostException ex) when (ex.Cell == engine.Cell) // hedefin kaybı değil: o geçici bir teslim hatasıdır
        {
            return false;
        }
        catch (RelayUnavailableException ex)
        {
            double jitter = Random.Shared.NextDouble();
            return Recorded(await engine.UpdateAsync(source, (m, now) => m.RetryCallback(index, CallbackFailure(ex.Message, retryable: true), jitter, now), ct), record);
        }
    }

    private static Temporalio.Api.Failure.V1.Failure CallbackFailure(string message, bool retryable) => new()
    {
        Message = message,
        ServerFailureInfo = new Temporalio.Api.Failure.V1.ServerFailureInfo { NonRetryable = !retryable },
    };

    /// <summary>
    /// Reset run'ının devraldığı başlamış child (base kapalıyken kapanış bildirimi düşmüş olabilir): zincir kapandıysa
    /// kapanışı yeni run'a yazılır. Zincir bulunamazsa (ID yeniden kullanıldı ya da silindi) kayıt bekler.
    /// </summary>
    private async ValueTask<bool> VerifyChildAsync(FlowRef source, Work work, LinkInfo link, RelayRecord record, CancellationToken ct)
    {
        DeliverResponse response;
        try
        {
            response = await transport.DeliverAsync(new Delivery
            {
                RealmId = link.NamespaceId,
                FlowId = link.Execution.WorkflowId,
                Source = new Temporalio.Api.Common.V1.WorkflowExecution { WorkflowId = source.FlowId, RunId = source.RunId.ToString() },
                SourceInitiatedEventId = link.InitiatedEventId,
                SourceRealmId = source.Realm.ToString(),
                SourceRealmName = work.RealmName,
                RequestId = link.RequestId + ":verify",
                VerifyChild = new DeliverVerifyChild { FirstRunId = link.StartedRunId },
            }, ct);
        }
        catch (RelayUnavailableException)
        {
            return Recorded(await engine.UpdateAsync(source, (m, now) => m.DeferLink(link.InitiatedEventId, now), ct), record);
        }
        if (response.CloseEvent is not { } close)
        {
            return true; // çalışıyor ya da bulunamadı
        }
        var child = new Temporalio.Api.Common.V1.WorkflowExecution { WorkflowId = link.Execution.WorkflowId, RunId = response.RunId };
        return Recorded(await engine.UpdateAsync(source, (m, now) => m.RecordChildClosed(link.InitiatedEventId, child, link.StartedRunId, close, now), ct), record);
    }

    private static Work? Snapshot(FlowMachine m, long id)
    {
        if (!m.Links.TryGetValue(id, out var link))
        {
            return null; // sonuç zaten yazıldı
        }
        List<LinkInfo> children = [];
        if (link.Kind == LinkKind.Close)
        {
            foreach (var child in m.Links.Values)
            {
                // Reset'in devraldığı child'lar hariç (yeni run'ın).
                if (child.Kind == LinkKind.Child && child.ParentClosePolicy != (int)ParentClosePolicy.Abandon
                    && child.InitiatedEventId >= link.SpareChildrenBeforeEventId)
                {
                    children.Add(child.Clone());
                }
            }
        }
        return new Work(link.Clone(), BatchEnd(m, link), m.IsRunning, m.Info.RealmName, m.FirstRunId, FlowMachine.ParentOf(m.Info), children,
            m.Info.RootFlowId, m.Info.RootRunId, m.Info.CloseWatcher?.Clone(),
            link.Kind == LinkKind.ScheduledStart ? m.ScheduledStartInputs(id).LastCompletionResult : null,
            link.Kind == LinkKind.ScheduledStart ? m.ScheduledStartInputs(id).ContinuedFailure : null,
            FlowMachine.IsScheduleLinkId(id) ? m.ScheduleLinkEvent(id) : null, m.OriginalRunId, m.Info.ResetPointEventId,
            link.Kind == LinkKind.Child ? m.Info.Priority?.Clone() : null);
    }

    /// <summary>
    /// Kapanış işleri (Temporal: processCloseExecution): zincir bittiyse ebeveyne bildirim ve child'lara kapanış politikası.
    /// Hepsi idempotenttir: erteleme sonrası baştan tekrarlanır. Child'lara teslim sınırlı eşzamanlılıkla yapılır. Başlaması
    /// henüz yazılmamış child da hedeflenir (başlatma teslim edilmiş olabilir); ebeveyn denetimi yabancı bir workflow'u korur.
    /// </summary>
    private async ValueTask<DeliverResponse> CloseAsync(FlowRef source, Work work, HistoryEvent closeEvent, CancellationToken ct)
    {
        var self = new Temporalio.Api.Common.V1.WorkflowExecution { WorkflowId = source.FlowId, RunId = source.RunId.ToString() };
        if (work.Link.NotifyParent && work.Parent is { } parent && !string.IsNullOrEmpty(parent.RealmId))
        {
            await transport.DeliverAsync(new Delivery
            {
                RealmId = parent.RealmId,
                FlowId = parent.FlowId,
                RunId = parent.RunId,
                Source = self,
                SourceRealmId = source.Realm.ToString(),
                SourceRealmName = work.RealmName,
                RequestId = work.Link.RequestId,
                ChildClosed = new DeliverChildClosed
                {
                    InitiatedEventId = parent.InitiatedEventId,
                    ChildFirstRunId = work.FirstRunId,
                    CloseEvent = closeEvent,
                    ParentOriginalRunId = parent.OriginalRunId ?? "",
                },
            }, ct); // ebeveyn kapanmış ya da yoksa bildirim atılır (Temporal ile aynı)
        }
        if (work.Link.NotifyWatcher && work.Watcher is { } watcher)
        {
            await transport.DeliverAsync(new Delivery
            {
                RealmId = watcher.RealmId,
                FlowId = watcher.FlowId,
                RunId = watcher.RunId,
                Source = self,
                SourceRealmId = source.Realm.ToString(),
                SourceRealmName = work.RealmName,
                RequestId = work.Link.RequestId + ":watch",
                WatchedClosed = new DeliverWatchedClosed { Key = watcher.Key, FirstRunId = work.FirstRunId, CloseEvent = closeEvent },
            }, ct); // izleyen kapanmış ya da yoksa bildirim atılır
        }
        const int parallelism = 16;
        for (int i = 0; i < work.Children.Count; i += parallelism)
        {
            await Task.WhenAll(work.Children.Skip(i).Take(parallelism).Select(child => transport.DeliverAsync(PolicyDelivery(source, work, self, child), ct).AsTask()));
        }
        return new DeliverResponse { Outcome = DeliverOutcome.Delivered };
    }

    private static Delivery PolicyDelivery(FlowRef source, Work work, Temporalio.Api.Common.V1.WorkflowExecution self, LinkInfo child)
    {
        var delivery = new Delivery
        {
            RealmId = child.NamespaceId,
            FlowId = child.Execution.WorkflowId,
            FirstRunId = child.StartedRunId, // continue-as-new yapmış child'ın güncel run'ı da hedeflenir
            Source = self,
            SourceRealmId = source.Realm.ToString(),
            SourceRealmName = work.RealmName,
            SourceOriginalRunId = work.OriginalRunId,
            ChildWorkflowOnly = true,
            RequestId = child.RequestId,
        };
        if (child.ParentClosePolicy == (int)ParentClosePolicy.RequestCancel)
        {
            delivery.Cancel = new DeliverCancel();
        }
        else
        {
            delivery.Terminate = new DeliverTerminate { Reason = "by parent close policy" };
        }
        return delivery;
    }

    /// <summary>Kaynak run'a yazının sonucu: true işlendi, false cell kaybedildi; geçici yazı hatası yeniden denenir.</summary>
    private static bool Recorded(FlowCallResult result, RelayRecord record) => result.Status switch
    {
        FlowCallStatus.Ok or FlowCallStatus.Stale or FlowCallStatus.Closed or FlowCallStatus.NotFound => true,
        FlowCallStatus.CellLost => false,
        // Çakışma ya da geçici sınır: aralık yeniden işlenir (park sayacına girmez); hedefte istek kimliği tekrarı engeller.
        FlowCallStatus.Conflict or FlowCallStatus.LimitExceeded =>
            throw new RelayUnavailableException($"Outcome of {record.FlowId}/{record.RunId} event {record.InitiatedEventId} is not recorded yet: {result.Status}."),
        _ => throw new RelayNotRecordedException($"Outcome of {record.FlowId}/{record.RunId} event {record.InitiatedEventId} was not recorded: {result.Status}."),
    };

    /// <summary>Aynı yazıda başlatılmış bekleyen işlerin en büyük olay ID'si (o yazının okunacak son olayı).</summary>
    private static long BatchEnd(FlowMachine m, LinkInfo link)
    {
        long end = link.InitiatedEventId;
        foreach (var other in m.Links.Values)
        {
            if (other.InitiatedEventBatchId == link.InitiatedEventBatchId && other.InitiatedEventId > end)
            {
                end = other.InitiatedEventId;
            }
        }
        return end;
    }

    /// <summary>
    /// Başlatan olay; yazısının journal düğümünden okunur (düğümler ilk olaylarının ID'siyle anahtarlanır). Aynı yazının
    /// sonraki işleri önbellekten alır.
    /// </summary>
    private async ValueTask<HistoryEvent?> InitiatedEventAsync(FlowRef source, LinkInfo link, long id, long end, CancellationToken ct)
    {
        long batch = link.InitiatedEventBatchId is > 0 and var b && b <= id ? b : id;
        if (!_batches.TryGetValue(source, out var cached) || cached.Batch != batch || cached.End < id)
        {
            _batches.TryRemove(source, out _);
            var events = await engine.ReadHistoryAsync(source, batch, end + 1, ct);
            if (events is null)
            {
                return null;
            }
            cached = new BatchCache(batch, end, events);
            if (_batches.Count >= MaxCachedBatches)
            {
                _batches.Clear();
            }
            _batches[source] = cached;
        }
        if (id >= cached.End)
        {
            _batches.TryRemove(new KeyValuePair<FlowRef, BatchCache>(source, cached)); // yazının son işi: bellekte tutma
        }
        long index = id - cached.Batch;
        return index >= 0 && index < cached.Events.Count && cached.Events[(int)index].EventId == id ? cached.Events[(int)index] : null;
    }

    private static Delivery DeliveryOf(FlowRef source, Work work, LinkInfo link, HistoryEvent initiated)
    {
        var delivery = new Delivery
        {
            RealmId = link.NamespaceId,
            FlowId = link.Execution.WorkflowId,
            RunId = link.Execution.RunId,
            // Schedule'ın CancelOther/TerminateOther'ı: zincirin güncel run'ı, ilk run'la sınırlı.
            FirstRunId = link.Kind == LinkKind.Cancel ? link.StartedRunId : "",
            Source = new Temporalio.Api.Common.V1.WorkflowExecution { WorkflowId = source.FlowId, RunId = source.RunId.ToString() },
            SourceInitiatedEventId = link.InitiatedEventId,
            SourceRealmId = source.Realm.ToString(),
            SourceRealmName = work.RealmName,
            SourceRootWorkflowId = work.RootFlowId,
            SourceRootRunId = work.RootRunId,
            SourceOriginalRunId = work.OriginalRunId,
            RequestId = link.RequestId,
        };
        if (initiated.SignalExternalWorkflowExecutionInitiatedEventAttributes is { } signal)
        {
            delivery.ChildWorkflowOnly = signal.ChildWorkflowOnly;
            delivery.Signal = new DeliverSignal { Name = signal.SignalName, Input = signal.Input, Header = signal.Header };
            delivery.SourceEventTime = initiated.EventTime;
        }
        else if (initiated.RequestCancelExternalWorkflowExecutionInitiatedEventAttributes is { } cancel)
        {
            delivery.ChildWorkflowOnly = cancel.ChildWorkflowOnly;
            if (link.Control == FlowMachine.TerminateMarker)
            {
                delivery.Terminate = new DeliverTerminate { Reason = cancel.Reason }; // schedule'ın TerminateOther politikası
            }
            else
            {
                delivery.Cancel = new DeliverCancel { Reason = cancel.Reason };
            }
        }
        else if (initiated.StartChildWorkflowExecutionInitiatedEventAttributes is { } scheduled && link.Kind == LinkKind.ScheduledStart)
        {
            delivery.RunId = "";
            delivery.ScheduledStart = new DeliverScheduledStart
            {
                Attributes = scheduled,
                UserMetadata = initiated.UserMetadata,
                LastCompletionResult = work.LastCompletionResult,
                ContinuedFailure = work.ContinuedFailure,
            };
        }
        else if (initiated.StartChildWorkflowExecutionInitiatedEventAttributes is { } start)
        {
            delivery.RunId = "";
            // Reset noktasından önce başlatılmış child: base onu başlatmış olabilir, çalışansa ona bağlanılır.
            delivery.Start = new DeliverStart
            {
                Attributes = start, UserMetadata = initiated.UserMetadata, Reconnect = link.InitiatedEventId < work.ResetPoint,
                ParentPriority = work.Priority, // Temporal: child Merge(ebeveyn, child) alır, ebeveynin o anki önceliğiyle
            };
        }
        else
        {
            throw new InvalidOperationException($"Event {initiated.EventId} of {source.FlowId}/{source.RunId} does not initiate a relay ({initiated.EventType}).");
        }
        return delivery;
    }
}

/// <summary>
/// Run'ın görünürlük kaydını o anki durumundan yazar (Temporal: visibility task executor mutable state'i okur).
/// Kayıt sürümlüdür: aynı run'ın geç işlenen eski görevi yeni kaydı ezmez. Run artık yoksa görev atlanır.
/// Search attribute'lar realm'in şemasıyla sütunlara çevrilir. Kapanmış bir run'ın kaydı yazıldıktan ya da okuma ile yazı
/// arasında cell el değiştirdikten sonra run yeniden sorulur (yeni sahip run'ı silmiş ve kaydını kaldırmış olabilir); yoksa
/// ya da realm kapandıysa satır silinir: geç yazı silinmiş bir kaydı geri getirmez.
/// </summary>
public sealed class FlowCatalogHandler(FlowEngine engine, ICatalogStore catalog, SearchAttributeRegistry searchAttributes) : ICatalogHandler
{
    /// <summary>
    /// Son yazılan sürümü hatırlanan run sayısı; dolunca hepsi unutulur. Yalnızca aynı sürümün tekrar yazılmasını önler
    /// (bir run'ın başlangıç ve kapanış task'ı, yeniden teslim); doğruluk buna bağlı değil: unutulan satır yeniden yazılır.
    /// </summary>
    internal const int WrittenCapacity = 4096;

    // Cell başına tek işleyici döngüsü çağırır: kilit gerekmez.
    // Verified: bu yazıdan sonra run'ın hâlâ durduğu görüldü (yeniden yazılana kadar yeniden sormak gerekmez).
    private readonly Dictionary<(RealmId Realm, Guid Run), (long Version, bool Verified)> _written = [];
    private readonly Dictionary<(RealmId Realm, Guid Run), Prepared> _prepared = [];

    /// <summary>Sayfa hazırlığında okunan satır: okunmadan önceki epoch, tam mı, toplu yazıda yazıldı mı.</summary>
    private sealed class Prepared(CatalogEntry? entry, Epoch? epoch, bool complete)
    {
        public CatalogEntry? Entry { get; } = entry;
        public Epoch? Epoch { get; } = epoch;
        public bool Complete { get; } = complete;
        public bool Written { get; set; }

        /// <summary>Satırın son yazısından sonra run'ın hâlâ durduğu görüldü.</summary>
        public bool Verified { get; set; }
    }

    /// <summary>
    /// Sayfadaki farklı run'ların satırlarını okur ve henüz yazılmamış sürümleri tek commit'te yazar
    /// (<see cref="ICatalogStore.UpsertManyAsync"/>). Okunan satır, run'ın sayfadaki ilk task'ı işlenirken bir kez
    /// <see cref="HandleAsync"/>'e verilir (tek kullanımlık: hazırlık yarıda kalsa da eski bir satır kullanılmaz). Kapanmış
    /// run'ların hâlâ durduğu yazıdan sonra tek sorguyla denetlenir; bulunamayanlar (ve denetim yapılamadıysa hepsi) orada
    /// tek tek sorulur ve satırları silinir. Sayfada silme kaydı olan run'lara dokunulmaz.
    /// </summary>
    public async ValueTask PrepareAsync(IReadOnlyList<CatalogRecord> records, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(records);
        _prepared.Clear();
        var deleted = new HashSet<(RealmId, Guid)>();
        var flows = new List<FlowRef>(records.Count);
        var seen = new HashSet<(RealmId, Guid)>();
        foreach (var record in records)
        {
            if (FlowOf(record) is not { } flow)
            {
                continue;
            }
            if (record.Deleted)
            {
                deleted.Add((flow.Realm, flow.RunId));
            }
            else if (seen.Add((flow.Realm, flow.RunId)))
            {
                flows.Add(flow);
            }
        }
        var batch = new List<(CatalogEntry Entry, Prepared Row)>(flows.Count);
        foreach (var flow in flows)
        {
            var key = (flow.Realm, flow.RunId);
            if (deleted.Contains(key))
            {
                continue;
            }
            var epoch = engine.OwnedEpoch;
            var (entry, complete) = await ReadEntryAsync(flow, ct);
            var row = new Prepared(entry, epoch, complete);
            _prepared[key] = row;
            if (entry is not null && !IsWritten(key, entry.Version))
            {
                batch.Add((entry, row));
            }
        }
        if (batch.Count > 0)
        {
            await catalog.UpsertManyAsync(batch.ConvertAll(b => b.Entry), ct);
            foreach (var (entry, row) in batch)
            {
                row.Written = true;
                if (row.Complete)
                {
                    Remember((entry.Realm, entry.RunId), entry.Version);
                }
            }
        }
        await VerifyStoredAsync(flows, ct); // bütün yazılardan sonra: geç yazı silinmiş bir run'ın satırını geri getirmiş olabilir
    }

    private async ValueTask VerifyStoredAsync(List<FlowRef> flows, CancellationToken ct)
    {
        var ask = new List<FlowRef>();
        foreach (var flow in flows)
        {
            var key = (flow.Realm, flow.RunId);
            if (_prepared.TryGetValue(key, out var row) && row.Entry is { CloseTime: not null } entry
                && (row.Written || IsWritten(key, entry.Version)) && !IsVerified(key, entry.Version))
            {
                ask.Add(flow);
            }
        }
        if (ask.Count == 0)
        {
            return;
        }
        foreach (var flow in await engine.FindStoredAsync(ask, ct))
        {
            var key = (flow.Realm, flow.RunId);
            var row = _prepared[key];
            row.Verified = true;
            MarkVerified(key, row.Entry!.Version);
        }
    }

    public async ValueTask<bool> HandleAsync(CatalogRecord record, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(record);
        if (FlowOf(record) is not { } flow)
        {
            return true; // bozuk kayıt: yeniden denemek düzeltmez
        }
        var key = (flow.Realm, flow.RunId);
        if (record.Deleted)
        {
            // Run silindi (silme ile aynı yazıda kuyruğa girdi): hâlâ okunabiliyorsa kayıt bu run'ın değil, dokunulmaz.
            bool exists = await engine.ReadAsync(flow, static _ => true, ct); // yoksa varsayılan (false)
            if (!exists)
            {
                await catalog.DeleteExecutionAsync(flow.Realm, flow.RunId, ct);
                _written.Remove(key);
            }
            return true;
        }
        CatalogEntry? entry;
        Epoch? epoch;
        bool complete;
        bool written = false, verified = false;
        if (_prepared.Remove(key, out var prepared))
        {
            // Sayfa hazırlığında okundu (ve toplu yazı başarılıysa yazıldı).
            (entry, epoch, complete, written, verified) = (prepared.Entry, prepared.Epoch, prepared.Complete, prepared.Written, prepared.Verified);
        }
        else
        {
            epoch = engine.OwnedEpoch;
            (entry, complete) = await ReadEntryAsync(flow, ct);
        }
        if (entry is not null)
        {
            if (!written && !IsWritten(key, entry.Version))
            {
                await catalog.UpsertAsync(entry, ct);
                if (complete)
                {
                    Remember(key, entry.Version);
                }
            }
            // Kapanmış run'lar silinebilir (saklama süresi, DeleteWorkflowExecution): sahipliğin değiştiğini bu düğüm henüz
            // fark etmemiş olsa da (kira veritabanında devralınmış) geç yazı satırı geri getirmesin diye her zaman sorulur.
            // Son yazıdan sonra bir kez görülmüşse yetmiş demektir: sonraki silmenin kendi görünürlük görevi satırı siler.
            verified = (verified || IsVerified(key, entry.Version)) && !engine.IsRealmClosed(flow.Realm);
            if ((epoch is null || engine.OwnedEpoch != epoch || entry.CloseTime is not null) && !verified)
            {
                if (await engine.IsStoredAsync(flow, ct))
                {
                    MarkVerified(key, entry.Version);
                }
                else
                {
                    await catalog.DeleteExecutionAsync(flow.Realm, flow.RunId, ct);
                    _written.Remove(key);
                }
            }
        }
        return true;
    }

    private static FlowRef? FlowOf(CatalogRecord record) =>
        Guid.TryParseExact(record.RealmId, "N", out var realm) && Guid.TryParse(record.RunId, System.Globalization.CultureInfo.InvariantCulture, out var run)
            ? new FlowRef(new RealmId(realm), record.FlowId, run)
            : null;

    /// <summary>
    /// Run'ın görünürlük satırı (yoksa null). Complete false: bilinmeyen bir search attribute adı şema tazelendikten sonra da
    /// tanınmadı; satır yazılır ama aynı sürüm sonra yeniden yazılabilsin diye hatırlanmaz (ad sonradan kaydedilebilir).
    /// </summary>
    private async ValueTask<(CatalogEntry? Entry, bool Complete)> ReadEntryAsync(FlowRef flow, CancellationToken ct)
    {
        var schema = await searchAttributes.GetAsync(flow.Realm, ct);
        bool unknown = false;
        var entry = await engine.ReadAsync(flow, (m, version) =>
        {
            unknown = m.Info.SearchAttributes is { } attributes && !attributes.IndexedFields.Keys.All(schema.Defines);
            return CatalogEntries.Of(m, version, schema);
        }, ct);
        if (entry is not null && unknown)
        {
            // Ad başka düğümde yeni kaydedilmiş olabilir: şema tazelenir, değiştiyse kayıt yeniden okunur (ömrü kısa bir
            // run'ın satırı bir daha yazılmayabilir).
            var fresh = await searchAttributes.RefreshAsync(flow.Realm, ct);
            if (!ReferenceEquals(fresh, schema))
            {
                bool stillUnknown = false;
                entry = await engine.ReadAsync(flow, (m, version) =>
                {
                    stillUnknown = m.Info.SearchAttributes is { } attributes && !attributes.IndexedFields.Keys.All(fresh.Defines);
                    return CatalogEntries.Of(m, version, fresh);
                }, ct);
                return (entry, !stillUnknown);
            }
            return (entry, false);
        }
        return (entry, true);
    }

    private bool IsWritten((RealmId, Guid) key, long version) => _written.TryGetValue(key, out var written) && written.Version == version;

    private bool IsVerified((RealmId, Guid) key, long version) => _written.TryGetValue(key, out var written) && written == (version, true);

    private void MarkVerified((RealmId, Guid) key, long version)
    {
        if (IsWritten(key, version))
        {
            _written[key] = (version, true);
        }
    }

    private void Remember((RealmId, Guid) key, long version)
    {
        if (_written.Count >= WrittenCapacity && !_written.ContainsKey(key))
        {
            _written.Clear();
        }
        _written[key] = (version, false);
    }
}

/// <summary>Görünürlük deposu olmayan kurulum (gömülü düğüm, testler): catalog görevleri işlenmeden silinir.</summary>
public sealed class DiscardCatalogHandler : ICatalogHandler
{
    public static readonly DiscardCatalogHandler Instance = new();

    private DiscardCatalogHandler()
    {
    }

    public ValueTask<bool> HandleAsync(CatalogRecord record, CancellationToken ct) => ValueTask.FromResult(true);
}

/// <summary>Relay'in sonucu kaynak run'a yazılamadı; aralık yeniden işlenir.</summary>
public sealed class RelayNotRecordedException(string message) : Exception(message);
