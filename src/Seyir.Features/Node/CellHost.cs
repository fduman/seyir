using Seyir.Core;
using Seyir.Core.Cells;
using Seyir.Core.Flows;
using Seyir.Core.Nexus;
using Seyir.Core.Ports;
using Seyir.Core.Queues;
using Seyir.Core.Visibility;
using Seyir.Protocol.Persistence;

namespace Seyir.Features.Node;

/// <summary>Cell'i çalıştırmak için gereken, düğüm genelinde paylaşılan bileşenler.</summary>
/// <param name="Dispatch">Dispatch kayıtlarının teslim edildiği yer (lane'in sahibi; bu düğüm ya da başka biri).</param>
/// <param name="Relay">Relay teslimlerinin hedef flow'a ulaştığı yol (hedef cell'in sahibi; bu düğüm ya da başka biri).</param>
/// <param name="ShouldOwn">Cell şu an bu düğüme mi düşüyor (taze üyelik, düğüm canlı, halkada sahip): devralmadan önce sorulur.</param>
/// <param name="AcquireGate">Aynı anda devralınan cell sayısını sınırlar (açılışta veritabanına yığılma olmasın).</param>
/// <param name="RetryDelay">Devralma reddedilince ya da kira kaybedilince yeniden denemeden önce bekleme.</param>
/// <param name="Catalog">Görünürlük deposu; yoksa catalog görevleri yazılmadan silinir (kuyruk büyümesin).</param>
/// <param name="SearchAttributes">Search attribute şemaları (görünürlük kaydının sütunları); yoksa depodan okunur.</param>
/// <param name="BatchWakes">Batch işlerinin yürütücüsü; yoksa batch işleri uyanır ama ilerlemez.</param>
/// <param name="Nexus">Nexus çağrılarının yolu; yoksa giden kuyruk işlenmez (Nexus kapalı, kuyruğa kimse yazmaz).</param>
/// <param name="Breakers">Nexus hedeflerinin devre kesicileri; düğümün bütün cell'leri paylaşır.</param>
public sealed record CellHostServices(
    ICellLeaseStore Leases,
    IFlowStore Flows,
    IJournalStore Journal,
    ICellQueueStore Queue,
    IDispatchSink Dispatch,
    IRelayTransport Relay,
    INodeEvents Events,
    FlowEngineOptions Engine,
    QueueProcessorOptions Queues,
    Func<CellId, bool> ShouldOwn,
    SemaphoreSlim AcquireGate,
    TimeSpan RetryDelay,
    TimeProvider Time,
    ICatalogStore? Catalog = null,
    SearchAttributeRegistry? SearchAttributes = null,
    IBatchWakes? BatchWakes = null,
    INexusTransport? Nexus = null,
    OutboundBreakers? Breakers = null);

/// <summary>
/// Tek bir cell'in bu düğümdeki yaşamı (Temporal: shard context + shard'ın kuyruk işleyicileri). Cell'i devralır;
/// motoru, dispatch ve alarm işleyicilerini kurar. Kira kaybedilirse yalnızca üyelik cell'i hâlâ bu düğüme
/// veriyorsa yeniden devralır (yoksa iki düğüm cell'i birbirinin elinden kapardı). Denetleyici cell'in artık bu
/// düğüme ait olmadığına karar verince <see cref="StopAsync"/> ile durdurulur ve kira bırakılır.
/// </summary>
public sealed class CellHost : IAsyncDisposable
{
    private static readonly TimeSpan MaxBackoff = TimeSpan.FromSeconds(30);

    /// <summary>Sahiplenme koşulu (<see cref="CellHostServices.ShouldOwn"/>) sağlanmıyorken yeniden bakma aralığı.</summary>
    private static readonly TimeSpan EligibilityPoll = TimeSpan.FromMilliseconds(100);

    private readonly CellHostServices _services;
    private readonly CancellationTokenSource _stop = new();
    private readonly Task _run;
    private volatile TaskCompletionSource<FlowEngine> _ready = NewReady();
    private volatile FlowEngine? _engine;
    private volatile CellContext? _context;
    private volatile (CellQueueKind Kind, QueueLag Lag)[]? _lags;

    public CellHost(CellId cell, CellHostServices services)
    {
        ArgumentNullException.ThrowIfNull(services);
        Cell = cell;
        _services = services;
        _run = Task.Run(() => RunAsync(_stop.Token));
    }

    public CellId Cell { get; }

    private SearchAttributeRegistry? _searchAttributes;

    private SearchAttributeRegistry SearchAttributeRegistryOf(ICatalogStore store) =>
        _searchAttributes ??= _services.SearchAttributes ?? new SearchAttributeRegistry(store, _services.Time);

    /// <summary>Cell şu an bu düğümde devralınmış ve çalışıyor mu.</summary>
    public bool IsRunning => _context is { IsOwned: true } && _engine is not null;

    /// <summary>Cell'in motoru; cell devralınana kadar bekler. Host durursa <see cref="NodeUnavailableException"/>.</summary>
    public async ValueTask<FlowEngine> EngineAsync(CancellationToken ct)
    {
        if (_engine is { } engine && _context is { IsOwned: true })
        {
            return engine;
        }
        return await _ready.Task.WaitAsync(ct);
    }

    /// <summary>Devralınmışsa kiranın epoch'u, değilse null (yönetim görüntüsü için).</summary>
    public Epoch? RunningEpoch => _context is { IsOwned: true } context && _engine is not null ? context.Epoch : null;

    /// <summary>Devralınmışsa motor, değilse null (beklemez).</summary>
    public FlowEngine? EngineIfRunning => IsRunning ? _engine : null;

    private static TaskCompletionSource<FlowEngine> NewReady() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    private async Task RunAsync(CancellationToken stop)
    {
        var backoff = _services.RetryDelay;
        long? acquired = null;
        while (!stop.IsCancellationRequested)
        {
            try
            {
                if (!_services.ShouldOwn(Cell))
                {
                    // Üyelik bayat, şema henüz doğrulanmadı ya da cell başka düğüme düşüyor (denetleyici birazdan bu host'u
                    // durduracak). Koşul bellekte okunur: kısa aralıkla yeniden bakılır ki koşul sağlanınca (ör. katılınca şema
                    // doğrulandığında) cell, eski sahibi bıraktıktan sonra RetryDelay kadar sahipsiz kalmasın.
                    await Task.Delay(EligibilityPoll < _services.RetryDelay ? EligibilityPoll : _services.RetryDelay, _services.Time, stop);
                    continue;
                }
                var cell = await AcquireAsync(stop);
                if (cell is null)
                {
                    await Task.Delay(backoff, _services.Time, stop);
                    backoff = backoff * 2 < MaxBackoff ? backoff * 2 : MaxBackoff;
                    continue;
                }
                acquired = _services.Time.GetTimestamp();
                _services.Events.CellAcquired(cell.Cell, cell.Epoch);
                await RunOwnedAsync(cell, stop);
                backoff = _services.RetryDelay;
                if (!stop.IsCancellationRequested)
                {
                    await Task.Delay(_services.RetryDelay, _services.Time, stop); // kira kaybı: önce üyeliğin yakınsamasını bekle
                }
            }
            catch (OperationCanceledException) when (stop.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                // Beklenmeyen hata host'u öldürmesin (ölü host cell'i sahiplenip hiçbir şey çalıştırmazdı).
                _services.Events.CellAcquireFailed(Cell, ex);
                if (acquired is { } since && _services.Time.GetElapsedTime(since) > MaxBackoff)
                {
                    backoff = _services.RetryDelay; // uzun süre çalışmıştı: art arda düşme değil
                }
                acquired = null;
                try
                {
                    await Task.Delay(backoff, _services.Time, stop);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
                backoff = backoff * 2 < MaxBackoff ? backoff * 2 : MaxBackoff;
            }
        }
        Fail(_ready);
    }

    private async ValueTask<CellContext?> AcquireAsync(CancellationToken stop)
    {
        await _services.AcquireGate.WaitAsync(stop);
        try
        {
            // Kapıda beklerken üyelik görünümü değişmiş olabilir: bayat kararla başka düğümün yeni aldığı cell'i devralma
            // (epoch fence onu korur ama sahibinin yazılarını boşuna reddettirir).
            if (!_services.ShouldOwn(Cell))
            {
                return null;
            }
            return await CellContext.AcquireAsync(Cell, _services.Leases, () => FlowCodec.Encode(new CellState()),
                new CellContextOptions { Time = _services.Time, Events = _services.Events, Counters = _services.Engine.Counters }, stop);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !stop.IsCancellationRequested)
        {
            _services.Events.CellAcquireFailed(Cell, ex); // geçici veritabanı hatası: geri çekilip yeniden denenir
            return null;
        }
        finally
        {
            _services.AcquireGate.Release();
        }
    }

    private async Task RunOwnedAsync(CellContext cell, CancellationToken stop)
    {
        await using (cell)
        {
            var engine = new FlowEngine(cell, _services.Flows, _services.Journal, _services.Engine with { Time = _services.Time });
            var queues = _services.Queues with { Time = _services.Time, Events = _services.Events };
            // Cell bırakılınca ya da durdurulunca iptal: işleyiciler ve batch yürütücüleri.
            using var owned = CancellationTokenSource.CreateLinkedTokenSource(stop);
            var dispatch = new DispatchProcessor(cell, _services.Queue, _services.Dispatch, queues, engine.DeferDispatchAsync);
            var batchWakes = _services.BatchWakes;
            var ownedToken = owned.Token;
            var alarms = new AlarmProcessor(cell, _services.Queue,
                new FlowAlarmHandler(engine, batchWakes is null ? null : flow => batchWakes.Wake(engine, flow, ownedToken)), queues);
            var relay = new RelayProcessor(cell, _services.Queue, new FlowRelayHandler(engine, _services.Relay), queues);
            var catalog = new CatalogProcessor(cell, _services.Queue,
                _services.Catalog is { } store ? new FlowCatalogHandler(engine, store, SearchAttributeRegistryOf(store)) : DiscardCatalogHandler.Instance, queues);
            OutboundProcessor? outbound = null;
            if (_services.Nexus is { } nexus)
            {
                var breakers = _services.Breakers ?? new OutboundBreakers(_services.Time);
                outbound = new OutboundProcessor(cell, _services.Queue,
                    new NexusOutboundHandler(engine, nexus, breakers, _services.Engine.MachineLimits.MaxPayloadBytes, _services.Time,
                        _services.Engine.Observer), breakers, queues);
            }
            _lags = [(CellQueueKind.Dispatch, dispatch.Lag), (CellQueueKind.Alarm, alarms.Lag), (CellQueueKind.Relay, relay.Lag), (CellQueueKind.Catalog, catalog.Lag),
                .. outbound is null ? [] : new[] { (CellQueueKind.Outbound, outbound.Lag) }];
            engine.DirectDispatch = _services.Dispatch.DispatchAsync; // spekülatif turn kalıcı dispatch kaydı olmadan
            engine.AfterWrite = () =>
            {
                dispatch.Notify();
                alarms.Notify();
                relay.Notify();
                catalog.Notify();
                if (cell.QueuedHigh(CellQueueKind.Outbound) > 0)
                {
                    outbound?.Notify(); // Nexus kullanmayan cell'de işleyici her yazıda uyanmasın
                }
            };
            // Workflow kuralı kalkınca ertelenen alarmlar beklemeden yeniden okunsun.
            var rules = _services.Engine.MachineLimits.Rules;
            Action wakeAlarms = alarms.Notify;
            if (rules is not null)
            {
                rules.Released += wakeAlarms;
            }
            using var unwatch = new CallbackDisposable(() =>
            {
                if (rules is not null)
                {
                    rules.Released -= wakeAlarms;
                }
            });

            _context = cell;
            _engine = engine;
            _ready.TrySetResult(engine);
            try
            {
                // İşleyiciler cell bırakılınca (IsOwned = false) ya da durdurulunca döner; boşta uzun bekleyebilirler,
                // bu yüzden kira kaybında beklemeden iptal edilirler (kaybedilmiş motor isteklere verilmesin).
                List<(CellQueueKind Kind, Task Run)> running =
                [
                    (CellQueueKind.Dispatch, dispatch.RunAsync(owned.Token)), (CellQueueKind.Alarm, alarms.RunAsync(owned.Token)),
                    (CellQueueKind.Relay, relay.RunAsync(owned.Token)), (CellQueueKind.Catalog, catalog.RunAsync(owned.Token)),
                ];
                if (outbound is not null)
                {
                    running.Add((CellQueueKind.Outbound, outbound.RunAsync(owned.Token)));
                }
                var processors = Task.WhenAll(running.Select(r => r.Run));
                var first = await Task.WhenAny([.. running.Select(r => r.Run), cell.Released]);
                // Sahiplik sürerken biten işleyici hatadır: kuyruğu bir daha kimse okumazdı. Cell bırakılıp yeniden alınır.
                CellQueueKind? ended = cell.IsOwned && !stop.IsCancellationRequested ? running.Find(r => r.Run == first).Kind : null;
                Unpublish(); // işleyiciler durana kadar bile kaybedilmiş motor kimseye verilmesin
                engine.ReleaseQueries(); // turn'ü bekleyen query'ler işleyicileri beklemeden yeniden denensin
                engine.ReleaseUpdates();
                await owned.CancelAsync();
                try
                {
                    await processors;
                }
                catch (OperationCanceledException) when (owned.IsCancellationRequested)
                {
                }
                if (ended is { } kind)
                {
                    throw new InvalidOperationException($"The {kind} queue processor of cell {cell.Cell.Value} ended while the cell was still owned.");
                }
            }
            finally
            {
                Unpublish();
                engine.ReleaseQueries(); // turn'ü bekleyen query'ler yeni sahipte yeniden denensin
                engine.ReleaseUpdates();
                if (!stop.IsCancellationRequested && !cell.IsOwned)
                {
                    _services.Events.CellLost(cell.Cell, cell.Epoch);
                }
            }
        } // DisposeAsync kirayı bırakır
        if (stop.IsCancellationRequested)
        {
            _services.Events.CellReleased(Cell, cell.Epoch); // işleyiciler durdu, yeni sahip devralabilir
        }
    }

    /// <summary>Motoru geri çeker: yeni istekler yeniden devralınmayı bekler. Birden çok kez çağrılabilir.</summary>
    /// <summary>Kuyruk işleyicilerinin ne kadar geride olduğu (küme analizi); cell çalışmıyorsa boş.</summary>
    public IReadOnlyList<(CellQueueKind Kind, TimeSpan Behind)> QueueLags() =>
        _lags is { } lags && IsRunning ? [.. lags.Select(l => (l.Kind, l.Lag.Behind))] : [];

    private void Unpublish()
    {
        if (_engine is null && _context is null)
        {
            return;
        }
        _engine = null;
        _context = null;
        var previous = _ready;
        _ready = NewReady(); // yeniden devralınana kadar istekler bekler
        Fail(previous); // tamamlanmışsa etkisiz
    }

    /// <summary>Bekleyenleri <see cref="NodeUnavailableException"/> ile bırakır; istisna gözlenmiş sayılır (kimse beklemiyorsa gürültü yapmasın).</summary>
    private void Fail(TaskCompletionSource<FlowEngine> ready)
    {
        if (ready.TrySetException(new NodeUnavailableException($"Cell {Cell.Value} is no longer hosted on this node.")))
        {
            _ = ready.Task.Exception;
        }
    }

    /// <summary>Cell'i durdurur ve kirayı bırakır (cell başka düğüme geçiyor ya da düğüm kapanıyor). İstisna fırlatmaz.</summary>
    public async Task StopAsync()
    {
        await _stop.CancelAsync();
        try
        {
            await _run;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            _services.Events.CellAcquireFailed(Cell, ex);
        }
    }

    public async ValueTask DisposeAsync()
    {
        await StopAsync();
        _stop.Dispose();
    }
}

/// <summary>Çıkışta çalışan geri çağrı (<c>using</c> ile).</summary>
internal sealed class CallbackDisposable(Action dispose) : IDisposable
{
    public void Dispose() => dispose();
}
