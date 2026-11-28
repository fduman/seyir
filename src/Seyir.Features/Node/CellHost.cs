using Seyir.Core;
using Seyir.Core.Cells;
using Seyir.Core.Flows;
using Seyir.Core.Lanes;
using Seyir.Core.Ports;
using Seyir.Core.Queues;
using Seyir.Protocol.Persistence;

namespace Seyir.Features.Node;

/// <summary>Cell'i çalıştırmak için gereken, düğüm genelinde paylaşılan bileşenler.</summary>
public sealed record CellHostServices(
    ICellLeaseStore Leases,
    IFlowStore Flows,
    IJournalStore Journal,
    ICellQueueStore Queue,
    LaneRegistry Lanes,
    INodeEvents Events,
    FlowEngineOptions Engine,
    QueueProcessorOptions Queues,
    TimeProvider Time);

/// <summary>
/// Tek bir cell'in bu düğümdeki yaşamı (Temporal: shard context + shard'ın kuyruk işleyicileri). Cell'i devralır;
/// motoru, dispatch ve alarm işleyicilerini kurar; kira kaybedilirse yeniden devralmayı dener. Denetleyici cell'in
/// artık bu düğüme ait olmadığına karar verince <see cref="StopAsync"/> ile durdurulur ve kira bırakılır.
/// </summary>
public sealed class CellHost : IAsyncDisposable
{
    private readonly CellHostServices _services;
    private readonly CancellationTokenSource _stop = new();
    private readonly Task _run;
    private volatile TaskCompletionSource<FlowEngine> _ready = NewReady();
    private volatile FlowEngine? _engine;
    private volatile CellContext? _context;

    public CellHost(CellId cell, CellHostServices services)
    {
        ArgumentNullException.ThrowIfNull(services);
        Cell = cell;
        _services = services;
        _run = Task.Run(() => RunAsync(_stop.Token));
    }

    public CellId Cell { get; }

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

    /// <summary>Devralınmışsa motor, değilse null (beklemez).</summary>
    public FlowEngine? EngineIfRunning => IsRunning ? _engine : null;

    /// <summary>Kira kaybından sonra yeniden devralmadan önceki bekleme (üyelik görüntüsünün yakınsaması için).</summary>
    private static readonly TimeSpan ReacquireDelay = TimeSpan.FromSeconds(2);

    private static TaskCompletionSource<FlowEngine> NewReady() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    private async Task RunAsync(CancellationToken stop)
    {
        try
        {
            var backoff = TimeSpan.FromSeconds(1);
            while (!stop.IsCancellationRequested)
            {
                CellContext? cell;
                try
                {
                    cell = await CellContext.AcquireAsync(Cell, _services.Leases, () => FlowCodec.Encode(new CellState()),
                        new CellContextOptions { Time = _services.Time }, stop);
                }
                catch (Exception ex) when (ex is not OperationCanceledException || !stop.IsCancellationRequested)
                {
                    cell = null; // geçici veritabanı hatası düğümü düşürmesin
                    _services.Events.CellAcquireFailed(Cell, ex);
                }
                if (cell is null)
                {
                    await Task.Delay(backoff, _services.Time, stop);
                    backoff = backoff * 2 < TimeSpan.FromSeconds(30) ? backoff * 2 : TimeSpan.FromSeconds(30);
                    continue;
                }
                backoff = TimeSpan.FromSeconds(1);
                _services.Events.CellAcquired(cell.Cell, cell.Epoch);
                await RunOwnedAsync(cell, stop);
                // Kira kaybedildi: büyük olasılıkla cell başka düğüme geçti ve denetleyici bu host'u birazdan
                // durduracak. Hemen geri almak iki düğümü birbirinin elinden cell kapmaya sokardı; önce bekle.
                await Task.Delay(ReacquireDelay, _services.Time, stop);
            }
        }
        catch (OperationCanceledException) when (stop.IsCancellationRequested)
        {
        }
        finally
        {
            _ready.TrySetException(new NodeUnavailableException($"Cell {Cell.Value} is no longer hosted on this node."));
        }
    }

    private async Task RunOwnedAsync(CellContext cell, CancellationToken stop)
    {
        await using (cell)
        {
            var engine = new FlowEngine(cell, _services.Flows, _services.Journal, _services.Engine with { Time = _services.Time });
            var queues = _services.Queues with { Time = _services.Time, Events = _services.Events };
            var dispatch = new DispatchProcessor(cell, _services.Queue, new LaneDispatchSink(_services.Lanes), queues);
            var alarms = new AlarmProcessor(cell, _services.Queue, new FlowAlarmHandler(engine), queues);
            engine.AfterCommit = () =>
            {
                dispatch.Notify();
                alarms.Notify();
            };

            _context = cell;
            _engine = engine;
            _ready.TrySetResult(engine);
            try
            {
                // İkisi de cell bırakılınca (IsOwned = false) ya da durdurulunca döner.
                await Task.WhenAll(dispatch.RunAsync(stop), alarms.RunAsync(stop));
            }
            finally
            {
                _engine = null;
                _context = null;
                _ready = NewReady(); // yeniden devralınana kadar istekler bekler
                if (!stop.IsCancellationRequested && !cell.IsOwned)
                {
                    _services.Events.CellLost(cell.Cell, cell.Epoch);
                }
            }
        } // DisposeAsync kirayı bırakır
    }

    /// <summary>Cell'i durdurur ve kirayı bırakır (cell başka düğüme geçiyor ya da düğüm kapanıyor).</summary>
    public async Task StopAsync()
    {
        await _stop.CancelAsync();
        await _run;
    }

    public async ValueTask DisposeAsync()
    {
        await StopAsync();
        _stop.Dispose();
    }
}
