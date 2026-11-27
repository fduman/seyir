using Seyir.Core.Cells;
using Seyir.Core.Flows;
using Seyir.Core.Ports;
using Seyir.Protocol.Persistence;

namespace Seyir.Core.Queues;

/// <summary>Dispatch kuyruğundan çıkan işin gideceği yer (Faz 1c: matching). En az bir kez teslim edilir; tekrarlar zararsız olmalı.</summary>
public interface IDispatchSink
{
    ValueTask DispatchAsync(DispatchRecord record, CancellationToken ct);
}

/// <summary>Zamanı gelen alarmın işleneceği yer (motor). En az bir kez teslim edilir.</summary>
public interface IAlarmHandler
{
    /// <summary>false: cell kaybedildi, işleyici durmalı.</summary>
    ValueTask<bool> HandleAsync(AlarmRecord record, CancellationToken ct);
}

public sealed record QueueProcessorOptions
{
    public int BatchSize { get; init; } = 256;

    /// <summary>Bildirim gelmezse kuyruğa yeniden bakma aralığı (kayıp bildirime karşı güvence).</summary>
    public TimeSpan IdleDelay { get; init; } = TimeSpan.FromSeconds(1);

    /// <summary>Hata sonrası bekleme (sonsuz sıcak döngü yok).</summary>
    public TimeSpan ErrorDelay { get; init; } = TimeSpan.FromSeconds(1);

    /// <summary>
    /// Aynı task art arda bu kadar kez işlenemezse park edilir (kuyruktan çıkarılır): tek bir zehirli task bütün
    /// cell'in kuyruğunu durdurmasın. Faz 1: park edilen task silinir; ölü mektup kuyruğu ve UI görünümü sonra.
    /// </summary>
    public int MaxTaskAttempts { get; init; } = 10;

    /// <summary>Park edilen task bildirimi (gözlemlenebilirlik ve testler için).</summary>
    public Action<CellQueueKind, QueuedTask, Exception>? OnParked { get; init; }

    public TimeProvider Time { get; init; } = TimeProvider.System;
}

/// <summary>Kayıpsız uyandırma: bekleyen yokken gelen bildirim bir sonraki beklemeyi hemen bitirir.</summary>
public sealed class WakeSignal
{
    private TaskCompletionSource _tcs = New();

    public void Set() => Volatile.Read(ref _tcs).TrySetResult();

    /// <summary>Bildirim ya da süre dolumu; iptal edilirse <see cref="OperationCanceledException"/>.</summary>
    public async ValueTask WaitAsync(TimeSpan timeout, TimeProvider time, CancellationToken ct)
    {
        var current = Volatile.Read(ref _tcs);
        if (!current.Task.IsCompleted)
        {
            try
            {
                await current.Task.WaitAsync(timeout, time, ct);
            }
            catch (TimeoutException)
            {
                // süre doldu: kuyruğa yine bak
            }
        }
        if (current.Task.IsCompleted)
        {
            Interlocked.CompareExchange(ref _tcs, New(), current);
        }
    }

    private static TaskCompletionSource New() => new(TaskCreationOptions.RunContinuationsAsynchronously);
}

/// <summary>
/// Dispatch kuyruğu işleyicisi (Temporal: transfer queue processor). Okuma sınırı CellContext'in yayımladığı
/// <see cref="CellContext.DispatchReadLimit"/>'tir (kural 1): commit'i bekleyen bir yazının task'ı atlanmaz.
/// İşlenen aralık silinir; yeniden başlatmada kuyruğun başından okunur (silinmemiş = işlenmemiş).
/// </summary>
public sealed class DispatchProcessor
{
    private readonly CellContext _cell;
    private readonly ICellQueueStore _queue;
    private readonly IDispatchSink _sink;
    private readonly QueueProcessorOptions _options;
    private readonly PageProcessor _pages;
    private readonly WakeSignal _wake = new();

    public DispatchProcessor(CellContext cell, ICellQueueStore queue, IDispatchSink sink, QueueProcessorOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(cell);
        _cell = cell;
        _queue = queue;
        _sink = sink;
        _options = options ?? new QueueProcessorOptions();
        _pages = new PageProcessor(cell.Cell, queue, CellQueueKind.Dispatch, _options);
    }

    /// <summary>Yeni bir yazı commit edildi.</summary>
    public void Notify() => _wake.Set();

    public async Task RunAsync(CancellationToken ct)
    {
        var from = QueueKey.Min;
        while (!ct.IsCancellationRequested && _cell.IsOwned)
        {
            try
            {
                var limit = _cell.DispatchReadLimit;
                if (limit > from)
                {
                    var page = await _queue.ReadAsync(_cell.Cell, CellQueueKind.Dispatch, from, limit, _options.BatchSize, ct);
                    if (page.Tasks.Count > 0)
                    {
                        (from, _) = await _pages.ProcessAsync(page.Tasks, from, async task =>
                        {
                            await _sink.DispatchAsync(FlowCodec.Decode(task.Payload, DispatchRecord.Parser), ct);
                            return true;
                        }, ct);
                        continue; // sayfa dolu olabilir: beklemeden devam
                    }
                    from = limit; // sınırın altındaki her şey commit edildi ya da hiç yazılmadı
                }
                await _wake.WaitAsync(_options.IdleDelay, _options.Time, ct);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                // Aynı aralık yeniden işlenir (en az bir kez). Gözlemlenebilirlik (metric + log) Faz 1 sonunda.
                if (!await QueueProcessorDelay.TryWaitAsync(_options.ErrorDelay, _options.Time, ct))
                {
                    break;
                }
            }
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

    public AlarmProcessor(CellContext cell, ICellQueueStore queue, IAlarmHandler handler, QueueProcessorOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(cell);
        _cell = cell;
        _queue = queue;
        _handler = handler;
        _options = options ?? new QueueProcessorOptions();
        _pages = new PageProcessor(cell.Cell, queue, CellQueueKind.Alarm, _options);
    }

    /// <summary>Yeni bir yazı commit edildi (yeni ve belki daha erken bir alarm).</summary>
    public void Notify() => _wake.Set();

    public async Task RunAsync(CancellationToken ct)
    {
        var from = QueueKey.Min;
        while (!ct.IsCancellationRequested && _cell.IsOwned)
        {
            try
            {
                var now = _options.Time.GetUtcNow();
                if (await _cell.AdvanceAlarmReadLimitAsync(now, ct) is not { } limit)
                {
                    break; // cell bırakıldı
                }
                if (limit > from)
                {
                    var page = await _queue.ReadAsync(_cell.Cell, CellQueueKind.Alarm, from, limit, _options.BatchSize, ct);
                    if (page.Tasks.Count > 0)
                    {
                        (from, bool keepGoing) = await _pages.ProcessAsync(page.Tasks, from,
                            task => _handler.HandleAsync(FlowCodec.Decode(task.Payload, AlarmRecord.Parser), ct), ct);
                        if (!keepGoing)
                        {
                            return; // cell kaybedildi
                        }
                        continue;
                    }
                    from = limit;
                }
                await _wake.WaitAsync(await UntilNextAlarmAsync(from, now, ct), _options.Time, ct);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                if (!await QueueProcessorDelay.TryWaitAsync(_options.ErrorDelay, _options.Time, ct))
                {
                    break;
                }
            }
        }
    }

    /// <summary>Kuyruktaki bir sonraki alarma kalan süre; en fazla <see cref="QueueProcessorOptions.IdleDelay"/>.</summary>
    private async ValueTask<TimeSpan> UntilNextAlarmAsync(QueueKey from, DateTimeOffset now, CancellationToken ct)
    {
        var peek = await _queue.ReadAsync(_cell.Cell, CellQueueKind.Alarm, from, QueueKey.Max, 1, ct);
        if (peek.Tasks.Count == 0)
        {
            return _options.IdleDelay;
        }
        var due = new DateTimeOffset(peek.Tasks[0].Key.FireAtTicks, TimeSpan.Zero) - now;
        if (due <= TimeSpan.Zero)
        {
            return TimeSpan.FromMilliseconds(10); // zamanı geldi ama bekleyen bir yazı tutuyor: kısa süre sonra tekrar
        }
        if (due < TimeSpan.FromMilliseconds(1))
        {
            return TimeSpan.FromMilliseconds(1); // 0'a yuvarlanıp anında dönen bekleme sıcak döngü yapmasın
        }
        return due < _options.IdleDelay ? due : _options.IdleDelay;
    }
}

/// <summary>
/// Bir sayfanın task'larını sırayla işler ve işlenen öneki siler. Bir task hata verirse önceki task'lar silinir ve
/// hata yeniden atılır (aralık daha sonra yeniden denenir); aynı task <see cref="QueueProcessorOptions.MaxTaskAttempts"/>
/// kez üst üste başarısız olursa park edilir ve işleme devam edilir.
/// </summary>
internal sealed class PageProcessor(CellId cell, ICellQueueStore queue, CellQueueKind kind, QueueProcessorOptions options)
{
    private QueueKey? _failingKey;
    private int _failures;

    /// <returns>Yeni başlangıç ve devam edilip edilmeyeceği (false: işleyici cell'i kaybettiğini bildirdi).</returns>
    public async ValueTask<(QueueKey Next, bool KeepGoing)> ProcessAsync(IReadOnlyList<QueuedTask> tasks, QueueKey from,
        Func<QueuedTask, ValueTask<bool>> handle, CancellationToken ct)
    {
        var done = from;
        foreach (var task in tasks)
        {
            bool keepGoing;
            try
            {
                keepGoing = await handle(task);
            }
            catch (Exception ex) when (ex is not OperationCanceledException || !ct.IsCancellationRequested)
            {
                await CompleteAsync(from, done, ct); // işlenen önek
                if (!RecordFailure(task.Key))
                {
                    throw;
                }
                options.OnParked?.Invoke(kind, task, ex);
                var parked = After(task.Key);
                await CompleteAsync(task.Key, parked, ct);
                return (parked, true);
            }
            if (!keepGoing)
            {
                await CompleteAsync(from, done, ct);
                return (done, false);
            }
            done = After(task.Key);
            if (_failingKey == task.Key)
            {
                _failingKey = null;
                _failures = 0;
            }
        }
        await CompleteAsync(from, done, ct);
        return (done, true);
    }

    /// <summary>true: task park edilmeli.</summary>
    private bool RecordFailure(QueueKey key)
    {
        if (_failingKey == key)
        {
            _failures++;
        }
        else
        {
            _failingKey = key;
            _failures = 1;
        }
        if (_failures < options.MaxTaskAttempts)
        {
            return false;
        }
        _failingKey = null;
        _failures = 0;
        return true;
    }

    private async ValueTask CompleteAsync(QueueKey from, QueueKey to, CancellationToken ct)
    {
        if (to > from)
        {
            await queue.RangeCompleteAsync(cell, kind, from, to, ct);
        }
    }

    private static QueueKey After(QueueKey key) => new(key.FireAtTicks, key.TaskId + 1);
}

internal static class QueueProcessorDelay
{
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
public sealed class FlowAlarmHandler(FlowEngine engine) : IAlarmHandler
{
    public async ValueTask<bool> HandleAsync(AlarmRecord record, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(record);
        var flow = new FlowRef(new RealmId(Guid.ParseExact(record.RealmId, "N")), record.FlowId, Guid.Parse(record.RunId, System.Globalization.CultureInfo.InvariantCulture));
        var result = await engine.UpdateAsync(flow, (machine, now) => machine.FireAlarm(record, now), ct);
        return result.Status switch
        {
            // İşlendi ya da artık geçersiz: alarm silinebilir.
            FlowCallStatus.Ok or FlowCallStatus.Stale or FlowCallStatus.Closed or FlowCallStatus.NotFound or FlowCallStatus.Invalid => true,
            FlowCallStatus.CellLost => false,
            // Conflict, LimitExceeded vb.: silinirse timer ya da timeout kaybolur; aralık yeniden işlensin.
            _ => throw new AlarmNotHandledException($"Alarm for {record.FlowId}/{record.RunId} was not handled: {result.Status}."),
        };
    }
}
