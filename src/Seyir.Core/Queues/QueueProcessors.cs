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
public sealed class DispatchProcessor(CellContext cell, ICellQueueStore queue, IDispatchSink sink, QueueProcessorOptions? options = null)
{
    private readonly QueueProcessorOptions _options = options ?? new QueueProcessorOptions();
    private readonly WakeSignal _wake = new();

    /// <summary>Yeni bir yazı commit edildi.</summary>
    public void Notify() => _wake.Set();

    public async Task RunAsync(CancellationToken ct)
    {
        var from = QueueKey.Min;
        while (!ct.IsCancellationRequested && cell.IsOwned)
        {
            try
            {
                var limit = cell.DispatchReadLimit;
                if (limit > from)
                {
                    var page = await queue.ReadAsync(cell.Cell, CellQueueKind.Dispatch, from, limit, _options.BatchSize, ct);
                    if (page.Tasks.Count > 0)
                    {
                        foreach (var task in page.Tasks)
                        {
                            await sink.DispatchAsync(FlowCodec.Decode(task.Payload, DispatchRecord.Parser), ct);
                        }
                        var last = page.Tasks[^1].Key;
                        var next = new QueueKey(last.FireAtTicks, last.TaskId + 1);
                        await queue.RangeCompleteAsync(cell.Cell, CellQueueKind.Dispatch, from, next, ct);
                        from = next;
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
public sealed class AlarmProcessor(CellContext cell, ICellQueueStore queue, IAlarmHandler handler, QueueProcessorOptions? options = null)
{
    private readonly QueueProcessorOptions _options = options ?? new QueueProcessorOptions();
    private readonly WakeSignal _wake = new();

    /// <summary>Yeni bir yazı commit edildi (yeni ve belki daha erken bir alarm).</summary>
    public void Notify() => _wake.Set();

    public async Task RunAsync(CancellationToken ct)
    {
        var from = QueueKey.Min;
        while (!ct.IsCancellationRequested && cell.IsOwned)
        {
            try
            {
                var now = _options.Time.GetUtcNow();
                if (await cell.AdvanceAlarmReadLimitAsync(now, ct) is not { } limit)
                {
                    break; // cell bırakıldı
                }
                if (limit > from)
                {
                    var page = await queue.ReadAsync(cell.Cell, CellQueueKind.Alarm, from, limit, _options.BatchSize, ct);
                    if (page.Tasks.Count > 0)
                    {
                        foreach (var task in page.Tasks)
                        {
                            if (!await handler.HandleAsync(FlowCodec.Decode(task.Payload, AlarmRecord.Parser), ct))
                            {
                                return; // cell kaybedildi
                            }
                        }
                        var last = page.Tasks[^1].Key;
                        var next = new QueueKey(last.FireAtTicks, last.TaskId + 1);
                        await queue.RangeCompleteAsync(cell.Cell, CellQueueKind.Alarm, from, next, ct);
                        from = next;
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
        var peek = await queue.ReadAsync(cell.Cell, CellQueueKind.Alarm, from, QueueKey.Max, 1, ct);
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
