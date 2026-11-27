using Seyir.Core.Ports;
using Seyir.Core.Queues;

namespace Seyir.Core.Cells;

/// <summary>
/// Bir cell'in süreç içi sahibi (Temporal: shard context). Kira, epoch, task ID bloğu ve bekleyen yazılar burada.
/// Doğruluk kuralı 3 (kira yenileme): beklenen epoch HER ZAMAN bellekteki değerdir, veritabanından okunan değil;
/// yenilemeden önce uçuştaki yazılar boşaltılır. Tutmazsa cell bırakılır, asla geri çalınmaz.
/// </summary>
public sealed class CellContext : IAsyncDisposable
{
    private const int TaskIdBlockBits = 20;

    private readonly ICellLeaseStore _leases;
    private readonly SemaphoreSlim _gate = new(1, 1);
    private readonly PendingWriteTracker _pending = new();
    private TaskIdBlock _taskIds;
    private Blob _state;
    private TaskCompletionSource? _drained;
    private TaskCompletionSource? _renewal;

    private CellContext(CellId cell, ICellLeaseStore leases, Epoch epoch, Blob state)
    {
        Cell = cell;
        _leases = leases;
        Epoch = epoch;
        _state = state;
        _taskIds = new TaskIdBlock(epoch, TaskIdBlockBits);
    }

    public CellId Cell { get; }
    public Epoch Epoch { get; private set; }
    public bool IsOwned { get; private set; } = true;

    /// <summary>
    /// Cell'i devralır: kayıttaki epoch'u okur ve bir artırır. Bu, kayıttaki değeri beklenen olarak kullanan TEK yerdir;
    /// devralma bilinçli olarak eski sahibi fence'ler. Başka bir düğüm aynı anda devraldıysa null döner.
    /// </summary>
    public static async ValueTask<CellContext?> AcquireAsync(CellId cell, ICellLeaseStore leases, Func<Blob> initialState, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(leases);
        var current = await leases.GetOrCreateAsync(cell, initialState, ct);
        var next = current.Epoch.Next();
        var result = await UpdateResolvingUnknownAsync(leases, cell, current.Epoch, next, current.State, ct);
        return result.IsHeld ? new CellContext(cell, leases, next, current.State) : null;
    }

    /// <summary>
    /// Bir yazı için ardışık task ID'leri ayırır ve yazıyı bekleyenlere ekler. Dönen bilet ile
    /// <see cref="CompleteWriteAsync"/> mutlaka çağrılmalı. Kira kaybedildiyse null döner.
    /// </summary>
    public async ValueTask<WriteTicket?> BeginWriteAsync(int taskCount, CancellationToken ct)
    {
        await _gate.WaitAsync(ct);
        try
        {
            while (true)
            {
                if (!IsOwned)
                {
                    return null;
                }
                if (_taskIds.TryReserve(taskCount, out long start))
                {
                    var minKey = new QueueKey(0, start);
                    _pending.Begin(minKey);
                    return new WriteTicket(Epoch, start, start + taskCount, minKey);
                }
                if (_renewal is { } inProgress)
                {
                    // Başka bir yazı kirayı zaten yeniliyor: bitmesini bekle, sonra yeni bloktan tekrar dene.
                    _gate.Release();
                    try
                    {
                        await inProgress.Task.WaitAsync(ct);
                    }
                    finally
                    {
                        await _gate.WaitAsync(CancellationToken.None);
                    }
                    continue;
                }
                if (!await RenewLockedAsync(ct))
                {
                    return null;
                }
                if (taskCount > 1 << TaskIdBlockBits)
                {
                    throw new InvalidOperationException($"Requested {taskCount} task IDs exceeds a single block.");
                }
            }
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>
    /// Yazının sonucu belli oldu. Sonuç bilinmiyorsa (<paramref name="outcomeKnown"/> = false) önce kira yenilenir:
    /// geciken yazı yeni epoch'a karşı fence'e takılır, ancak ondan sonra okuma sınırı ilerleyebilir.
    /// </summary>
    public async ValueTask CompleteWriteAsync(WriteTicket ticket, bool outcomeKnown, CancellationToken ct)
    {
        await _gate.WaitAsync(ct);
        try
        {
            if (!outcomeKnown && IsOwned)
            {
                await RenewLockedAsync(ct, drain: false);
            }
            _pending.Complete(ticket.MinKey);
            if (_pending.Count == 0)
            {
                _drained?.TrySetResult();
            }
        }
        finally
        {
            _gate.Release();
        }
    }

    // TODO Faz 1: doğruluk kuralı 2 — alarm kuyruğu için okuyucunun okuduğu zaman sınırı izlenir;
    // yeni alarmın fire_at'i bu sınırın gerisine düşerse sınıra çekilir.

    /// <summary>Dispatch okuyucusunun okuyabileceği üst sınır (hariç).</summary>
    public QueueKey DispatchReadLimit() => _pending.ExclusiveReadLimit(new QueueKey(0, _taskIds.Next));

    private async ValueTask<bool> RenewLockedAsync(CancellationToken ct, bool drain = true)
    {
        var renewal = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _renewal = renewal;
        try
        {
            if (drain && _pending.Count > 0)
            {
                // Uçuştaki yazılar eski epoch'u koşul olarak taşıyor; önce bitmelerini bekle.
                _drained = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                _gate.Release();
                try
                {
                    await _drained.Task.WaitAsync(ct);
                }
                finally
                {
                    await _gate.WaitAsync(CancellationToken.None);
                    _drained = null;
                }
            }

            var next = Epoch.Next();
            var result = await UpdateResolvingUnknownAsync(_leases, Cell, Epoch, next, _state, ct);
            if (!result.IsHeld)
            {
                IsOwned = false;
                return false;
            }
            Epoch = next;
            _taskIds = new TaskIdBlock(next, TaskIdBlockBits);
            return true;
        }
        finally
        {
            _renewal = null;
            renewal.TrySetResult();
        }
    }

    /// <summary>
    /// Kira yazısının sonucu bilinmiyorsa (timeout, bağlantı kopması) bunu asla "kira kaybı" saymaz:
    /// kayıttaki epoch okunur. <paramref name="next"/> ise yazı işlemiştir; <paramref name="expected"/> ise
    /// hiç işlememiştir ve bir kez yeniden denenir; başka bir değerse kira gerçekten başkasına geçmiştir.
    /// </summary>
    private static async ValueTask<LeaseResult> UpdateResolvingUnknownAsync(
        ICellLeaseStore leases, CellId cell, Epoch expected, Epoch next, Blob state, CancellationToken ct)
    {
        const int MaxAttempts = 3;
        for (int attempt = 1; ; attempt++)
        {
            try
            {
                return await leases.UpdateAsync(cell, expected, next, state, ct);
            }
            catch (CommitOutcomeUnknownException) when (attempt < MaxAttempts)
            {
                var probe = await leases.AssertLeaseAsync(cell, next, ct);
                if (probe.IsHeld)
                {
                    return probe; // yazı işlemiş
                }
                if (probe.Actual != expected)
                {
                    return LeaseResult.Lost(probe.Actual); // başka bir düğüm devralmış
                }
                // Yazı hiç işlememiş: aynı koşulla tekrar dene.
            }
        }
    }

    public ValueTask DisposeAsync()
    {
        _gate.Dispose();
        return ValueTask.CompletedTask;
    }
}

/// <summary>Bir yazı için ayrılan task ID aralığı [Start, End) ve yazının taşıyacağı epoch koşulu.</summary>
public readonly record struct WriteTicket(Epoch Epoch, long Start, long End, QueueKey MinKey);
