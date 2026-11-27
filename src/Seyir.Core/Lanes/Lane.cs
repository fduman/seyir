using Seyir.Core.Flows;
using Seyir.Core.Ports;
using Seyir.Protocol.Persistence;

namespace Seyir.Core.Lanes;

/// <summary>Bir poll isteği (Temporal: PollWorkflowTaskQueueRequest / PollActivityTaskQueueRequest'in eşleşme kısmı).</summary>
public sealed record PollRequest(string Identity, string RequestId);

/// <summary>Bir runner'a verilen ve motorda başlatılmış iş (yanıt hazırlamak için gereken her şey).</summary>
public abstract record StartedTask(FlowRef Flow);

/// <summary>
/// Dispatch kaydını motorda başlatır (turn için RecordTurnStarted, step için RecordStepStarted). Eşleşme, işi
/// runner'a vermeden ÖNCE başlatır: böylece verilen her iş motorda kayıtlıdır (Temporal: matching içinden
/// RecordWorkflowTaskStarted). null: iş bayat (zaten başladı, bitti ya da flow kapandı); atılır.
/// </summary>
public interface ITaskStarter
{
    ValueTask<StartedTask?> TryStartAsync(DispatchRecord record, PollRequest poll, CancellationToken ct);
}

/// <summary>Lane'in sahipliği kaybedildi (başka bir düğüm devraldı); bellekteki durum sıfırlandı.</summary>
public sealed class LaneLostException(string message) : Exception(message);

public sealed record LaneOptions
{
    /// <summary>Bellekte tutulan en fazla backlog işi; fazlası yalnızca store'da durur ve sırası gelince okunur.</summary>
    public int MaxInMemoryBacklog { get; init; } = 1_000;

    /// <summary>Store'dan tek seferde okunan backlog işi.</summary>
    public int BacklogReadBatch { get; init; } = 100;

    public TimeProvider Time { get; init; } = TimeProvider.System;
}

/// <summary>
/// Bir lane'in eşleştiricisi (Temporal: matching task queue partition manager, tek bölüm).
/// - Senkron eşleşme: iş geldiğinde bekleyen bir poller varsa iş store'a yazılmadan doğrudan ona verilir.
/// - Backlog: bekleyen poller yoksa iş önce kalıcı olarak yazılır (ancak ondan sonra dispatch kaydı silinir), sonra
///   poll'lara sırayla verilir; verilen ya da bayat çıkan iş silinir.
/// - Long poll: poller iş gelene, süre dolana ya da iptal edilene kadar bekler.
/// Bütün durum <see cref="_lock"/> altındadır; store erişimi <see cref="_io"/> ile sıralanır.
/// </summary>
public sealed class Lane : IDisposable
{
    private const int TaskSeqBits = 32;

    private readonly LaneKey _key;
    private readonly ILaneStore _store;
    private readonly ITaskStarter _starter;
    private readonly LaneOptions _options;
    private readonly Lock _lock = new();
    private readonly SemaphoreSlim _io = new(1, 1);

    private readonly LinkedList<Waiter> _waiters = new();
    private readonly LinkedList<LaneTask> _backlog = new();
    private bool _storeMayHaveMore = true; // ilk kullanımda store'dan yüklenir
    private long _loadedUpTo;
    private Epoch? _epoch;
    private long _nextSeq;

    public Lane(LaneKey key, ILaneStore store, ITaskStarter starter, LaneOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(store);
        ArgumentNullException.ThrowIfNull(starter);
        _key = key;
        _store = store;
        _starter = starter;
        _options = options ?? new LaneOptions();
    }

    public LaneKey Key => _key;

    public void Dispose() => _io.Dispose();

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
                return _backlog.Count;
            }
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
        Waiter? waiter;
        lock (_lock)
        {
            waiter = TakeWaiterLocked();
        }
        if (waiter is not null)
        {
            StartedTask? started;
            try
            {
                started = await _starter.TryStartAsync(record, waiter.Request, ct);
            }
            catch
            {
                waiter.Complete(null); // poller boş döner ve yeniden poll eder; iş dispatch'te yeniden denenir
                throw;
            }
            // Bayat iş atılır; poller boş yanıtla döner (SDK hemen yeniden poll eder).
            waiter.Complete(started);
            return;
        }
        await AppendToBacklogAsync(record, ct);
    }

    // ------------------------------------------------------------------ poll tarafı

    /// <summary>
    /// Long poll: bir iş başlatılıp verilene, <paramref name="timeout"/> dolana (null döner) ya da iptale kadar bekler.
    /// </summary>
    public async ValueTask<StartedTask?> PollAsync(PollRequest poll, TimeSpan timeout, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(poll);
        var time = _options.Time;
        long deadline = time.GetTimestamp() + (long)(timeout.TotalSeconds * time.TimestampFrequency);

        while (true)
        {
            await EnsureBacklogLoadedAsync(ct);

            LaneTask? task = null;
            Waiter? waiter = null;
            lock (_lock)
            {
                if (_backlog.First is { } first)
                {
                    task = first.Value;
                    _backlog.RemoveFirst();
                }
                else
                {
                    waiter = new Waiter(poll);
                    _waiters.AddLast(waiter.Node);
                }
            }

            if (task is { } t)
            {
                if (await TryDeliverFromBacklogAsync(t, poll, ct) is { } delivered)
                {
                    return delivered;
                }
                continue; // bayattı: sıradakine bak
            }

            var remaining = TimeSpan.FromSeconds((double)(deadline - time.GetTimestamp()) / time.TimestampFrequency);
            var outcome = await waiter!.WaitAsync(remaining, time, ct, this);
            if (outcome.Kicked)
            {
                continue; // backlog'a iş geldi
            }
            if (outcome.TimedOut)
            {
                return null;
            }
            return outcome.Started; // null: senkron eşleşen iş bayattı
        }
    }

    /// <summary>Backlog işini başlatır; başarılı ya da bayatsa siler. Başlatma hata verirse iş backlog'un başına döner.</summary>
    private async ValueTask<StartedTask?> TryDeliverFromBacklogAsync(LaneTask task, PollRequest poll, CancellationToken ct)
    {
        StartedTask? started;
        try
        {
            started = await _starter.TryStartAsync(FlowCodec.Decode(task.Payload, DispatchRecord.Parser), poll, ct);
        }
        catch
        {
            lock (_lock)
            {
                _backlog.AddFirst(task);
            }
            throw;
        }
        await CompleteAsync(task.TaskNo, ct);
        return started;
    }

    // ------------------------------------------------------------------ store

    private async ValueTask AppendToBacklogAsync(DispatchRecord record, CancellationToken ct)
    {
        await _io.WaitAsync(ct);
        try
        {
            var epoch = await EnsureEpochLockedAsync(ct);
            var task = new LaneTask((epoch.Value << TaskSeqBits) | _nextSeq++, FlowCodec.Encode(record));
            if (!await _store.AppendAsync(_key, epoch, [task], ct))
            {
                ResetLocked();
                throw new LaneLostException($"Lane {_key} was taken over by another owner.");
            }

            Waiter? kick = null;
            lock (_lock)
            {
                if (!_storeMayHaveMore && _backlog.Count < _options.MaxInMemoryBacklog)
                {
                    _backlog.AddLast(task);
                    _loadedUpTo = task.TaskNo;
                }
                else
                {
                    _storeMayHaveMore = true; // sırası gelince store'dan okunur (sıra korunur)
                }
                kick = TakeWaiterLocked();
            }
            kick?.Kick(); // bu arada gelen poller backlog'a baksın
        }
        finally
        {
            _io.Release();
        }
    }

    private async ValueTask EnsureBacklogLoadedAsync(CancellationToken ct)
    {
        lock (_lock)
        {
            if (_backlog.Count > 0 || !_storeMayHaveMore)
            {
                return;
            }
        }
        await _io.WaitAsync(ct);
        try
        {
            await EnsureEpochLockedAsync(ct);
            lock (_lock)
            {
                if (_backlog.Count > 0 || !_storeMayHaveMore)
                {
                    return;
                }
            }
            var loaded = await _store.ReadAsync(_key, _loadedUpTo, _options.BacklogReadBatch, ct);
            lock (_lock)
            {
                foreach (var task in loaded)
                {
                    _backlog.AddLast(task);
                    _loadedUpTo = task.TaskNo;
                }
                _storeMayHaveMore = loaded.Count == _options.BacklogReadBatch;
            }
        }
        finally
        {
            _io.Release();
        }
    }

    private async ValueTask CompleteAsync(long taskNo, CancellationToken ct)
    {
        await _io.WaitAsync(ct);
        try
        {
            var epoch = await EnsureEpochLockedAsync(ct);
            if (!await _store.CompleteAsync(_key, epoch, taskNo, ct))
            {
                ResetLocked();
                throw new LaneLostException($"Lane {_key} was taken over by another owner.");
            }
        }
        finally
        {
            _io.Release();
        }
    }

    /// <summary><see cref="_io"/> tutulurken çağrılır.</summary>
    private async ValueTask<Epoch> EnsureEpochLockedAsync(CancellationToken ct)
    {
        if (_epoch is { } epoch && _nextSeq < (1L << TaskSeqBits))
        {
            return epoch;
        }
        var acquired = await _store.AcquireAsync(_key, ct);
        _epoch = acquired;
        _nextSeq = 0;
        return acquired;
    }

    /// <summary>Sahiplik kaybında: bellekteki backlog atılır, bir sonraki kullanımda store'dan yeniden yüklenir.</summary>
    private void ResetLocked()
    {
        _epoch = null;
        lock (_lock)
        {
            _backlog.Clear();
            _storeMayHaveMore = true;
            _loadedUpTo = 0;
        }
    }

    private Waiter? TakeWaiterLocked()
    {
        var node = _waiters.First;
        if (node is null)
        {
            return null;
        }
        _waiters.Remove(node);
        return node.Value;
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

        public Waiter(PollRequest request)
        {
            Request = request;
            Node = new LinkedListNode<Waiter>(this);
        }

        public PollRequest Request { get; }
        public LinkedListNode<Waiter> Node { get; }

        public void Complete(StartedTask? started) => _done.TrySetResult(new WaitOutcome(started, Kicked: false, TimedOut: false));

        public void Kick() => _done.TrySetResult(new WaitOutcome(null, Kicked: true, TimedOut: false));

        /// <summary>
        /// Süre dolar ya da iptal edilirse kendini listeden çıkarmayı dener. Çıkaramazsa bir teklif onu almıştır:
        /// teklifin sonucunu bekler (teklif her yolda Complete çağırır), iş kaybolmaz.
        /// </summary>
        public async ValueTask<WaitOutcome> WaitAsync(TimeSpan timeout, TimeProvider time, CancellationToken ct, Lane lane)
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
                return await _done.Task; // teklif sürüyor: sonucu iptal edilse bile al (başlatılmış iş kaybolmasın)
            }
        }
    }
}
