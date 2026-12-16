using Seyir.Core.Ports;
using Seyir.Protocol.Node;

namespace Seyir.Core.Lanes;

/// <summary>Bir Nexus görevinin sonucu: worker'ın cevabı, handler'ın hatası ya da süre aşımı.</summary>
/// <param name="TimedOut">Süre, cevap gelmeden doldu.</param>
/// <param name="Delivered">Süre aşımında: görev bir worker'a verilmiş miydi (verilmediyse kuyruğu dinleyen yok).</param>
public sealed record NexusOfferResult(Temporalio.Api.Nexus.V1.Response? Response, Temporalio.Api.Nexus.V1.HandlerError? HandlerError,
    Temporalio.Api.Failure.V1.Failure? Failure, bool TimedOut = false, bool Delivered = true);

/// <summary>
/// Runner'a verilen Nexus görevi (kalıcı değil, motorda başlatılmaz). <paramref name="Lane"/>: cevabın beklendiği lane; görev
/// jetonuna yazılır, cevap oraya yönlendirilir. <paramref name="Deadline"/> ve <paramref name="OperationDeadline"/>: isteğin ve
/// bütün işlemin sonu (işlem süresi verilmemişse null); poll yanıtında kalan süre olarak worker'a bildirilir.
/// </summary>
public sealed record StartedNexus(LaneKey Lane, NexusTask Task, DateTime Deadline, DateTime? OperationDeadline)
    : StartedTask(new FlowRef(Lane.Realm, "", Guid.Empty));

/// <summary>
/// Lane'in cevap beklenen işleri: query ve Nexus görevi. Kalıcı değildirler; bekleyen bir poller'a verilir (yoksa ilk gelen
/// poller'a), cevap çağırana döner. Verilen görev cevaplanana, çağıran vazgeçene ya da lane kapanana kadar kayıtlı kalır.
/// </summary>
public sealed partial class Lane
{
    /// <summary>
    /// Nexus görevini bir poller'a verir ve worker'ın cevabını <paramref name="timeout"/> kadar bekler (Temporal: matching
    /// DispatchNexusTask). Süre dolarsa <see cref="NexusOfferResult.TimedOut"/>. Sınır doluysa
    /// <see cref="LaneBusyException"/>, lane kapanırsa <see cref="LaneUnavailableException"/>.
    /// </summary>
    public async ValueTask<NexusOfferResult> OfferNexusAsync(NexusTask task, TimeSpan timeout, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(task);
        var now = DateTime.UtcNow;
        var pending = new PendingOffer<NexusOfferResult>(task.TaskId,
            new StartedNexus(_key, task, now + timeout, task.OperationTimeout is { } operation ? now + operation.ToTimeSpan() : null),
            _options.Time.GetTimestamp());
        try
        {
            Give(pending, $"Too many pending Nexus tasks on task queue {_key.Name}.");
            return await pending.Answer.Task.WaitAsync(timeout > TimeSpan.Zero ? timeout : TimeSpan.Zero, _options.Time, ct);
        }
        catch (QueryLimitExceededException ex)
        {
            throw new LaneBusyException(ex.Message, ex);
        }
        catch (TimeoutException)
        {
            return new NexusOfferResult(null, null, null, TimedOut: true, Delivered: !IsQueued(pending));
        }
        finally
        {
            Forget(pending);
        }
    }

    /// <summary>Worker'ın Nexus görevine cevabı. Görev bilinmiyorsa (süresi doldu, lane el değiştirdi) false.</summary>
    public bool AnswerNexus(string taskId, NexusOfferResult result)
    {
        ArgumentNullException.ThrowIfNull(result);
        return TakeDelivered<NexusOfferResult>(taskId)?.Answer.TrySetResult(result) == true;
    }

    /// <summary>Poller'a verilen ama ona ulaşmayan (poller gitti) Nexus görevini sıranın başına geri koyar.</summary>
    public void ReturnNexus(StartedNexus task)
    {
        ArgumentNullException.ThrowIfNull(task);
        Return(task.Task.TaskId);
    }

    /// <summary>Gözlem: cevabı beklenen query ve Nexus görevi sayısı.</summary>
    public int PendingOffers
    {
        get
        {
            lock (_lock)
            {
                return _offersById.Count;
            }
        }
    }

    /// <summary>Görevi kaydeder; bekleyen poller varsa hemen verir (true), yoksa sıraya koyar (false).</summary>
    private bool Give(PendingOffer pending, string overLimit)
    {
        Waiter? waiter;
        lock (_lock)
        {
            if (_disposed)
            {
                throw new LaneUnavailableException($"Lane {_key} is no longer hosted on this node.");
            }
            if (_offersById.Count >= _options.MaxPendingQueries)
            {
                throw new QueryLimitExceededException(overLimit);
            }
            if (!_offersById.TryAdd(pending.Id, pending))
            {
                throw new InvalidOperationException($"Task {pending.Id} is already pending.");
            }
            if (pending.Task is StartedNexus)
            {
                _added.Add(_options.Time.GetTimestamp()); // Temporal: Nexus görevleri iş hızlarında sayılır, query'ler sayılmaz
            }
            waiter = TakeWaiterLocked();
            if (waiter is null)
            {
                pending.Since = pending.Created;
                _offers.AddLast(pending.Node);
            }
        }
        waiter?.Complete(pending.Task);
        return waiter is not null;
    }

    /// <summary>Çağıran artık beklemiyor: görevi kayıttan ve sıradan çıkarır.</summary>
    private void Forget(PendingOffer pending)
    {
        lock (_lock)
        {
            if (_offersById.TryGetValue(pending.Id, out var current) && current == pending)
            {
                _offersById.Remove(pending.Id);
            }
            if (pending.Node.List is not null)
            {
                _offers.Remove(pending.Node);
            }
        }
    }

    private bool IsQueued(PendingOffer pending)
    {
        lock (_lock)
        {
            return pending.Node.List is not null;
        }
    }

    /// <summary>
    /// Poller'a verilmiş görevi sıranın başına geri koyar; bekleyen poller varsa ona verir. Artık beklenmiyorsa bir şey yapmaz.
    /// </summary>
    private void Return(string id)
    {
        Waiter? waiter;
        PendingOffer? pending;
        lock (_lock)
        {
            if (!_offersById.TryGetValue(id, out pending) || pending.Node.List is not null)
            {
                return;
            }
            waiter = TakeWaiterLocked();
            if (waiter is null)
            {
                pending.Since = pending.Created;
                _offers.AddFirst(pending.Node);
            }
        }
        waiter?.Complete(pending.Task);
    }

    /// <summary>Bir poller'a verilmiş ve cevabı beklenen görevi kayıttan çıkarır (henüz verilmemişse ya da başka türdeyse null).</summary>
    private PendingOffer<T>? TakeDelivered<T>(string id)
    {
        lock (_lock)
        {
            if (!_offersById.TryGetValue(id, out var found) || found is not PendingOffer<T> pending || pending.Node.List is not null)
            {
                return null;
            }
            _offersById.Remove(id);
            return pending;
        }
    }

    private abstract class PendingOffer
    {
        protected PendingOffer(string id, StartedTask task, long created)
        {
            (Id, Task, Created) = (id, task, created);
            Node = new LinkedListNode<PendingOffer>(this);
        }

        public string Id { get; }
        public StartedTask Task { get; }

        /// <summary>Görevin lane'e geldiği an (lane saati).</summary>
        public long Created { get; }

        /// <summary>Poller bekleyerek sıraya girdiyse <see cref="Created"/>, hemen verildiyse null (poller ölçekleme kararı için).</summary>
        public long? Since { get; set; }
        public LinkedListNode<PendingOffer> Node { get; }

        public abstract void Fail(Exception error);
    }

    private sealed class PendingOffer<T>(string id, StartedTask task, long created) : PendingOffer(id, task, created)
    {
        public TaskCompletionSource<T> Answer { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public override void Fail(Exception error) => Answer.TrySetException(error);
    }
}
