using Google.Protobuf.WellKnownTypes;
using Seyir.Core.Queues;
using Seyir.Protocol.Persistence;
using Temporalio.Api.Common.V1;
using Temporalio.Api.Failure.V1;

namespace Seyir.Core.Flows;

/// <summary>
/// Tamamlanma geri çağrıları (Temporal: completion callbacks): workflow'un zinciri bitince sonucunun bildirileceği yerler.
/// Eşzamansız bir Nexus işleminde handler'ın başlattığı workflow, çağıranın bekleyen işlemini böyle bitirir. Kayıt
/// (<see cref="CompletionCallbackInfo"/>) başlatmayla ya da çalışan run'a eklemeyle doğar ve run silinene kadar durur; ardıl run'a
/// (continue-as-new, retry, cron, reset) kopyalanır. Durumlar: Standby → Scheduled (zincir bitti, teslim relay kuyruğunda) →
/// Succeeded ya da Failed; hedefe ulaşılamazsa BackingOff → Scheduled. Teslim kapanmış run'da sürer.
/// </summary>
public sealed partial class FlowMachine
{
    // Yalnızca geri çağrısı olan run'larda kurulur.
    private Dictionary<long, CompletionCallbackInfo>? _callbacks;

    /// <summary>Run'ın geri çağrıları, 1'den başlayan sırasıyla.</summary>
    public IReadOnlyDictionary<long, CompletionCallbackInfo> Callbacks =>
        _callbacks ?? (IReadOnlyDictionary<long, CompletionCallbackInfo>)System.Collections.ObjectModel.ReadOnlyDictionary<long, CompletionCallbackInfo>.Empty;

    /// <summary>Zincir bitti ama bir geri çağrı henüz kesin sonuca ulaşmadı: run silinirse sonuç hiç bildirilmez.</summary>
    public bool HasPendingCallbacks =>
        _callbacks is not null && _callbacks.Values.Any(c => c.State is CompletionCallbackState.Scheduled or CompletionCallbackState.BackingOff);

    private void AddCallbacks(IEnumerable<Callback> callbacks, string requestId, DateTimeOffset now)
    {
        foreach (var callback in callbacks)
        {
            long index = (_callbacks ??= []).Count + 1; // hiç silinmezler
            _callbacks[index] = new CompletionCallbackInfo
            {
                Index = index,
                Callback = callback,
                RequestId = requestId,
                RegistrationTime = Timestamp.FromDateTimeOffset(now),
                State = CompletionCallbackState.Standby,
            };
            Pending.UpsertCallbacks.Add(index);
        }
    }

    /// <summary>Ardıl run'ın başlangıcına yazılacak geri çağrılar (çalışan run'a eklenenler dahil).</summary>
    private IReadOnlyList<Callback> CallbacksToCarry() =>
        _callbacks is null ? [] : [.. _callbacks.Values.OrderBy(c => c.Index).Select(c => c.Callback)];

    /// <summary>
    /// Run kapandı: zincir bittiyse teslimler kuyruğa girer. Ardıl run sürdürüyorsa geri çağrılar ona kopyalanmıştır. Reset'in
    /// sonlandırdığı run'da yalnızca yeni run'ın devralmadıkları teslim edilir (reset başka bir zincirin run'ından yapıldıysa).
    /// </summary>
    private void ScheduleCallbacks()
    {
        if (_callbacks is null || _successor?.Request.Continuation is not null)
        {
            return;
        }
        var at = Info.CloseTime?.ToDateTimeOffset() ?? DateTimeOffset.UtcNow;
        foreach (var callback in _callbacks.Values.OrderBy(c => c.Index))
        {
            if (_resetSuccessor is { } next && next.Callbacks.Values.Any(c => c.Callback.Equals(callback.Callback)))
            {
                continue;
            }
            callback.State = CompletionCallbackState.Scheduled;
            callback.Attempt = 1;
            Pending.UpsertCallbacks.Add(callback.Index);
            AddCallbackTask(callback.Index, at);
        }
    }

    private void AddCallbackTask(long index, DateTimeOffset now) => Pending.Tasks.Add(new PendingTask(CellQueueKind.Relay, now, new RelayRecord
    {
        RealmId = Info.RealmId,
        FlowId = Info.FlowId,
        RunId = Info.RunId,
        CallbackIndex = index,
    }));

    /// <summary>Teslimi sürecek geri çağrı; sonucu yazıldıysa ya da geri çekilmedeyse null.</summary>
    public CompletionCallbackInfo? CallbackToDeliver(long index) =>
        _callbacks is not null && _callbacks.TryGetValue(index, out var callback) && callback.State == CompletionCallbackState.Scheduled ? callback : null;

    /// <summary>Teslimin kesin sonucu. <paramref name="failure"/> null: hedef sonucu aldı.</summary>
    public FlowOpResult RecordCallbackOutcome(long index, Failure? failure, DateTimeOffset now)
    {
        if (CallbackToDeliver(index) is not { } callback)
        {
            return FlowOpResult.Stale;
        }
        callback.State = failure is null ? CompletionCallbackState.Succeeded : CompletionCallbackState.Failed;
        callback.LastAttemptCompleteTime = Timestamp.FromDateTimeOffset(now);
        callback.LastAttemptFailure = failure is null ? null : Compact(failure);
        Pending.UpsertCallbacks.Add(index);
        ResumeDeletion(now);
        return FlowOpResult.Ok;
    }

    /// <summary>
    /// Hedefe şu an ulaşılamıyor: teslim geri çekilir (1 sn'den 1 saate, <see cref="NexusRetryDelay"/>; Temporal: callback
    /// retry politikası) ve relay kuyruğundaki öbür işleri bekletmez.
    /// </summary>
    public FlowOpResult RetryCallback(long index, Failure failure, double jitter, DateTimeOffset now)
    {
        ArgumentNullException.ThrowIfNull(failure);
        if (CallbackToDeliver(index) is not { } callback)
        {
            return FlowOpResult.Stale;
        }
        var at = now + NexusRetryDelay(callback.Attempt, jitter);
        callback.State = CompletionCallbackState.BackingOff;
        callback.LastAttemptCompleteTime = Timestamp.FromDateTimeOffset(now);
        callback.LastAttemptFailure = Compact(failure);
        callback.NextAttemptTime = Timestamp.FromDateTimeOffset(at);
        Pending.UpsertCallbacks.Add(index);
        AddAlarmTask(at, NewAlarmRecord(r => r.RelayRetry = new RelayRetry { CallbackIndex = index, Attempt = callback.Attempt }));
        return FlowOpResult.Ok;
    }

    private FlowOpResult RequeueCallback(RelayRetry retry, DateTimeOffset now)
    {
        if (_callbacks is null || !_callbacks.TryGetValue(retry.CallbackIndex, out var callback)
            || callback.State != CompletionCallbackState.BackingOff || callback.Attempt != retry.Attempt)
        {
            return FlowOpResult.Stale;
        }
        callback.State = CompletionCallbackState.Scheduled;
        callback.Attempt++;
        callback.NextAttemptTime = null;
        Pending.UpsertCallbacks.Add(callback.Index);
        AddCallbackTask(callback.Index, now);
        return FlowOpResult.Ok;
    }
}
