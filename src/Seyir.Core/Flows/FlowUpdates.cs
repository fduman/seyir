using Temporalio.Api.Failure.V1;
using Temporalio.Api.Protocol.V1;
using Temporalio.Api.Update.V1;

namespace Seyir.Core.Flows;

/// <summary>Bellekteki update'in aşaması (Temporal: update durum makinesi, kalıcı olmayan kısmı).</summary>
public enum FlowUpdateStage : byte
{
    /// <summary>Kabul edildi, henüz bir turn'le gönderilmedi.</summary>
    Admitted,

    /// <summary>Bir turn'le runner'a gönderildi; o turn'ün cevabı bekleniyor.</summary>
    Sent,

    /// <summary>Runner kabul etti (WorkflowExecutionUpdateAccepted yazıldı); sonuç bekleniyor.</summary>
    Accepted,

    /// <summary>
    /// İsteği geçmişte (WorkflowExecutionUpdateAdmitted, ör. reset'in yeniden uygulaması): runner onu olaydan okur, mesaj
    /// gönderilmez; kabul ya da ret bekleniyor.
    /// </summary>
    InHistory,
}

/// <summary>Update'in beklenmeden biten hâli (Temporal: update iptal nedenleri ve hataları).</summary>
public enum FlowUpdateAbort : byte
{
    /// <summary>Run continue-as-new ile kapanıyor: istek yeni run'a yeniden verilmeli (Temporal: ErrWorkflowClosing).</summary>
    Continuing,

    /// <summary>Run kapandı, update kabul edilmemişti (Temporal: AbortedByWorkflowClosingErr, NotFound).</summary>
    Closed,

    /// <summary>Update'i taşıyan turn başarısız oldu ya da zaman aşımına uğradı (Temporal: workflowTaskFailErr, WorkflowNotReady).</summary>
    TurnFailed,

    /// <summary>Motorun kaydı silindi (cell bu düğümden gitti, yazının sonucu belirsiz): istemci yeniden denemeli.</summary>
    Cleared,
}

public enum UpdateAdmissionKind : byte
{
    /// <summary>Run yok ya da istenen zincirin run'ı değil.</summary>
    NotFound,

    /// <summary>Run kapalı ve bu kimlikle update yok (Temporal: ErrWorkflowCompleted).</summary>
    Closed,

    /// <summary>Turn art arda başarısız: update şu an verilemez (Temporal: WorkflowNotReady).</summary>
    NotReady,

    /// <summary>Aynı anda bekleyen update sınırı (Temporal: ResourceExhausted, ConcurrentLimit).</summary>
    InFlightLimit,

    /// <summary>Bekleyen isteklerin toplam boyut sınırı (Temporal: maxInFlightUpdatePayloads, ResourceExhausted).</summary>
    InFlightSizeLimit,

    /// <summary>Run'ın toplam update sınırı (Temporal: FailedPrecondition).</summary>
    TotalLimit,

    /// <summary>Update bellekte bekliyor ya da kabul edilmiş ve sonucu bekleniyor (<see cref="UpdateAdmission.Update"/>).</summary>
    Pending,

    /// <summary>Update'in kaydı var: tamamlanmış ya da run kapanmış (<see cref="UpdateAdmission.Record"/>).</summary>
    Recorded,

    /// <summary>Run bir workflow kuralıyla durduruldu (<see cref="UpdateAdmission.HeldBy"/>): yeni update kabul edilmez.</summary>
    Held,

    /// <summary>Run duraklatıldı (Temporal: PauseWorkflowExecution, FailedPrecondition): yeni update kabul edilmez.</summary>
    Paused,
}

/// <summary>Update isteğinin ya da aramasının sonucu.</summary>
public sealed record UpdateAdmission(UpdateAdmissionKind Kind, FlowUpdate? Update = null, Protocol.Persistence.UpdateRecord? Record = null,
    bool RunClosed = false, bool NeedsTurn = false)
{
    /// <summary>Run'ı durduran kural (<see cref="UpdateAdmissionKind.Held"/>).</summary>
    public string? HeldBy { get; init; }
}

/// <summary>Update'in beklenmeden bitmesi; <see cref="FlowUpdate.Accepted"/> ve <see cref="FlowUpdate.Outcome"/> bununla biter.</summary>
public sealed class FlowUpdateAbortedException(FlowUpdateAbort reason) : Exception($"Workflow update was aborted: {reason}.")
{
    public FlowUpdateAbort Reason { get; } = reason;
}

/// <summary>
/// Bellekte bekleyen bir update. <see cref="Accepted"/>: null kabul, dolu ret (hata); <see cref="Outcome"/>: sonuç (ret de
/// hata olarak bir sonuçtur). İkisi de <see cref="FlowUpdateAbortedException"/> ile bitebilir.
/// </summary>
public sealed class FlowUpdate
{
    private readonly TaskCompletionSource<Failure?> _accepted = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource<Outcome> _outcome = new(TaskCreationOptions.RunContinuationsAsynchronously);

    internal FlowUpdate(FlowRef flow, string id, Request? request, long order, FlowUpdateStage stage, long acceptedEventId = 0)
    {
        Flow = flow;
        Id = id;
        Request = request;
        Order = order;
        Stage = stage;
        AcceptedEventId = acceptedEventId;
        if (stage == FlowUpdateStage.Accepted)
        {
            _accepted.TrySetResult(null);
        }
    }

    public FlowRef Flow { get; }
    public string Id { get; }

    /// <summary>Kabul edilene kadar istek (sonra kabul olayındadır).</summary>
    public Request? Request { get; private set; }

    /// <summary>Kabul sırası (mesajlar bu sırayla gönderilir).</summary>
    internal long Order { get; }

    /// <summary>Yalnızca kaydın kilidi altında değişir.</summary>
    public FlowUpdateStage Stage { get; private set; }

    /// <summary>Gönderildiği turn'ün started olayı.</summary>
    internal long SentTurn { get; private set; }

    public long AcceptedEventId { get; private set; }

    public Task<Failure?> Accepted => _accepted.Task;
    public Task<Outcome> Outcome => _outcome.Task;

    internal void MarkSent(long turnStartedEventId)
    {
        Stage = FlowUpdateStage.Sent;
        SentTurn = turnStartedEventId;
    }

    internal void Accept(long acceptedEventId)
    {
        Stage = FlowUpdateStage.Accepted;
        AcceptedEventId = acceptedEventId;
        Request = null;
        _accepted.TrySetResult(null);
    }

    internal void Reject(Failure? failure)
    {
        var rejection = failure ?? new Failure { Message = "Update was rejected." };
        _accepted.TrySetResult(rejection);
        _outcome.TrySetResult(new Outcome { Failure = rejection });
    }

    internal void Complete(Outcome outcome)
    {
        _accepted.TrySetResult(null);
        _outcome.TrySetResult(outcome);
    }

    /// <summary>Kabul edilmiş update'in sonucu artık gelmeyecek (run kapandı; Temporal: AcceptedUpdateCompletedWorkflowFailure).</summary>
    internal void FailAccepted() => _outcome.TrySetResult(new Outcome { Failure = FlowUpdates.AcceptedUpdateCompletedWorkflowFailure() });

    internal void Abort(FlowUpdateAbort reason)
    {
        var error = new FlowUpdateAbortedException(reason);
        if (_accepted.TrySetException(error))
        {
            _ = _accepted.Task.Exception; // kimse beklemiyorsa gözlenmemiş istisna olmasın
        }
        if (_outcome.TrySetException(error))
        {
            _ = _outcome.Task.Exception;
        }
    }
}

/// <summary>
/// Motorun bellekteki update kaydı (Temporal: update registry). Kabul edilmemiş update'ler yalnızca burada yaşar; kayıt
/// silinirse (cell gitti) bekleyenler <see cref="FlowUpdateAbort.Cleared"/> alır ve istemci yeniden dener. Kabul edilmiş
/// update'ler run'ın durumunda da vardır; kayıt onların sonucunu beklemek içindir.
/// </summary>
internal sealed class FlowUpdates
{
    private readonly Lock _lock = new();
    private readonly Dictionary<FlowRef, Dictionary<string, FlowUpdate>> _byFlow = [];
    private long _order;
    private bool _cleared;

    /// <summary>Temporal: AcceptedUpdateCompletedWorkflowFailure.</summary>
    public static Failure AcceptedUpdateCompletedWorkflowFailure() => new()
    {
        Message = "Workflow Update failed because the Workflow completed before the Update completed.",
        Source = "Server",
        ApplicationFailureInfo = new ApplicationFailureInfo { Type = "AcceptedUpdateCompletedWorkflow", NonRetryable = true },
    };

    /// <summary>Temporal: unprocessedUpdateFailure (runner update'i görmezden geldi).</summary>
    public static Failure UnprocessedUpdateFailure() => new()
    {
        Message = "Workflow Update is rejected because it wasn't processed by worker. Probably, Workflow Update is not supported by the worker.",
        Source = "Server",
        ApplicationFailureInfo = new ApplicationFailureInfo { Type = "UnprocessedUpdate", NonRetryable = true },
    };

    public FlowUpdate? Find(FlowRef flow, string id)
    {
        lock (_lock)
        {
            return _byFlow.TryGetValue(flow, out var map) ? map.GetValueOrDefault(id) : null;
        }
    }

    /// <summary>
    /// Sonucu beklenen (kabul edilmemiş ya da kabul edilip sonuçlanmamış) update sayısı. İsteği geçmişte olanlar sayılmaz:
    /// run'ın kaydından ayrıca sayılır (bekleyeni olmasa da).
    /// </summary>
    public int InFlight(FlowRef flow)
    {
        lock (_lock)
        {
            return _byFlow.TryGetValue(flow, out var map) ? map.Values.Count(u => u.Stage != FlowUpdateStage.InHistory) : 0;
        }
    }

    /// <summary>Yeni kayıt; motor bırakıldıysa hemen <see cref="FlowUpdateAbort.Cleared"/> ile biten kayıt.</summary>
    public FlowUpdate Add(FlowRef flow, string id, Request? request, FlowUpdateStage stage, long acceptedEventId = 0)
    {
        lock (_lock)
        {
            var update = new FlowUpdate(flow, id, request, ++_order, stage, acceptedEventId);
            if (_cleared)
            {
                update.Abort(FlowUpdateAbort.Cleared);
                return update;
            }
            if (!_byFlow.TryGetValue(flow, out var map))
            {
                map = new Dictionary<string, FlowUpdate>(StringComparer.Ordinal);
                _byFlow[flow] = map;
            }
            map[id] = update;
            return update;
        }
    }

    public void Remove(FlowUpdate update)
    {
        lock (_lock)
        {
            RemoveLocked(update);
        }
    }

    /// <summary>Turn'e mesaj olarak gidecek, henüz kabul edilmemiş update'lerin istekleri (doğrulama için).</summary>
    public Dictionary<string, Request> Unaccepted(FlowRef flow)
    {
        lock (_lock)
        {
            var result = new Dictionary<string, Request>(StringComparer.Ordinal);
            if (_byFlow.TryGetValue(flow, out var map))
            {
                foreach (var u in map.Values)
                {
                    if (u.Stage != FlowUpdateStage.Accepted && u.Request is not null)
                    {
                        result[u.Id] = u.Request;
                    }
                }
            }
            return result;
        }
    }

    /// <summary>Son kabul edilen update'in sırası (motor genelinde artar).</summary>
    public long LastOrder
    {
        get
        {
            lock (_lock)
            {
                return _order;
            }
        }
    }

    /// <summary>Henüz hiçbir turn'le gönderilmemiş update var mı.</summary>
    public bool HasUnsent(FlowRef flow)
    {
        lock (_lock)
        {
            return _byFlow.TryGetValue(flow, out var map) && map.Values.Any(u => u.Stage == FlowUpdateStage.Admitted);
        }
    }

    /// <summary>
    /// Başlatılan turn'le gidecek mesajlar (Temporal: registry.Send, includeAlreadySent): kabul edilmemiş bütün
    /// update'ler, kabul sırasıyla. Sıra olayı turn'ün started olayından öncekidir. <paramref name="includeAlreadySent"/>
    /// false (turn uzatma, Temporal: WT heartbeat): önceki turn'le gitmiş olanlar runner'da işleniyor; tekrar gönderilmez,
    /// yalnızca bu turn'e taşınır. <paramref name="lastOrder"/>'dan sonra kabul edilip hiç gönderilmemiş olanlar (turn
    /// başladıktan sonra geldiler) bekler: <see cref="HasUnsent"/> turn'ün arkasından yeni turn açtırır.
    /// </summary>
    public List<Message>? Send(FlowRef flow, long turnStartedEventId, bool includeAlreadySent = true, long lastOrder = long.MaxValue)
    {
        lock (_lock)
        {
            if (!_byFlow.TryGetValue(flow, out var map))
            {
                return null;
            }
            List<Message>? messages = null;
            foreach (var u in map.Values.Where(u => u.Stage != FlowUpdateStage.Accepted && u.Request is not null).OrderBy(u => u.Order))
            {
                bool alreadySent = u.Stage == FlowUpdateStage.Sent;
                if (!alreadySent && u.Order > lastOrder)
                {
                    continue;
                }
                u.MarkSent(turnStartedEventId);
                if (alreadySent && !includeAlreadySent)
                {
                    continue;
                }
                (messages ??= []).Add(new Message
                {
                    Id = FlowMachine.UpdateRequestMessageId(u.Id),
                    ProtocolInstanceId = u.Id,
                    EventId = turnStartedEventId - 1,
                    Body = Google.Protobuf.WellKnownTypes.Any.Pack(u.Request),
                });
            }
            return messages;
        }
    }

    /// <summary>
    /// Turn'ün update sonuçları (commit'ten sonra). Turn'le gönderilip runner'ın ne kabul ne ret ettiği update'ler
    /// Temporal gibi reddedilir (runner update'leri tanımıyor); run aynı turn'de kapandıysa reddedilmez, kapanışla biter.
    /// <paramref name="extending"/>: runner turn'ü uzatıyor (ForceCreateNewWorkflowTask, ör. local activity sürüyor);
    /// işlenmemiş update'ler reddedilmez, runner onları hâlâ işliyor (Temporal: rejectUnprocessedUpdates atlanır).
    /// </summary>
    public void ApplyTurn(FlowRef flow, long turnStartedEventId, IReadOnlyList<UpdateMessageOutcome> outcomes, bool running, bool extending = false)
    {
        lock (_lock)
        {
            if (!_byFlow.TryGetValue(flow, out var map))
            {
                return;
            }
            foreach (var o in outcomes)
            {
                if (!map.TryGetValue(o.UpdateId, out var u))
                {
                    continue; // yeniden canlandırılmış (kayıtta olmayan) update: bekleyen yok
                }
                switch (o.Kind)
                {
                    case UpdateMessageKind.Accepted:
                        u.Accept(o.AcceptedEventId);
                        break;
                    case UpdateMessageKind.Rejected:
                        u.Reject(o.Rejection);
                        RemoveLocked(u);
                        break;
                    default:
                        u.Complete(o.Outcome!);
                        RemoveLocked(u);
                        break;
                }
            }
            foreach (var u in map.Values.Where(u => running && !extending && u.Stage == FlowUpdateStage.Sent && u.SentTurn == turnStartedEventId).ToList())
            {
                u.Reject(UnprocessedUpdateFailure());
                RemoveLocked(u);
            }
        }
    }

    /// <summary>
    /// Her commit'ten sonra: run kapandıysa bütün update'ler biter (zincir sürüyorsa kabul edilmemiş olanlar yeni run'a
    /// yeniden verilsin diye <see cref="FlowUpdateAbort.Continuing"/>). Turn zaman aşımına uğrar ya da runner onu
    /// başarısız bildirirse gönderilmiş update'ler bitmez: sonraki denemeyle yeniden gider (Temporal ile aynı).
    /// </summary>
    public void AfterCommit(FlowRef flow, FlowMachine machine, bool continuing)
    {
        if (machine.IsRunning)
        {
            return;
        }
        lock (_lock)
        {
            if (!_byFlow.Remove(flow, out var map))
            {
                return;
            }
            foreach (var u in map.Values)
            {
                if (u.Stage == FlowUpdateStage.Accepted)
                {
                    u.FailAccepted();
                }
                else
                {
                    u.Abort(continuing ? FlowUpdateAbort.Continuing : FlowUpdateAbort.Closed);
                }
            }
        }
    }

    /// <summary>Reddedilen turn'le gönderilmiş update'ler <see cref="FlowUpdateAbort.TurnFailed"/> ile biter.</summary>
    public void AbortSent(FlowRef flow, long turnStartedEventId)
    {
        lock (_lock)
        {
            if (!_byFlow.TryGetValue(flow, out var map))
            {
                return;
            }
            foreach (var u in map.Values.Where(u => u.Stage == FlowUpdateStage.Sent && u.SentTurn == turnStartedEventId).ToList())
            {
                u.Abort(FlowUpdateAbort.TurnFailed);
                RemoveLocked(u);
            }
        }
    }

    /// <summary>Bekleyen (kabul edilmemiş) isteklerin toplam boyutu (Temporal: maxInFlightUpdatePayloads).</summary>
    public long PendingBytes(FlowRef flow)
    {
        lock (_lock)
        {
            return _byFlow.TryGetValue(flow, out var map) ? map.Values.Sum(u => (long)(u.Request?.CalculateSize() ?? 0)) : 0;
        }
    }

    /// <summary>Flow'un kayıtları silinir (yazının sonucu belirsiz): bekleyenler yeniden denesin.</summary>
    public void Clear(FlowRef flow)
    {
        lock (_lock)
        {
            if (_byFlow.Remove(flow, out var map))
            {
                foreach (var u in map.Values)
                {
                    u.Abort(FlowUpdateAbort.Cleared);
                }
            }
        }
    }

    /// <summary>Motor bırakıldı: bütün kayıtlar silinir, yenileri hemen <see cref="FlowUpdateAbort.Cleared"/> ile biter.</summary>
    public void ClearAll()
    {
        lock (_lock)
        {
            _cleared = true;
            foreach (var u in _byFlow.Values.SelectMany(m => m.Values))
            {
                u.Abort(FlowUpdateAbort.Cleared);
            }
            _byFlow.Clear();
        }
    }

    private void RemoveLocked(FlowUpdate update)
    {
        if (_byFlow.TryGetValue(update.Flow, out var map) && map.TryGetValue(update.Id, out var current) && ReferenceEquals(current, update))
        {
            map.Remove(update.Id);
            if (map.Count == 0)
            {
                _byFlow.Remove(update.Flow);
            }
        }
    }
}
