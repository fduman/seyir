using Google.Protobuf.WellKnownTypes;
using Seyir.Protocol.Persistence;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.History.V1;
using Temporalio.Api.TaskQueue.V1;
using Temporalio.Api.Update.V1;

namespace Seyir.Core.Flows;

/// <summary>Spekülatif turn'ün bellekteki zaman aşımı (motor zamanlayıcısı; kalıcı alarm değil).</summary>
public readonly record struct SpeculativeTimeout(long ScheduledEventId, long StartedEventId, TimeoutType Type, DateTimeOffset FireAt);

/// <summary>
/// Spekülatif turn (Temporal: speculative workflow task). Bekleyen başka iş yokken gelen update için açılır ve yalnızca
/// bellekte yaşar: Scheduled ve Started olayları yazılmaz, poll yanıtında runner'a sentezlenir. Runner yalnızca ret
/// mesajlarıyla dönerse turn atılır ve history'de iz kalmaz. Başka bir yazı gerekince (signal, kabul, komut, zaman
/// aşımı) turn önce olaylarıyla birlikte normal turn'e çevrilir; olay kimlikleri açılırken ayrılmıştır ve arada olay
/// yazılmadığı için aynı kalır. Zaman aşımları motorun bellekteki zamanlayıcısıdır: makine önbellekten düşerse turn da
/// düşer ve motor bekleyen update'leri temizler (istemci yeniden dener).
/// </summary>
public sealed partial class FlowMachine
{
    /// <summary>Normal kuyruktaki spekülatif turn'ün başlaması için süre (Temporal: SpeculativeWorkflowTaskScheduleToStartTimeout).</summary>
    public static readonly TimeSpan SpeculativeScheduleToStart = TimeSpan.FromSeconds(5);

    private HistoryEvent? _speculativeScheduled;
    private HistoryEvent? _speculativeStarted;
    private DispatchRecord? _speculativeDispatch;
    private readonly List<SpeculativeTimeout> _speculativeTimeouts = [];
    private bool _speculativeAfterCommit;
    private bool _materializing;

    /// <summary>Bellekte spekülatif turn var.</summary>
    public bool HasSpeculativeTurn => Info.Turn is { Speculative: true };

    /// <summary>
    /// Spekülatif turn'ün sentezlenmiş olayları (Scheduled, başladıysa Started); poll yanıtının history'sine eklenir.
    /// Spekülatif turn yoksa boş.
    /// </summary>
    public IReadOnlyList<HistoryEvent> SpeculativeEvents()
    {
        if (!HasSpeculativeTurn || _speculativeScheduled is null)
        {
            return [];
        }
        return _speculativeStarted is null ? [_speculativeScheduled.Clone()] : [_speculativeScheduled.Clone(), _speculativeStarted.Clone()];
    }

    /// <summary>Doğrudan lane'e verilecek spekülatif turn (kalıcı dispatch kaydı yok); yoksa null. Bir kez döner.</summary>
    public DispatchRecord? TakeSpeculativeDispatch()
    {
        var record = _speculativeDispatch;
        _speculativeDispatch = null;
        return record;
    }

    /// <summary>Motorun kuracağı bellekteki zaman aşımları. Bir kez döner.</summary>
    public IReadOnlyList<SpeculativeTimeout> TakeSpeculativeTimeouts()
    {
        if (_speculativeTimeouts.Count == 0)
        {
            return [];
        }
        SpeculativeTimeout[] timeouts = [.. _speculativeTimeouts];
        _speculativeTimeouts.Clear();
        return timeouts;
    }

    /// <summary>
    /// Yazı commit edildikten sonra bekleyen spekülatif turn'ü açar (Temporal: kalıcı yazıdan sonra oluşturulan
    /// spekülatif workflow task). Turn'ü tamamlayan yazıda gönderilmemiş update kaldıysa çağrılır; yazıya girmez.
    /// </summary>
    public void OpenSpeculativeAfterCommit(DateTimeOffset now)
    {
        if (!_speculativeAfterCommit)
        {
            return;
        }
        _speculativeAfterCommit = false;
        if (CanOpenSpeculative)
        {
            OpenSpeculative(now);
        }
    }

    /// <summary>
    /// Spekülatif turn açılabilir: run çalışıyor, turn yok, ilk turn tamamlanmış, işlenmemiş olay ya da bekleyen yazı
    /// yok (Temporal: yeni olay geldiyse workflow task spekülatif olamaz).
    /// </summary>
    private bool CanOpenSpeculative => IsRunning && Info.Turn is null && !IsWaitingFirstTurn && Info.LastCompletedTurnStartedId > 0
        && _inbox.Count == 0 && !HasPendingChanges;

    private bool HasPendingChanges => _newEvents.Count > 0 || _newInbox.Count > 0 || _clearInbox || _upsertSteps.Count > 0 || _deleteSteps.Count > 0
        || _upsertAlarms.Count > 0 || _deleteAlarms.Count > 0 || _upsertLinks.Count > 0 || _deleteLinks.Count > 0 || _tasks.Count > 0;

    private void OpenSpeculative(DateTimeOffset now)
    {
        bool sticky = IsSticky;
        var scheduled = NewEvent(EventType.WorkflowTaskScheduled, now);
        scheduled.EventId = NextEventId; // ayrılmış; yazılırsa aynı kimliği alır (arada olay yazılmaz)
        scheduled.WorkflowTaskScheduledEventAttributes = new WorkflowTaskScheduledEventAttributes
        {
            TaskQueue = sticky
                ? new TaskQueue { Name = Info.StickyTaskQueue, Kind = TaskQueueKind.Sticky, NormalName = Info.TaskQueue }
                : new TaskQueue { Name = Info.TaskQueue, Kind = TaskQueueKind.Normal },
            StartToCloseTimeout = Info.TurnTimeout,
            Attempt = 1,
        };
        var turn = new TurnInfo
        {
            ScheduledEventId = scheduled.EventId,
            Attempt = 1,
            ScheduledTime = Timestamp.FromDateTimeOffset(now),
            StartToCloseTimeout = Info.TurnTimeout,
            TaskQueue = sticky ? Info.StickyTaskQueue : Info.TaskQueue,
            Sticky = sticky,
            Speculative = true,
        };
        Info.Turn = turn;
        _speculativeScheduled = scheduled;
        _speculativeStarted = null;
        _speculativeDispatch = new DispatchRecord
        {
            RealmId = Info.RealmId,
            FlowId = Info.FlowId,
            RunId = Info.RunId,
            TaskQueue = turn.TaskQueue,
            Sticky = turn.Sticky,
            NormalTaskQueue = Info.TaskQueue,
            Turn = new TurnDispatch { ScheduledEventId = turn.ScheduledEventId, Attempt = 1 },
        };
        // Lane'e teslim kaybolursa (Temporal: matching'e ekleme hatası) turn bu süre sonunda normal turn'e çevrilir.
        var scheduleToStart = sticky ? StickyScheduleToStart : SpeculativeScheduleToStart;
        _speculativeTimeouts.Add(new SpeculativeTimeout(turn.ScheduledEventId, 0, TimeoutType.ScheduleToStart, now + scheduleToStart));
    }

    /// <summary>Spekülatif turn başladı: Started olayı yazılmaz, sentezlenir (kimliği ayrılmış).</summary>
    private void StartSpeculative(TurnInfo turn, HistoryEvent started, DateTimeOffset now)
    {
        started.EventId = NextEventId + 1; // Scheduled'dan hemen sonra
        _speculativeStarted = started;
        turn.StartedEventId = started.EventId;
        _speculativeTimeouts.Add(new SpeculativeTimeout(turn.ScheduledEventId, turn.StartedEventId, TimeoutType.StartToClose,
            now + turn.StartToCloseTimeout.ToTimeSpan()));
    }

    /// <summary>
    /// Spekülatif turn'ü olaylarıyla normal turn'e çevirir (Temporal: convertSpeculativeWorkflowTaskToNormal). Başka bir
    /// olay yazılmadan ya da yazı yapılmadan önce çağrılır. <paramref name="withTasks"/>: turn sürecekse kalıcı işleri de
    /// eklenir (başlamadıysa dispatch kaydı, başladıysa StartToClose alarmı; sticky ise ScheduleToStart alarmı).
    /// </summary>
    private void Materialize(bool withTasks = true)
    {
        var turn = Info.Turn;
        if (turn is not { Speculative: true } || _speculativeScheduled is not { } scheduled || _materializing)
        {
            return;
        }
        _materializing = true;
        try
        {
            long reserved = scheduled.EventId;
            var started = _speculativeStarted;
            _speculativeScheduled = null;
            _speculativeStarted = null;
            _speculativeDispatch = null;
            turn.Speculative = false;
            if (started is null)
            {
                Append(scheduled);
            }
            else
            {
                Append(scheduled, started);
            }
            if (scheduled.EventId != reserved)
            {
                throw new InvalidOperationException($"Speculative turn reserved event {reserved} but was written as {scheduled.EventId}.");
            }
            if (!withTasks)
            {
                return;
            }
            var now = turn.ScheduledTime.ToDateTimeOffset();
            if (started is null)
            {
                // Lane'e doğrudan verilmiş olabilir; kayıp ihtimaline karşı kalıcı dispatch (ikinci kopya bayat çıkar).
                AddTurnDispatch(turn, now);
                if (turn.Sticky)
                {
                    AddAlarmTask(now + StickyScheduleToStart, NewAlarmRecord(r => r.TurnTimeout = new TurnTimeout
                    {
                        ScheduledEventId = turn.ScheduledEventId,
                        Attempt = turn.Attempt,
                        TimeoutType = (int)TimeoutType.ScheduleToStart,
                    }));
                }
            }
            else
            {
                AddAlarmTask(turn.StartedTime.ToDateTimeOffset() + turn.StartToCloseTimeout.ToTimeSpan(), NewAlarmRecord(r => r.TurnTimeout = new TurnTimeout
                {
                    ScheduledEventId = turn.ScheduledEventId,
                    StartedEventId = turn.StartedEventId,
                    Attempt = turn.Attempt,
                    TimeoutType = (int)TimeoutType.StartToClose,
                }));
            }
        }
        finally
        {
            _materializing = false;
        }
    }

    /// <summary>Atılabilecek spekülatif turn'ün taşıyabileceği en fazla olay (Temporal: discardSpeculativeWorkflowTaskMaximumEventsCount).</summary>
    public const int MaxDiscardedSpeculativeEvents = 10;

    /// <summary>
    /// Spekülatif turn komutsuz ve yalnızca ret mesajlarıyla (ya da mesajsız) döndü: turn atılır, hiçbir şey yazılmaz
    /// (Temporal: skipWorkflowTaskCompletedEvent). Önceki turn'ün Completed olayından sonra olay varsa (worker onları bu
    /// turn'le gördü) yalnızca worker aynı olayları yeniden alabiliyorsa ve olaylar az ise atılır. Atılmadıysa false.
    /// </summary>
    private bool TryDiscardSpeculative(TurnCompletion completion)
    {
        if (!HasSpeculativeTurn || completion.Commands.Count > 0 || !completion.Messages.All(m => m.Body.Is(Rejection.Descriptor)))
        {
            return false;
        }
        long shipped = NextEventId - (Info.LastCompletedTurnStartedId + 2); // önceki Completed'dan sonraki olaylar
        if (shipped > 0 && (!completion.DiscardSpeculativeWithEvents || shipped > MaxDiscardedSpeculativeEvents))
        {
            return false;
        }
        foreach (var message in completion.Messages)
        {
            ApplyMessage(message, completion, default);
        }
        Info.Turn = null;
        _speculativeScheduled = null;
        _speculativeStarted = null;
        _speculativeDispatch = null;
        SetSticky(completion.StickyQueue, completion.StickyScheduleToStart);
        _speculativeAfterCommit = completion.HasPendingUpdates; // kalan update'ler yeni bir spekülatif turn'le
        return true;
    }

    /// <summary>
    /// Spekülatif turn'ün bellekteki zaman aşımı (Temporal: speculative workflow task timeout queue): olayları ve
    /// WorkflowTaskTimedOut yazılır, turn normal kuyrukta yeniden zamanlanır. Turn artık spekülatif değilse bayat
    /// (normal turn'ün kalıcı alarmları geçerlidir).
    /// </summary>
    public FlowOpResult TimeOutSpeculativeTurn(SpeculativeTimeout timeout, DateTimeOffset now)
    {
        var turn = Info.Turn;
        if (!IsRunning || turn is not { Speculative: true } || turn.ScheduledEventId != timeout.ScheduledEventId
            || (timeout.Type == TimeoutType.ScheduleToStart ? turn.StartedEventId != 0 : turn.StartedEventId != timeout.StartedEventId))
        {
            return FlowOpResult.Stale;
        }
        Materialize(withTasks: false);
        var timedOut = NewEvent(EventType.WorkflowTaskTimedOut, now);
        timedOut.WorkflowTaskTimedOutEventAttributes = new WorkflowTaskTimedOutEventAttributes
        {
            ScheduledEventId = turn.ScheduledEventId,
            StartedEventId = turn.StartedEventId,
            TimeoutType = timeout.Type,
        };
        Append(timedOut);
        RescheduleAfterFailure(turn, now, countAttempt: timeout.Type != TimeoutType.ScheduleToStart);
        return FlowOpResult.Ok;
    }
}
