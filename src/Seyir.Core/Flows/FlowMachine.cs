using Google.Protobuf;
using Google.Protobuf.WellKnownTypes;
using Seyir.Core.Queues;
using Seyir.Protocol.Persistence;
using Temporalio.Api.Command.V1;
using Temporalio.Api.Common.V1;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.Failure.V1;
using Temporalio.Api.History.V1;
using Temporalio.Api.TaskQueue.V1;

namespace Seyir.Core.Flows;

/// <summary>Bir flow başlatma isteği (Temporal: StartWorkflowExecutionRequest'in motorun kullandığı kısmı).</summary>
public sealed record FlowStartRequest(
    RealmId Realm,
    string FlowId,
    string RequestId,
    string WorkflowType,
    string TaskQueue,
    Payloads? Input,
    TimeSpan? RunTimeout,
    TimeSpan TurnTimeout,
    string Identity);

/// <summary>Bir işlemin sonucu. Beklenen durumlar istisna değil sonuçtur.</summary>
public enum FlowOpResult : byte
{
    Ok = 1,

    /// <summary>İstek, durumun güncel hâline uymuyor (eski bir turn, bitmiş bir step, yanlış attempt). Yok sayılır.</summary>
    Stale = 2,

    /// <summary>Flow kapanmış.</summary>
    Closed = 3,

    /// <summary>İstek geçersiz (ör. aynı activity ID ikinci kez).</summary>
    Invalid = 4,
}

/// <summary>Bir yazıyla kuyruğa girecek iş. Task ID'si yazı sırasında cell'den alınır.</summary>
public readonly record struct PendingTask(CellQueueKind Kind, DateTimeOffset FireAt, IMessage Record);

/// <summary>
/// Son kayıttan bu yana birikmiş değişiklikler. Motor bunu tek bir journal yazısına ve tek bir flow yazısına çevirir.
/// <see cref="Events"/> ID'leri verilmiş, journal'a gidecek olaylardır; <see cref="InboxAppend"/> turn çalışırken
/// gelen ve ID'siz bekleyen olaylardır.
/// </summary>
public sealed record FlowChanges(
    IReadOnlyList<HistoryEvent> Events,
    IReadOnlyList<HistoryEvent> InboxAppend,
    bool ClearInbox,
    IReadOnlyCollection<long> UpsertSteps,
    IReadOnlyCollection<long> DeleteSteps,
    IReadOnlyCollection<string> UpsertAlarms,
    IReadOnlyCollection<string> DeleteAlarms,
    IReadOnlyList<PendingTask> Tasks)
{
    public bool IsEmpty => Events.Count == 0 && InboxAppend.Count == 0 && !ClearInbox && UpsertSteps.Count == 0 && DeleteSteps.Count == 0
        && UpsertAlarms.Count == 0 && DeleteAlarms.Count == 0 && Tasks.Count == 0;
}

/// <summary>
/// Bir flow çalıştırmasının saf durum makinesi (Temporal: mutable state + task generator + command handler'ın Faz 1 kısmı).
/// I/O yapmaz, saat dışarıdan verilir; aynı girdiler aynı olayları üretir. Tek yazar tarafından kullanılır.
///
/// Olay kuralları:
/// - Turn (workflow task) çalışırken gelen olaylar (signal, step sonucu, timer) journal'a değil gelen kutusuna gider;
///   turn tamamlanınca komut olaylarından sonra sırayla journal'a eklenir (Temporal: buffered events).
/// - Step başladığında olay yazılmaz; ActivityTaskStarted, sonuç olayıyla birlikte yazılır (Temporal'ın retry'lı
///   activity davranışı). Böylece gelen kutusundaki olayların ID'leri flush sırasında tutarlı verilir.
/// </summary>
public sealed class FlowMachine
{
    private readonly Dictionary<long, StepInfo> _steps;
    private readonly Dictionary<string, AlarmInfo> _alarms;
    private readonly List<HistoryEvent> _inbox;

    private readonly List<HistoryEvent> _newEvents = [];
    private readonly List<HistoryEvent> _newInbox = [];
    private readonly HashSet<long> _upsertSteps = [];
    private readonly HashSet<long> _deleteSteps = [];
    private readonly HashSet<string> _upsertAlarms = [];
    private readonly HashSet<string> _deleteAlarms = [];
    private readonly List<PendingTask> _tasks = [];
    private bool _clearInbox;

    private FlowMachine(FlowInfo info, long nextEventId, Dictionary<long, StepInfo> steps, Dictionary<string, AlarmInfo> alarms, List<HistoryEvent> inbox)
    {
        Info = info;
        NextEventId = nextEventId;
        _steps = steps;
        _alarms = alarms;
        _inbox = inbox;
    }

    public FlowInfo Info { get; }
    public long NextEventId { get; private set; }
    public IReadOnlyDictionary<long, StepInfo> Steps => _steps;
    public IReadOnlyDictionary<string, AlarmInfo> Alarms => _alarms;
    public IReadOnlyList<HistoryEvent> Inbox => _inbox;

    public bool IsRunning => Info.Status == (int)WorkflowExecutionStatus.Running;
    private bool TurnInFlight => Info.Turn is { StartedEventId: > 0 };
    private bool TurnPending => Info.Turn is not null;

    // ------------------------------------------------------------------ oluşturma

    /// <summary>Yeni bir çalıştırma: WorkflowExecutionStarted + ilk turn.</summary>
    public static FlowMachine Start(FlowStartRequest request, Guid runId, Guid journalTreeId, DateTimeOffset now)
    {
        ArgumentNullException.ThrowIfNull(request);
        var info = new FlowInfo
        {
            RealmId = request.Realm.ToString(),
            FlowId = request.FlowId,
            RunId = runId.ToString(),
            WorkflowType = request.WorkflowType,
            TaskQueue = request.TaskQueue,
            TurnTimeout = Duration.FromTimeSpan(request.TurnTimeout),
            StartTime = Timestamp.FromDateTimeOffset(now),
            Status = (int)WorkflowExecutionStatus.Running,
            CreateRequestId = request.RequestId,
            JournalTreeId = ByteString.CopyFrom(journalTreeId.ToByteArray()),
            JournalBranchId = ByteString.CopyFrom(journalTreeId.ToByteArray()),
        };
        if (request.RunTimeout is { } runTimeout)
        {
            info.RunTimeout = Duration.FromTimeSpan(runTimeout);
        }

        var machine = new FlowMachine(info, nextEventId: 1, [], [], []);
        var started = machine.NewEvent(EventType.WorkflowExecutionStarted, now);
        started.WorkflowExecutionStartedEventAttributes = new WorkflowExecutionStartedEventAttributes
        {
            WorkflowType = new WorkflowType { Name = request.WorkflowType },
            TaskQueue = new TaskQueue { Name = request.TaskQueue, Kind = TaskQueueKind.Normal },
            Input = request.Input,
            WorkflowRunTimeout = info.RunTimeout,
            WorkflowTaskTimeout = info.TurnTimeout,
            OriginalExecutionRunId = info.RunId,
            FirstExecutionRunId = info.RunId,
            Identity = request.Identity,
            Attempt = 1,
            WorkflowId = request.FlowId,
        };
        machine.Append(started);
        if (request.RunTimeout is { } timeout)
        {
            machine.AddAlarmTask(now + timeout, machine.NewAlarmRecord(r => r.RunTimeout = new RunTimeout()));
        }
        machine.ScheduleTurn(now, attempt: 1);
        machine.UpdateWaitReasons(now);
        return machine;
    }

    /// <summary>Kayıttan yükler (codec tarafından çözülmüş parçalarla).</summary>
    public static FlowMachine Load(FlowInfo info, long nextEventId, IEnumerable<StepInfo> steps, IEnumerable<AlarmInfo> alarms, IEnumerable<HistoryEvent> inbox)
    {
        ArgumentNullException.ThrowIfNull(info);
        return new FlowMachine(info, nextEventId,
            steps.ToDictionary(s => s.ScheduledEventId),
            alarms.ToDictionary(a => a.TimerId),
            inbox.ToList());
    }

    // ------------------------------------------------------------------ turn (workflow task)

    /// <summary>Matching turn'ü bir runner'a verdi. Aynı request ID ile tekrar gelirse idempotenttir.</summary>
    public FlowOpResult RecordTurnStarted(long scheduledEventId, string requestId, string identity, DateTimeOffset now)
    {
        if (!IsRunning)
        {
            return FlowOpResult.Closed;
        }
        var turn = Info.Turn;
        if (turn is null || turn.ScheduledEventId != scheduledEventId)
        {
            return FlowOpResult.Stale;
        }
        if (turn.StartedEventId > 0)
        {
            return turn.RequestId == requestId ? FlowOpResult.Ok : FlowOpResult.Stale;
        }

        var started = NewEvent(EventType.WorkflowTaskStarted, now);
        started.WorkflowTaskStartedEventAttributes = new WorkflowTaskStartedEventAttributes
        {
            ScheduledEventId = scheduledEventId,
            Identity = identity,
            RequestId = requestId,
        };
        Append(started);
        turn.StartedEventId = started.EventId;
        turn.RequestId = requestId;
        turn.StartedTime = Timestamp.FromDateTimeOffset(now);
        AddAlarmTask(now + turn.StartToCloseTimeout.ToTimeSpan(), NewAlarmRecord(r => r.TurnTimeout = new TurnTimeout
        {
            ScheduledEventId = turn.ScheduledEventId,
            StartedEventId = turn.StartedEventId,
            Attempt = turn.Attempt,
            TimeoutType = (int)TimeoutType.StartToClose,
        }));
        UpdateWaitReasons(now);
        return FlowOpResult.Ok;
    }

    /// <summary>
    /// Runner turn'ü tamamladı ve direktifler (komutlar) gönderdi. Komutlar sırayla uygulanır; ardından gelen kutusu
    /// journal'a boşaltılır ve gerekiyorsa yeni bir turn zamanlanır.
    /// </summary>
    public FlowOpResult CompleteTurn(long startedEventId, IReadOnlyList<Command> commands, string identity, DateTimeOffset now)
    {
        ArgumentNullException.ThrowIfNull(commands);
        if (!IsRunning)
        {
            return FlowOpResult.Closed;
        }
        var turn = Info.Turn;
        if (turn is null || turn.StartedEventId != startedEventId || startedEventId == 0)
        {
            return FlowOpResult.Stale;
        }

        // Gelen kutusunda işlenmemiş olay varken flow kapatılamaz: runner önce o olayları görmeli (Temporal: UnhandledCommand).
        bool closes = commands.Any(c => c.CommandType is CommandType.CompleteWorkflowExecution or CommandType.FailWorkflowExecution);
        if (closes && (_inbox.Count > 0 || _newInbox.Count > 0))
        {
            FailTurn(turn, WorkflowTaskFailedCause.UnhandledCommand, "Flow has unhandled events; it cannot close yet.", identity, now);
            return FlowOpResult.Ok;
        }

        if (ValidateCommands(commands) is { } error)
        {
            FailTurn(turn, error.Cause, error.Message, identity, now);
            return FlowOpResult.Ok;
        }

        var completed = NewEvent(EventType.WorkflowTaskCompleted, now);
        completed.WorkflowTaskCompletedEventAttributes = new WorkflowTaskCompletedEventAttributes
        {
            ScheduledEventId = turn.ScheduledEventId,
            StartedEventId = turn.StartedEventId,
            Identity = identity,
        };
        Append(completed);
        Info.LastCompletedTurnStartedId = turn.StartedEventId;
        Info.Turn = null;

        foreach (var command in commands)
        {
            ApplyCommand(command, completed.EventId, now);
            if (!IsRunning)
            {
                break; // kapatma komutundan sonrakiler uygulanmaz
            }
        }

        bool hadBuffered = FlushInbox();
        if (IsRunning && hadBuffered)
        {
            ScheduleTurn(now, attempt: 1);
        }
        UpdateWaitReasons(now);
        return FlowOpResult.Ok;
    }

    /// <summary>Runner turn'ü başarısız bildirdi (ör. determinizm hatası). Yeni bir deneme zamanlanır.</summary>
    public FlowOpResult FailTurnByRunner(long startedEventId, WorkflowTaskFailedCause cause, Failure? failure, string identity, DateTimeOffset now)
    {
        if (!IsRunning)
        {
            return FlowOpResult.Closed;
        }
        var turn = Info.Turn;
        if (turn is null || turn.StartedEventId != startedEventId || startedEventId == 0)
        {
            return FlowOpResult.Stale;
        }
        FailTurn(turn, cause, failure?.Message ?? "Workflow task failed.", identity, now, failure);
        return FlowOpResult.Ok;
    }

    // ------------------------------------------------------------------ step (activity)

    /// <summary>Matching step'i bir runner'a verdi. Olay yazılmaz; ActivityTaskStarted sonuçla birlikte yazılır.</summary>
    public FlowOpResult RecordStepStarted(long scheduledEventId, string requestId, string identity, DateTimeOffset now)
    {
        if (!IsRunning)
        {
            return FlowOpResult.Closed;
        }
        if (!_steps.TryGetValue(scheduledEventId, out var step))
        {
            return FlowOpResult.Stale;
        }
        if (step.StartedTime is not null)
        {
            return step.RequestId == requestId ? FlowOpResult.Ok : FlowOpResult.Stale;
        }

        step.StartedTime = Timestamp.FromDateTimeOffset(now);
        step.RequestId = requestId;
        step.Identity = identity;
        _upsertSteps.Add(scheduledEventId);
        if (step.Scheduled.StartToCloseTimeout is { } startToClose)
        {
            AddAlarmTask(now + startToClose.ToTimeSpan(), NewAlarmRecord(r => r.StepTimeout = new StepTimeout
            {
                ScheduledEventId = scheduledEventId,
                Attempt = step.Attempt,
                TimeoutType = (int)TimeoutType.StartToClose,
            }));
        }
        UpdateWaitReasons(now);
        return FlowOpResult.Ok;
    }

    public FlowOpResult CompleteStep(long scheduledEventId, Payloads? result, string identity, DateTimeOffset now)
    {
        if (!TryGetStartedStep(scheduledEventId, out var step, out var rejection))
        {
            return rejection;
        }
        var completed = NewEvent(EventType.ActivityTaskCompleted, now);
        completed.ActivityTaskCompletedEventAttributes = new ActivityTaskCompletedEventAttributes
        {
            Result = result,
            ScheduledEventId = scheduledEventId,
            Identity = identity,
        };
        FinishStep(step, completed, now);
        return FlowOpResult.Ok;
    }

    /// <summary>Faz 1: retry politikası uygulanmaz, hata doğrudan journal'a yazılır (retry'lar Faz 3).</summary>
    public FlowOpResult FailStep(long scheduledEventId, Failure failure, string identity, DateTimeOffset now)
    {
        if (!TryGetStartedStep(scheduledEventId, out var step, out var rejection))
        {
            return rejection;
        }
        var failed = NewEvent(EventType.ActivityTaskFailed, now);
        failed.ActivityTaskFailedEventAttributes = new ActivityTaskFailedEventAttributes
        {
            Failure = failure,
            ScheduledEventId = scheduledEventId,
            Identity = identity,
            RetryState = RetryState.RetryPolicyNotSet,
        };
        FinishStep(step, failed, now);
        return FlowOpResult.Ok;
    }

    // ------------------------------------------------------------------ dış olaylar ve alarmlar

    /// <summary>Signal: turn çalışıyorsa gelen kutusuna, değilse journal'a; gerekiyorsa turn zamanlanır.</summary>
    public FlowOpResult Signal(string signalName, Payloads? input, Header? header, string identity, string requestId, DateTimeOffset now)
    {
        if (!IsRunning)
        {
            return FlowOpResult.Closed;
        }
        var signaled = NewEvent(EventType.WorkflowExecutionSignaled, now);
        signaled.WorkflowExecutionSignaledEventAttributes = new WorkflowExecutionSignaledEventAttributes
        {
            SignalName = signalName,
            Input = input,
            Header = header,
            Identity = identity,
            RequestId = requestId,
        };
        AddExternal(now, signaled);
        return FlowOpResult.Ok;
    }

    /// <summary>Alarm kuyruğundan gelen kayıt. Eski (artık geçerli olmayan) kayıtlar <see cref="FlowOpResult.Stale"/> döner.</summary>
    public FlowOpResult FireAlarm(AlarmRecord record, DateTimeOffset now)
    {
        ArgumentNullException.ThrowIfNull(record);
        if (!IsRunning)
        {
            return FlowOpResult.Closed;
        }
        return record.WorkCase switch
        {
            AlarmRecord.WorkOneofCase.Timer => FireUserTimer(record.Timer, now),
            AlarmRecord.WorkOneofCase.TurnTimeout => TimeOutTurn(record.TurnTimeout, now),
            AlarmRecord.WorkOneofCase.StepTimeout => TimeOutStep(record.StepTimeout, now),
            AlarmRecord.WorkOneofCase.RunTimeout => TimeOutRun(now),
            _ => FlowOpResult.Stale,
        };
    }

    // ------------------------------------------------------------------ değişiklikleri alma

    /// <summary>Birikmiş değişiklikleri verir ve sıfırlar. Motor bunları tek bir yazıya çevirir.</summary>
    public FlowChanges TakeChanges()
    {
        var changes = new FlowChanges(
            [.. _newEvents], [.. _newInbox], _clearInbox,
            [.. _upsertSteps], [.. _deleteSteps], [.. _upsertAlarms], [.. _deleteAlarms], [.. _tasks]);
        _newEvents.Clear();
        _newInbox.Clear();
        _clearInbox = false;
        _upsertSteps.Clear();
        _deleteSteps.Clear();
        _upsertAlarms.Clear();
        _deleteAlarms.Clear();
        _tasks.Clear();
        return changes;
    }

    // ------------------------------------------------------------------ iç işler

    private FlowOpResult FireUserTimer(UserTimer timer, DateTimeOffset now)
    {
        if (!_alarms.TryGetValue(timer.TimerId, out var alarm) || alarm.StartedEventId != timer.StartedEventId)
        {
            return FlowOpResult.Stale; // iptal edilmiş ya da aynı ID ile yeniden kurulmuş
        }
        _alarms.Remove(timer.TimerId);
        _deleteAlarms.Add(timer.TimerId);
        _upsertAlarms.Remove(timer.TimerId);

        var fired = NewEvent(EventType.TimerFired, now);
        fired.TimerFiredEventAttributes = new TimerFiredEventAttributes { TimerId = timer.TimerId, StartedEventId = timer.StartedEventId };
        AddExternal(now, fired);
        return FlowOpResult.Ok;
    }

    private FlowOpResult TimeOutTurn(TurnTimeout timeout, DateTimeOffset now)
    {
        var turn = Info.Turn;
        if (turn is null || turn.ScheduledEventId != timeout.ScheduledEventId || turn.StartedEventId != timeout.StartedEventId || turn.StartedEventId == 0)
        {
            return FlowOpResult.Stale;
        }
        var timedOut = NewEvent(EventType.WorkflowTaskTimedOut, now);
        timedOut.WorkflowTaskTimedOutEventAttributes = new WorkflowTaskTimedOutEventAttributes
        {
            ScheduledEventId = turn.ScheduledEventId,
            StartedEventId = turn.StartedEventId,
            TimeoutType = (TimeoutType)timeout.TimeoutType,
        };
        Append(timedOut);
        int attempt = turn.Attempt + 1;
        Info.Turn = null;
        FlushInbox();
        ScheduleTurn(now, attempt);
        UpdateWaitReasons(now);
        return FlowOpResult.Ok;
    }

    private FlowOpResult TimeOutStep(StepTimeout timeout, DateTimeOffset now)
    {
        if (!_steps.TryGetValue(timeout.ScheduledEventId, out var step) || step.Attempt != timeout.Attempt)
        {
            return FlowOpResult.Stale;
        }
        var type = (TimeoutType)timeout.TimeoutType;
        bool started = step.StartedTime is not null;
        if ((type == TimeoutType.ScheduleToStart && started) || (type == TimeoutType.StartToClose && !started))
        {
            return FlowOpResult.Stale;
        }

        var timedOut = NewEvent(EventType.ActivityTaskTimedOut, now);
        timedOut.ActivityTaskTimedOutEventAttributes = new ActivityTaskTimedOutEventAttributes
        {
            Failure = new Failure
            {
                Message = $"activity {type} timeout",
                TimeoutFailureInfo = new TimeoutFailureInfo { TimeoutType = type },
            },
            ScheduledEventId = step.ScheduledEventId,
            RetryState = RetryState.Timeout,
        };
        FinishStep(step, timedOut, now);
        return FlowOpResult.Ok;
    }

    private FlowOpResult TimeOutRun(DateTimeOffset now)
    {
        var timedOut = NewEvent(EventType.WorkflowExecutionTimedOut, now);
        timedOut.WorkflowExecutionTimedOutEventAttributes = new WorkflowExecutionTimedOutEventAttributes { RetryState = RetryState.Timeout };
        Append(timedOut);
        Close(WorkflowExecutionStatus.TimedOut, now);
        return FlowOpResult.Ok;
    }

    private bool TryGetStartedStep(long scheduledEventId, out StepInfo step, out FlowOpResult rejection)
    {
        rejection = FlowOpResult.Ok;
        step = null!;
        if (!IsRunning)
        {
            rejection = FlowOpResult.Closed;
            return false;
        }
        if (!_steps.TryGetValue(scheduledEventId, out var found) || found.StartedTime is null)
        {
            rejection = FlowOpResult.Stale;
            return false;
        }
        step = found;
        return true;
    }

    /// <summary>Step'i bitirir: (başladıysa) ActivityTaskStarted + sonuç olayı birlikte, journal'a ya da gelen kutusuna.</summary>
    private void FinishStep(StepInfo step, HistoryEvent outcome, DateTimeOffset now)
    {
        _steps.Remove(step.ScheduledEventId);
        _upsertSteps.Remove(step.ScheduledEventId);
        _deleteSteps.Add(step.ScheduledEventId);

        if (step.StartedTime is not null)
        {
            var started = NewEvent(EventType.ActivityTaskStarted, step.StartedTime.ToDateTimeOffset());
            started.ActivityTaskStartedEventAttributes = new ActivityTaskStartedEventAttributes
            {
                ScheduledEventId = step.ScheduledEventId,
                Identity = step.Identity,
                RequestId = step.RequestId,
                Attempt = step.Attempt,
            };
            AddExternal(now, started, outcome);
        }
        else
        {
            AddExternal(now, outcome);
        }
    }

    /// <summary>Dış kaynaklı olaylar: turn çalışıyorsa gelen kutusuna; değilse journal'a ve gerekiyorsa turn zamanlanır.</summary>
    private void AddExternal(DateTimeOffset now, params HistoryEvent[] events)
    {
        if (TurnInFlight)
        {
            _newInbox.AddRange(events);
        }
        else
        {
            Append(events);
            if (!TurnPending)
            {
                ScheduleTurn(now, attempt: 1);
            }
        }
        UpdateWaitReasons(now);
    }

    /// <summary>Gelen kutusunu (kayıtlı + bu işlemde eklenen) journal'a boşaltır. Boşaltılacak bir şey varsa true.</summary>
    private bool FlushInbox()
    {
        if (_inbox.Count == 0 && _newInbox.Count == 0)
        {
            return false;
        }
        if (_inbox.Count > 0)
        {
            _clearInbox = true;
        }
        var buffered = _inbox.Concat(_newInbox).ToArray();
        _inbox.Clear();
        _newInbox.Clear();
        Append(buffered);
        return true;
    }

    /// <summary>
    /// Olaylara sıradaki ID'leri verir ve journal listesine ekler. Step sonuç olaylarının StartedEventId'si, aynı
    /// grupta hemen önlerindeki ActivityTaskStarted olayının ID'siyle doldurulur.
    /// </summary>
    private void Append(params HistoryEvent[] events)
    {
        var startedByScheduled = new Dictionary<long, long>();
        foreach (var e in events)
        {
            e.EventId = NextEventId++;
            switch (e.AttributesCase)
            {
                case HistoryEvent.AttributesOneofCase.ActivityTaskStartedEventAttributes:
                    startedByScheduled[e.ActivityTaskStartedEventAttributes.ScheduledEventId] = e.EventId;
                    break;
                case HistoryEvent.AttributesOneofCase.ActivityTaskCompletedEventAttributes:
                    e.ActivityTaskCompletedEventAttributes.StartedEventId =
                        startedByScheduled.GetValueOrDefault(e.ActivityTaskCompletedEventAttributes.ScheduledEventId);
                    break;
                case HistoryEvent.AttributesOneofCase.ActivityTaskFailedEventAttributes:
                    e.ActivityTaskFailedEventAttributes.StartedEventId =
                        startedByScheduled.GetValueOrDefault(e.ActivityTaskFailedEventAttributes.ScheduledEventId);
                    break;
                case HistoryEvent.AttributesOneofCase.ActivityTaskTimedOutEventAttributes:
                    e.ActivityTaskTimedOutEventAttributes.StartedEventId =
                        startedByScheduled.GetValueOrDefault(e.ActivityTaskTimedOutEventAttributes.ScheduledEventId);
                    break;
            }
            _newEvents.Add(e);
        }
    }

    private void ScheduleTurn(DateTimeOffset now, int attempt)
    {
        var scheduled = NewEvent(EventType.WorkflowTaskScheduled, now);
        scheduled.WorkflowTaskScheduledEventAttributes = new WorkflowTaskScheduledEventAttributes
        {
            TaskQueue = new TaskQueue { Name = Info.TaskQueue, Kind = TaskQueueKind.Normal },
            StartToCloseTimeout = Info.TurnTimeout,
            Attempt = attempt,
        };
        Append(scheduled);
        Info.Turn = new TurnInfo
        {
            ScheduledEventId = scheduled.EventId,
            Attempt = attempt,
            ScheduledTime = Timestamp.FromDateTimeOffset(now),
            StartToCloseTimeout = Info.TurnTimeout,
            TaskQueue = Info.TaskQueue,
        };
        AddDispatchTask(now, new DispatchRecord
        {
            RealmId = Info.RealmId,
            FlowId = Info.FlowId,
            RunId = Info.RunId,
            TaskQueue = Info.TaskQueue,
            Turn = new TurnDispatch { ScheduledEventId = scheduled.EventId, Attempt = attempt },
        });
    }

    private void FailTurn(TurnInfo turn, WorkflowTaskFailedCause cause, string message, string identity, DateTimeOffset now, Failure? failure = null)
    {
        var failed = NewEvent(EventType.WorkflowTaskFailed, now);
        failed.WorkflowTaskFailedEventAttributes = new WorkflowTaskFailedEventAttributes
        {
            ScheduledEventId = turn.ScheduledEventId,
            StartedEventId = turn.StartedEventId,
            Cause = cause,
            Failure = failure ?? new Failure { Message = message },
            Identity = identity,
        };
        Append(failed);
        int attempt = turn.Attempt + 1;
        Info.Turn = null;
        FlushInbox();
        ScheduleTurn(now, attempt);
        UpdateWaitReasons(now);
    }

    /// <summary>
    /// Komutları sırayla doğrular: aynı turn içindeki önceki komutların etkisi de hesaba katılır (ör. aynı turn'de kurulan
    /// bir timer'ın iptali geçerlidir, aynı activity ID'sinin iki kez zamanlanması geçersizdir).
    /// </summary>
    private (WorkflowTaskFailedCause Cause, string Message)? ValidateCommands(IReadOnlyList<Command> commands)
    {
        var activities = new HashSet<string>(_steps.Values.Select(s => s.ActivityId), StringComparer.Ordinal);
        var timers = new HashSet<string>(_alarms.Keys, StringComparer.Ordinal);
        foreach (var command in commands)
        {
            if (ValidateCommand(command, activities, timers) is { } error)
            {
                return error;
            }
        }
        return null;
    }

    private static (WorkflowTaskFailedCause Cause, string Message)? ValidateCommand(Command command, HashSet<string> activities, HashSet<string> timers)
    {
        switch (command.CommandType)
        {
            case CommandType.ScheduleActivityTask:
                var a = command.ScheduleActivityTaskCommandAttributes;
                if (a is null || string.IsNullOrEmpty(a.ActivityId) || a.ActivityType is null || string.IsNullOrEmpty(a.ActivityType.Name))
                {
                    return (WorkflowTaskFailedCause.BadScheduleActivityAttributes, "ActivityId and ActivityType are required.");
                }
                if (a.StartToCloseTimeout is null && a.ScheduleToCloseTimeout is null)
                {
                    return (WorkflowTaskFailedCause.BadScheduleActivityAttributes, "StartToClose or ScheduleToClose timeout is required.");
                }
                return activities.Add(a.ActivityId)
                    ? null
                    : (WorkflowTaskFailedCause.BadScheduleActivityAttributes, $"Activity '{a.ActivityId}' is already pending.");
            case CommandType.StartTimer:
                var t = command.StartTimerCommandAttributes;
                if (t is null || string.IsNullOrEmpty(t.TimerId) || t.StartToFireTimeout is null || t.StartToFireTimeout.ToTimeSpan() <= TimeSpan.Zero)
                {
                    return (WorkflowTaskFailedCause.BadStartTimerAttributes, "TimerId and a positive StartToFireTimeout are required.");
                }
                return timers.Add(t.TimerId)
                    ? null
                    : (WorkflowTaskFailedCause.StartTimerDuplicateId, $"Timer '{t.TimerId}' is already pending.");
            case CommandType.CancelTimer:
                var c = command.CancelTimerCommandAttributes;
                return c is not null && timers.Remove(c.TimerId)
                    ? null
                    : (WorkflowTaskFailedCause.BadCancelTimerAttributes, "Unknown timer.");
            case CommandType.CompleteWorkflowExecution:
            case CommandType.FailWorkflowExecution:
                return null;
            default:
                // Faz 1 kapsamı dışındaki komutlar: turn başarısız sayılır, runner yeniden dener (Faz 3'te eklenecek).
                return (WorkflowTaskFailedCause.UnhandledCommand, $"Command {command.CommandType} is not supported yet.");
        }
    }

    private void ApplyCommand(Command command, long completedEventId, DateTimeOffset now)
    {
        switch (command.CommandType)
        {
            case CommandType.ScheduleActivityTask:
                ScheduleStep(command.ScheduleActivityTaskCommandAttributes, completedEventId, now);
                break;
            case CommandType.StartTimer:
                StartTimer(command.StartTimerCommandAttributes, completedEventId, now);
                break;
            case CommandType.CancelTimer:
                CancelTimer(command.CancelTimerCommandAttributes.TimerId, completedEventId, now);
                break;
            case CommandType.CompleteWorkflowExecution:
                var done = NewEvent(EventType.WorkflowExecutionCompleted, now);
                done.WorkflowExecutionCompletedEventAttributes = new WorkflowExecutionCompletedEventAttributes
                {
                    Result = command.CompleteWorkflowExecutionCommandAttributes?.Result,
                    WorkflowTaskCompletedEventId = completedEventId,
                };
                Append(done);
                Close(WorkflowExecutionStatus.Completed, now);
                break;
            case CommandType.FailWorkflowExecution:
                var failed = NewEvent(EventType.WorkflowExecutionFailed, now);
                failed.WorkflowExecutionFailedEventAttributes = new WorkflowExecutionFailedEventAttributes
                {
                    Failure = command.FailWorkflowExecutionCommandAttributes?.Failure,
                    RetryState = RetryState.RetryPolicyNotSet,
                    WorkflowTaskCompletedEventId = completedEventId,
                };
                Append(failed);
                Close(WorkflowExecutionStatus.Failed, now);
                break;
        }
    }

    private void ScheduleStep(ScheduleActivityTaskCommandAttributes a, long completedEventId, DateTimeOffset now)
    {
        string taskQueue = string.IsNullOrEmpty(a.TaskQueue?.Name) ? Info.TaskQueue : a.TaskQueue.Name;
        var attrs = new ActivityTaskScheduledEventAttributes
        {
            ActivityId = a.ActivityId,
            ActivityType = a.ActivityType,
            TaskQueue = new TaskQueue { Name = taskQueue, Kind = TaskQueueKind.Normal },
            Header = a.Header,
            Input = a.Input,
            ScheduleToCloseTimeout = a.ScheduleToCloseTimeout,
            ScheduleToStartTimeout = a.ScheduleToStartTimeout,
            StartToCloseTimeout = a.StartToCloseTimeout,
            HeartbeatTimeout = a.HeartbeatTimeout,
            WorkflowTaskCompletedEventId = completedEventId,
            RetryPolicy = a.RetryPolicy,
            Priority = a.Priority,
        };
        var scheduled = NewEvent(EventType.ActivityTaskScheduled, now);
        scheduled.ActivityTaskScheduledEventAttributes = attrs;
        Append(scheduled);

        var step = new StepInfo
        {
            ScheduledEventId = scheduled.EventId,
            ActivityId = a.ActivityId,
            ScheduledTime = Timestamp.FromDateTimeOffset(now),
            Attempt = 1,
            Scheduled = attrs,
        };
        _steps[step.ScheduledEventId] = step;
        _upsertSteps.Add(step.ScheduledEventId);

        AddDispatchTask(now, new DispatchRecord
        {
            RealmId = Info.RealmId,
            FlowId = Info.FlowId,
            RunId = Info.RunId,
            TaskQueue = taskQueue,
            Step = new StepDispatch { ScheduledEventId = step.ScheduledEventId },
        });
        if (a.ScheduleToStartTimeout is { } toStart && toStart.ToTimeSpan() > TimeSpan.Zero)
        {
            AddStepTimeout(step, TimeoutType.ScheduleToStart, now + toStart.ToTimeSpan());
        }
        if (a.ScheduleToCloseTimeout is { } toClose && toClose.ToTimeSpan() > TimeSpan.Zero)
        {
            AddStepTimeout(step, TimeoutType.ScheduleToClose, now + toClose.ToTimeSpan());
        }
    }

    private void AddStepTimeout(StepInfo step, TimeoutType type, DateTimeOffset at) =>
        AddAlarmTask(at, NewAlarmRecord(r => r.StepTimeout = new StepTimeout
        {
            ScheduledEventId = step.ScheduledEventId,
            Attempt = step.Attempt,
            TimeoutType = (int)type,
        }));

    private void StartTimer(StartTimerCommandAttributes t, long completedEventId, DateTimeOffset now)
    {
        var started = NewEvent(EventType.TimerStarted, now);
        started.TimerStartedEventAttributes = new TimerStartedEventAttributes
        {
            TimerId = t.TimerId,
            StartToFireTimeout = t.StartToFireTimeout,
            WorkflowTaskCompletedEventId = completedEventId,
        };
        Append(started);
        var fireAt = now + t.StartToFireTimeout.ToTimeSpan();
        _alarms[t.TimerId] = new AlarmInfo { TimerId = t.TimerId, StartedEventId = started.EventId, FireTime = Timestamp.FromDateTimeOffset(fireAt) };
        _upsertAlarms.Add(t.TimerId);
        _deleteAlarms.Remove(t.TimerId);
        AddAlarmTask(fireAt, NewAlarmRecord(r => r.Timer = new UserTimer { TimerId = t.TimerId, StartedEventId = started.EventId }));
    }

    private void CancelTimer(string timerId, long completedEventId, DateTimeOffset now)
    {
        var alarm = _alarms[timerId];
        _alarms.Remove(timerId);
        _upsertAlarms.Remove(timerId);
        _deleteAlarms.Add(timerId);
        var canceled = NewEvent(EventType.TimerCanceled, now);
        canceled.TimerCanceledEventAttributes = new TimerCanceledEventAttributes
        {
            TimerId = timerId,
            StartedEventId = alarm.StartedEventId,
            WorkflowTaskCompletedEventId = completedEventId,
        };
        Append(canceled);
        // Kuyruktaki alarm kaydı kalır; ateşlendiğinde StartedEventId tutmayacağı için yok sayılır.
    }

    private void Close(WorkflowExecutionStatus status, DateTimeOffset now)
    {
        Info.Status = (int)status;
        Info.CloseTime = Timestamp.FromDateTimeOffset(now);
        Info.Turn = null;
        UpdateWaitReasons(now);
    }

    private void UpdateWaitReasons(DateTimeOffset now)
    {
        var reasons = WaitReason.None;
        if (IsRunning)
        {
            if (Info.Turn is { StartedEventId: 0 })
            {
                reasons |= WaitReason.WorkflowTaskInLane;
            }
            if (_steps.Values.Any(s => s.StartedTime is null))
            {
                reasons |= WaitReason.ActivityInLane;
            }
            if (_alarms.Count > 0)
            {
                reasons |= WaitReason.Timer;
            }
        }
        if ((int)reasons != Info.WaitReasons)
        {
            Info.WaitReasons = (int)reasons;
            Info.WaitingSince = reasons == WaitReason.None ? null : Timestamp.FromDateTimeOffset(now);
        }
    }

    private HistoryEvent NewEvent(EventType type, DateTimeOffset at) => new()
    {
        EventType = type,
        EventTime = Timestamp.FromDateTimeOffset(at),
        Version = Info.LastWriteVersion,
    };

    private AlarmRecord NewAlarmRecord(Action<AlarmRecord> fill)
    {
        var record = new AlarmRecord { RealmId = Info.RealmId, FlowId = Info.FlowId, RunId = Info.RunId };
        fill(record);
        return record;
    }

    private void AddDispatchTask(DateTimeOffset now, DispatchRecord record) => _tasks.Add(new PendingTask(CellQueueKind.Dispatch, now, record));

    private void AddAlarmTask(DateTimeOffset fireAt, AlarmRecord record) => _tasks.Add(new PendingTask(CellQueueKind.Alarm, fireAt, record));
}
