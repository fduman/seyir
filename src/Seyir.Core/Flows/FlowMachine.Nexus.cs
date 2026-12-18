using System.Security.Cryptography;
using System.Text;
using Google.Protobuf.WellKnownTypes;
using Seyir.Core.Nexus;
using Seyir.Core.Queues;
using Seyir.Protocol.Node;
using Seyir.Protocol.Persistence;
using Temporalio.Api.Command.V1;
using Temporalio.Api.Common.V1;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.Failure.V1;
using Temporalio.Api.History.V1;

namespace Seyir.Core.Flows;

/// <summary>
/// Workflow'un başlattığı Nexus işlemleri (Temporal: nexusoperations Operation). Nexus, bir workflow'un başka bir
/// namespace'teki bir servisi adıyla (endpoint, servis, işlem) çağırmasıdır. İşlem zamanlama olayıyla doğar, çağrısı giden
/// kuyruktan (<see cref="OutboundProcessor"/>) yapılır ve sonucu bir olayla workflow'a döner. Kayıt
/// (<see cref="NexusOperationInfo"/>) yalnızca işlem sürerken durur. Durumlar: Scheduled (çağrı kuyrukta ya da sürüyor) →
/// BackingOff (yeniden denenecek) → Scheduled ... → Started (handler eşzamansız başlattı) → bitti (kayıt silinir).
/// </summary>
public sealed partial class FlowMachine
{
    /// <summary>İlk yeniden denemeden önceki bekleme; her denemede iki katına çıkar (Temporal: callback ve nexus retry politikası).</summary>
    public static readonly TimeSpan NexusRetryInitialInterval = TimeSpan.FromSeconds(1);

    public static readonly TimeSpan NexusRetryMaxInterval = TimeSpan.FromHours(1);

    /// <summary>Kayıtta duran son deneme hatasının en büyük boyutu (her denemede yeniden yazılır).</summary>
    private const int MaxNexusAttemptFailureBytes = 4_096;

    /// <summary>
    /// İşleme kullanıcının veremeyeceği başlıklar (Temporal: nexusoperations.disallowedOperationHeaders): sunucunun kendi
    /// başlıkları ve çağıranın kimliğini taşıyanlar.
    /// </summary>
    private static readonly HashSet<string> DisallowedNexusHeaders = new(StringComparer.Ordinal)
    {
        "request-timeout", "xdc-redirection", "xdc-redirection-api", "xdc-redirection-source-cell",
        "caller-name", "caller-type", "call-initiation", "temporal-principal-type", "temporal-principal-name",
    };

    // Yalnızca Nexus kullanan run'larda kurulur: önbellekteki her makine boş bir sözlük taşımasın.
    private Dictionary<long, NexusOperationInfo>? _nexus;

    private IReadOnlyDictionary<string, Guid>? _turnNexusEndpoints;

    /// <summary>Sonucu beklenen Nexus işlemleri, zamanlama olayının kimliğiyle.</summary>
    public IReadOnlyDictionary<long, NexusOperationInfo> NexusOperations =>
        _nexus ?? (IReadOnlyDictionary<long, NexusOperationInfo>)System.Collections.ObjectModel.ReadOnlyDictionary<long, NexusOperationInfo>.Empty;

    // ------------------------------------------------------------------ komut

    private TurnRejection? ValidateNexusOperation(ScheduleNexusOperationCommandAttributes? a)
    {
        static TurnRejection Bad(string message, bool terminates = false) =>
            new(WorkflowTaskFailedCause.BadScheduleNexusOperationAttributes, message, Terminates: terminates);

        if (_turnNexusEndpoints is not { } endpoints)
        {
            return new(WorkflowTaskFailedCause.FeatureDisabled, "Nexus operations are not enabled on this Seyir cluster yet.");
        }
        if (a is null)
        {
            return Bad("empty ScheduleNexusOperationCommandAttributes");
        }
        if (!endpoints.ContainsKey(a.Endpoint))
        {
            return Bad($"endpoint \"{a.Endpoint}\" not found");
        }
        if (Encoding.UTF8.GetByteCount(a.Service) > _limits.MaxNexusNameBytes)
        {
            return Bad($"ScheduleNexusOperationCommandAttributes.Service exceeds length limit of {_limits.MaxNexusNameBytes}");
        }
        if (Encoding.UTF8.GetByteCount(a.Operation) > _limits.MaxNexusNameBytes)
        {
            return Bad($"ScheduleNexusOperationCommandAttributes.Operation exceeds length limit of {_limits.MaxNexusNameBytes}");
        }
        foreach (var (name, value) in new[]
        {
            ("ScheduleToCloseTimeout", a.ScheduleToCloseTimeout),
            ("ScheduleToStartTimeout", a.ScheduleToStartTimeout),
            ("StartToCloseTimeout", a.StartToCloseTimeout),
        })
        {
            if (IsOutOfRange(value))
            {
                return Bad($"ScheduleNexusOperationCommandAttributes.{name} is invalid: it must be between zero and the maximum duration");
            }
        }
        if (TooLarge(a.Input))
        {
            return Bad("ScheduleNexusOperationCommandAttributes.Input exceeds size limit", terminates: true);
        }
        int headerBytes = 0;
        foreach (var (key, value) in a.NexusHeader)
        {
            string lower = key.ToLowerInvariant();
            if (DisallowedNexusHeaders.Contains(lower))
            {
                return Bad($"ScheduleNexusOperationCommandAttributes.NexusHeader contains a disallowed header key: \"{lower}\"");
            }
            headerBytes += Encoding.UTF8.GetByteCount(lower) + Encoding.UTF8.GetByteCount(value);
        }
        return headerBytes > _limits.MaxNexusHeaderBytes
            ? Bad("ScheduleNexusOperationCommandAttributes.NexusHeader exceeds size limit")
            : null;
    }

    private void ScheduleNexusOperation(ScheduleNexusOperationCommandAttributes a, long completedEventId, DateTimeOffset now)
    {
        // Temporal: toplam süre run süresini, öbür süreler toplam süreyi aşamaz.
        var total = Capped(Positive(a.ScheduleToCloseTimeout), Positive(Info.RunTimeout));
        var attributes = new NexusOperationScheduledEventAttributes
        {
            Endpoint = a.Endpoint,
            EndpointId = _turnNexusEndpoints![a.Endpoint].ToString(),
            Service = a.Service,
            Operation = a.Operation,
            Input = a.Input,
            ScheduleToCloseTimeout = ToDuration(total),
            ScheduleToStartTimeout = ToDuration(Positive(a.ScheduleToStartTimeout) is { } toStart ? Capped(toStart, total) : null),
            StartToCloseTimeout = ToDuration(Positive(a.StartToCloseTimeout) is { } toClose ? Capped(toClose, total) : null),
            WorkflowTaskCompletedEventId = completedEventId,
            // Handler'ın tekrar engelleme kimliği ve (eşzamansız işlemde) geri çağrının kanıtı: tahmin edilememeli.
            RequestId = RandomNumberGenerator.GetHexString(32, lowercase: true),
        };
        foreach (var (key, value) in a.NexusHeader)
        {
            attributes.NexusHeader[key.ToLowerInvariant()] = value;
        }
        var scheduled = NewEvent(EventType.NexusOperationScheduled, now);
        scheduled.NexusOperationScheduledEventAttributes = attributes;
        Append(scheduled);

        var operation = NewNexusOperation(attributes, scheduled.EventId, _batchFirstEventId, now);
        (_nexus ??= [])[operation.ScheduledEventId] = operation;
        Pending.UpsertNexus.Add(operation.ScheduledEventId);
        AddNexusTasks(operation, now);
    }

    private static TimeSpan? Capped(TimeSpan? value, TimeSpan? limit) =>
        limit is { } max && (value is null || value > max) ? max : value;

    /// <summary>İşlemin kaydı (canlı yol ve reset'in yeniden kurması ortak kullanır).</summary>
    private static NexusOperationInfo NewNexusOperation(NexusOperationScheduledEventAttributes a, long scheduledEventId, long batchId,
        DateTimeOffset now) => new()
    {
        ScheduledEventId = scheduledEventId,
        ScheduledEventBatchId = batchId,
        Endpoint = a.Endpoint,
        EndpointId = a.EndpointId,
        Service = a.Service,
        Operation = a.Operation,
        RequestId = a.RequestId,
        ScheduledTime = Timestamp.FromDateTimeOffset(now),
        ScheduleToCloseTimeout = a.ScheduleToCloseTimeout,
        ScheduleToStartTimeout = a.ScheduleToStartTimeout,
        StartToCloseTimeout = a.StartToCloseTimeout,
        State = NexusOperationState.Scheduled,
        Attempt = 1,
        InputBytes = SizeOf(a.Input),
    };

    /// <summary>İşlemin ilk çağrısı ve süreleri; başlamış işlemde (reset'in devraldığı) yalnızca süreleri.</summary>
    private void AddNexusTasks(NexusOperationInfo operation, DateTimeOffset now)
    {
        if (Positive(operation.ScheduleToCloseTimeout) is { } toClose)
        {
            AddNexusTimeout(operation, TimeoutType.ScheduleToClose, now + toClose);
        }
        if (operation.State == NexusOperationState.Started)
        {
            if (Positive(operation.StartToCloseTimeout) is { } running)
            {
                AddNexusTimeout(operation, TimeoutType.StartToClose, now + running);
            }
            SendNexusCancellation(operation, now);
            return;
        }
        if (Positive(operation.ScheduleToStartTimeout) is { } toStart)
        {
            AddNexusTimeout(operation, TimeoutType.ScheduleToStart, now + toStart);
        }
        AddNexusCall(operation, now);
    }

    private void AddNexusTimeout(NexusOperationInfo operation, TimeoutType type, DateTimeOffset at) =>
        AddAlarmTask(at, NewAlarmRecord(r => r.NexusTimeout = new NexusTimeout
        {
            ScheduledEventId = operation.ScheduledEventId,
            TimeoutType = (int)type,
        }));

    private void AddNexusRetry(NexusOperationInfo operation, DateTimeOffset at)
    {
        operation.NextAttemptTime = Timestamp.FromDateTimeOffset(at);
        Pending.UpsertNexus.Add(operation.ScheduledEventId);
        AddAlarmTask(at, NewAlarmRecord(r => r.NexusRetry = new NexusRetry
        {
            ScheduledEventId = operation.ScheduledEventId,
            Attempt = operation.Attempt,
            DeferAttempt = operation.DeferAttempt,
        }));
    }

    private void AddNexusCall(NexusOperationInfo operation, DateTimeOffset now) =>
        Pending.Tasks.Add(new PendingTask(CellQueueKind.Outbound, now, new OutboundRecord
        {
            RealmId = Info.RealmId,
            FlowId = Info.FlowId,
            RunId = Info.RunId,
            EndpointId = operation.EndpointId,
            InputBytes = operation.InputBytes,
            DeferAttempt = operation.DeferAttempt,
            Start = new NexusCall { ScheduledEventId = operation.ScheduledEventId, Attempt = operation.Attempt },
        }));

    // ------------------------------------------------------------------ çağrı

    /// <summary>
    /// Kuyruktaki başlatma kaydının gösterdiği işlem; çağrı artık yapılmayacaksa (bitti, başladı, başka deneme ya da
    /// erteleme) null.
    /// </summary>
    public NexusOperationInfo? NexusCallOf(OutboundRecord record)
    {
        ArgumentNullException.ThrowIfNull(record);
        return IsRunning && record.Start is { } call && _nexus is not null && _nexus.TryGetValue(call.ScheduledEventId, out var operation)
            && operation is { State: NexusOperationState.Scheduled, NextAttemptTime: null }
            && operation.Attempt == call.Attempt && operation.DeferAttempt == record.DeferAttempt
            ? operation
            : null;
    }

    /// <summary>
    /// Bir çağrı denemesinin sonucu. Geç kalan sonuç bayattır: işlem bitmiş, başlamış ya da yeni denemeye geçmiş olabilir.
    /// İkinci sonuç da öyle: kayıt, olay gelen kutusunda beklese bile ilk sonuçta değişir.
    /// </summary>
    public FlowOpResult RecordNexusOutcome(OutboundRecord record, string requestId, NexusCallOutcome outcome, DateTimeOffset now)
    {
        ArgumentNullException.ThrowIfNull(outcome);
        if (!IsRunning)
        {
            return FlowOpResult.Closed;
        }
        if (NexusCallOf(record) is not { } operation || operation.RequestId != requestId)
        {
            return FlowOpResult.Stale;
        }
        switch (outcome)
        {
            case NexusCallOutcome.Started started:
                StartNexusOperation(operation, started, now);
                break;
            case NexusCallOutcome.Completed completed:
                FinishNexusOperation(operation, NexusCompletedEvent(operation, completed.Result, completed.Links, now), now);
                break;
            case NexusCallOutcome.Failed failed:
                FinishNexusOperation(operation, NexusFailedEvent(operation, failed.Cause, now), now);
                break;
            case NexusCallOutcome.Canceled canceled:
                FinishNexusOperation(operation, NexusCanceledEvent(operation, canceled.Cause, now), now);
                break;
            case NexusCallOutcome.TimedOut timedOut:
                TimeOutNexusOperation(operation, timedOut.Timeout, now);
                break;
            case NexusCallOutcome.Retry retry:
                operation.State = NexusOperationState.BackingOff;
                operation.LastAttemptCompleteTime = Timestamp.FromDateTimeOffset(now);
                operation.LastAttemptFailure = Compact(retry.Cause);
                AddNexusRetry(operation, now + NexusRetryDelay(operation.Attempt, retry.Jitter));
                break;
            default:
                return FlowOpResult.Invalid;
        }
        return FlowOpResult.Ok;
    }

    /// <summary>
    /// <paramref name="attempt"/>'inci denemeden sonraki bekleme: 1 sn'den başlar, iki katına çıkar, en çok 1 saat; sapma
    /// aşağıya doğru en çok beşte bir (Temporal: ExponentialRetryPolicy).
    /// </summary>
    internal static TimeSpan NexusRetryDelay(int attempt, double jitter)
    {
        var delay = NexusRetryInitialInterval * (1L << Math.Clamp(attempt - 1, 0, 20));
        return (delay < NexusRetryMaxInterval ? delay : NexusRetryMaxInterval) * (0.8 + 0.2 * Math.Clamp(jitter, 0, 1));
    }

    /// <summary>Çağrı yapılmadan alarma ertelenir (hedefin sırası dolu ya da kesicisi açık); deneme sayısı değişmez.</summary>
    public FlowOpResult DeferNexusCall(OutboundRecord record, TimeSpan delay, DateTimeOffset now)
    {
        if (!IsRunning)
        {
            return FlowOpResult.Closed;
        }
        if (NexusCancellationOf(record) is { } canceling)
        {
            canceling.Cancellation.DeferAttempt++;
            AddNexusCancellationRetry(canceling, now + delay);
            return FlowOpResult.Ok;
        }
        if (NexusCallOf(record) is not { } operation)
        {
            return FlowOpResult.Stale;
        }
        operation.DeferAttempt++;
        AddNexusRetry(operation, now + delay);
        return FlowOpResult.Ok;
    }

    private void StartNexusOperation(NexusOperationInfo operation, NexusCallOutcome.Started outcome, DateTimeOffset now)
    {
        operation.State = NexusOperationState.Started;
        operation.OperationToken = outcome.Token;
        operation.StartedTime = Timestamp.FromDateTimeOffset(now);
        operation.NextAttemptTime = null;
        operation.LastAttemptFailure = null;
        Pending.UpsertNexus.Add(operation.ScheduledEventId);
        if (Positive(operation.StartToCloseTimeout) is { } toClose)
        {
            AddNexusTimeout(operation, TimeoutType.StartToClose, now + toClose);
        }
        Pending.Observations.Add(new FlowObservation(FlowObservationKind.NexusStarted, Endpoint: operation.Endpoint,
            Total: now - operation.ScheduledTime.ToDateTimeOffset()));
        AddExternal(now, NexusStartedEvent(operation, outcome.Links, now));
        SendNexusCancellation(operation, now);
    }

    /// <summary>
    /// Eşzamansız işlemin sonucu geldi (Temporal: CompletionHandler): handler'ın başlattığı workflow bitti. İşlemin başladığı
    /// henüz yazılmadıysa (sonuç, başlatma çağrısının cevabını geçti) başlama olayı aynı yazıda sonuçtan önce eklenir; geç
    /// gelen cevap sonra bayat sayılır. İşlem yoksa <see cref="FlowOpResult.Stale"/> (reset onu yeni run'a taşımış olabilir),
    /// istek kimliği tutmuyorsa <see cref="FlowOpResult.Invalid"/>.
    /// </summary>
    public FlowOpResult CompleteNexusOperation(DeliverNexusCompletion completion, string requestId, DateTimeOffset now)
    {
        ArgumentNullException.ThrowIfNull(completion);
        if (!IsRunning)
        {
            return FlowOpResult.Closed;
        }
        if (_nexus is null || !_nexus.TryGetValue(completion.ScheduledEventId, out var operation))
        {
            return FlowOpResult.Stale;
        }
        if (requestId.Length == 0 || operation.RequestId != requestId || completion.OutcomeCase == DeliverNexusCompletion.OutcomeOneofCase.None
            || Encoding.UTF8.GetByteCount(completion.OperationToken) > NexusOutboundHandler.MaxTokenBytes)
        {
            return FlowOpResult.Invalid;
        }
        HistoryEvent? started = null;
        if (operation.State != NexusOperationState.Started)
        {
            operation.OperationToken = completion.OperationToken; // hata olayı da taşır
            started = NexusStartedEvent(operation, completion.Links, now);
            started.EventTime = completion.StartTime ?? started.EventTime;
        }
        var outcome = completion.OutcomeCase switch
        {
            DeliverNexusCompletion.OutcomeOneofCase.Completed when TooLarge(completion.Completed.Result) =>
                NexusFailedEvent(operation, ServerFailure("The result of the Nexus operation exceeds size limit."), now),
            DeliverNexusCompletion.OutcomeOneofCase.Completed => NexusCompletedEvent(operation, completion.Completed.Result, [], now),
            DeliverNexusCompletion.OutcomeOneofCase.Canceled => NexusCanceledEvent(operation, completion.Canceled, now),
            _ => NexusFailedEvent(operation, completion.Failed, now),
        };
        ObserveNexusClosed(operation, outcome, now);
        RemoveNexusOperation(operation.ScheduledEventId);
        if (started is null)
        {
            AddExternal(now, outcome);
        }
        else
        {
            AddExternal(now, started, outcome);
        }
        return FlowOpResult.Ok;
    }

    private HistoryEvent NexusStartedEvent(NexusOperationInfo operation, IEnumerable<Link> links, DateTimeOffset now)
    {
        var started = NewEvent(EventType.NexusOperationStarted, now);
        started.NexusOperationStartedEventAttributes = new NexusOperationStartedEventAttributes
        {
            ScheduledEventId = operation.ScheduledEventId,
            OperationToken = operation.OperationToken,
            RequestId = operation.RequestId,
        };
        started.Links.AddRange(links);
        return started;
    }

    private HistoryEvent NexusCompletedEvent(NexusOperationInfo operation, Payload? result, IEnumerable<Link> links, DateTimeOffset now)
    {
        var completed = NewEvent(EventType.NexusOperationCompleted, now);
        completed.NexusOperationCompletedEventAttributes = new NexusOperationCompletedEventAttributes
        {
            ScheduledEventId = operation.ScheduledEventId,
            Result = result,
            RequestId = operation.RequestId,
        };
        completed.Links.AddRange(links);
        return completed;
    }

    private HistoryEvent NexusFailedEvent(NexusOperationInfo operation, Failure cause, DateTimeOffset now)
    {
        var failed = NewEvent(EventType.NexusOperationFailed, now);
        failed.NexusOperationFailedEventAttributes = new NexusOperationFailedEventAttributes
        {
            ScheduledEventId = operation.ScheduledEventId,
            Failure = NexusFailure(operation, cause),
            RequestId = operation.RequestId,
        };
        return failed;
    }

    private HistoryEvent NexusCanceledEvent(NexusOperationInfo operation, Failure cause, DateTimeOffset now)
    {
        var canceled = NewEvent(EventType.NexusOperationCanceled, now);
        canceled.NexusOperationCanceledEventAttributes = new NexusOperationCanceledEventAttributes
        {
            ScheduledEventId = operation.ScheduledEventId,
            Failure = NexusFailure(operation, cause),
            RequestId = operation.RequestId,
        };
        return canceled;
    }

    /// <summary>İşlem bitti: kayıt silinir, sonuç olayı workflow'a gider.</summary>
    private void FinishNexusOperation(NexusOperationInfo operation, HistoryEvent outcome, DateTimeOffset now)
    {
        ObserveNexusClosed(operation, outcome, now);
        RemoveNexusOperation(operation.ScheduledEventId);
        AddExternal(now, outcome);
    }

    private void ObserveNexusClosed(NexusOperationInfo operation, HistoryEvent outcome, DateTimeOffset now)
    {
        // Başarısızlığın kaynağı (Temporal: reason etiketi): handler hatası, çağıranın reddettiği cevap ya da işlemin kendi sonucu.
        var cause = outcome.NexusOperationFailedEventAttributes?.Failure?.Cause;
        Pending.Observations.Add(new FlowObservation(FlowObservationKind.NexusClosed, Endpoint: operation.Endpoint,
            Result: outcome.EventType switch
            {
                EventType.NexusOperationCompleted => ActivityResult.Succeeded,
                EventType.NexusOperationCanceled => ActivityResult.Canceled,
                EventType.NexusOperationTimedOut => ActivityResult.TimedOut,
                _ => ActivityResult.Failed,
            },
            TimeoutType: outcome.NexusOperationTimedOutEventAttributes?.Failure?.Cause?.TimeoutFailureInfo?.TimeoutType ?? TimeoutType.Unspecified,
            Reason: cause?.NexusHandlerFailureInfo is not null ? "handler_error" : cause?.ServerFailureInfo is not null ? "caller_error" : "operation_error",
            AttemptDuration: operation.StartedTime is { } started ? now - started.ToDateTimeOffset() : null,
            Total: now - operation.ScheduledTime.ToDateTimeOffset()));
    }

    private void RemoveNexusOperation(long id)
    {
        _nexus!.Remove(id);
        Pending.UpsertNexus.Remove(id);
        Pending.DeleteNexus.Add(id);
    }

    /// <summary>Run kapandı: sonuçları artık kimse beklemez (Temporal da kapanan workflow'un çağrılarını bırakır).</summary>
    private void DropNexusOperations()
    {
        if (_nexus is null)
        {
            return;
        }
        foreach (long id in _nexus.Keys.ToList())
        {
            RemoveNexusOperation(id);
        }
    }

    // ------------------------------------------------------------------ alarmlar

    private FlowOpResult FireNexusTimeout(NexusTimeout timeout, DateTimeOffset now)
    {
        if (_nexus is null || !_nexus.TryGetValue(timeout.ScheduledEventId, out var operation))
        {
            return FlowOpResult.Stale;
        }
        var type = (TimeoutType)timeout.TimeoutType;
        bool started = operation.State == NexusOperationState.Started;
        if ((type == TimeoutType.ScheduleToStart && started) || (type == TimeoutType.StartToClose && !started))
        {
            return FlowOpResult.Stale;
        }
        TimeOutNexusOperation(operation, type, now);
        return FlowOpResult.Ok;
    }

    private FlowOpResult RetryNexusCall(NexusRetry retry, DateTimeOffset now)
    {
        if (retry.Cancellation)
        {
            return RetryNexusCancellation(retry, now);
        }
        if (_nexus is null || !_nexus.TryGetValue(retry.ScheduledEventId, out var operation) || operation.NextAttemptTime is null
            || operation.Attempt != retry.Attempt || operation.DeferAttempt != retry.DeferAttempt)
        {
            return FlowOpResult.Stale;
        }
        if (operation.State == NexusOperationState.BackingOff)
        {
            operation.State = NexusOperationState.Scheduled;
            operation.Attempt++;
            operation.DeferAttempt = 0;
        }
        operation.NextAttemptTime = null;
        Pending.UpsertNexus.Add(operation.ScheduledEventId);
        AddNexusCall(operation, now);
        return FlowOpResult.Ok;
    }

    private void TimeOutNexusOperation(NexusOperationInfo operation, TimeoutType type, DateTimeOffset now)
    {
        var timedOut = NewEvent(EventType.NexusOperationTimedOut, now);
        timedOut.NexusOperationTimedOutEventAttributes = new NexusOperationTimedOutEventAttributes
        {
            ScheduledEventId = operation.ScheduledEventId,
            Failure = NexusFailure(operation, new Failure
            {
                Message = "operation timed out",
                TimeoutFailureInfo = new TimeoutFailureInfo { TimeoutType = type },
            }),
            RequestId = operation.RequestId,
        };
        FinishNexusOperation(operation, timedOut, now);
    }

    // ------------------------------------------------------------------ iptal

    private TurnRejection? ValidateNexusCancellation(RequestCancelNexusOperationCommandAttributes? a, HashSet<long> cancelRequested,
        Func<long, CommandType, bool> scheduledEarlierInTurn)
    {
        static TurnRejection Bad(string message) => new(WorkflowTaskFailedCause.BadRequestCancelNexusOperationAttributes, message);

        if (a is null)
        {
            return Bad("empty CancelNexusOperationCommandAttributes");
        }
        if (!NexusOperations.TryGetValue(a.ScheduledEventId, out var operation))
        {
            // Sonucu gelen kutusunda bekleyen işlem: worker bittiğini henüz bilemez, iptal etkisizdir.
            return HasBufferedNexusOutcome(a.ScheduledEventId)
                || (scheduledEarlierInTurn(a.ScheduledEventId, CommandType.ScheduleNexusOperation) && cancelRequested.Add(a.ScheduledEventId))
                ? null
                : Bad($"requested cancelation for a non-existing or already completed operation with scheduled event ID of {a.ScheduledEventId}");
        }
        return operation.Cancellation is null && cancelRequested.Add(a.ScheduledEventId)
            ? null
            : Bad($"cancelation was already requested for an operation with scheduled event ID {a.ScheduledEventId}");
    }

    private bool HasBufferedNexusOutcome(long scheduledEventId) =>
        _inbox.Concat(PendingView.NewInbox).Any(e => e.AttributesCase switch
        {
            HistoryEvent.AttributesOneofCase.NexusOperationCompletedEventAttributes => e.NexusOperationCompletedEventAttributes.ScheduledEventId,
            HistoryEvent.AttributesOneofCase.NexusOperationFailedEventAttributes => e.NexusOperationFailedEventAttributes.ScheduledEventId,
            HistoryEvent.AttributesOneofCase.NexusOperationCanceledEventAttributes => e.NexusOperationCanceledEventAttributes.ScheduledEventId,
            HistoryEvent.AttributesOneofCase.NexusOperationTimedOutEventAttributes => e.NexusOperationTimedOutEventAttributes.ScheduledEventId,
            _ => 0,
        } == scheduledEventId);

    /// <summary>
    /// Workflow işlemin iptalini istedi. Olay her durumda yazılır (SDK replay'de onu bekler). İstek handler'a ancak işlem
    /// başlayınca gider; başlamadan biterse ya da run kapanırsa hiç gitmez (Temporal ile aynı).
    /// </summary>
    private void RequestNexusCancellation(long scheduledEventId, long completedEventId, DateTimeOffset now)
    {
        var requested = NewEvent(EventType.NexusOperationCancelRequested, now);
        requested.NexusOperationCancelRequestedEventAttributes = new NexusOperationCancelRequestedEventAttributes
        {
            ScheduledEventId = scheduledEventId,
            WorkflowTaskCompletedEventId = completedEventId,
        };
        Append(requested);
        if (_nexus is null || !_nexus.TryGetValue(scheduledEventId, out var operation))
        {
            return;
        }
        operation.Cancellation = new NexusCancellation { RequestedEventId = requested.EventId, RequestedTime = Timestamp.FromDateTimeOffset(now) };
        Pending.UpsertNexus.Add(scheduledEventId);
        if (operation.State == NexusOperationState.Started)
        {
            SendNexusCancellation(operation, now);
        }
    }

    /// <summary>İstenmiş ama gönderilmemiş iptal, başlamış işlemde giden kuyruğa girer.</summary>
    private void SendNexusCancellation(NexusOperationInfo operation, DateTimeOffset now)
    {
        if (operation.Cancellation is not { State: NexusCancellationState.Unspecified } cancellation)
        {
            return;
        }
        cancellation.State = NexusCancellationState.Scheduled;
        cancellation.Attempt = 1;
        Pending.UpsertNexus.Add(operation.ScheduledEventId);
        AddNexusCancellationCall(operation, now);
    }

    private void AddNexusCancellationCall(NexusOperationInfo operation, DateTimeOffset now) =>
        Pending.Tasks.Add(new PendingTask(CellQueueKind.Outbound, now, new OutboundRecord
        {
            RealmId = Info.RealmId,
            FlowId = Info.FlowId,
            RunId = Info.RunId,
            EndpointId = operation.EndpointId,
            InputBytes = operation.InputBytes, // başlıklar için zamanlama olayı okunur
            DeferAttempt = operation.Cancellation.DeferAttempt,
            Cancel = new NexusCall { ScheduledEventId = operation.ScheduledEventId, Attempt = operation.Cancellation.Attempt },
        }));

    private void AddNexusCancellationRetry(NexusOperationInfo operation, DateTimeOffset at)
    {
        var cancellation = operation.Cancellation;
        cancellation.NextAttemptTime = Timestamp.FromDateTimeOffset(at);
        Pending.UpsertNexus.Add(operation.ScheduledEventId);
        AddAlarmTask(at, NewAlarmRecord(r => r.NexusRetry = new NexusRetry
        {
            ScheduledEventId = operation.ScheduledEventId,
            Attempt = cancellation.Attempt,
            DeferAttempt = cancellation.DeferAttempt,
            Cancellation = true,
        }));
    }

    /// <summary>Kuyruktaki iptal kaydının gösterdiği işlem; istek artık gönderilmeyecekse (işlem bitti, başka deneme) null.</summary>
    public NexusOperationInfo? NexusCancellationOf(OutboundRecord record)
    {
        ArgumentNullException.ThrowIfNull(record);
        return IsRunning && record.Cancel is { } call && _nexus is not null && _nexus.TryGetValue(call.ScheduledEventId, out var operation)
            && operation.Cancellation is { State: NexusCancellationState.Scheduled, NextAttemptTime: null } cancellation
            && cancellation.Attempt == call.Attempt && cancellation.DeferAttempt == record.DeferAttempt
            ? operation
            : null;
    }

    /// <summary>
    /// İptal isteğinin bir gönderiminin sonucu. Başarı yalnızca handler'ın isteği aldığını söyler; işlem sonra herhangi bir
    /// biçimde bitebilir. Kesin sonuç workflow'a olayla bildirilir (SDK'nın "istek ulaşana kadar bekle" iptal türü için).
    /// </summary>
    /// <param name="failure">Null: handler isteği aldı.</param>
    /// <param name="retryJitter">Yeniden denenecekse geri çekilmenin sapması [0, 1); null ise hata kalıcı.</param>
    public FlowOpResult RecordNexusCancellation(OutboundRecord record, string requestId, Failure? failure, double? retryJitter, DateTimeOffset now)
    {
        if (!IsRunning)
        {
            return FlowOpResult.Closed;
        }
        if (NexusCancellationOf(record) is not { } operation || operation.RequestId != requestId)
        {
            return FlowOpResult.Stale;
        }
        var cancellation = operation.Cancellation;
        cancellation.LastAttemptCompleteTime = Timestamp.FromDateTimeOffset(now);
        cancellation.LastAttemptFailure = failure is null ? null : Compact(failure);
        Pending.UpsertNexus.Add(operation.ScheduledEventId);
        if (failure is not null && retryJitter is { } jitter)
        {
            cancellation.State = NexusCancellationState.BackingOff;
            AddNexusCancellationRetry(operation, now + NexusRetryDelay(cancellation.Attempt, jitter));
            return FlowOpResult.Ok;
        }
        HistoryEvent outcome;
        if (failure is null)
        {
            cancellation.State = NexusCancellationState.Succeeded;
            outcome = NewEvent(EventType.NexusOperationCancelRequestCompleted, now);
            outcome.NexusOperationCancelRequestCompletedEventAttributes = new NexusOperationCancelRequestCompletedEventAttributes
            {
                ScheduledEventId = operation.ScheduledEventId,
                RequestedEventId = cancellation.RequestedEventId,
            };
        }
        else
        {
            cancellation.State = NexusCancellationState.Failed;
            outcome = NewEvent(EventType.NexusOperationCancelRequestFailed, now);
            outcome.NexusOperationCancelRequestFailedEventAttributes = new NexusOperationCancelRequestFailedEventAttributes
            {
                ScheduledEventId = operation.ScheduledEventId,
                RequestedEventId = cancellation.RequestedEventId,
                Failure = TooLarge(failure) ? Shortened(failure) : failure,
            };
        }
        outcome.WorkerMayIgnore = true; // eski SDK'lar bu olayları tanımaz
        AddExternal(now, outcome);
        return FlowOpResult.Ok;
    }

    private FlowOpResult RetryNexusCancellation(NexusRetry retry, DateTimeOffset now)
    {
        if (_nexus is null || !_nexus.TryGetValue(retry.ScheduledEventId, out var operation)
            || operation.Cancellation is not { NextAttemptTime: not null } cancellation
            || cancellation.Attempt != retry.Attempt || cancellation.DeferAttempt != retry.DeferAttempt)
        {
            return FlowOpResult.Stale;
        }
        if (cancellation.State == NexusCancellationState.BackingOff)
        {
            cancellation.State = NexusCancellationState.Scheduled;
            cancellation.Attempt++;
            cancellation.DeferAttempt = 0;
        }
        cancellation.NextAttemptTime = null;
        Pending.UpsertNexus.Add(operation.ScheduledEventId);
        AddNexusCancellationCall(operation, now);
        return FlowOpResult.Ok;
    }

    // ------------------------------------------------------------------ hatalar

    /// <summary>Sonuç olayının hatası: hangi işlemin bittiği ve nedeni (Temporal ile aynı).</summary>
    private Failure NexusFailure(NexusOperationInfo operation, Failure cause) => new()
    {
        Message = "nexus operation completed unsuccessfully",
        NexusOperationExecutionFailureInfo = new NexusOperationFailureInfo
        {
            Endpoint = operation.Endpoint,
            Service = operation.Service,
            Operation = operation.Operation,
            OperationToken = operation.OperationToken,
            ScheduledEventId = operation.ScheduledEventId,
        },
        Cause = TooLarge(cause) ? Shortened(cause) : cause,
    };

    /// <summary>Kayıtta duran hata: büyükse yalnızca türü ve iletisinin başı.</summary>
    private static Failure Compact(Failure failure) => failure.CalculateSize() > MaxNexusAttemptFailureBytes ? Shortened(failure) : failure;

    private static Failure Shortened(Failure failure)
    {
        var result = new Failure { Message = failure.Message.Length > 1_000 ? failure.Message[..1_000] : failure.Message };
        switch (failure.FailureInfoCase)
        {
            case Failure.FailureInfoOneofCase.CanceledFailureInfo:
                result.CanceledFailureInfo = new CanceledFailureInfo();
                break;
            case Failure.FailureInfoOneofCase.NexusHandlerFailureInfo when failure.NexusHandlerFailureInfo.CalculateSize() < 1_000:
                result.NexusHandlerFailureInfo = failure.NexusHandlerFailureInfo;
                break;
            default:
                result.ServerFailureInfo = new ServerFailureInfo { NonRetryable = true };
                break;
        }
        return result;
    }

    // ------------------------------------------------------------------ reset

    /// <summary>
    /// Reset'te taban run'ın R'den sonraki Nexus olayı yeni run'a taşınabilir mi. Komut olayları (zamanlama, iptal isteği)
    /// taşınmaz: workflow kodu onları yeniden verir.
    /// </summary>
    internal static bool IsNexusOutcome(HistoryEvent e) => e.EventType is EventType.NexusOperationStarted or EventType.NexusOperationCompleted
        or EventType.NexusOperationFailed or EventType.NexusOperationCanceled or EventType.NexusOperationTimedOut
        or EventType.NexusOperationCancelRequestCompleted or EventType.NexusOperationCancelRequestFailed;

    /// <summary>
    /// Taban run'da R'den sonra gelen sonuç yeni run'a (Temporal: CherryPick). İşlem R'den sonra zamanlanmışsa, istek kimliği
    /// tutmuyorsa ya da durum uymuyorsa atlanır. Yeniden kurarken kuyruğa giren çağrı bayatlar, yapılmaz.
    /// </summary>
    private void ReapplyNexusEvent(HistoryEvent e, DateTimeOffset now)
    {
        var copy = e.Clone();
        copy.EventId = 0;
        copy.EventTime = Timestamp.FromDateTimeOffset(now);
        copy.Version = Info.LastWriteVersion;
        NexusOperationInfo? Find(long id, string requestId) =>
            _nexus is not null && _nexus.TryGetValue(id, out var found) && (requestId.Length == 0 || found.RequestId == requestId) ? found : null;

        switch (e.AttributesCase)
        {
            case HistoryEvent.AttributesOneofCase.NexusOperationStartedEventAttributes:
                var started = e.NexusOperationStartedEventAttributes;
                if (Find(started.ScheduledEventId, started.RequestId) is not { State: not NexusOperationState.Started } starting)
                {
                    return;
                }
                starting.State = NexusOperationState.Started;
                starting.OperationToken = started.OperationToken;
                starting.StartedTime = copy.EventTime;
                starting.NextAttemptTime = null;
                Pending.UpsertNexus.Add(starting.ScheduledEventId);
                if (Positive(starting.StartToCloseTimeout) is { } toClose)
                {
                    AddNexusTimeout(starting, TimeoutType.StartToClose, now + toClose);
                }
                Append(copy);
                SendNexusCancellation(starting, now);
                return;
            case HistoryEvent.AttributesOneofCase.NexusOperationCancelRequestCompletedEventAttributes:
            case HistoryEvent.AttributesOneofCase.NexusOperationCancelRequestFailedEventAttributes:
                long canceled = e.NexusOperationCancelRequestCompletedEventAttributes?.ScheduledEventId
                    ?? e.NexusOperationCancelRequestFailedEventAttributes.ScheduledEventId;
                if (Find(canceled, "") is not { Cancellation: { State: not (NexusCancellationState.Succeeded or NexusCancellationState.Failed) } })
                {
                    return;
                }
                FoldNexus(copy, nodeId: 0, now);
                Pending.UpsertNexus.Add(canceled);
                break;
            default:
                var (id, requestId) = e.AttributesCase switch
                {
                    HistoryEvent.AttributesOneofCase.NexusOperationCompletedEventAttributes =>
                        (e.NexusOperationCompletedEventAttributes.ScheduledEventId, e.NexusOperationCompletedEventAttributes.RequestId),
                    HistoryEvent.AttributesOneofCase.NexusOperationFailedEventAttributes =>
                        (e.NexusOperationFailedEventAttributes.ScheduledEventId, e.NexusOperationFailedEventAttributes.RequestId),
                    HistoryEvent.AttributesOneofCase.NexusOperationCanceledEventAttributes =>
                        (e.NexusOperationCanceledEventAttributes.ScheduledEventId, e.NexusOperationCanceledEventAttributes.RequestId),
                    HistoryEvent.AttributesOneofCase.NexusOperationTimedOutEventAttributes =>
                        (e.NexusOperationTimedOutEventAttributes.ScheduledEventId, e.NexusOperationTimedOutEventAttributes.RequestId),
                    _ => (0, ""),
                };
                if (Find(id, requestId) is null)
                {
                    return;
                }
                RemoveNexusOperation(id);
                break;
        }
        Append(copy);
    }

    /// <summary>
    /// Nexus olaylarının reset'teki karşılığı: biten işlem silinir, süren işlem aynı istek kimliğiyle yeniden çağrılır
    /// (handler aynı isteği tanır).
    /// </summary>
    private void FoldNexus(HistoryEvent e, long nodeId, DateTimeOffset now)
    {
        switch (e.AttributesCase)
        {
            case HistoryEvent.AttributesOneofCase.NexusOperationScheduledEventAttributes:
                (_nexus ??= [])[e.EventId] = NewNexusOperation(e.NexusOperationScheduledEventAttributes, e.EventId, nodeId, now);
                break;
            case HistoryEvent.AttributesOneofCase.NexusOperationStartedEventAttributes
                when _nexus is not null && _nexus.TryGetValue(e.NexusOperationStartedEventAttributes.ScheduledEventId, out var started):
                started.State = NexusOperationState.Started;
                started.OperationToken = e.NexusOperationStartedEventAttributes.OperationToken;
                started.StartedTime = Timestamp.FromDateTimeOffset(now); // süreler yeni run'da baştan sayılır (alarmı da)
                break;
            case HistoryEvent.AttributesOneofCase.NexusOperationCancelRequestedEventAttributes
                when _nexus is not null && _nexus.TryGetValue(e.NexusOperationCancelRequestedEventAttributes.ScheduledEventId, out var canceling):
                // Gönderildiği aşağıdaki olaylardan anlaşılmazsa görevler kurulurken yeniden gönderilir.
                canceling.Cancellation = new NexusCancellation { RequestedEventId = e.EventId, RequestedTime = e.EventTime };
                break;
            case HistoryEvent.AttributesOneofCase.NexusOperationCancelRequestCompletedEventAttributes
                when _nexus is not null && _nexus.TryGetValue(e.NexusOperationCancelRequestCompletedEventAttributes.ScheduledEventId, out var sent)
                    && sent.Cancellation is { } succeeded:
                succeeded.State = NexusCancellationState.Succeeded;
                succeeded.Attempt = 1;
                succeeded.LastAttemptCompleteTime = e.EventTime;
                break;
            case HistoryEvent.AttributesOneofCase.NexusOperationCancelRequestFailedEventAttributes
                when _nexus is not null && _nexus.TryGetValue(e.NexusOperationCancelRequestFailedEventAttributes.ScheduledEventId, out var refused)
                    && refused.Cancellation is { } failed:
                failed.State = NexusCancellationState.Failed;
                failed.Attempt = 1;
                failed.LastAttemptCompleteTime = e.EventTime;
                failed.LastAttemptFailure = Compact(e.NexusOperationCancelRequestFailedEventAttributes.Failure ?? new Failure());
                break;
            case HistoryEvent.AttributesOneofCase.NexusOperationCompletedEventAttributes:
                _nexus?.Remove(e.NexusOperationCompletedEventAttributes.ScheduledEventId);
                break;
            case HistoryEvent.AttributesOneofCase.NexusOperationFailedEventAttributes:
                _nexus?.Remove(e.NexusOperationFailedEventAttributes.ScheduledEventId);
                break;
            case HistoryEvent.AttributesOneofCase.NexusOperationCanceledEventAttributes:
                _nexus?.Remove(e.NexusOperationCanceledEventAttributes.ScheduledEventId);
                break;
            case HistoryEvent.AttributesOneofCase.NexusOperationTimedOutEventAttributes:
                _nexus?.Remove(e.NexusOperationTimedOutEventAttributes.ScheduledEventId);
                break;
        }
    }
}
