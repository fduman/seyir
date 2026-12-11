using System.Globalization;
using Google.Protobuf;
using Google.Protobuf.WellKnownTypes;
using Seyir.Core.Schedules;
using Seyir.Protocol.Node;
using Seyir.Protocol.Persistence;
using Temporalio.Api.Common.V1;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.History.V1;
using Temporalio.Api.Schedule.V1;
using Temporalio.Api.TaskQueue.V1;

namespace Seyir.Core.Flows;

/// <summary>Schedule'ın oluşturulması (Temporal: CreateScheduleRequest).</summary>
public sealed record ScheduleStart(string ScheduleId, Schedule Schedule, SchedulePatch? InitialPatch = null);

/// <summary>
/// Schedule (Temporal: CHASM scheduler'ın karşılığı): turn'süz bir flow. Takvimdeki anlar uyanma alarmıyla işlenir ve
/// bekleyen başlatmalara eklenir (Generator); bekleyenler örtüşme politikasına göre relay'le başlatılır (Invoker). Başlatılan
/// workflow'un zinciri bitince kapanışı buraya bildirilir (<see cref="RecordWatchedClosed"/>): çalışanlar, son sonuç ve
/// örtüşme bunu bekler.
/// </summary>
public sealed partial class FlowMachine
{
    public const string ScheduleFlowPrefix = "\u001Fschedule\u001F";

    public const int ScheduleKind = 2;

    /// <summary>Describe'daki son çalışma sayısı (Temporal: 10).</summary>
    public const int ScheduleRecentActions = 10;

    /// <summary>Describe'daki gelecek çalışma zamanı sayısı (Temporal: 10).</summary>
    public const int ScheduleFutureActions = 10;

    /// <summary>Bekleyen başlatmaların en çok sayısı (Temporal: MaxBufferSize 1000).</summary>
    public const int ScheduleMaxBuffer = 1000;

    /// <summary>Bir uyanmada işlenen en çok takvim anı (fazlası hemen sonraki uyanmaya kalır).</summary>
    private const int ScheduleMaxTimesPerWake = 1000;

    /// <summary>Bir uyanmada backfill'den alınan en çok an (Temporal: BackfillsPerIteration 10); tampon yarıdan doluysa beklenir.</summary>
    private const int ScheduleBackfillsPerWake = 10;

    /// <summary>Duraklatma/devam notunun en çok uzunluğu (Temporal: ScheduleNotesSizeLimit).</summary>
    public const int ScheduleNotesLimit = 1000;

    /// <summary>Telafi süresi verilmezse (Temporal: 1 yıl) ve en kısası (10 sn).</summary>
    public static readonly TimeSpan DefaultCatchupWindow = TimeSpan.FromDays(365);

    public static readonly TimeSpan MinCatchupWindow = TimeSpan.FromSeconds(10);

    private CompiledScheduleSpec? _compiledSpec;
    private ScheduleSpec? _compiledFor;

    public static string ScheduleFlowId(string scheduleId) => ScheduleFlowPrefix + scheduleId;

    public static bool IsScheduleFlowId(string flowId) => flowId.StartsWith(ScheduleFlowPrefix, StringComparison.Ordinal);

    public static string ScheduleIdOf(string flowId) => IsScheduleFlowId(flowId) ? flowId[ScheduleFlowPrefix.Length..] : flowId;

    /// <summary>Workflow RPC'lerinin erişemeyeceği iç flow'lar (standalone activity, schedule, batch).</summary>
    public static bool IsSystemFlowId(string flowId) => IsActivityFlowId(flowId) || IsScheduleFlowId(flowId) || IsBatchFlowId(flowId);

    public bool IsSchedule => Info.Kind == ScheduleKind;

    /// <summary>Jitter tohumu (Temporal: "&lt;namespace id&gt;-&lt;schedule id&gt;").</summary>
    public static string JitterSeedOf(string realmId, string flowId) =>
        (Guid.TryParseExact(realmId, "N", out var id) ? id.ToString() : realmId) + "-" + ScheduleIdOf(flowId);

    private string JitterSeed => JitterSeedOf(Info.RealmId, Info.FlowId);

    /// <summary>
    /// Schedule'ı doğrular ve Temporal varsayılanlarıyla normalleştirir: spec yapılandırılmış biçime çevrilir, örtüşme
    /// politikası Skip, telafi süresi 1 yıl (en az 10 sn), retry politikası varsayılanlarla.
    /// </summary>
    /// <exception cref="ScheduleSpecException">Geçersiz.</exception>
    public static Schedule NormalizeSchedule(Schedule source, FlowMachineLimits? limits = null)
    {
        ArgumentNullException.ThrowIfNull(source);
        var l = limits ?? FlowMachineLimits.Default;
        var schedule = source.Clone();
        schedule.Spec ??= new ScheduleSpec();
        schedule.Spec = CompiledScheduleSpec.Compile(schedule.Spec).Canonical;
        schedule.Policies ??= new SchedulePolicies();
        if (schedule.Policies.OverlapPolicy == ScheduleOverlapPolicy.Unspecified)
        {
            schedule.Policies.OverlapPolicy = ScheduleOverlapPolicy.Skip;
        }
        var catchup = schedule.Policies.CatchupWindow?.ToTimeSpan() ?? DefaultCatchupWindow;
        schedule.Policies.CatchupWindow = Duration.FromTimeSpan(catchup < MinCatchupWindow ? MinCatchupWindow : catchup);
        schedule.State ??= new Temporalio.Api.Schedule.V1.ScheduleState();
        if (schedule.State.LimitedActions != (schedule.State.RemainingActions > 0) && !(schedule.State.LimitedActions && schedule.State.RemainingActions == 0))
        {
            throw new ScheduleSpecException("RemainingActions requires LimitedActions");
        }
        if (schedule.State.Notes.Length > ScheduleNotesLimit)
        {
            throw new ScheduleSpecException("Schedule notes exceeds limit.");
        }
        if (schedule.Action?.StartWorkflow is not { } start)
        {
            throw new ScheduleSpecException("Action.StartWorkflow is required");
        }
        if (string.IsNullOrEmpty(start.WorkflowId) || string.IsNullOrEmpty(start.WorkflowType?.Name) || string.IsNullOrEmpty(start.TaskQueue?.Name))
        {
            throw new ScheduleSpecException("WorkflowId, WorkflowType and TaskQueue are required");
        }
        if (!Lanes.LanePartitions.IsValidName(start.TaskQueue.Name) || IsSystemFlowId(start.WorkflowId))
        {
            throw new ScheduleSpecException("TaskQueue or WorkflowId is reserved");
        }
        if (start.CronSchedule.Length > 0)
        {
            throw new ScheduleSpecException("Scheduled workflow must not contain CronSchedule");
        }
        if (start.WorkflowIdReusePolicy is not (WorkflowIdReusePolicy.Unspecified or WorkflowIdReusePolicy.AllowDuplicate))
        {
            throw new ScheduleSpecException("Scheduled workflow must not contain WorkflowIDReusePolicy");
        }
        if (!System.Enum.IsDefined(schedule.Policies.OverlapPolicy))
        {
            throw new ScheduleSpecException($"schedule policies has unsupported overlap policy {(int)schedule.Policies.OverlapPolicy}");
        }
        if (start.RetryPolicy is not null)
        {
            if (ValidateRetryPolicy(start.RetryPolicy, l) is { } bad)
            {
                throw new ScheduleSpecException(bad);
            }
            start.RetryPolicy = NormalizeRetryPolicy(start.RetryPolicy);
        }
        long payloads = (start.Input?.CalculateSize() ?? 0) + (start.Memo?.CalculateSize() ?? 0) + (start.Header?.CalculateSize() ?? 0);
        if (payloads > l.MaxPayloadBytes)
        {
            throw new ScheduleSpecException("Action payloads exceed size limit");
        }
        return schedule;
    }

    private void StartSchedule(ScheduleStart start, DateTimeOffset now)
    {
        Info.Kind = ScheduleKind;
        var stamp = Timestamp.FromDateTimeOffset(now);
        Info.Schedule = new Protocol.Persistence.ScheduleState
        {
            Schedule = start.Schedule,
            Info = new ScheduleInfo { CreateTime = stamp },
            ConflictToken = 1,
            LastProcessedTime = stamp,
        };
        if (start.InitialPatch is { } patch)
        {
            ApplyPatch(patch, now);
        }
        ProcessSchedule(now);
    }

    /// <summary>Schedule'ın kimliği (jitter tohumu ve başlatılan workflow'ların TemporalScheduledById'si).</summary>
    public string ScheduleId => ScheduleIdOf(Info.FlowId);

    private Protocol.Persistence.ScheduleState ScheduleData => Info.Schedule;

    /// <summary>Tanımın derlenmiş hâli (güncellemeye kadar önbellekte).</summary>
    public CompiledScheduleSpec CompiledSpec
    {
        get
        {
            // Tanım nesnesi yalnızca güncellemede (ve yüklemede) değişir: önbellek ona bağlıdır, belirtece değil.
            var spec = ScheduleData.Schedule.Spec;
            if (_compiledSpec is null || !ReferenceEquals(_compiledFor, spec))
            {
                _compiledSpec = CompiledScheduleSpec.Compile(spec ?? new ScheduleSpec());
                _compiledFor = spec;
            }
            return _compiledSpec;
        }
    }

    /// <summary>Verilen andan sonraki en çok <paramref name="count"/> çalışma zamanı (jitter'lı), en çok <paramref name="until"/>'e kadar.</summary>
    public IReadOnlyList<DateTimeOffset> ScheduleTimes(DateTimeOffset after, int count, DateTimeOffset? until = null)
    {
        var times = new List<DateTimeOffset>();
        var spec = CompiledSpec;
        var t = after;
        while (times.Count < count && spec.GetNextTime(JitterSeed, t) is { } next && (until is null || next.Next <= until))
        {
            times.Add(next.Next);
            t = next.Next;
        }
        return times;
    }

    /// <summary>Gelecek çalışma zamanları (Describe); Temporal gibi duraklatılmışken de hesaplanır, kalan çalışma sayısıyla sınırlıdır.</summary>
    public IReadOnlyList<DateTimeOffset> FutureActionTimes(DateTimeOffset now)
    {
        var state = ScheduleData.Schedule.State;
        if (state is { LimitedActions: true, RemainingActions: <= 0 })
        {
            return [];
        }
        int count = state is { LimitedActions: true } ? (int)Math.Min(state.RemainingActions, ScheduleFutureActions) : ScheduleFutureActions;
        var last = ScheduleData.LastProcessedTime.ToDateTimeOffset();
        return ScheduleTimes(last > now ? last : now, count);
    }

    // ------------------------------------------------------------------ üretim ve başlatma

    private FlowOpResult FireScheduleWake(ScheduleWake wake, DateTimeOffset now)
    {
        if (!IsSchedule || !Equals(wake.FireTime, ScheduleData.WakeTime))
        {
            return FlowOpResult.Stale;
        }
        ScheduleData.WakeTime = null;
        ProcessSchedule(now);
        return FlowOpResult.Ok;
    }

    /// <summary>Takvimdeki geçmiş anları ve backfill'leri bekleyenlere ekler, bekleyenleri başlatır, sonraki uyanmayı kurar.</summary>
    private void ProcessSchedule(DateTimeOffset now)
    {
        var data = ScheduleData;
        var schedule = data.Schedule;
        var policies = schedule.Policies;
        var catchup = policies.CatchupWindow.ToTimeSpan();
        var spec = CompiledSpec;
        var t = data.LastProcessedTime.ToDateTimeOffset();
        bool more = false;
        for (int i = 0; ; i++)
        {
            if (spec.GetNextTime(JitterSeed, t) is not { } next || next.Next > now)
            {
                break;
            }
            if (i >= ScheduleMaxTimesPerWake)
            {
                more = true;
                break;
            }
            t = next.Next;
            var state = schedule.State;
            if (state.Paused || (state.LimitedActions && state.RemainingActions <= 0))
            {
                continue; // duraklatılmışken geçen anlar telafi edilmez (Temporal)
            }
            if (now - next.Next > catchup)
            {
                data.Info.MissedCatchupWindow++;
                continue;
            }
            Buffer(next.Nominal, next.Next, policies.OverlapPolicy, manual: false);
        }
        data.LastProcessedTime = Timestamp.FromDateTimeOffset(t);
        ProcessBackfills();
        ProcessBuffer(now);
        // Sonraki uyanma: takvimdeki sonraki an; fazlası ya da ilerleyebilen backfill kaldıysa hemen. Temporal gibi
        // duraklatılmışken de uyanılır (geçen anlar işlenmiş sayılır, listedeki gelecek zamanlar tazelenir).
        bool backfillReady = data.Backfills.Count > 0 && data.Buffered.Count < ScheduleMaxBuffer / 2;
        if (data.WakeTime is { } armed && armed.ToDateTimeOffset() <= now)
        {
            data.WakeTime = null; // geçmiş uyanma ateşlenmiş ya da kaybolmuştur: yeniden kurulur (fazlası FireScheduleWake'te elenir)
        }
        DateTimeOffset? wake = more || backfillReady ? now : spec.GetNextTime(JitterSeed, t)?.Next;
        if (wake is { } at)
        {
            var fire = Timestamp.FromDateTimeOffset(at);
            if (!Equals(fire, data.WakeTime))
            {
                data.WakeTime = fire;
                AddAlarmTask(at, NewAlarmRecord(r => r.ScheduleWake = new ScheduleWake { FireTime = fire }));
            }
        }
        _catalogChanged = true;
        UpdateWaitReasons(now);
    }

    private void Buffer(DateTimeOffset nominal, DateTimeOffset actual, ScheduleOverlapPolicy policy, bool manual)
    {
        var data = ScheduleData;
        if (data.Buffered.Count >= ScheduleMaxBuffer)
        {
            data.Info.BufferDropped++;
            return;
        }
        data.Buffered.Add(new ScheduleBufferedStart
        {
            NominalTime = Timestamp.FromDateTimeOffset(nominal),
            ActualTime = Timestamp.FromDateTimeOffset(actual),
            OverlapPolicy = (int)policy,
            Manual = manual,
        });
    }

    /// <summary>Backfill'ler (Temporal: Backfiller): aralıktaki takvim anları sınırlı adımlarla bekleyenlere eklenir.</summary>
    private void ProcessBackfills()
    {
        var data = ScheduleData;
        int budget = ScheduleBackfillsPerWake;
        for (int b = 0; b < data.Backfills.Count && budget > 0 && data.Buffered.Count < ScheduleMaxBuffer / 2;)
        {
            var backfill = data.Backfills[b];
            var cursor = backfill.Cursor.ToDateTimeOffset();
            var end = backfill.EndTime.ToDateTimeOffset();
            bool done = false;
            while (budget > 0)
            {
                // Temporal 1.24+: bitiş dahil.
                if (CompiledSpec.GetNextTime(JitterSeed, cursor) is not { } next || next.Next > end)
                {
                    done = true;
                    break;
                }
                cursor = next.Next;
                budget--;
                Buffer(next.Nominal, next.Next, (ScheduleOverlapPolicy)backfill.OverlapPolicy, manual: true);
            }
            backfill.Cursor = Timestamp.FromDateTimeOffset(cursor);
            if (done)
            {
                data.Backfills.RemoveAt(b);
            }
            else
            {
                b++;
            }
        }
    }

    /// <summary>Bekleyen başlatmaları örtüşme politikasına göre başlatır (Temporal: Invoker ProcessBuffer).</summary>
    private void ProcessBuffer(DateTimeOffset now)
    {
        var data = ScheduleData;
        var kept = new List<ScheduleBufferedStart>();
        // AllowAll çalışmaları örtüşmeye katılmaz (Temporal: DontTrackOverlapping).
        bool runningOrStarting = data.Running.Any(r => r.OverlapPolicy != (int)ScheduleOverlapPolicy.AllowAll);
        foreach (var start in data.Buffered)
        {
            var policy = (ScheduleOverlapPolicy)start.OverlapPolicy;
            if (!runningOrStarting || policy == ScheduleOverlapPolicy.AllowAll)
            {
                // Temporal: başlatma anında yeniden bakılır; duraklatılmışken ya da çalışma hakkı bitmişken zamanlanmış
                // başlatma atılır (elle tetikleme ve backfill etkilenmez).
                var state = data.Schedule.State;
                if (!start.Manual && (state.Paused || (state.LimitedActions && state.RemainingActions <= 0)))
                {
                    continue;
                }
                if (!start.Manual && state.LimitedActions)
                {
                    state.RemainingActions--;
                    data.ConflictToken++;
                }
                StartScheduledWorkflow(start, policy, now);
                runningOrStarting |= policy != ScheduleOverlapPolicy.AllowAll;
                continue;
            }
            switch (policy)
            {
                case ScheduleOverlapPolicy.Skip:
                    data.Info.OverlapSkipped++;
                    break;
                case ScheduleOverlapPolicy.BufferOne:
                    if (kept.Any(k => k.OverlapPolicy == (int)ScheduleOverlapPolicy.BufferOne))
                    {
                        data.Info.OverlapSkipped++;
                    }
                    else
                    {
                        kept.Add(start);
                    }
                    break;
                case ScheduleOverlapPolicy.CancelOther or ScheduleOverlapPolicy.TerminateOther:
                    StopRunning(policy, now);
                    // Bekleyen tek olur: daha eski bekleyen bu politikada atılır (Temporal: yalnızca en yenisi).
                    data.Info.OverlapSkipped += kept.RemoveAll(k => k.OverlapPolicy == start.OverlapPolicy);
                    kept.Add(start);
                    break;
                default: // BufferAll
                    kept.Add(start);
                    break;
            }
        }
        data.Buffered.Clear();
        data.Buffered.Add(kept);
        data.Info.BufferSize = data.Buffered.Count;
    }

    /// <summary>CancelOther/TerminateOther: çalışan workflow'lara (bir kez) iptal ya da sonlandırma gönderilir.</summary>
    private void StopRunning(ScheduleOverlapPolicy policy, DateTimeOffset now)
    {
        foreach (var running in ScheduleData.Running.Where(r => r.Started && !r.StopRequested && r.OverlapPolicy != (int)ScheduleOverlapPolicy.AllowAll))
        {
            running.StopRequested = true;
            // Zincirin güncel run'ı hedeflenir (continue-as-new/retry/cron sonrası da), ilk run'la sınırlı (Temporal: FirstExecutionRunId).
            long id = NextScheduleLinkId();
            AddLink(LinkKind.Cancel, id, Info.RealmName, Info.RealmId, new WorkflowExecution { WorkflowId = running.Execution.WorkflowId },
                policy == ScheduleOverlapPolicy.TerminateOther ? TerminateMarker : CancelMarker, now);
            _links[id].StartedRunId = running.Execution.RunId;
        }
    }

    /// <summary>Sonlandırma isteğini taşıyan iptal bağlantısının işareti (relay teslimi sonlandırmaya çevirir).</summary>
    public const string TerminateMarker = "terminated by schedule overlap policy";

    /// <summary>Schedule'ın iptal isteğinin gerekçesi (Temporal).</summary>
    public const string CancelMarker = "cancelled by schedule overlap policy";

    /// <summary>
    /// Schedule'ın relay bağlantı kimliği: schedule geçmişe olay yazmaz (Temporal V2 / CHASM), bağlantılar olay kimliği
    /// yerine negatif bir sırayla anahtarlanır; teslim kayıttaki durumdan kurulur (<see cref="ScheduleLinkEvent"/>).
    /// </summary>
    private long NextScheduleLinkId() => -++ScheduleData.StartSequence;

    /// <summary>Teslimi kurulamayan olaysız bağlantıyı kapatır.</summary>
    public FlowOpResult DropScheduleLink(long id)
    {
        if (!IsSchedule || !IsScheduleLinkId(id) || !_links.ContainsKey(id))
        {
            return FlowOpResult.Stale;
        }
        RemoveLink(id);
        return FlowOpResult.Ok;
    }

    /// <summary>Olaysız bağlantı mı (schedule).</summary>
    public static bool IsScheduleLinkId(long id) => id < 0;

    private void StartScheduledWorkflow(ScheduleBufferedStart start, ScheduleOverlapPolicy policy, DateTimeOffset now)
    {
        var data = ScheduleData;
        var nominal = start.NominalTime.ToDateTimeOffset();
        string workflowId = data.Schedule.Policies.KeepOriginalWorkflowId
            ? data.Schedule.Action.StartWorkflow.WorkflowId
            : data.Schedule.Action.StartWorkflow.WorkflowId + "-" + nominal.UtcDateTime.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture);
        var execution = new WorkflowExecution { WorkflowId = workflowId };
        long id = NextScheduleLinkId();
        AddLink(LinkKind.ScheduledStart, id, Info.RealmName, Info.RealmId, execution, "", now);
        data.Running.Add(new ScheduleRunningStart
        {
            RequestId = _links[id].RequestId,
            Execution = execution.Clone(),
            NominalTime = start.NominalTime,
            ActualTime = Timestamp.FromDateTimeOffset(now),
            InitiatedEventId = id,
            OverlapPolicy = (int)policy,
            Manual = start.Manual,
            ScheduledTime = start.ActualTime,
        });
    }

    /// <summary>
    /// Olaysız bağlantının teslimde kullanılacak "başlatan olay"ı (geçmişe yazılmaz): başlatma güncel tanımdan kurulur
    /// (Temporal V2: Invoker başlatırken schedule'ın o anki eylemini kullanır), iptal/sonlandırma bağlantının işaretinden.
    /// Bağlantı ya da çalışan kaydı yoksa null.
    /// </summary>
    public HistoryEvent? ScheduleLinkEvent(long id)
    {
        if (!IsSchedule || !_links.TryGetValue(id, out var link))
        {
            return null;
        }
        if (link.Kind == LinkKind.Cancel)
        {
            return new HistoryEvent
            {
                EventId = id,
                EventType = EventType.RequestCancelExternalWorkflowExecutionInitiated,
                RequestCancelExternalWorkflowExecutionInitiatedEventAttributes = new RequestCancelExternalWorkflowExecutionInitiatedEventAttributes
                {
                    Namespace = Info.RealmName, NamespaceId = Info.RealmId, WorkflowExecution = link.Execution.Clone(), Reason = link.Control,
                },
            };
        }
        var data = ScheduleData;
        if (link.Kind != LinkKind.ScheduledStart || data.Running.FirstOrDefault(r => r.InitiatedEventId == id) is not { } running)
        {
            return null;
        }
        // Kopya: aynı düğümde teslim serileştirilmez, başlatılan workflow'un nesneleri schedule'ın durumunu paylaşmamalı.
        var action = data.Schedule.Action.StartWorkflow.Clone();
        var nominal = running.NominalTime.ToDateTimeOffset();
        var attributes = action.SearchAttributes ?? new SearchAttributes();
        attributes.IndexedFields["TemporalScheduledStartTime"] = JsonPayload(nominal.UtcDateTime.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture), "Datetime");
        attributes.IndexedFields["TemporalScheduledById"] = JsonPayload(ScheduleId, "Keyword");
        return new HistoryEvent
        {
            EventId = id,
            EventType = EventType.StartChildWorkflowExecutionInitiated,
            UserMetadata = action.UserMetadata,
            StartChildWorkflowExecutionInitiatedEventAttributes = new StartChildWorkflowExecutionInitiatedEventAttributes
            {
                Namespace = Info.RealmName,
                NamespaceId = Info.RealmId,
                WorkflowId = running.Execution.WorkflowId,
                WorkflowType = action.WorkflowType,
                TaskQueue = new TaskQueue { Name = action.TaskQueue.Name, Kind = TaskQueueKind.Normal },
                Input = action.Input,
                WorkflowExecutionTimeout = action.WorkflowExecutionTimeout,
                WorkflowRunTimeout = action.WorkflowRunTimeout,
                WorkflowTaskTimeout = action.WorkflowTaskTimeout,
                // Temporal: zamanlanmış başlatmada RejectDuplicate (yinelenen başlatmaya karşı), elle başlatmada AllowDuplicate.
                WorkflowIdReusePolicy = running.Manual ? WorkflowIdReusePolicy.AllowDuplicate : WorkflowIdReusePolicy.RejectDuplicate,
                RetryPolicy = action.RetryPolicy,
                Header = action.Header,
                Memo = action.Memo,
                SearchAttributes = attributes,
                Priority = action.Priority,
            },
        };
    }

    /// <summary>Başlatmaya geçirilecek son sonuç ve hata (Temporal: AllowAll çalışmalarına geçirilmez).</summary>
    public (Payloads? LastCompletionResult, Temporalio.Api.Failure.V1.Failure? ContinuedFailure) ScheduledStartInputs(long initiatedEventId)
    {
        if (!IsSchedule || ScheduleData.Running.FirstOrDefault(r => r.InitiatedEventId == initiatedEventId) is not { } running
            || running.OverlapPolicy == (int)ScheduleOverlapPolicy.AllowAll)
        {
            return (null, null);
        }
        return (ScheduleData.LastCompletionResult, ScheduleData.ContinuedFailure);
    }

    private static Payload JsonPayload(string value, string type) => new()
    {
        Metadata = { ["encoding"] = ByteString.CopyFromUtf8("json/plain"), ["type"] = ByteString.CopyFromUtf8(type) },
        Data = ByteString.CopyFromUtf8("\"" + System.Text.Json.JsonEncodedText.Encode(value).Value + "\""),
    };

    /// <summary>
    /// Relay başlatmanın sonucu: başladıysa çalışanlar ve son çalışmalar güncellenir; başlatılamadıysa çıkarılır. Bir workflow
    /// kuralı engellediyse çalışma atlanır ve sayılır (kural kalkınca telafi edilmez).
    /// </summary>
    public FlowOpResult RecordScheduledStart(long initiatedEventId, DeliverOutcome outcome, string runId, DateTimeOffset now, string? blockedBy = null)
    {
        if (!_links.ContainsKey(initiatedEventId))
        {
            return FlowOpResult.Stale;
        }
        RemoveLink(initiatedEventId);
        if (!IsRunning || !IsSchedule)
        {
            return FlowOpResult.Ok;
        }
        var data = ScheduleData;
        var running = data.Running.FirstOrDefault(r => r.InitiatedEventId == initiatedEventId);
        if (running is null)
        {
            return FlowOpResult.Ok; // kapanışı başlama sonucundan önce geldi
        }
        if (outcome == DeliverOutcome.Delivered)
        {
            running.Started = true;
            running.Execution.RunId = runId;
            RecordAction(running, WorkflowExecutionStatus.Running);
            if (running.OverlapPolicy == (int)ScheduleOverlapPolicy.AllowAll)
            {
                // Temporal: AllowAll çalışmaları başladıktan sonra izlenmez (çalışanlar sınırsız büyümesin); kapanışı yalnızca
                // son çalışmaların durumunu günceller.
                data.Running.Remove(running);
            }
        }
        else
        {
            data.Running.Remove(running); // aynı kimlikle çalışan workflow var (Temporal: başlatma atlanır)
            if (outcome == DeliverOutcome.Blocked)
            {
                data.RuleBlockedCount++;
                data.LastBlockingRule = blockedBy ?? "";
            }
        }
        ProcessBuffer(now);
        _catalogChanged = true;
        return FlowOpResult.Ok;
    }

    /// <summary>Başarılı başlatma: sayaç ve son çalışma birlikte yazılır (Temporal: recordAction).</summary>
    private void RecordAction(ScheduleRunningStart running, WorkflowExecutionStatus status)
    {
        var data = ScheduleData;
        data.Info.ActionCount++;
        data.Info.RecentActions.Add(new ScheduleActionResult
        {
            ScheduleTime = running.ScheduledTime ?? running.NominalTime,
            ActualTime = running.ActualTime,
            StartWorkflowResult = running.Execution.Clone(),
            StartWorkflowStatus = status,
        });
        while (data.Info.RecentActions.Count > ScheduleRecentActions)
        {
            data.Info.RecentActions.RemoveAt(0);
        }
    }

    /// <summary>
    /// Başlatılan workflow'un zinciri bitti (Temporal: tamamlanma callback'i): çalışanlardan çıkar, son çalışmanın durumu,
    /// son sonuç ya da hata yazılır; başarısızsa ve pause_on_failure ise schedule duraklatılır; bekleyenler işlenir.
    /// </summary>
    public FlowOpResult RecordWatchedClosed(string key, WorkflowExecution source, string firstRunId, HistoryEvent closeEvent, DateTimeOffset now)
    {
        ArgumentNullException.ThrowIfNull(closeEvent);
        if (!IsRunning)
        {
            return FlowOpResult.Closed;
        }
        if (!IsSchedule)
        {
            return FlowOpResult.Stale;
        }
        if (ScheduleData.Running.FirstOrDefault(r => r.RequestId == key) is not { } running)
        {
            // İzlenmeyen (AllowAll) çalışma: yalnızca son çalışmalardaki durumu.
            var recent = ScheduleData.Info.RecentActions.FirstOrDefault(r => r.StartWorkflowResult?.RunId == firstRunId && firstRunId.Length > 0);
            if (recent is null)
            {
                return FlowOpResult.Stale;
            }
            recent.StartWorkflowStatus = StatusOf(closeEvent);
            _catalogChanged = true;
            return FlowOpResult.Ok;
        }
        var data = ScheduleData;
        data.Running.Remove(running);
        var status = StatusOf(closeEvent);
        if (!running.Started)
        {
            // Kapanış başlatma sonucundan önce geldi: başlatma burada kaydedilir (run kimliği zincirin ilk run'ı).
            running.Started = true;
            running.Execution.RunId = firstRunId.Length > 0 ? firstRunId : source.RunId;
            RecordAction(running, status);
        }
        foreach (var recent in data.Info.RecentActions.Where(r => r.StartWorkflowResult?.WorkflowId == running.Execution.WorkflowId
                     && (string.IsNullOrEmpty(running.Execution.RunId) || r.StartWorkflowResult.RunId == running.Execution.RunId)))
        {
            recent.StartWorkflowStatus = status;
        }
        // AllowAll çalışmaları son sonuç/hataya ve pause_on_failure'a katılmaz (Temporal: DontTrackOverlapping).
        if (running.OverlapPolicy != (int)ScheduleOverlapPolicy.AllowAll)
        {
            if (status == WorkflowExecutionStatus.Completed)
            {
                data.LastCompletionResult = closeEvent.WorkflowExecutionCompletedEventAttributes?.Result;
                data.ContinuedFailure = null;
            }
            else if (status == WorkflowExecutionStatus.Failed && closeEvent.WorkflowExecutionFailedEventAttributes?.Failure is { } failure)
            {
                data.ContinuedFailure = failure; // son sonuç korunur (Temporal)
            }
            if (status is WorkflowExecutionStatus.Failed or WorkflowExecutionStatus.TimedOut
                && data.Schedule.Policies.PauseOnFailure && !data.Schedule.State.Paused)
            {
                data.Schedule.State.Paused = true;
                data.Schedule.State.Notes = Truncated(status == WorkflowExecutionStatus.Failed
                    ? string.Create(CultureInfo.InvariantCulture,
                        $"paused due to workflow failure: {running.Execution.WorkflowId}: {closeEvent.WorkflowExecutionFailedEventAttributes?.Failure?.Message}")
                    : string.Create(CultureInfo.InvariantCulture, $"paused due to workflow timeout: {running.Execution.WorkflowId}"));
                data.ConflictToken++;
            }
        }
        ProcessSchedule(now);
        return FlowOpResult.Ok;
    }

    private static string Truncated(string notes) => notes.Length <= ScheduleNotesLimit ? notes : notes[..ScheduleNotesLimit];

    private static WorkflowExecutionStatus StatusOf(HistoryEvent closeEvent) => closeEvent.EventType switch
    {
        EventType.WorkflowExecutionCompleted => WorkflowExecutionStatus.Completed,
        EventType.WorkflowExecutionFailed => WorkflowExecutionStatus.Failed,
        EventType.WorkflowExecutionCanceled => WorkflowExecutionStatus.Canceled,
        EventType.WorkflowExecutionTerminated => WorkflowExecutionStatus.Terminated,
        EventType.WorkflowExecutionTimedOut => WorkflowExecutionStatus.TimedOut,
        _ => WorkflowExecutionStatus.Completed,
    };

    // ------------------------------------------------------------------ güncelleme ve yama

    /// <summary>Schedule'ı değiştirir (Temporal: UpdateSchedule); conflict token uyuşmazsa Rejected.</summary>
    public FlowOpResult UpdateSchedule(Schedule schedule, long? conflictToken, Memo? memo, SearchAttributes? searchAttributes, DateTimeOffset now)
    {
        ArgumentNullException.ThrowIfNull(schedule);
        if (!IsRunning)
        {
            return FlowOpResult.Closed;
        }
        if (!IsSchedule)
        {
            return FlowOpResult.Stale;
        }
        var data = ScheduleData;
        if (conflictToken is { } token && token != data.ConflictToken)
        {
            return FlowOpResult.Rejected;
        }
        ProcessSchedule(now); // geçen anlar eski tanımla işlenir (geç kalmış uyanma kaybolmasın)
        data.Schedule = schedule;
        data.ConflictToken++;
        data.Info.UpdateTime = Timestamp.FromDateTimeOffset(now);
        if (memo is not null)
        {
            Info.Memo = memo.Fields.Count > 0 ? memo : null;
        }
        if (searchAttributes is not null)
        {
            Info.SearchAttributes = WithoutEmpty(searchAttributes);
        }
        // Yeni tanım şu andan itibaren (Temporal: güncellemeden önceki anlar yeniden üretilmez).
        if (data.LastProcessedTime.ToDateTimeOffset() < now)
        {
            data.LastProcessedTime = Timestamp.FromDateTimeOffset(now);
        }
        data.WakeTime = null;
        ProcessSchedule(now);
        return FlowOpResult.Ok;
    }

    /// <summary>Yama (Temporal: PatchSchedule): hemen tetikle, backfill, duraklat, devam ettir.</summary>
    public FlowOpResult PatchSchedule(SchedulePatch patch, DateTimeOffset now)
    {
        ArgumentNullException.ThrowIfNull(patch);
        if (!IsRunning)
        {
            return FlowOpResult.Closed;
        }
        if (!IsSchedule)
        {
            return FlowOpResult.Stale;
        }
        ProcessSchedule(now); // önce geçen anlar (elle tetikleme eski anların önüne geçmesin)
        ApplyPatch(patch, now);
        ProcessSchedule(now);
        return FlowOpResult.Ok;
    }

    /// <summary>Temporal'ın processPatch sırası: tetikleme, backfill'ler, duraklatma/devam (her biri çakışma belirtecini artırır).</summary>
    private void ApplyPatch(SchedulePatch patch, DateTimeOffset now)
    {
        var data = ScheduleData;
        if (patch.TriggerImmediately is { } trigger)
        {
            var policy = trigger.OverlapPolicy == ScheduleOverlapPolicy.Unspecified ? data.Schedule.Policies.OverlapPolicy : trigger.OverlapPolicy;
            var at = trigger.ScheduledTime?.ToDateTimeOffset() ?? now;
            Buffer(at, now, policy, manual: true);
        }
        foreach (var backfill in patch.BackfillRequest)
        {
            if (backfill.StartTime is null || backfill.EndTime is null)
            {
                continue;
            }
            if (data.Backfills.Count >= ScheduleMaxBuffer)
            {
                data.Info.BufferDropped++; // Temporal: backfill isteği taşması
                continue;
            }
            var policy = backfill.OverlapPolicy == ScheduleOverlapPolicy.Unspecified ? data.Schedule.Policies.OverlapPolicy : backfill.OverlapPolicy;
            data.Backfills.Add(new ScheduleBackfill
            {
                StartTime = backfill.StartTime,
                EndTime = backfill.EndTime,
                OverlapPolicy = (int)policy,
                // İmleç başlangıcın bir milisaniye öncesi: başlangıç anı da dahil (Temporal 1.24+).
                Cursor = Timestamp.FromDateTimeOffset(backfill.StartTime.ToDateTimeOffset() is var bs && bs > DateTimeOffset.MinValue.AddMilliseconds(1) ? bs.AddMilliseconds(-1) : bs),
            });
        }
        var state = data.Schedule.State;
        if (patch.Pause.Length > 0)
        {
            state.Paused = true;
            state.Notes = patch.Pause;
            data.WakeTime = null;
            data.ConflictToken++;
        }
        if (patch.Unpause.Length > 0)
        {
            if (state.Paused)
            {
                // Duraklatılmışken geçen anlar telafi edilmez.
                data.LastProcessedTime = Timestamp.FromDateTimeOffset(now);
            }
            state.Paused = false;
            state.Notes = patch.Unpause;
            data.WakeTime = null;
            data.ConflictToken++;
        }
    }
}
