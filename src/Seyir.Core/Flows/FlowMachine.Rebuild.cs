using Google.Protobuf;
using Google.Protobuf.WellKnownTypes;
using Seyir.Protocol.Persistence;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.History.V1;

namespace Seyir.Core.Flows;

/// <summary>Journal'ın bir düğümü: ilk olayının kimliği ve olayları (reset'in yeniden kurması düğüm düğüm ilerler).</summary>
public sealed record JournalNode(long NodeId, IReadOnlyList<HistoryEvent> Events);

/// <summary>Reset bu noktaya yapılamaz (geçerli bir turn sonu değil, düğüm sınırında değil, desteklenmeyen durum).</summary>
public sealed class ResetRefusedException(string message) : Exception(message);

/// <summary>
/// Reset için durumun yeniden kurulması (Temporal: StateRebuilder ve TaskRefresher). Geçmiş [1, R) düğüm düğüm
/// katlanır; kayıtlar canlı yolun kurucularıyla oluşturulur (step, timer, dış iş), bitenler silinir. Temporal gibi
/// bilinçli kayıplar: bekleyen step'ler ilk denemeden ve şimdiden yeniden zamanlanır, sticky kapanır, gelen kutusu boş.
/// Signal istek kimlikleri olaylardan geri gelir (tekrar eden signal reset'ten sonra da bir kez yazılır). Seyir ActivityTaskStarted'ı sonuçla yazdığı için "başlamış activity" durumu yoktur.
/// </summary>
public sealed partial class FlowMachine
{
    /// <summary>
    /// Base run'ın geçmişinden [1, <paramref name="resetPoint"/>) yeni run'ın durumunu kurar. R bir düğümün başıdır; R-1
    /// bir turn'ün WorkflowTaskStarted ya da (henüz başlamamışsa) WorkflowTaskScheduled olayıdır (Temporal: R aralığı
    /// [Scheduled+1, Started+1]). Sonuç makinede turn o durumdadır ve hiçbir olay yazılmamıştır; bekleyen işlerin görevleri <paramref name="now"/>'dan
    /// yeniden kurulmuştur. Bekleyen child'lar devralınır (Temporal: allowResetWithPendingChildren varsayılanı).
    /// </summary>
    /// <param name="baseInfo">Base run'ın kaydı (değişmez alanlar ve dalın atası için).</param>
    /// <param name="nodes">[1, R) düğümleri, sırayla (son düğüm R'den önce biter).</param>
    /// <param name="resetPoint">R: reset noktası (turn sonu olayı); yeni run'ın ilk yeni olayı bu kimliği alır.</param>
    /// <param name="anchorTxnId">R'den önceki son geçerli düğümün txn'i: yeni dalın ilk düğümü buna bağlanır.</param>
    /// <param name="newRunId">Yeni run'ın kimliği.</param>
    /// <param name="newBranchId">Yeni dal: her reset denemesi yenisini alır (başarısız deneme canlı dalda iz bırakmaz).</param>
    /// <param name="requestId">Reset isteğinin kimliği (tekrar engelleme).</param>
    /// <param name="now">Görevlerin yeniden kurulduğu an.</param>
    /// <param name="limits">Makinenin sınırları.</param>
    public static FlowMachine Rebuild(FlowInfo baseInfo, IReadOnlyList<JournalNode> nodes, long resetPoint, long anchorTxnId,
        Guid newRunId, Guid newBranchId, string requestId, DateTimeOffset now, FlowMachineLimits? limits = null)
    {
        ArgumentNullException.ThrowIfNull(baseInfo);
        ArgumentNullException.ThrowIfNull(nodes);
        if (nodes.Count == 0 || nodes[0].NodeId != 1)
        {
            throw new ResetRefusedException("Reset history must start at event 1.");
        }

        var info = baseInfo.Clone();
        // Memo ve arama öznitelikleri R'deki hallerine: başlangıçtakinden, olaylar fold edilirken birleşir.
        info.Memo = nodes.Count > 0 && nodes[0].Events.Count > 0 ? nodes[0].Events[0].WorkflowExecutionStartedEventAttributes?.Memo?.Clone() : null;
        info.SearchAttributes = nodes.Count > 0 && nodes[0].Events.Count > 0 ? nodes[0].Events[0].WorkflowExecutionStartedEventAttributes?.SearchAttributes?.Clone() : null;
        info.OriginalRunId = OriginalRunIdOf(baseInfo); // soy devralınır (Temporal: OriginalExecutionRunId)
        info.ResetPointEventId = resetPoint;
        info.ResetRunId = "";
        info.RunId = newRunId.ToString();
        info.CreateRequestId = requestId;
        info.Status = (int)WorkflowExecutionStatus.Running;
        info.CloseTime = null;
        info.ChainStartTime = Timestamp.FromDateTimeOffset(ChainStartOf(baseInfo)); // zincir başlangıcı korunur (kurallar)
        info.StartTime = Timestamp.FromDateTimeOffset(now);
        info.ExecutionTime = Timestamp.FromDateTimeOffset(now);
        info.FirstTurnTime = null;
        info.Turn = null;
        info.WaitReasons = 0;
        info.StateTransitionCount = 0; // Temporal: reset run'ı yeni mutable state'tir, sayaç sıfırdan başlar
        info.WaitingSince = null;
        info.LastCompletedTurnStartedId = 0;
        info.HistorySizeBytes = 0;
        info.SignalCount = 0;
        info.SignalRequestIds.Clear();
        // Workflow'u başlatan istek: tekrarı yeni run'ı bulsun (StartedByRequest).
        string startRequest = baseInfo.AttachedRequests.FirstOrDefault(r => r.EventId == 1)?.RequestId ?? baseInfo.CreateRequestId;
        info.AttachedRequests.Clear();
        if (startRequest.Length > 0)
        {
            info.AttachedRequests.Add(new AttachedRequest { RequestId = startRequest, EventId = 1 });
        }
        info.CancelRequested = false;
        info.Pause = null; // Temporal: reset run'ı duraklatmayı devralmaz
        // Tabanın silme isteği yeni run'a geçmez: geçseydi yeni run kapanınca saklama alarmı kurulmaz, hiç silinmezdi.
        info.DeletionRequested = false;
        info.Updates.Clear();
        info.StickyTaskQueue = "";
        info.StickyScheduleToStart = null;
        if (info.ExecutionTimeout is { } total && total.ToTimeSpan() > TimeSpan.Zero)
        {
            // Zincir süresi reset'ten yeniden sayılır (Temporal: RefreshExpirationTimeoutTask); yoksa süresi dolmuş bir
            // workflow'un reset'i hemen zaman aşımına düşerdi.
            info.ExecutionExpirationTime = Timestamp.FromDateTimeOffset(now + total.ToTimeSpan());
        }
        info.JournalBranchId = ByteString.CopyFrom(newBranchId.ToByteArray());
        info.LastJournalTxnId = anchorTxnId;
        info.LastJournalNodeId = nodes[^1].NodeId;
        ForkAncestors(baseInfo, info, resetPoint);

        var machine = new FlowMachine(info, nextEventId: resetPoint, [], [], [], [], limits ?? FlowMachineLimits.Default);
        long expected = 1;
        foreach (var node in nodes)
        {
            if (node.Events.Count == 0 || node.Events[0].EventId != node.NodeId)
            {
                throw new InvalidOperationException($"Journal node {node.NodeId} does not start with its own event.");
            }
            foreach (var e in node.Events)
            {
                if (e.EventId >= resetPoint)
                {
                    throw new ResetRefusedException($"Reset point {resetPoint} is not at a journal node boundary.");
                }
                if (e.EventId != expected)
                {
                    throw new InvalidOperationException($"Reset history expected event {expected}, found {e.EventId}.");
                }
                expected++;
                info.HistorySizeBytes += e.CalculateSize();
                machine.Fold(e, node.NodeId, now);
            }
        }
        if (expected != resetPoint)
        {
            throw new ResetRefusedException($"Reset history ends at event {expected - 1}, before the reset point {resetPoint}.");
        }
        if (info.Turn is not { } turn
            || (turn.StartedEventId > 0 ? turn.StartedEventId : turn.ScheduledEventId) != resetPoint - 1)
        {
            throw new ResetRefusedException("The reset point must directly follow a workflow task's scheduled or started event.");
        }
        machine._unstartedSteps = machine._steps.Count;
        machine.RefreshTasks(now);
        machine._catalogChanged = true;
        return machine;
    }

    /// <summary>
    /// Yeni dalın ataları (Temporal: ForkHistoryBranch): base'in R'den önceki ataları (sonuncusu R'de kesilir) ve base
    /// dalının kendi parçası (R ondan sonraysa).
    /// </summary>
    private static void ForkAncestors(FlowInfo baseInfo, FlowInfo info, long resetPoint)
    {
        info.JournalAncestors.Clear();
        long end = 1;
        foreach (var a in baseInfo.JournalAncestors)
        {
            if (a.BeginNode >= resetPoint)
            {
                break;
            }
            var kept = a.Clone();
            kept.EndNode = Math.Min(a.EndNode, resetPoint);
            info.JournalAncestors.Add(kept);
            end = kept.EndNode;
        }
        if (resetPoint > end)
        {
            info.JournalAncestors.Add(new JournalAncestor { BranchId = baseInfo.JournalBranchId, BeginNode = end, EndNode = resetPoint });
        }
    }

    /// <summary>Bir olayı duruma katlar. <paramref name="nodeId"/>: olayın düğümünün başı (yazı başı işaretçileri için).</summary>
    private void Fold(HistoryEvent e, long nodeId, DateTimeOffset now)
    {
        var at = e.EventTime?.ToDateTimeOffset() ?? now;
        switch (e.EventType)
        {
            case EventType.WorkflowExecutionStarted when e.WorkflowExecutionStartedEventAttributes.CompletionCallbacks.Count > 0:
                AddCallbacks(e.WorkflowExecutionStartedEventAttributes.CompletionCallbacks, Info.AttachedRequests.FirstOrDefault()?.RequestId ?? "", at);
                break;
            case EventType.WorkflowTaskScheduled:
                var s = e.WorkflowTaskScheduledEventAttributes;
                Info.Turn = new TurnInfo
                {
                    ScheduledEventId = e.EventId,
                    Attempt = s.Attempt > 0 ? s.Attempt : 1,
                    ScheduledTime = e.EventTime,
                    StartToCloseTimeout = s.StartToCloseTimeout ?? Info.TurnTimeout,
                    TaskQueue = Info.TaskQueue, // sticky kapanır
                };
                break;
            case EventType.WorkflowTaskStarted when Info.Turn is { } turn:
                turn.StartedEventId = e.EventId;
                turn.RequestId = e.WorkflowTaskStartedEventAttributes.RequestId;
                turn.StartedTime = e.EventTime;
                break;
            case EventType.WorkflowTaskCompleted:
                Info.LastCompletedTurnStartedId = e.WorkflowTaskCompletedEventAttributes.StartedEventId;
                Info.Turn = null;
                break;
            case EventType.WorkflowTaskFailed or EventType.WorkflowTaskTimedOut:
                Info.Turn = null;
                break;

            case EventType.ActivityTaskScheduled:
                // Bilinçli kayıp: bekleyen step ilk denemeden ve şimdiden yeniden zamanlanır (Temporal: failInflightActivity).
                _steps[e.EventId] = NewStep(e.EventId, e.ActivityTaskScheduledEventAttributes.Clone(), now);
                MarkInputChanged(e.EventId);
                break;
            case EventType.ActivityTaskCancelRequested when _steps.TryGetValue(e.ActivityTaskCancelRequestedEventAttributes.ScheduledEventId, out var canceling):
                canceling.CancelRequestedEventId = e.EventId;
                break;
            case EventType.ActivityTaskCompleted:
                _steps.Remove(e.ActivityTaskCompletedEventAttributes.ScheduledEventId);
                break;
            case EventType.ActivityTaskFailed:
                _steps.Remove(e.ActivityTaskFailedEventAttributes.ScheduledEventId);
                break;
            case EventType.ActivityTaskTimedOut:
                _steps.Remove(e.ActivityTaskTimedOutEventAttributes.ScheduledEventId);
                break;
            case EventType.ActivityTaskCanceled:
                _steps.Remove(e.ActivityTaskCanceledEventAttributes.ScheduledEventId);
                break;

            case EventType.TimerStarted:
                _alarms[e.TimerStartedEventAttributes.TimerId] = NewTimer(e.TimerStartedEventAttributes, e.EventId, at);
                break;
            case EventType.TimerFired:
                _alarms.Remove(e.TimerFiredEventAttributes.TimerId);
                break;
            case EventType.TimerCanceled:
                _alarms.Remove(e.TimerCanceledEventAttributes.TimerId);
                break;

            case EventType.SignalExternalWorkflowExecutionInitiated:
                var signal = e.SignalExternalWorkflowExecutionInitiatedEventAttributes;
#pragma warning disable CS0612 // namespace ve control alanları Temporal'da kullanımdan kalktı; olaylarda yine yazılıyor
                _links[e.EventId] = NewLink(LinkKind.Signal, e.EventId, signal.Namespace, signal.NamespaceId, signal.WorkflowExecution.Clone(),
                    signal.Control, nodeId);
                break;
            case EventType.RequestCancelExternalWorkflowExecutionInitiated:
                var cancel = e.RequestCancelExternalWorkflowExecutionInitiatedEventAttributes;
                _links[e.EventId] = NewLink(LinkKind.Cancel, e.EventId, cancel.Namespace, cancel.NamespaceId, cancel.WorkflowExecution.Clone(),
                    cancel.Control, nodeId);
                break;
            case EventType.StartChildWorkflowExecutionInitiated:
                var child = e.StartChildWorkflowExecutionInitiatedEventAttributes;
                var childLink = NewLink(LinkKind.Child, e.EventId, child.Namespace, child.NamespaceId,
                    new Temporalio.Api.Common.V1.WorkflowExecution { WorkflowId = child.WorkflowId }, child.Control, nodeId);
                childLink.WorkflowType = child.WorkflowType?.Name ?? "";
                childLink.ParentClosePolicy = (int)child.ParentClosePolicy;
                _links[e.EventId] = childLink;
#pragma warning restore CS0612
                break;
            case EventType.ChildWorkflowExecutionStarted:
                var childStarted = e.ChildWorkflowExecutionStartedEventAttributes;
                if (_links.TryGetValue(childStarted.InitiatedEventId, out var startedLink) && startedLink.Kind == LinkKind.Child)
                {
                    // Devralınan başlamış child (Temporal: ReplicateChildWorkflowExecutionStartedEvent).
                    startedLink.StartedRunId = childStarted.WorkflowExecution.RunId;
                    startedLink.Execution.RunId = childStarted.WorkflowExecution.RunId;
                    startedLink.StartedEventId = e.EventId;
                }
                break;
            case EventType.ExternalWorkflowExecutionSignaled:
                _links.Remove(e.ExternalWorkflowExecutionSignaledEventAttributes.InitiatedEventId);
                break;
            case EventType.SignalExternalWorkflowExecutionFailed:
                _links.Remove(e.SignalExternalWorkflowExecutionFailedEventAttributes.InitiatedEventId);
                break;
            case EventType.ExternalWorkflowExecutionCancelRequested:
                _links.Remove(e.ExternalWorkflowExecutionCancelRequestedEventAttributes.InitiatedEventId);
                break;
            case EventType.RequestCancelExternalWorkflowExecutionFailed:
                _links.Remove(e.RequestCancelExternalWorkflowExecutionFailedEventAttributes.InitiatedEventId);
                break;
            case EventType.StartChildWorkflowExecutionFailed:
                _links.Remove(e.StartChildWorkflowExecutionFailedEventAttributes.InitiatedEventId);
                break;
            case EventType.ChildWorkflowExecutionCompleted:
                _links.Remove(e.ChildWorkflowExecutionCompletedEventAttributes.InitiatedEventId);
                break;
            case EventType.ChildWorkflowExecutionFailed:
                _links.Remove(e.ChildWorkflowExecutionFailedEventAttributes.InitiatedEventId);
                break;
            case EventType.ChildWorkflowExecutionCanceled:
                _links.Remove(e.ChildWorkflowExecutionCanceledEventAttributes.InitiatedEventId);
                break;
            case EventType.ChildWorkflowExecutionTimedOut:
                _links.Remove(e.ChildWorkflowExecutionTimedOutEventAttributes.InitiatedEventId);
                break;
            case EventType.ChildWorkflowExecutionTerminated:
                _links.Remove(e.ChildWorkflowExecutionTerminatedEventAttributes.InitiatedEventId);
                break;

            case EventType.UpsertWorkflowSearchAttributes:
                MergeSearchAttributes(e.UpsertWorkflowSearchAttributesEventAttributes.SearchAttributes);
                break;
            case EventType.WorkflowPropertiesModified:
                MergeMemo(e.WorkflowPropertiesModifiedEventAttributes.UpsertedMemo);
                break;
            case EventType.WorkflowExecutionSignaled:
                Info.SignalCount++;
                if (e.WorkflowExecutionSignaledEventAttributes.RequestId is { Length: > 0 } signalRequest && !Info.SignalRequestIds.Contains(signalRequest))
                {
                    Info.SignalRequestIds.Add(signalRequest);
                }
                break;
            case EventType.WorkflowExecutionOptionsUpdated:
                if (e.WorkflowExecutionOptionsUpdatedEventAttributes.AttachedRequestId is { Length: > 0 } attached && !HasAttachedRequest(attached))
                {
                    Info.AttachedRequests.Add(new AttachedRequest { RequestId = attached, EventId = e.EventId });
                    AddCallbacks(e.WorkflowExecutionOptionsUpdatedEventAttributes.AttachedCompletionCallbacks, attached, at);
                }
                break;
            case EventType.WorkflowExecutionCancelRequested:
                Info.CancelRequested = true;
                break;
            case EventType.WorkflowExecutionUpdateAdmitted:
                Info.Updates[e.WorkflowExecutionUpdateAdmittedEventAttributes.Request.Meta.UpdateId] = new UpdateRecord { AdmittedEventId = e.EventId };
                break;
            case EventType.WorkflowExecutionUpdateAccepted:
                string acceptedId = e.WorkflowExecutionUpdateAcceptedEventAttributes.ProtocolInstanceId;
                if (Info.Updates.TryGetValue(acceptedId, out var admitted))
                {
                    admitted.AcceptedEventId = e.EventId;
                }
                else
                {
                    Info.Updates[acceptedId] = new UpdateRecord { AcceptedEventId = e.EventId };
                }
                break;
            case EventType.WorkflowExecutionUpdateCompleted
                when Info.Updates.TryGetValue(e.WorkflowExecutionUpdateCompletedEventAttributes.Meta.UpdateId, out var update):
                update.CompletedEventId = e.EventId;
                update.CompletedBatchId = nodeId; // düğüm başı: sonuç buradan okunur
                break;

            case EventType.NexusOperationScheduled or EventType.NexusOperationStarted or EventType.NexusOperationCompleted
                or EventType.NexusOperationFailed or EventType.NexusOperationCanceled or EventType.NexusOperationTimedOut
                or EventType.NexusOperationCancelRequested or EventType.NexusOperationCancelRequestCompleted or EventType.NexusOperationCancelRequestFailed:
                FoldNexus(e, nodeId, now);
                break;
        }
    }

    /// <summary>
    /// Bekleyen işlerin görevlerini <paramref name="now"/>'dan yeniden kurar (Temporal: TaskRefresher): step'lerin
    /// dağıtımı ve süreleri, timer alarmları (geçmiş olanlar hemen ateşlenir), dış işlerin teslimi ve run'ın süresi.
    /// Turn'ün görevi reset'in yazdığı yeni turn'le gelir.
    /// </summary>
    private void RefreshTasks(DateTimeOffset now)
    {
        foreach (var step in _steps.Values)
        {
            Pending.UpsertSteps.Add(step.ScheduledEventId);
            AddStepTasks(step, now);
        }
        foreach (var alarm in _alarms.Values)
        {
            Pending.UpsertAlarms.Add(alarm.TimerId);
            AddTimerTask(alarm);
        }
        foreach (var link in _links.Values)
        {
            Pending.UpsertLinks.Add(link.InitiatedEventId);
            // Başlamamış child yeniden başlatılır (çalışan aynı child'a bağlanılır); başlamışın canlılığı doğrulanır (base
            // kapalıyken gelen kapanış bildirimi düşmüş olabilir).
            AddRelayTask(link.InitiatedEventId, now);
        }
        foreach (var operation in NexusOperations.Values)
        {
            Pending.UpsertNexus.Add(operation.ScheduledEventId);
            AddNexusTasks(operation, now);
        }
        // Run süresi yeni run'dan sayılır; zincirin bitişini aşamaz.
        DateTimeOffset? runEnd = Info.RunTimeout is { } run && run.ToTimeSpan() > TimeSpan.Zero ? now + run.ToTimeSpan() : null;
        if (Info.ExecutionExpirationTime?.ToDateTimeOffset() is { } chainEnd && (runEnd is null || chainEnd < runEnd))
        {
            runEnd = chainEnd;
        }
        if (runEnd is { } end)
        {
            AddAlarmTask(end, NewAlarmRecord(r => r.RunTimeout = new RunTimeout()));
        }
    }
}
