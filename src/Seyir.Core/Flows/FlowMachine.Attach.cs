using Seyir.Protocol.Persistence;
using Temporalio.Api.Common.V1;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.History.V1;

namespace Seyir.Core.Flows;

/// <summary>Çalışan run'a başka bir başlatma isteğinin eklenmesi (Temporal: OnConflictOptions).</summary>
public sealed partial class FlowMachine
{
    /// <summary>Bu istek kimliği run'a sonradan eklendi mi (run'ı doğuran istek <see cref="FlowInfo.CreateRequestId"/>'dedir).</summary>
    public bool HasAttachedRequest(string requestId) => FindAttachedRequest(requestId) is not null;

    private AttachedRequest? FindAttachedRequest(string requestId)
    {
        if (string.IsNullOrEmpty(requestId))
        {
            return null;
        }
        foreach (var attached in Info.AttachedRequests)
        {
            if (attached.RequestId == requestId)
            {
                return attached;
            }
        }
        return null;
    }

    /// <summary>
    /// Başlatma isteğini çalışan run'a ekler (Temporal: handleUseExistingWorkflowOnConflictOptions): istek kimliği kaydedilir
    /// ve <c>WorkflowExecutionOptionsUpdated</c> yazılır. Turn zamanlamaz; turn çalışıyorsa olay gelen kutusunda bekler.
    /// Aynı istek zaten ekliyse (kapanmış run'da da) yazmadan <see cref="FlowOpResult.Ok"/>.
    /// </summary>
    /// <param name="requestId">Eklenecek istek kimliği; boşsa yalnızca linkler.</param>
    public FlowOpResult AttachToRun(string requestId, IReadOnlyList<Link> links, DateTimeOffset now)
    {
        ArgumentNullException.ThrowIfNull(requestId);
        ArgumentNullException.ThrowIfNull(links);
        if (HasAttachedRequest(requestId))
        {
            return FlowOpResult.Ok;
        }
        if (!IsRunning)
        {
            return FlowOpResult.Closed;
        }
        if (requestId.Length == 0 && links.Count == 0)
        {
            return FlowOpResult.Ok; // eklenecek bir şey yok (Temporal boş bir olay yazar)
        }
        int buffered = _inbox.Count + PendingView.NewInbox.Count;
        if (Info.AttachedRequests.Count >= _limits.MaxAttachedRequests
            || NextEventId - 1 + buffered + SignalHistoryHeadroom > _limits.MaxHistoryEvents)
        {
            return FlowOpResult.Invalid; // kalıcı ret: run bu istekleri artık taşıyamaz
        }
        if (TurnInFlight && buffered >= _limits.MaxBufferedSignals)
        {
            return FlowOpResult.LimitExceeded;
        }
        AddQuietEvent(OptionsUpdatedEvent(requestId, links, now));
        UpdateWaitReasons(now);
        return FlowOpResult.Ok;
    }

    /// <summary>İstek kimliğini kaydeder ve olayını kurar; olayın kimliği yazılırken işlenir (<see cref="RecordAttachedRequest"/>).</summary>
    private HistoryEvent OptionsUpdatedEvent(string requestId, IEnumerable<Link> links, DateTimeOffset now)
    {
        if (requestId.Length > 0)
        {
            Info.AttachedRequests.Add(new AttachedRequest { RequestId = requestId });
        }
        var updated = NewEvent(EventType.WorkflowExecutionOptionsUpdated, now);
        updated.WorkerMayIgnore = true;
        updated.WorkflowExecutionOptionsUpdatedEventAttributes = new WorkflowExecutionOptionsUpdatedEventAttributes { AttachedRequestId = requestId };
        updated.Links.AddRange(links);
        return updated;
    }

    /// <summary>Journal'a yazılan olayın kimliğini eklenmiş istek kaydına işler (gelen kutusunda beklerken bilinmiyordu).</summary>
    private void RecordAttachedRequest(HistoryEvent e)
    {
        if (e.WorkflowExecutionOptionsUpdatedEventAttributes is { AttachedRequestId.Length: > 0 } updated
            && FindAttachedRequest(updated.AttachedRequestId) is { } attached)
        {
            attached.EventId = e.EventId;
        }
    }

    /// <summary>Reset'te taban run'ın R'den sonraki eklemesi yeni run'a (Temporal: reapplyEvents; hariç tutulamaz).</summary>
    private void ReapplyOptionsUpdated(HistoryEvent e, DateTimeOffset now)
    {
        string requestId = e.WorkflowExecutionOptionsUpdatedEventAttributes.AttachedRequestId;
        if (!HasAttachedRequest(requestId))
        {
            Append(OptionsUpdatedEvent(requestId, e.Links, now));
        }
    }

    /// <summary>Reset'te her durumda yeniden uygulanan ekleme olayı mı.</summary>
    internal static bool IsOptionsUpdated(HistoryEvent e) => e.EventType == EventType.WorkflowExecutionOptionsUpdated;
}
