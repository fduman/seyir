using Temporalio.Api.Enums.V1;
using Temporalio.Api.History.V1;

namespace Seyir.Ui.Services;

/// <summary>Geçmiş tablosundaki olayın tek satırlık özeti (activity tipi ve kimliği, timer, signal adı, child, hata).</summary>
public static class EventSummary
{
    public static string Of(HistoryEvent e)
    {
        ArgumentNullException.ThrowIfNull(e);
        return e.EventType switch
        {
            EventType.WorkflowExecutionStarted => $"{e.WorkflowExecutionStartedEventAttributes.WorkflowType?.Name} · {e.WorkflowExecutionStartedEventAttributes.TaskQueue?.Name}",
            EventType.ActivityTaskScheduled => $"{e.ActivityTaskScheduledEventAttributes.ActivityType?.Name} · {e.ActivityTaskScheduledEventAttributes.ActivityId}",
            EventType.ActivityTaskStarted => $"deneme {e.ActivityTaskStartedEventAttributes.Attempt} · {e.ActivityTaskStartedEventAttributes.Identity}",
            EventType.ActivityTaskFailed => e.ActivityTaskFailedEventAttributes.Failure?.Message ?? "",
            EventType.ActivityTaskTimedOut => e.ActivityTaskTimedOutEventAttributes.Failure?.Message ?? "",
            EventType.TimerStarted => $"{e.TimerStartedEventAttributes.TimerId} · {e.TimerStartedEventAttributes.StartToFireTimeout?.ToTimeSpan()}",
            EventType.TimerFired => e.TimerFiredEventAttributes.TimerId,
            EventType.WorkflowExecutionSignaled => e.WorkflowExecutionSignaledEventAttributes.SignalName,
            EventType.SignalExternalWorkflowExecutionInitiated => $"{e.SignalExternalWorkflowExecutionInitiatedEventAttributes.SignalName} → {e.SignalExternalWorkflowExecutionInitiatedEventAttributes.WorkflowExecution?.WorkflowId}",
            EventType.StartChildWorkflowExecutionInitiated => $"{e.StartChildWorkflowExecutionInitiatedEventAttributes.WorkflowType?.Name} · {e.StartChildWorkflowExecutionInitiatedEventAttributes.WorkflowId}",
            EventType.WorkflowTaskFailed => $"{e.WorkflowTaskFailedEventAttributes.Cause} · {e.WorkflowTaskFailedEventAttributes.Failure?.Message}",
            EventType.WorkflowExecutionFailed => e.WorkflowExecutionFailedEventAttributes.Failure?.Message ?? "",
            EventType.WorkflowExecutionTerminated => e.WorkflowExecutionTerminatedEventAttributes.Reason,
            EventType.WorkflowExecutionUpdateAccepted => e.WorkflowExecutionUpdateAcceptedEventAttributes.AcceptedRequest?.Input?.Name ?? "",
            EventType.MarkerRecorded => e.MarkerRecordedEventAttributes.MarkerName,
            _ => "",
        };
    }
}
