using System.Text;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.Failure.V1;
using Temporalio.Api.History.V1;

namespace Seyir.Ui.Services;

/// <summary>Kapanış olayından sonuç: başlık, metin ve varsa sonraki run (continue-as-new, retry, cron).</summary>
public sealed record WorkflowOutcome(string Label, string Text, string? NextRunId)
{
    public static readonly WorkflowOutcome None = new("Sonuç", "", null);

    public static WorkflowOutcome Of(HistoryEvent? close) => close?.EventType switch
    {
        EventType.WorkflowExecutionCompleted => new("Sonuç", PayloadText.Of(close.WorkflowExecutionCompletedEventAttributes.Result),
            Next(close.WorkflowExecutionCompletedEventAttributes.NewExecutionRunId)),
        EventType.WorkflowExecutionFailed => new("Hata", FailureText(close.WorkflowExecutionFailedEventAttributes.Failure),
            Next(close.WorkflowExecutionFailedEventAttributes.NewExecutionRunId)),
        EventType.WorkflowExecutionTimedOut => new("Zaman aşımı",
            $"Workflow zaman aşımına uğradı (yeniden deneme: {close.WorkflowExecutionTimedOutEventAttributes.RetryState}).",
            Next(close.WorkflowExecutionTimedOutEventAttributes.NewExecutionRunId)),
        EventType.WorkflowExecutionTerminated => new("Sonlandırma", TerminatedText(close.WorkflowExecutionTerminatedEventAttributes), null),
        EventType.WorkflowExecutionCanceled => new("İptal ayrıntısı", PayloadText.Of(close.WorkflowExecutionCanceledEventAttributes.Details), null),
        EventType.WorkflowExecutionContinuedAsNew => new("Continue-as-new girdisi", PayloadText.Of(close.WorkflowExecutionContinuedAsNewEventAttributes.Input),
            Next(close.WorkflowExecutionContinuedAsNewEventAttributes.NewExecutionRunId)),
        _ => None,
    };

    /// <summary>Hata zinciri: her nedenin tipi, mesajı ve yığın izi (SDK asıl hatayı nedenlere sarar).</summary>
    public static string FailureText(Failure? failure)
    {
        var text = new StringBuilder();
        for (int depth = 0; failure is not null && depth < 20; depth++, failure = failure.Cause)
        {
            if (depth > 0)
            {
                text.AppendLine().Append("Neden: ");
            }
            string type = failure.ApplicationFailureInfo?.Type is { Length: > 0 } t ? t : failure.FailureInfoCase.ToString();
            text.Append('[').Append(type).Append("] ").Append(failure.Message);
            if (!string.IsNullOrWhiteSpace(failure.StackTrace))
            {
                text.AppendLine().Append(failure.StackTrace.TrimEnd());
            }
        }
        return text.ToString();
    }

    private static string TerminatedText(WorkflowExecutionTerminatedEventAttributes a)
    {
        string details = PayloadText.Of(a.Details);
        return $"{a.Reason}{(a.Identity.Length > 0 ? $" ({a.Identity})" : "")}{(details.Length > 0 ? Environment.NewLine + details : "")}";
    }

    private static string? Next(string runId) => string.IsNullOrEmpty(runId) ? null : runId;
}
