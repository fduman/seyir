using Grpc.Core;
using Temporalio.Api.Activity.V1;
using Temporalio.Api.Failure.V1;
using Temporalio.Api.WorkflowService.V1;

namespace Seyir.Ui.Services;

/// <summary>Arayüzden yapılan activity işlemleri; son üçü yalnızca standalone activity içindir.</summary>
public enum ActivityOp { Pause, Unpause, Reset, Options, Complete, Fail, Cancel, Terminate, Delete }

/// <summary>
/// İşlemin hedefi. <paramref name="WorkflowId"/> boşsa standalone activity (<paramref name="RunId"/> onun run'ı), değilse o
/// workflow run'ının bekleyen activity'si. <paramref name="Started"/>: deneme şu an bir worker'da.
/// </summary>
public sealed record ActivityTarget(string Namespace, string WorkflowId, string RunId, string ActivityId, bool Paused, bool Started, ActivityOptions? Options)
{
    public bool Standalone => WorkflowId.Length == 0;
}

/// <summary>Activity işlemlerinin hata açıklaması.</summary>
public static class ActivityOpText
{
    public static (string Title, string Detail) Explain(RpcException e, ActivityOp op)
    {
        ArgumentNullException.ThrowIfNull(e);
        return e.StatusCode switch
        {
            StatusCode.NotFound when op == ActivityOp.Fail => ("Çalışan deneme yok",
                "Yalnızca bir worker'da çalışan deneme başarısız sayılabilir. Activity bu arada bitmiş ya da yeniden denemeyi bekliyor olabilir."),
            StatusCode.NotFound => ("Activity artık beklemiyor", "Bitmiş ya da silinmiş olabilir; sayfayı yenileyin."),
            StatusCode.InvalidArgument => ("Sunucu isteği reddetti", UiErrors.Of(e)),
            _ => ("İşlem yapılamadı", UiErrors.Of(e)),
        };
    }
}

public sealed partial class SeyirApi
{
    /// <summary>Temporal: PauseActivityExecution. Çalışan deneme kesilmez; worker heartbeat'te öğrenir, yeni deneme başlamaz.</summary>
    public async Task PauseActivityAsync(ActivityTarget target, string reason, string requestId, CancellationToken ct)
    {
        RequireWritable();
        ArgumentNullException.ThrowIfNull(target);
        await workflows.PauseActivityExecutionAsync(new PauseActivityExecutionRequest
        {
            Namespace = target.Namespace, WorkflowId = target.WorkflowId, RunId = target.RunId, ActivityId = target.ActivityId,
            Identity = Identity, Reason = reason.Trim(), RequestId = requestId,
        }, deadline: Deadline, cancellationToken: ct);
    }

    /// <summary>Temporal: UnpauseActivityExecution.</summary>
    public async Task UnpauseActivityAsync(ActivityTarget target, string requestId, CancellationToken ct)
    {
        RequireWritable();
        ArgumentNullException.ThrowIfNull(target);
        await workflows.UnpauseActivityExecutionAsync(new UnpauseActivityExecutionRequest
        {
            Namespace = target.Namespace, WorkflowId = target.WorkflowId, RunId = target.RunId, ActivityId = target.ActivityId,
            Identity = Identity, RequestId = requestId,
        }, deadline: Deadline, cancellationToken: ct);
    }

    /// <summary>Temporal: ResetActivityExecution (deneme sayısı 1'e döner, bekleme atlanır).</summary>
    public async Task ResetActivityAsync(ActivityTarget target, bool resetHeartbeat, bool keepPaused, bool restoreOptions, string requestId, CancellationToken ct)
    {
        RequireWritable();
        ArgumentNullException.ThrowIfNull(target);
        await workflows.ResetActivityExecutionAsync(new ResetActivityExecutionRequest
        {
            Namespace = target.Namespace, WorkflowId = target.WorkflowId, RunId = target.RunId, ActivityId = target.ActivityId,
            Identity = Identity, ResetHeartbeat = resetHeartbeat, KeepPaused = keepPaused, RestoreOriginalOptions = restoreOptions, RequestId = requestId,
        }, deadline: Deadline, cancellationToken: ct);
    }

    /// <summary>
    /// Temporal: UpdateActivityExecutionOptions; yalnızca değişen alanlar. <paramref name="draft"/> null ise activity
    /// planlandığı andaki ayarlarına döner.
    /// </summary>
    public async Task UpdateActivityOptionsAsync(ActivityTarget target, ActivityOptionsDraft? draft, string requestId, CancellationToken ct)
    {
        RequireWritable();
        ArgumentNullException.ThrowIfNull(target);
        var request = new UpdateActivityExecutionOptionsRequest
        {
            Namespace = target.Namespace, WorkflowId = target.WorkflowId, RunId = target.RunId, ActivityId = target.ActivityId,
            Identity = Identity, RestoreOriginal = draft is null, RequestId = requestId,
        };
        if (draft is not null)
        {
            (request.ActivityOptions, request.UpdateMask) = draft.Changes(ActivityOptionsDraft.Of(target.Options));
        }
        await workflows.UpdateActivityExecutionOptionsAsync(request, deadline: Deadline, cancellationToken: ct);
    }

    /// <summary>
    /// Temporal: RespondActivityTaskCompletedById; başlamamış activity de tamamlanır. <paramref name="json"/> boşsa sonuçsuz,
    /// geçersizse <see cref="System.Text.Json.JsonException"/>.
    /// </summary>
    public async Task CompleteActivityAsync(ActivityTarget target, string? json, CancellationToken ct)
    {
        RequireWritable();
        ArgumentNullException.ThrowIfNull(target);
        await workflows.RespondActivityTaskCompletedByIdAsync(new RespondActivityTaskCompletedByIdRequest
        {
            Namespace = target.Namespace, WorkflowId = target.WorkflowId, RunId = target.RunId, ActivityId = target.ActivityId,
            Identity = Identity, Result = PayloadText.JsonPayloads(json),
        }, deadline: Deadline, cancellationToken: ct);
    }

    /// <summary>Temporal: RespondActivityTaskFailedById; yalnızca bir worker'da çalışan deneme için.</summary>
    public async Task FailActivityAsync(ActivityTarget target, string message, string type, bool retry, CancellationToken ct)
    {
        RequireWritable();
        ArgumentNullException.ThrowIfNull(target);
        await workflows.RespondActivityTaskFailedByIdAsync(new RespondActivityTaskFailedByIdRequest
        {
            Namespace = target.Namespace, WorkflowId = target.WorkflowId, RunId = target.RunId, ActivityId = target.ActivityId,
            Identity = Identity,
            Failure = new Failure
            {
                Message = message.Trim(), Source = Identity,
                ApplicationFailureInfo = new ApplicationFailureInfo { Type = type.Trim(), NonRetryable = !retry },
            },
        }, deadline: Deadline, cancellationToken: ct);
    }

    /// <summary>Temporal: RequestCancelActivityExecution (standalone).</summary>
    public async Task CancelActivityAsync(ActivityTarget target, string reason, string requestId, CancellationToken ct)
    {
        RequireWritable();
        ArgumentNullException.ThrowIfNull(target);
        await workflows.RequestCancelActivityExecutionAsync(new RequestCancelActivityExecutionRequest
        {
            Namespace = target.Namespace, RunId = target.RunId, ActivityId = target.ActivityId, Identity = Identity, Reason = reason.Trim(), RequestId = requestId,
        }, deadline: Deadline, cancellationToken: ct);
    }

    /// <summary>Temporal: TerminateActivityExecution (standalone).</summary>
    public async Task TerminateActivityAsync(ActivityTarget target, string reason, string requestId, CancellationToken ct)
    {
        RequireWritable();
        ArgumentNullException.ThrowIfNull(target);
        await workflows.TerminateActivityExecutionAsync(new TerminateActivityExecutionRequest
        {
            Namespace = target.Namespace, RunId = target.RunId, ActivityId = target.ActivityId, Identity = Identity, Reason = reason.Trim(), RequestId = requestId,
        }, deadline: Deadline, cancellationToken: ct);
    }

    /// <summary>Temporal: DeleteActivityExecution (standalone; çalışıyorsa önce sonlandırılır).</summary>
    public async Task DeleteActivityAsync(ActivityTarget target, CancellationToken ct)
    {
        RequireWritable();
        ArgumentNullException.ThrowIfNull(target);
        await workflows.DeleteActivityExecutionAsync(new DeleteActivityExecutionRequest { Namespace = target.Namespace, RunId = target.RunId, ActivityId = target.ActivityId },
            deadline: Deadline, cancellationToken: ct);
    }
}
