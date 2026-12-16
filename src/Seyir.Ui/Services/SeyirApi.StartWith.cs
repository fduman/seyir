using System.Text;
using Google.Protobuf;
using Grpc.Core;
using Temporalio.Api.Common.V1;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.ErrorDetails.V1;
using Temporalio.Api.Update.V1;
using Temporalio.Api.WorkflowService.V1;

namespace Seyir.Ui.Services;

/// <summary>Başlatmayla birlikte gönderilen mesaj.</summary>
public enum StartWithKind
{
    None,
    Signal,
    Update,
}

/// <summary>Başlatma formunun "birlikte gönder" kısmı: workflow çalışmıyorsa başlatılır, mesaj her durumda iletilir.</summary>
public sealed class StartWithDraft
{
    public StartWithKind Kind { get; set; }
    public string Name { get; set; } = "";
    public string Input { get; set; } = "";
    public bool Spread { get; set; }

    /// <summary>Bkz. <see cref="StartDraft.Fingerprint"/>.</summary>
    public string Fingerprint() => Kind == StartWithKind.None ? "" : string.Join('\u001f', Kind, Name.Trim(), Input, Spread);
}

/// <summary>Update-with-start'ın sonucu: hangi run ve update'in cevabı.</summary>
public sealed record StartWithUpdateOutcome(StartOutcome Start, UpdateOutcome Update);

public sealed partial class SeyirApi
{
    /// <summary>
    /// Temporal: SignalWithStartWorkflowExecution. Workflow çalışıyorsa signal ona gider (<see cref="StartOutcome.Started"/>
    /// false), değilse yeni run signal'la birlikte doğar. Aynı istek kimliğiyle yeniden deneme signal'ı ikinci kez yazmaz.
    /// </summary>
    public async Task<StartOutcome> SignalWithStartAsync(string ns, StartDraft draft, StartWithDraft signal, string requestId, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(signal);
        RequireWritable();
        var start = StartRequest(ns, draft, requestId);
        var response = await workflows.SignalWithStartWorkflowExecutionAsync(new SignalWithStartWorkflowExecutionRequest
        {
            Namespace = ns,
            WorkflowId = start.WorkflowId,
            WorkflowType = start.WorkflowType,
            TaskQueue = start.TaskQueue,
            Input = start.Input,
            WorkflowRunTimeout = start.WorkflowRunTimeout,
            WorkflowExecutionTimeout = start.WorkflowExecutionTimeout,
            WorkflowTaskTimeout = start.WorkflowTaskTimeout,
            WorkflowIdReusePolicy = start.WorkflowIdReusePolicy,
            WorkflowIdConflictPolicy = start.WorkflowIdConflictPolicy,
            Identity = Identity,
            RequestId = requestId,
            SignalName = signal.Name.Trim(),
            SignalInput = JsonArgs(signal.Input, signal.Spread),
        }, deadline: Deadline, cancellationToken: ct);
        return new StartOutcome(start.WorkflowId, response.RunId, response.Started);
    }

    /// <summary>
    /// Update-with-start (Temporal: ExecuteMultiOperation), update bitene kadar bekler. Update kimliği istek kimliğidir:
    /// süre aşımından sonra aynı formu yeniden göndermek ikinci bir run ya da update doğurmaz, sonucu döner. Hata olursa
    /// <see cref="StartWithText.Explain"/> hangi işlemin başarısız olduğunu ayırır.
    /// </summary>
    public async Task<StartWithUpdateOutcome> UpdateWithStartAsync(string ns, StartDraft draft, StartWithDraft update, string requestId, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(update);
        RequireWritable();
        var start = StartRequest(ns, draft, requestId);
        var response = await workflows.ExecuteMultiOperationAsync(new ExecuteMultiOperationRequest
        {
            Namespace = ns,
            Operations =
            {
                new ExecuteMultiOperationRequest.Types.Operation { StartWorkflow = start },
                new ExecuteMultiOperationRequest.Types.Operation
                {
                    UpdateWorkflow = new UpdateWorkflowExecutionRequest
                    {
                        Namespace = ns,
                        WorkflowExecution = new WorkflowExecution { WorkflowId = start.WorkflowId },
                        WaitPolicy = new WaitPolicy { LifecycleStage = UpdateWorkflowExecutionLifecycleStage.Completed },
                        Request = new Request
                        {
                            Meta = new Meta { UpdateId = requestId, Identity = Identity },
                            Input = new Input { Name = update.Name.Trim(), Args = JsonArgs(update.Input, update.Spread) },
                        },
                    },
                },
            },
        }, deadline: Deadline, cancellationToken: ct);
        var started = response.Responses[0].StartWorkflow;
        return new StartWithUpdateOutcome(new StartOutcome(start.WorkflowId, started.RunId, started.Started),
            OutcomeOf(response.Responses[1].UpdateWorkflow.Outcome, requestId));
    }
}

/// <summary>"Birlikte gönder"in saf kısmı: politika seçenekleri, hata açıklaması, CLI komutu.</summary>
public static class StartWithText
{
    /// <summary>
    /// Çalışan run politikaları: signal-with-start "hata ver"i kabul etmez; update-with-start'ta seçim açıkça yapılır
    /// (CLI ve SDK'lar da varsayılan kabul etmez).
    /// </summary>
    public static IReadOnlyList<(WorkflowIdConflictPolicy Value, string Label)> ConflictPolicies(StartWithKind kind) => kind switch
    {
        StartWithKind.Signal =>
        [
            (WorkflowIdConflictPolicy.UseExisting, "Signal'ı çalışan run'a gönder"),
            (WorkflowIdConflictPolicy.TerminateExisting, "Çalışan run'ı sonlandırıp yenisini başlat"),
        ],
        StartWithKind.Update =>
        [
            (WorkflowIdConflictPolicy.UseExisting, "Update'i çalışan run'a gönder"),
            (WorkflowIdConflictPolicy.Fail, "Hata ver"),
            (WorkflowIdConflictPolicy.TerminateExisting, "Çalışan run'ı sonlandırıp yenisini başlat"),
        ],
        _ => StartForm.ConflictPolicies,
    };

    /// <summary>
    /// Update-with-start hatası: işlem başına durumlardan (Temporal: MultiOperationExecutionFailure) asıl hata. Başlatma
    /// reddedildiyse başlatma hatası gibi; başlatma geçip update takıldıysa workflow'un çalıştığı söylenir.
    /// </summary>
    public static (string Title, string Detail, bool Existing) Explain(RpcException e)
    {
        ArgumentNullException.ThrowIfNull(e);
        if (e.StatusCode is StatusCode.DeadlineExceeded)
        {
            return ("Update zamanında bitmedi",
                "Workflow başlamış olabilir; update'i işleyecek bir worker çalışıyor mu bakın. Aynı formu yeniden göndermek ikinci bir run ya da update başlatmaz, sonucu bekler.", true);
        }
        if (FailureOf(e) is not { Statuses.Count: 2 } failure)
        {
            return StartText.Explain(e);
        }
        var (start, update) = (failure.Statuses[0], failure.Statuses[1]);
        if (start.Code is not ((int)StatusCode.OK or (int)StatusCode.Aborted))
        {
            return StartText.Explain(new RpcException(new Status((StatusCode)start.Code, start.Message)));
        }
        return start.Code == (int)StatusCode.OK
            ? ("Workflow başladı ama update yapılamadı", update.Message, true)
            : ("Update yapılamadı", $"{update.Message} Yeni run başlatılmadı.", false);
    }

    private static MultiOperationExecutionFailure? FailureOf(RpcException e)
    {
        if (e.Trailers.GetValueBytes("grpc-status-details-bin") is not { } bytes)
        {
            return null;
        }
        try
        {
            foreach (var detail in Seyir.Protocol.Rpc.Status.Parser.ParseFrom(bytes).Details)
            {
                if (detail.TryUnpack<MultiOperationExecutionFailure>(out var failure))
                {
                    return failure;
                }
            }
        }
        catch (InvalidProtocolBufferException)
        {
            // Ayrıntı çözülemezse üst düzey hata gösterilir.
        }
        return null;
    }

    /// <summary>Formun CLI karşılığı: <c>workflow start</c>, <c>signal-with-start</c> ya da <c>execute-update-with-start</c>.</summary>
    public static CliCommand Cli(UiOptions options, string ns, StartDraft draft, StartWithDraft with)
    {
        ArgumentNullException.ThrowIfNull(with);
        if (with.Kind == StartWithKind.None)
        {
            return StartForm.Cli(options, ns, draft);
        }
        string kind = with.Kind == StartWithKind.Signal ? "signal" : "update";
        var args = new StringBuilder(StartForm.CliArguments(draft));
        args.Append(" --").Append(kind).Append("-name ").Append(CliCommands.Quote(string.IsNullOrWhiteSpace(with.Name) ? $"<{kind}-adı>" : with.Name.Trim()));
        foreach (string input in StartForm.CliInputs(with.Input, with.Spread))
        {
            args.Append(" --").Append(kind).Append("-input ").Append(CliCommands.Quote(input));
        }
        string command = with.Kind == StartWithKind.Signal ? "workflow signal-with-start" : "workflow execute-update-with-start";
        return new("Başlat", CliCommands.Line(options, ns, command, args.ToString()), "Gerekirse başlatır ve mesajı iletir.");
    }
}
