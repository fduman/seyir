using Google.Protobuf;
using Temporalio.Api.Batch.V1;
using Temporalio.Api.Common.V1;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.WorkflowService.V1;

namespace Seyir.Ui.Services;

/// <summary>Toplu işlem formundan seçilen işlem (workflow işlemleri; activity işlemleri arayüzde yok).</summary>
public enum BatchKind
{
    Terminate,
    Cancel,
    Signal,
    ResetLast,
    ResetFirst,
    Delete,
}

/// <summary>
/// Toplu işlem isteği: sorguya uyan workflow'lara <see cref="Kind"/> uygulanır. <see cref="Rate"/> saniyedeki en çok işlem
/// (0: sunucunun varsayılanı). <see cref="Reapply"/> yalnızca reset'te kullanılır (yoksa hepsi taşınır).
/// </summary>
public sealed record BatchDraft(BatchKind Kind, string Query, string Reason, string? SignalName = null, string? SignalInput = null, float Rate = 0,
    ResetReapply? Reapply = null);

/// <summary>Batch listesinin bir sayfası.</summary>
public sealed record BatchPage(IReadOnlyList<BatchOperationInfo> Items, ByteString NextPageToken)
{
    public bool HasMore => !NextPageToken.IsEmpty;
}

public sealed partial class SeyirApi
{
    /// <summary>Temporal: ListBatchOperations (yeniden eskiye).</summary>
    public async Task<BatchPage> ListBatchesAsync(string ns, int pageSize, ByteString? pageToken, CancellationToken ct)
    {
        var response = await workflows.ListBatchOperationsAsync(new ListBatchOperationsRequest
        {
            Namespace = ns, PageSize = pageSize, NextPageToken = pageToken ?? ByteString.Empty,
        }, deadline: Deadline, cancellationToken: ct);
        return new BatchPage(response.OperationInfo, response.NextPageToken);
    }

    /// <summary>Temporal: DescribeBatchOperation.</summary>
    public async Task<DescribeBatchOperationResponse> DescribeBatchAsync(string ns, string jobId, CancellationToken ct) =>
        await workflows.DescribeBatchOperationAsync(new DescribeBatchOperationRequest { Namespace = ns, JobId = jobId },
            deadline: Deadline, cancellationToken: ct);

    /// <summary>
    /// Sorguya uyan workflow'lar için bir batch işi başlatır (Temporal: StartBatchOperation); iş kimliğini döner.
    /// <paramref name="jobId"/> diyalog başına bir kez üretilir: yeniden deneme ikinci bir iş başlatmaz (aynı kimlik
    /// <c>AlreadyExists</c> döner ve iş zaten başlamıştır).
    /// </summary>
    public async Task<string> StartBatchAsync(string ns, BatchDraft draft, string jobId, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(draft);
        RequireWritable();
        if (string.IsNullOrWhiteSpace(draft.Query))
        {
            throw new ArgumentException("Toplu işlem için bir sorgu gerekli.", nameof(draft));
        }
        var request = new StartBatchOperationRequest
        {
            Namespace = ns,
            JobId = jobId,
            Reason = string.IsNullOrWhiteSpace(draft.Reason) ? "Arayüzden toplu işlem." : draft.Reason.Trim(),
            VisibilityQuery = draft.Query,
            MaxOperationsPerSecond = draft.Rate,
        };
        switch (draft.Kind)
        {
            case BatchKind.Terminate:
                request.TerminationOperation = new BatchOperationTermination { Identity = Identity };
                break;
            case BatchKind.Cancel:
                request.CancellationOperation = new BatchOperationCancellation { Identity = Identity };
                break;
            case BatchKind.Signal:
                request.SignalOperation = new BatchOperationSignal
                {
                    Signal = draft.SignalName?.Trim() ?? "", Input = PayloadText.JsonPayloads(draft.SignalInput), Identity = Identity,
                };
                break;
            case BatchKind.ResetLast or BatchKind.ResetFirst:
                var options = new ResetOptions();
                if (draft.Kind == BatchKind.ResetLast)
                {
                    options.LastWorkflowTask = new Google.Protobuf.WellKnownTypes.Empty();
                }
                else
                {
                    options.FirstWorkflowTask = new Google.Protobuf.WellKnownTypes.Empty();
                }
                options.ResetReapplyExcludeTypes.Add(draft.Reapply?.Excluded() ?? []);
                request.ResetOperation = new BatchOperationReset { Options = options, Identity = Identity };
                break;
            default:
                request.DeletionOperation = new BatchOperationDeletion { Identity = Identity };
                break;
        }
        await workflows.StartBatchOperationAsync(request, deadline: Deadline, cancellationToken: ct);
        return jobId;
    }

    /// <summary>Temporal: StopBatchOperation (yapılan işlemler geri alınmaz).</summary>
    public async Task StopBatchAsync(string ns, string jobId, string? reason, CancellationToken ct)
    {
        RequireWritable();
        await workflows.StopBatchOperationAsync(new StopBatchOperationRequest
        {
            Namespace = ns, JobId = jobId, Reason = string.IsNullOrWhiteSpace(reason) ? "Arayüzden durduruldu." : reason.Trim(), Identity = Identity,
        }, deadline: Deadline, cancellationToken: ct);
    }
}

/// <summary>Batch işlerinin Türkçe metinleri.</summary>
public static class BatchText
{
    public static string Label(BatchKind kind) => kind switch
    {
        BatchKind.Terminate => "Sonlandır",
        BatchKind.Cancel => "İptal iste",
        BatchKind.Signal => "Signal gönder",
        BatchKind.ResetLast => "Reset (son workflow task'ına)",
        BatchKind.ResetFirst => "Reset (ilk workflow task'ına)",
        _ => "Sil",
    };

    /// <summary>İşlem türünün adı (Temporal'ın eski ve yeni enum değerleri birlikte).</summary>
    public static string Operation(BatchOperationType type)
    {
#pragma warning disable CS0612 // Temporal workflow işlemlerinde eski değerleri döndürür
        return type switch
        {
            BatchOperationType.Terminate or BatchOperationType.TerminateWorkflow => "Sonlandırma",
            BatchOperationType.Cancel or BatchOperationType.CancelWorkflow => "İptal isteği",
            BatchOperationType.Signal or BatchOperationType.SignalWorkflow => "Signal",
            BatchOperationType.Delete or BatchOperationType.DeleteWorkflow => "Silme",
            BatchOperationType.Reset or BatchOperationType.ResetWorkflow => "Reset",
            BatchOperationType.UpdateExecutionOptions or BatchOperationType.UpdateWorkflowExecutionOptions => "Seçenek güncelleme",
            BatchOperationType.UnpauseActivity => "Activity devam ettirme",
            BatchOperationType.ResetActivity => "Activity sıfırlama",
            BatchOperationType.UpdateActivityOptions => "Activity seçenek güncelleme",
            BatchOperationType.CancelActivity => "Activity iptali",
            BatchOperationType.TerminateActivity => "Activity sonlandırma",
            BatchOperationType.DeleteActivity => "Activity silme",
            _ => "Bilinmiyor",
        };
#pragma warning restore CS0612
    }

    public static string State(BatchOperationState state) => state switch
    {
        BatchOperationState.Running => "Çalışıyor",
        BatchOperationState.Completed => "Tamamlandı",
        BatchOperationState.Failed => "Durduruldu ya da hata",
        _ => "Bilinmiyor",
    };

    /// <summary>Durum hapının renk eki (<c>sy-pill--…</c>).</summary>
    public static string Tone(BatchOperationState state) => state switch
    {
        BatchOperationState.Running => "running",
        BatchOperationState.Completed => "ok",
        BatchOperationState.Failed => "fail",
        _ => "",
    };

    /// <summary>İşlenen (başarılı + hatalı) / toplam tahmini, 0–100; toplam bilinmiyorsa null.</summary>
    public static int? Percent(DescribeBatchOperationResponse d)
    {
        ArgumentNullException.ThrowIfNull(d);
        long done = d.CompleteOperationCount + d.FailureOperationCount;
        return d.TotalOperationCount <= 0 ? null : (int)Math.Clamp(done * 100 / d.TotalOperationCount, 0, 100);
    }

    /// <summary>Toplu işlemin hata açıklaması.</summary>
    public static (string Title, string Detail) Explain(Grpc.Core.RpcException e)
    {
        ArgumentNullException.ThrowIfNull(e);
        return e.StatusCode switch
        {
            Grpc.Core.StatusCode.ResourceExhausted => ("Başka bir toplu işlem çalışıyor",
                "Namespace başına aynı anda çalışabilen toplu işlem sayısı sınırlı (sunucu ayarı Seyir:Batch:MaxConcurrentPerNamespace). Çalışan iş bitince ya da durdurulunca yeniden deneyin."),
            Grpc.Core.StatusCode.FailedPrecondition => ("Küme henüz hazır değil", e.Status.Detail),
            Grpc.Core.StatusCode.Unimplemented => ("Bu işlem desteklenmiyor", e.Status.Detail),
            Grpc.Core.StatusCode.InvalidArgument => ("Sunucu isteği reddetti", e.Status.Detail),
            Grpc.Core.StatusCode.NotFound => ("Toplu işlem bulunamadı", "İş bitmiş, silinmiş ya da saklama süresi dolmuş olabilir."),
            _ => ("İşlem yapılamadı", UiErrors.Of(e)),
        };
    }
}
