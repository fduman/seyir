using Seyir.Protocol.Persistence;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.History.V1;
using Temporalio.Api.WorkflowService.V1;

namespace Seyir.Core.Flows;

/// <summary>Batch işinin başlatılması (Temporal: StartBatchOperationRequest).</summary>
/// <param name="Request">Doğrulanmış istek; hedef listesi <c>target_executions</c>'ta.</param>
/// <param name="TotalEstimate">Sorgulu işte başlangıçtaki sayım, hedef listesinde liste uzunluğu.</param>
public sealed record BatchStart(StartBatchOperationRequest Request, long TotalEstimate);

/// <summary>Yürütücünün bir checkpoint'te yazdığı ilerleme (sayaçlar bu checkpoint'ten bu yana artış).</summary>
/// <param name="PageToken">Sorgulu işte sıradaki sayfanın jetonu (boş: sayfa kalmadı).</param>
/// <param name="NextTarget">Hedef listesinde sıradaki hedefin sırası.</param>
/// <param name="Errors">Bu aralıkta hatalı biten hedeflerin özetleri (en yenisi sonda).</param>
/// <param name="Rescans">Sorgulu işte yapılan yeniden tarama sayısı (<c>BatchState.rescans</c>); null: değişmez.</param>
public sealed record BatchProgress(long Succeeded, long Failed, Google.Protobuf.ByteString PageToken, int NextTarget,
    IReadOnlyList<string> Errors, int? Rescans = null);

/// <summary>
/// Batch işi (Temporal: <c>temporal-sys-batch-workflow</c>): turn'süz bir flow. Hedeflere işlem uygulamak flow'un
/// işi değildir; düğümdeki yürütücü bunu var olan API işleyicileriyle yapar ve ilerlemeyi bu flow'a yazar.
/// Journal'a başlangıç ve kapanış dışında olay yazılmaz.
/// </summary>
public sealed partial class FlowMachine
{
    public const string BatchFlowPrefix = "\u001Fbatch\u001F";

    public const int BatchKind = 3;

    /// <summary>Durumda tutulan son hata sayısı.</summary>
    public const int BatchRecentErrors = 10;

    public static string BatchFlowId(string jobId) => BatchFlowPrefix + jobId;

    public static bool IsBatchFlowId(string flowId) => flowId.StartsWith(BatchFlowPrefix, StringComparison.Ordinal);

    public static string BatchJobIdOf(string flowId) => IsBatchFlowId(flowId) ? flowId[BatchFlowPrefix.Length..] : flowId;

    public bool IsBatch => Info.Kind == BatchKind;

    /// <summary>
    /// Yürütücünün checkpoint'ler arası en uzun sessizliği: checkpoint ya da uyanma olmadan bu süre geçerse uyanma alarmı
    /// yürütücüyü (gerekirse cell'in yeni sahibinde) yeniden başlatır (Temporal: batch activity'sinin heartbeat zaman aşımı).
    /// </summary>
    public static readonly TimeSpan BatchLease = TimeSpan.FromSeconds(30);

    private void StartBatch(BatchStart start, DateTimeOffset now)
    {
        Info.Kind = BatchKind;
        Info.Batch = new BatchState { Request = start.Request, TotalEstimate = start.TotalEstimate };
        AddBatchWake(now);
    }

    private void AddBatchWake(DateTimeOffset at)
    {
        long version = Info.Batch.ProgressVersion;
        AddAlarmTask(at, NewAlarmRecord(r => r.BatchWake = new BatchWake { ProgressVersion = version }));
    }

    /// <summary>
    /// Uyanma: iş çalışıyor ve uyanma güncelse (arada checkpoint yazılmadıysa) sonraki uyanma kurulur ve Ok döner; alarm
    /// işleyicisi bunun üzerine yürütücüyü dürter (zaten çalışıyorsa bir şey olmaz). Eski uyanma bayattır.
    /// </summary>
    private FlowOpResult FireBatchWake(BatchWake wake, DateTimeOffset now)
    {
        if (!IsBatch || !IsRunning || wake.ProgressVersion != Info.Batch.ProgressVersion)
        {
            return FlowOpResult.Stale;
        }
        AddBatchWake(now + BatchLease);
        return FlowOpResult.Ok;
    }

    /// <summary>
    /// Yürütücünün checkpoint'i: ilerleme eklenir, sürüm artar ve yeni uyanma kurulur (eski uyanmalar bayatlar). İş bittiyse
    /// (<paramref name="done"/>) Temporal gibi başarıyla kapanır: hatalı hedefler işi başarısız yapmaz, sayaçlarda görünür.
    /// Sürüm tutmazsa (başka bir yürütücü ilerletti) <see cref="FlowOpResult.Stale"/>: çağıran durmalı.
    /// <paramref name="failure"/>: iş sürdürülemiyor (ör. sorgu artık geçersiz); iş bu hatayla Failed kapanır.
    /// </summary>
    public FlowOpResult CheckpointBatch(long expectedVersion, BatchProgress progress, bool done, DateTimeOffset now, string? failure = null)
    {
        ArgumentNullException.ThrowIfNull(progress);
        if (!IsBatch)
        {
            return FlowOpResult.Invalid;
        }
        if (!IsRunning)
        {
            return FlowOpResult.Closed;
        }
        var state = Info.Batch;
        if (state.ProgressVersion != expectedVersion)
        {
            return FlowOpResult.Stale;
        }
        state.SuccessCount += progress.Succeeded;
        state.FailureCount += progress.Failed;
        state.PageToken = progress.PageToken;
        state.NextTarget = progress.NextTarget;
        if (progress.Rescans is { } rescans)
        {
            state.Rescans = rescans;
        }
        foreach (string error in progress.Errors.Skip(Math.Max(0, progress.Errors.Count - BatchRecentErrors)))
        {
            state.RecentErrors.Add(error.Length > 1000 ? error[..1000] : error);
        }
        while (state.RecentErrors.Count > BatchRecentErrors)
        {
            state.RecentErrors.RemoveAt(0);
        }
        state.ProgressVersion++;
        if (failure is not null)
        {
            var failed = NewEvent(EventType.WorkflowExecutionFailed, now);
            failed.WorkflowExecutionFailedEventAttributes = new WorkflowExecutionFailedEventAttributes
            {
                Failure = new Temporalio.Api.Failure.V1.Failure
                {
                    Message = failure.Length > 1000 ? failure[..1000] : failure,
                    ApplicationFailureInfo = new Temporalio.Api.Failure.V1.ApplicationFailureInfo { NonRetryable = true },
                },
                RetryState = RetryState.NonRetryableFailure,
            };
            Append(failed);
            Close(WorkflowExecutionStatus.Failed, now);
        }
        else if (done)
        {
            var completed = NewEvent(EventType.WorkflowExecutionCompleted, now);
            completed.WorkflowExecutionCompletedEventAttributes = new WorkflowExecutionCompletedEventAttributes();
            Append(completed);
            Close(WorkflowExecutionStatus.Completed, now);
        }
        else
        {
            AddBatchWake(now + BatchLease);
        }
        return FlowOpResult.Ok;
    }
}

/// <summary>Batch işlem türleri: isteğin oneof dalından API enum'u ve Temporal'ın memo adı.</summary>
public static class BatchOperationKinds
{
    /// <summary>Görünürlük kaydının memo anahtarları (Temporal: batcher.BatchOperationTypeMemo ...).</summary>
    public const string TypeMemoKey = "batch_operation_type";

    public const string ReasonMemoKey = "batch_operation_reason";

    public const string QueryMemoKey = "batch_operation_visibility_query";

    /// <summary>
    /// İşlemin API türü ve memo adı; bilinmeyen dalda (<see cref="BatchOperationType.Unspecified"/>, ""). Workflow işlemlerinde
    /// enum'un kullanımdan kalkmış eski değerleri (<c>TERMINATE</c>, <c>CANCEL</c> ...) döner: Temporal (1.29) da onları
    /// döndürür ve Temporal CLI/UI yeni değerleri (<c>TERMINATE_WORKFLOW</c> ...) tanımaz (B4'te CLI ile doğrulandı).
    /// </summary>
    public static (BatchOperationType Type, string Name) Of(StartBatchOperationRequest request)
    {
        ArgumentNullException.ThrowIfNull(request);
#pragma warning disable CS0612 // eski enum değerleri bilerek kullanılıyor (yukarıda)
        return request.OperationCase switch
        {
            StartBatchOperationRequest.OperationOneofCase.TerminationOperation => (BatchOperationType.Terminate, "terminate"),
            StartBatchOperationRequest.OperationOneofCase.CancellationOperation => (BatchOperationType.Cancel, "cancel"),
            StartBatchOperationRequest.OperationOneofCase.SignalOperation => (BatchOperationType.Signal, "signal"),
            StartBatchOperationRequest.OperationOneofCase.DeletionOperation => (BatchOperationType.Delete, "delete"),
            StartBatchOperationRequest.OperationOneofCase.ResetOperation => (BatchOperationType.Reset, "reset"),
            StartBatchOperationRequest.OperationOneofCase.UpdateWorkflowOptionsOperation => (BatchOperationType.UpdateExecutionOptions, "update_options"),
#pragma warning restore CS0612
            StartBatchOperationRequest.OperationOneofCase.UnpauseActivitiesOperation => (BatchOperationType.UnpauseActivity, "unpause_activities"),
            StartBatchOperationRequest.OperationOneofCase.ResetActivitiesOperation => (BatchOperationType.ResetActivity, "reset_activities"),
            StartBatchOperationRequest.OperationOneofCase.UpdateActivityOptionsOperation => (BatchOperationType.UpdateActivityOptions, "update_activity_options"),
            StartBatchOperationRequest.OperationOneofCase.CancelActivitiesOperation => (BatchOperationType.CancelActivity, "cancel_activities"),
            StartBatchOperationRequest.OperationOneofCase.TerminateActivitiesOperation => (BatchOperationType.TerminateActivity, "terminate_activities"),
            StartBatchOperationRequest.OperationOneofCase.DeleteActivitiesOperation => (BatchOperationType.DeleteActivity, "delete_activities"),
            _ => (BatchOperationType.Unspecified, ""),
        };
    }

    /// <summary>Memo adından API türü (liste için; <see cref="Of"/> ile aynı değerler); bilinmeyen ad <see cref="BatchOperationType.Unspecified"/>.</summary>
    public static BatchOperationType FromName(string name)
    {
#pragma warning disable CS0612 // eski enum değerleri bilerek (bkz. Of)
        return name switch
        {
            "terminate" => BatchOperationType.Terminate,
            "cancel" => BatchOperationType.Cancel,
            "signal" => BatchOperationType.Signal,
            "delete" => BatchOperationType.Delete,
            "reset" => BatchOperationType.Reset,
            "update_options" => BatchOperationType.UpdateExecutionOptions,
#pragma warning restore CS0612
            "unpause_activities" => BatchOperationType.UnpauseActivity,
            "reset_activities" => BatchOperationType.ResetActivity,
            "update_activity_options" => BatchOperationType.UpdateActivityOptions,
            "cancel_activities" => BatchOperationType.CancelActivity,
            "terminate_activities" => BatchOperationType.TerminateActivity,
            "delete_activities" => BatchOperationType.DeleteActivity,
            _ => BatchOperationType.Unspecified,
        };
    }

    /// <summary>
    /// Reset işleminin seçenekleri: yeni <c>options</c> alanı, yoksa kullanımdan kalkan <c>reset_type</c> ve
    /// <c>reset_reapply_type</c>'tan kurulur (Temporal ile aynı öncelik).
    /// </summary>
    public static Temporalio.Api.Common.V1.ResetOptions ResetOptionsOf(Temporalio.Api.Batch.V1.BatchOperationReset reset)
    {
        ArgumentNullException.ThrowIfNull(reset);
        if (reset.Options is { } options)
        {
            return options;
        }
#pragma warning disable CS0612 // eski alanlar hâlâ kabul edilir
        var legacy = new Temporalio.Api.Common.V1.ResetOptions { ResetReapplyType = reset.ResetReapplyType };
        switch (reset.ResetType)
        {
            case ResetType.FirstWorkflowTask:
                legacy.FirstWorkflowTask = new Google.Protobuf.WellKnownTypes.Empty();
                break;
            case ResetType.LastWorkflowTask:
                legacy.LastWorkflowTask = new Google.Protobuf.WellKnownTypes.Empty();
                break;
        }
#pragma warning restore CS0612
        return legacy;
    }

    /// <summary>İşlem standalone activity'leri mi hedefliyor (sorgu activity bölümünde çalışır).</summary>
    public static bool TargetsStandaloneActivities(StartBatchOperationRequest request) =>
        request?.OperationCase is StartBatchOperationRequest.OperationOneofCase.CancelActivitiesOperation
            or StartBatchOperationRequest.OperationOneofCase.TerminateActivitiesOperation
            or StartBatchOperationRequest.OperationOneofCase.DeleteActivitiesOperation;
}
