using Temporalio.Api.Enums.V1;

namespace Seyir.Core.Flows;

public enum FlowObservationKind : byte
{
    /// <summary>Run kapandı (<see cref="FlowObservation.Status"/>; <see cref="FlowObservation.Total"/>: başlangıçtan kapanışa).</summary>
    WorkflowClosed,
    /// <summary>Activity son kez sonuçlandı; başka deneme yok.</summary>
    ActivityClosed,
    /// <summary>Activity denemesi başarısız oldu ya da zaman aşımına düştü; yeniden denenecek.</summary>
    ActivityAttemptFailed,
    /// <summary>Spekülatif turn kalıcı turn'e çevrildi (<see cref="FlowObservation.Reason"/>: neden atılamadığı).</summary>
    SpeculativeCommitted,
    /// <summary>Spekülatif turn hiçbir şey yazılmadan atıldı.</summary>
    SpeculativeRolledBack,
    /// <summary>Turn ya da activity denemesi bir runner'a poll'la verildi (<see cref="FlowObservation.TaskType"/>; <see cref="FlowObservation.Total"/>: zamanlanmadan başlamaya).</summary>
    TaskStarted,
    /// <summary>Eşzamansız Nexus işlemi başladı (<see cref="FlowObservation.Total"/>: zamanlanmadan başlamaya).</summary>
    NexusStarted,
    /// <summary>Nexus işlemi bitti (<see cref="FlowObservation.AttemptDuration"/>: başlamadan sonuca; başlamadıysa yok).</summary>
    NexusClosed,
}

public enum ActivityResult : byte
{
    Succeeded,
    Failed,
    Canceled,
    TimedOut,
}

/// <summary>
/// Durum makinesinin bir işlemde gözlemlediği, metriğe dönüşecek sonuç (Temporal: workflow/activity completion metrics,
/// speculative workflow task commit/rollback). Makine I/O yapmaz; motor bunları yalnızca yazı commit edildikten sonra
/// <see cref="Ports.IFlowObserver"/>'a verir: yazılamayan bir işlemin sonucu sayılmaz.
/// </summary>
/// <param name="AttemptDuration">Activity denemesinin başlangıcından sonuca (zaman aşımında yok; Temporal: activity_start_to_close_latency).</param>
/// <param name="Total">Activity'nin ilk zamanlanmasından ya da run'ın başlangıcından kapanışa.</param>
/// <param name="TaskQueue">Activity'nin ya da turn'ün task queue'su (sticky turn'de normal kuyruğun adı); null ise run'ınki.</param>
/// <param name="TaskType">Workflow ya da Activity (Temporal: task_type).</param>
/// <param name="Endpoint">Nexus işleminin endpoint'i.</param>
/// <param name="Sticky">Turn sticky kuyruktan başladı (Temporal: partition=__sticky__).</param>
public readonly record struct FlowObservation(
    FlowObservationKind Kind,
    WorkflowExecutionStatus Status = WorkflowExecutionStatus.Unspecified,
    string? ActivityType = null,
    ActivityResult Result = ActivityResult.Succeeded,
    TimeoutType TimeoutType = TimeoutType.Unspecified,
    TimeSpan? AttemptDuration = null,
    TimeSpan? Total = null,
    string? Reason = null,
    string? TaskQueue = null,
    string? TaskType = null,
    bool Sticky = false,
    string? Endpoint = null);
