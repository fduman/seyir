using System.Text.Json;
using Grpc.Core;
using Temporalio.Api.Common.V1;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.TaskQueue.V1;
using Temporalio.Api.WorkflowService.V1;

namespace Seyir.Ui.Services;

/// <summary>Standalone activity başlatma formunun alanları (kullanıcının yazdığı gibi).</summary>
public sealed class ActivityStartDraft
{
    public string ActivityId { get; set; } = "";
    public string Type { get; set; } = "";
    public string Input { get; set; } = "";
    public bool Spread { get; set; }
    public string StartDelay { get; set; } = "";
    public ActivityIdReusePolicy ReusePolicy { get; set; }
    public ActivityIdConflictPolicy ConflictPolicy { get; set; }

    /// <summary>Task queue, zaman aşımları ve yeniden deneme.</summary>
    public ActivityOptionsDraft Options { get; } = new() { StartToClose = "1m" };

    /// <summary>Gönderilen değerlerin özeti: aynıysa yeniden gönderme aynı istek kimliğini taşır.</summary>
    public string Fingerprint() => string.Join('\u001f', ActivityId.Trim(), Type.Trim(), Input, Spread, StartDelay, ReusePolicy, ConflictPolicy, Options);

    /// <summary>İstek; geçersiz alan <see cref="FormatException"/> ya da <see cref="JsonException"/>.</summary>
    public StartActivityExecutionRequest ToRequest(string ns)
    {
        if (string.IsNullOrWhiteSpace(ActivityId) || string.IsNullOrWhiteSpace(Type) || string.IsNullOrWhiteSpace(Options.TaskQueue))
        {
            throw new FormatException("Activity ID, tip ve task queue gerekli.");
        }
        if (string.IsNullOrWhiteSpace(Options.StartToClose) && string.IsNullOrWhiteSpace(Options.ScheduleToClose))
        {
            throw new FormatException("Başlamadan bitişe ya da planlamadan bitişe sürelerinden en az biri gerekli.");
        }
        return new StartActivityExecutionRequest
        {
            Namespace = ns,
            ActivityId = ActivityId.Trim(),
            ActivityType = new ActivityType { Name = Type.Trim() },
            TaskQueue = new TaskQueue { Name = Options.TaskQueue.Trim(), Kind = TaskQueueKind.Normal },
            Input = SeyirApi.JsonArgs(Input, Spread),
            StartToCloseTimeout = ActivityOptionsDraft.Duration(Options.StartToClose),
            ScheduleToCloseTimeout = ActivityOptionsDraft.Duration(Options.ScheduleToClose),
            ScheduleToStartTimeout = ActivityOptionsDraft.Duration(Options.ScheduleToStart),
            HeartbeatTimeout = ActivityOptionsDraft.Duration(Options.Heartbeat),
            RetryPolicy = Options.ToRetryPolicy(),
            StartDelay = ActivityOptionsDraft.Duration(StartDelay),
            IdReusePolicy = ReusePolicy,
            IdConflictPolicy = ConflictPolicy,
        };
    }
}

/// <summary>Standalone activity başlatmanın seçenekleri ve hata açıklaması.</summary>
public static class ActivityStartText
{
    public static readonly IReadOnlyList<(ActivityIdReusePolicy Value, string Label)> ReusePolicies =
    [
        (ActivityIdReusePolicy.Unspecified, "Sunucu varsayılanı (izin ver)"),
        (ActivityIdReusePolicy.AllowDuplicate, "Kapanmış activity varsa izin ver"),
        (ActivityIdReusePolicy.AllowDuplicateFailedOnly, "Yalnızca başarısız kapandıysa izin ver"),
        (ActivityIdReusePolicy.RejectDuplicate, "Bu ID bir kez kullanılır"),
    ];

    public static readonly IReadOnlyList<(ActivityIdConflictPolicy Value, string Label)> ConflictPolicies =
    [
        (ActivityIdConflictPolicy.Unspecified, "Sunucu varsayılanı (hata ver)"),
        (ActivityIdConflictPolicy.Fail, "Hata ver"),
        (ActivityIdConflictPolicy.UseExisting, "Çalışanı kullan"),
    ];

    public static (string Title, string Detail) Explain(RpcException e)
    {
        ArgumentNullException.ThrowIfNull(e);
        return e.StatusCode switch
        {
            StatusCode.AlreadyExists => ("Bu ID kullanılıyor", UiErrors.Of(e)),
            StatusCode.NotFound => ("Namespace bulunamadı", UiErrors.Of(e)),
            StatusCode.InvalidArgument => ("Sunucu isteği reddetti", UiErrors.Of(e)),
            _ => ("Activity başlatılamadı", UiErrors.Of(e)),
        };
    }
}

public sealed partial class SeyirApi
{
    /// <summary>
    /// Temporal: StartActivityExecution. Aynı istek kimliğiyle yeniden deneme ikinci bir activity başlatmaz. Dönen
    /// <c>Started</c> false ise çakışma politikası çalışanı döndürdü.
    /// </summary>
    public async Task<StartActivityExecutionResponse> StartActivityAsync(string ns, ActivityStartDraft draft, string requestId, CancellationToken ct)
    {
        RequireWritable();
        ArgumentNullException.ThrowIfNull(draft);
        var request = draft.ToRequest(ns);
        (request.Identity, request.RequestId) = (Identity, requestId);
        return await workflows.StartActivityExecutionAsync(request, deadline: Deadline, cancellationToken: ct);
    }
}
