using Google.Protobuf;
using Temporalio.Api.Schedule.V1;
using Temporalio.Api.WorkflowService.V1;

namespace Seyir.Ui.Services;

public sealed partial class SeyirApi
{
    /// <summary>Schedule oluşturur (Temporal: CreateSchedule); aynı istek kimliğiyle yeniden deneme ikincisini oluşturmaz.</summary>
    public async Task CreateScheduleAsync(string ns, string scheduleId, Schedule schedule, string requestId, CancellationToken ct)
    {
        RequireWritable();
        await workflows.CreateScheduleAsync(new CreateScheduleRequest
        {
            Namespace = ns,
            ScheduleId = scheduleId.Trim(),
            Schedule = schedule,
            Identity = Identity,
            RequestId = requestId,
        }, deadline: Deadline, cancellationToken: ct);
    }

    /// <summary>
    /// Schedule'ın tanımını değiştirir (Temporal: UpdateSchedule; tanımın tamamı, duraklatma durumu dahil). Okunduğundan beri
    /// başkası değiştirdiyse <paramref name="conflictToken"/> uyuşmaz ve sunucu FailedPrecondition döner.
    /// </summary>
    public async Task UpdateScheduleAsync(string ns, string scheduleId, Schedule schedule, ByteString conflictToken, string requestId, CancellationToken ct)
    {
        RequireWritable();
        await workflows.UpdateScheduleAsync(new UpdateScheduleRequest
        {
            Namespace = ns,
            ScheduleId = scheduleId,
            Schedule = schedule,
            ConflictToken = conflictToken,
            Identity = Identity,
            RequestId = requestId,
        }, deadline: Deadline, cancellationToken: ct);
    }
}
