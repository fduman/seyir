using Google.Protobuf.WellKnownTypes;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.Schedule.V1;
using Temporalio.Api.WorkflowService.V1;

namespace Seyir.Ui.Services;

public sealed partial class SeyirApi
{
    /// <summary>Not yazılmadığında duraklatma ve devam ettirmede kullanılan not (Temporal'da boş not işlem yok demektir).</summary>
    public const string DefaultPauseNote = "Arayüzden duraklatıldı.";

    public const string DefaultUnpauseNote = "Arayüzden devam ettirildi.";

    /// <summary>Schedule'ı duraklatır (Temporal: PatchSchedule.pause; değer duraklatma notudur).</summary>
    public Task PauseScheduleAsync(string ns, string scheduleId, string? note, CancellationToken ct) =>
        PatchScheduleAsync(ns, scheduleId, new SchedulePatch { Pause = string.IsNullOrWhiteSpace(note) ? DefaultPauseNote : note.Trim() }, "", ct);

    /// <summary>Duraklatmayı kaldırır (Temporal: PatchSchedule.unpause).</summary>
    public Task UnpauseScheduleAsync(string ns, string scheduleId, string? note, CancellationToken ct) =>
        PatchScheduleAsync(ns, scheduleId, new SchedulePatch { Unpause = string.IsNullOrWhiteSpace(note) ? DefaultUnpauseNote : note.Trim() }, "", ct);

    /// <summary>
    /// Takvimi beklemeden bir çalıştırma (Temporal: PatchSchedule.trigger_immediately). <paramref name="overlap"/>
    /// <see cref="ScheduleOverlapPolicy.Unspecified"/> ise schedule'ın kendi politikası geçerlidir.
    /// </summary>
    public Task TriggerScheduleAsync(string ns, string scheduleId, ScheduleOverlapPolicy overlap, string requestId, CancellationToken ct) =>
        PatchScheduleAsync(ns, scheduleId, new SchedulePatch { TriggerImmediately = new TriggerImmediatelyRequest { OverlapPolicy = overlap } }, requestId, ct);

    /// <summary>
    /// Geçmiş aralıktaki takvim anlarını çalıştırır (Temporal: PatchSchedule.backfill_request); duraklatma ve yakalama
    /// penceresinden etkilenmez.
    /// </summary>
    public Task BackfillScheduleAsync(string ns, string scheduleId, DateTimeOffset start, DateTimeOffset end, ScheduleOverlapPolicy overlap,
        string requestId, CancellationToken ct)
    {
        var patch = new SchedulePatch();
        patch.BackfillRequest.Add(new BackfillRequest
        {
            StartTime = Timestamp.FromDateTimeOffset(start),
            EndTime = Timestamp.FromDateTimeOffset(end),
            OverlapPolicy = overlap,
        });
        return PatchScheduleAsync(ns, scheduleId, patch, requestId, ct);
    }

    private async Task PatchScheduleAsync(string ns, string scheduleId, SchedulePatch patch, string requestId, CancellationToken ct)
    {
        RequireWritable();
        await workflows.PatchScheduleAsync(new PatchScheduleRequest
        {
            Namespace = ns,
            ScheduleId = scheduleId,
            Patch = patch,
            Identity = Identity,
            RequestId = requestId,
        }, deadline: Deadline, cancellationToken: ct);
    }

    /// <summary>Schedule'ı siler (Temporal: DeleteSchedule); başlattığı workflow'lar çalışmaya devam eder.</summary>
    public async Task DeleteScheduleAsync(string ns, string scheduleId, CancellationToken ct)
    {
        RequireWritable();
        await workflows.DeleteScheduleAsync(new DeleteScheduleRequest { Namespace = ns, ScheduleId = scheduleId, Identity = Identity },
            deadline: Deadline, cancellationToken: ct);
    }

    /// <summary>Aralığa düşen takvim anları (Temporal: ListScheduleMatchingTimes; sunucu en çok 1000 döner).</summary>
    public async Task<IReadOnlyList<DateTimeOffset>> ScheduleTimesAsync(string ns, string scheduleId, DateTimeOffset start, DateTimeOffset end,
        CancellationToken ct)
    {
        var response = await workflows.ListScheduleMatchingTimesAsync(new ListScheduleMatchingTimesRequest
        {
            Namespace = ns,
            ScheduleId = scheduleId,
            StartTime = Timestamp.FromDateTimeOffset(start),
            EndTime = Timestamp.FromDateTimeOffset(end),
        }, deadline: Deadline, cancellationToken: ct);
        return [.. response.StartTime.Select(t => t.ToDateTimeOffset())];
    }
}
