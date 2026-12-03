using Google.Protobuf;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.TaskQueue.V1;
using Temporalio.Api.Worker.V1;
using Temporalio.Api.WorkflowService.V1;

namespace Seyir.Ui.Services;

/// <summary>Bir task queue türünün (workflow ya da activity) gözlemi: poller'lar ve istatistikler.</summary>
public sealed record TaskQueueKindView(TaskQueueType Type, IReadOnlyList<PollerInfo> Pollers, TaskQueueStats Stats);

/// <summary>Schedule, standalone activity, worker ve task queue ekranlarının çağrıları (Temporal WorkflowService).</summary>
public sealed partial class SeyirApi
{
    /// <summary>Temporal: ListSchedules (görünürlük sorgusuyla, sayfalı).</summary>
    public async Task<ListSchedulesResponse> ListSchedulesAsync(string ns, string? query, int pageSize, ByteString? token, CancellationToken ct) =>
        await workflows.ListSchedulesAsync(new ListSchedulesRequest
        {
            Namespace = ns,
            Query = query ?? "",
            MaximumPageSize = pageSize,
            NextPageToken = token ?? ByteString.Empty,
        }, deadline: Deadline, cancellationToken: ct);

    /// <summary>Temporal: DescribeSchedule.</summary>
    public async Task<DescribeScheduleResponse> DescribeScheduleAsync(string ns, string scheduleId, CancellationToken ct) =>
        await workflows.DescribeScheduleAsync(new DescribeScheduleRequest { Namespace = ns, ScheduleId = scheduleId }, deadline: Deadline, cancellationToken: ct);

    /// <summary>Temporal: ListActivityExecutions (standalone activity'ler, görünürlük sorgusuyla).</summary>
    public async Task<ListActivityExecutionsResponse> ListActivitiesAsync(string ns, string? query, int pageSize, ByteString? token, CancellationToken ct) =>
        await workflows.ListActivityExecutionsAsync(new ListActivityExecutionsRequest
        {
            Namespace = ns,
            Query = query ?? "",
            PageSize = pageSize,
            NextPageToken = token ?? ByteString.Empty,
        }, deadline: Deadline, cancellationToken: ct);

    /// <summary>Temporal: DescribeActivityExecution; girdi, sonuç, heartbeat ayrıntısı ve son hata dahil.</summary>
    public async Task<DescribeActivityExecutionResponse> DescribeActivityAsync(string ns, string activityId, string runId, CancellationToken ct) =>
        await workflows.DescribeActivityExecutionAsync(new DescribeActivityExecutionRequest
        {
            Namespace = ns,
            ActivityId = activityId,
            RunId = runId,
            IncludeInput = true,
            IncludeOutcome = true,
            IncludeHeartbeatDetails = true,
            IncludeLastFailure = true,
        }, deadline: Deadline, cancellationToken: ct);

    /// <summary>
    /// Temporal: ListWorkers; heartbeat'lerin tamamı (slot ve poller bilgisi dahil), en çok <paramref name="max"/> worker. Heartbeat
    /// göndermeyen SDK'ların worker'ları burada görünmez (task queue'nun poller listesinde görünür).
    /// </summary>
    public async Task<IReadOnlyList<WorkerHeartbeat>> ListWorkersAsync(string ns, string? query, CancellationToken ct, int max = 1000)
    {
        var deadline = Deadline;
        var all = new List<WorkerHeartbeat>();
        var token = ByteString.Empty;
        do
        {
            var page = await workflows.ListWorkersAsync(new ListWorkersRequest
            {
                Namespace = ns,
                Query = query ?? "",
                PageSize = Math.Min(1000, max - all.Count),
                NextPageToken = token,
            }, deadline: deadline, cancellationToken: ct);
#pragma warning disable CS0612 // workers_info heartbeat'in tamamını taşır (workers yalnızca özet)
            all.AddRange(page.WorkersInfo.Select(w => w.WorkerHeartbeat).Where(h => h is not null));
#pragma warning restore CS0612
            token = page.NextPageToken;
        }
        while (!token.IsEmpty && all.Count < max);
        return all;
    }

    /// <summary>Temporal: DescribeTaskQueue, bir tür için poller'lar ve istatistiklerle.</summary>
    public async Task<TaskQueueKindView> DescribeTaskQueueAsync(string ns, string name, TaskQueueType type, CancellationToken ct)
    {
        var response = await workflows.DescribeTaskQueueAsync(new DescribeTaskQueueRequest
        {
            Namespace = ns,
            TaskQueue = new TaskQueue { Name = name, Kind = TaskQueueKind.Normal },
            TaskQueueType = type,
            ReportStats = true,
        }, deadline: Deadline, cancellationToken: ct);
        return new TaskQueueKindView(type, response.Pollers, response.Stats ?? new TaskQueueStats());
    }
}
