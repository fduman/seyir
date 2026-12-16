using Temporalio.Api.Common.V1;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.TaskQueue.V1;
using Temporalio.Api.WorkflowService.V1;

namespace Seyir.Ui.Services;

/// <summary>Başlatmanın sonucu; <see cref="Started"/> false ise çakışma politikası çalışan run'ı döndürdü.</summary>
public sealed record StartOutcome(string WorkflowId, string RunId, bool Started);

/// <summary>Namespace'te son görülen workflow tipleri ve task queue'lar (öneri listesi), sıklığa göre.</summary>
public sealed record StartSuggestions(IReadOnlyList<string> Types, IReadOnlyList<string> TaskQueues);

public sealed partial class SeyirApi
{
    /// <summary>Önerilerin okunduğu son workflow sayısı.</summary>
    public const int SuggestionSample = 200;

    /// <summary>
    /// Workflow başlatır (Temporal: StartWorkflowExecution). Form doğrulanmış olmalı: girdi JSON'u ve süreler burada da
    /// çözülür (<see cref="FormatException"/>, <see cref="System.Text.Json.JsonException"/>). Aynı istek kimliğiyle yeniden
    /// deneme ikinci bir run başlatmaz.
    /// </summary>
    public async Task<StartOutcome> StartAsync(string ns, StartDraft draft, string requestId, CancellationToken ct)
    {
        RequireWritable();
        var request = StartRequest(ns, draft, requestId);
        var response = await workflows.StartWorkflowExecutionAsync(request, deadline: Deadline, cancellationToken: ct);
        return new StartOutcome(request.WorkflowId, response.RunId, response.Started);
    }

    /// <summary>Formun başlatma isteği (tek başına ya da bir signal/update ile birlikte gönderilir).</summary>
    private static StartWorkflowExecutionRequest StartRequest(string ns, StartDraft draft, string requestId)
    {
        ArgumentNullException.ThrowIfNull(draft);
        return new StartWorkflowExecutionRequest
        {
            Namespace = ns,
            WorkflowId = draft.WorkflowId.Trim(),
            WorkflowType = new WorkflowType { Name = draft.Type.Trim() },
            TaskQueue = new TaskQueue { Name = draft.TaskQueue.Trim(), Kind = TaskQueueKind.Normal },
            Input = JsonArgs(draft.Input, draft.Spread),
            WorkflowRunTimeout = StartForm.ToDuration(StartForm.ParseDuration(draft.RunTimeout)),
            WorkflowExecutionTimeout = StartForm.ToDuration(StartForm.ParseDuration(draft.ExecutionTimeout)),
            WorkflowTaskTimeout = StartForm.ToDuration(StartForm.ParseDuration(draft.TaskTimeout)),
            WorkflowIdReusePolicy = draft.ReusePolicy,
            WorkflowIdConflictPolicy = draft.ConflictPolicy,
            Identity = Identity,
            RequestId = requestId,
        };
    }

    /// <summary>"Benzerini başlat" için run'ın başlangıç olayından form; olay okunamazsa null.</summary>
    public async Task<StartDraft?> LikeAsync(string ns, string workflowId, string runId, CancellationToken ct)
    {
        var events = await HistoryAsync(ns, workflowId, runId, 1, ct, pageSize: 1);
        return (events.Count > 0 ? events[0] : null)?.WorkflowExecutionStartedEventAttributes is { } started ? StartForm.Like(workflowId, started) : null;
    }

    /// <summary>Son <see cref="SuggestionSample"/> workflow'un tipleri ve task queue'ları.</summary>
    public async Task<StartSuggestions> StartSuggestionsAsync(string ns, CancellationToken ct)
    {
        var page = await ListWorkflowsAsync(ns, "", SuggestionSample, null, ct);
        static IReadOnlyList<string> Rank(IEnumerable<string> values) =>
            [.. values.Where(v => v.Length > 0).GroupBy(v => v, StringComparer.Ordinal).OrderByDescending(g => g.Count()).ThenBy(g => g.Key, StringComparer.Ordinal).Select(g => g.Key)];
        return new StartSuggestions(Rank(page.Rows.Select(r => r.Type)), Rank(page.Rows.Select(r => r.TaskQueue)));
    }
}
