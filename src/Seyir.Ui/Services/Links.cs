namespace Seyir.Ui.Services;

/// <summary>
/// Arayüz sayfalarının adresleri. Workflow ID'si sorgu dizgisinde taşınır: <c>/</c> içeren ID'ler yol parçası olarak eşleşmez.
/// </summary>
public static class Links
{
    public static string Workflows(string ns, string? query = null, string? status = null) =>
        Workflows(ns, new WorkflowFilter(Raw: query), status);

    /// <summary>
    /// Filtreli workflow listesi. Alanlar ayrı parametrelerde taşınır (<c>wid</c>, <c>type</c>, <c>tq</c>, <c>range</c>, ek sorgu
    /// <c>query</c>, durum <c>status</c>): bağlantı paylaşılınca ya da yenilenince filtre korunur.
    /// </summary>
    public static string Workflows(string ns, WorkflowFilter filter, string? status = null)
    {
        ArgumentNullException.ThrowIfNull(filter);
        string path = $"/namespaces/{Uri.EscapeDataString(ns)}/workflows";
        var parts = new List<string>();
        Add(parts, "wid", filter.WorkflowId);
        Add(parts, "type", filter.Type);
        Add(parts, "tq", filter.TaskQueue);
        Add(parts, "range", filter.RangeSpan is null ? null : filter.Range);
        Add(parts, "query", filter.Raw);
        Add(parts, "status", status);
        return parts.Count == 0 ? path : $"{path}?{string.Join('&', parts)}";
    }

    private static void Add(List<string> parts, string name, string? value)
    {
        if (!string.IsNullOrWhiteSpace(value))
        {
            parts.Add($"{name}={Uri.EscapeDataString(value.Trim())}");
        }
    }

    public const string Namespaces = "/namespaces";

    /// <summary>Küme geneli Nexus endpoint listesi.</summary>
    public const string Nexus = "/nexus";

    public const string Cluster = "/cluster";

    public static string Namespace(string ns) => $"/namespaces/{Uri.EscapeDataString(ns)}";

    private static string Ns(string ns) => $"/namespaces/{Uri.EscapeDataString(ns)}";

    public static string Schedules(string ns) => $"{Ns(ns)}/schedules";

    /// <summary>Schedule formu: <paramref name="scheduleId"/> düzenler, <paramref name="like"/> benzerini oluşturur, ikisi de yoksa yeni.</summary>
    public static string ScheduleEdit(string ns, string? scheduleId = null, string? like = null) =>
        !string.IsNullOrEmpty(scheduleId) ? $"{Ns(ns)}/schedule/edit?id={Uri.EscapeDataString(scheduleId)}"
        : !string.IsNullOrEmpty(like) ? $"{Ns(ns)}/schedule/edit?like={Uri.EscapeDataString(like)}"
        : $"{Ns(ns)}/schedule/edit";

    public static string Schedule(string ns, string scheduleId) => $"{Ns(ns)}/schedule?id={Uri.EscapeDataString(scheduleId)}";

    public static string Batches(string ns) => $"{Ns(ns)}/batches";

    /// <summary>Workflow kuralları (durdurma, yeni başlatmayı engelleme).</summary>
    public static string Rules(string ns) => $"{Ns(ns)}/rules";

    /// <summary>Batch işinin ayrıntısı; iş kimliği sorgu dizgisinde.</summary>
    public static string Batch(string ns, string jobId) => $"{Ns(ns)}/batch?id={Uri.EscapeDataString(jobId)}";

    public static string TaskQueues(string ns) => $"{Ns(ns)}/task-queues";

    /// <summary>Task queue adı sorgu dizgisinde (<c>/</c> içerebilir).</summary>
    public static string TaskQueue(string ns, string name) => $"{Ns(ns)}/task-queue?name={Uri.EscapeDataString(name)}";

    public static string Workers(string ns) => $"{Ns(ns)}/workers";

    public static string Activities(string ns, string? status = null) =>
        string.IsNullOrEmpty(status) ? $"{Ns(ns)}/activities" : $"{Ns(ns)}/activities?status={Uri.EscapeDataString(status)}";

    public static string Activity(string ns, string activityId, string runId) =>
        $"{Ns(ns)}/activity?id={Uri.EscapeDataString(activityId)}&run={Uri.EscapeDataString(runId)}";

    /// <summary>Standalone activity başlatma formu.</summary>
    public static string ActivityStart(string ns) => $"{Ns(ns)}/activity/start";

    /// <summary>
    /// İki run'ın karşılaştırması: <paramref name="runId"/> (A) ile öteki (B: <paramref name="otherWorkflowId"/>, boşsa aynı workflow;
    /// <paramref name="otherRunId"/>, boşsa güncel run). B hiç verilmezse sayfa aynı workflow'un run'larından seçtirir.
    /// </summary>
    public static string Compare(string ns, string workflowId, string runId, string otherWorkflowId = "", string otherRunId = "")
    {
        var parts = new List<string>();
        Add(parts, "id", workflowId);
        Add(parts, "a", runId);
        Add(parts, "bid", otherWorkflowId == workflowId ? null : otherWorkflowId);
        Add(parts, "b", otherRunId);
        return $"{Ns(ns)}/compare?{string.Join('&', parts)}";
    }

    /// <summary>Başlatma formu; <paramref name="likeWorkflowId"/> verilirse o run'ın başlangıç olayından doldurulur.</summary>
    public static string Start(string ns, string? likeWorkflowId = null, string? likeRunId = null) =>
        string.IsNullOrEmpty(likeWorkflowId) ? $"{Ns(ns)}/start"
        : $"{Ns(ns)}/start?like={Uri.EscapeDataString(likeWorkflowId)}" + (string.IsNullOrEmpty(likeRunId) ? "" : $"&run={Uri.EscapeDataString(likeRunId)}");

    public static string Workflow(string ns, string workflowId, string runId) =>
        $"/namespaces/{Uri.EscapeDataString(ns)}/workflow?id={Uri.EscapeDataString(workflowId)}&run={Uri.EscapeDataString(runId)}";
}
