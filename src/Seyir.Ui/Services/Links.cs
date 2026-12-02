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

    public const string Cluster = "/cluster";

    public static string Namespace(string ns) => $"/namespaces/{Uri.EscapeDataString(ns)}";

    public static string Workflow(string ns, string workflowId, string runId) =>
        $"/namespaces/{Uri.EscapeDataString(ns)}/workflow?id={Uri.EscapeDataString(workflowId)}&run={Uri.EscapeDataString(runId)}";
}
