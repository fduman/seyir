namespace Seyir.Ui.Services;

/// <summary>
/// Arayüz sayfalarının adresleri. Workflow ID'si sorgu dizgisinde taşınır: <c>/</c> içeren ID'ler yol parçası olarak eşleşmez.
/// </summary>
public static class Links
{
    public static string Workflows(string ns, string? query = null, string? status = null)
    {
        string path = $"/namespaces/{Uri.EscapeDataString(ns)}/workflows";
        var parts = new List<string>();
        if (!string.IsNullOrWhiteSpace(query))
        {
            parts.Add($"query={Uri.EscapeDataString(query.Trim())}");
        }
        if (!string.IsNullOrEmpty(status))
        {
            parts.Add($"status={Uri.EscapeDataString(status)}");
        }
        return parts.Count == 0 ? path : $"{path}?{string.Join('&', parts)}";
    }

    public const string Namespaces = "/namespaces";

    public const string Cluster = "/cluster";

    public static string Namespace(string ns) => $"/namespaces/{Uri.EscapeDataString(ns)}";

    public static string Workflow(string ns, string workflowId, string runId) =>
        $"/namespaces/{Uri.EscapeDataString(ns)}/workflow?id={Uri.EscapeDataString(workflowId)}&run={Uri.EscapeDataString(runId)}";
}
