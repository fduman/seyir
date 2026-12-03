using Temporalio.Api.Enums.V1;

namespace Seyir.Ui.Services;

/// <summary>Ağacın bir düğümü; <see cref="Size"/> kendisi dahil alt ağaçtaki run sayısı.</summary>
public sealed record RelationNode(RelationRow Row, IReadOnlyList<RelationNode> Children, int Size);

/// <summary>
/// Görünürlük satırlarından ilişki ağacı (saf). Ebeveyn (workflow ID, run ID) ile bağlanır; kardeşler başlangıca göre.
/// Ebeveyni listede olmayan satırlar (ebeveyn silinmiş ya da sınırın dışında kalmış) ayrı kökler olur.
/// </summary>
public sealed record RelationTree(IReadOnlyList<RelationNode> Roots, IReadOnlyList<RelationNode> Orphans,
    IReadOnlyDictionary<WorkflowExecutionStatus, int> Counts, int Total)
{
    public static RelationTree Build(IReadOnlyList<RelationRow> rows, string rootWorkflowId, string rootRunId)
    {
        ArgumentNullException.ThrowIfNull(rows);
        var unique = rows.DistinctBy(r => (r.WorkflowId, r.RunId)).ToList();
        var known = unique.Select(r => (r.WorkflowId, r.RunId)).ToHashSet();
        var byParent = unique
            .Where(r => r.ParentWorkflowId is not null && known.Contains((r.ParentWorkflowId, r.ParentRunId ?? "")))
            .ToLookup(r => (r.ParentWorkflowId!, r.ParentRunId ?? ""));

        var visiting = new HashSet<(string, string)>();
        RelationNode Node(RelationRow row)
        {
            visiting.Add((row.WorkflowId, row.RunId));
            var children = byParent[(row.WorkflowId, row.RunId)]
                .Where(c => !visiting.Contains((c.WorkflowId, c.RunId)))
                .OrderBy(c => c.Start ?? DateTimeOffset.MaxValue).ThenBy(c => c.WorkflowId, StringComparer.Ordinal)
                .Select(Node).ToList();
            return new RelationNode(row, children, 1 + children.Sum(c => c.Size));
        }

        bool IsRoot(RelationRow r) => r.WorkflowId == rootWorkflowId && r.RunId == rootRunId;
        var roots = unique.Where(IsRoot).Select(Node).ToList();
        var orphans = unique
            .Where(r => !IsRoot(r) && (r.ParentWorkflowId is null || !known.Contains((r.ParentWorkflowId, r.ParentRunId ?? ""))))
            .OrderBy(r => r.Start ?? DateTimeOffset.MaxValue)
            .Select(Node).ToList();
        var counts = unique.GroupBy(r => r.Status).ToDictionary(g => g.Key, g => g.Count());
        return new RelationTree(roots, orphans, counts, unique.Count);
    }

    /// <summary>Verilen run'a giden yol üzerindeki düğümler (kökten başlar); bulunmazsa boş.</summary>
    public IReadOnlySet<(string WorkflowId, string RunId)> PathTo(string workflowId, string runId)
    {
        var path = new List<(string, string)>();
        bool Walk(RelationNode n)
        {
            path.Add((n.Row.WorkflowId, n.Row.RunId));
            if ((n.Row.WorkflowId == workflowId && n.Row.RunId == runId) || n.Children.Any(Walk))
            {
                return true;
            }
            path.RemoveAt(path.Count - 1);
            return false;
        }
        foreach (var root in Roots.Concat(Orphans))
        {
            if (Walk(root))
            {
                break;
            }
        }
        return path.ToHashSet();
    }
}
