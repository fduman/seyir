using Temporalio.Api.Enums.V1;
using Temporalio.Api.WorkflowService.V1;

namespace Seyir.Ui.Services;

/// <summary>İlişki ağacının bir satırı: görünürlükten okunan run ve ebeveyni.</summary>
public sealed record RelationRow(
    string WorkflowId, string RunId, string Type, WorkflowExecutionStatus Status,
    DateTimeOffset? Start, DateTimeOffset? Close, string? ParentWorkflowId, string? ParentRunId);

/// <summary>Bir kökün altındaki run'lar; <see cref="Truncated"/> ise <see cref="SeyirApi.MaxRelations"/>'da kesildi.</summary>
public sealed record RelationRows(IReadOnlyList<RelationRow> Rows, bool Truncated);

public sealed partial class SeyirApi
{
    /// <summary>İlişki ağacında okunan en çok run.</summary>
    public const int MaxRelations = 1000;

    /// <summary>Kökün ve aynı namespace'teki bütün torunlarının görünürlük sorgusu (kök kendi kökü sayılır).</summary>
    public static string RelationsQuery(string rootWorkflowId, string rootRunId) =>
        $"RootWorkflowId = {WorkflowFilter.Quote(rootWorkflowId)} AND RootRunId = {WorkflowFilter.Quote(rootRunId)}";

    /// <summary>
    /// Kökün altındaki run'lar (Temporal: ListWorkflowExecutions, <c>RootWorkflowId</c> + <c>RootRunId</c>), sayfalı,
    /// en çok <see cref="MaxRelations"/>. Başka namespace'teki child'lar bu namespace'in görünürlüğünde yoktur.
    /// </summary>
    public async Task<RelationRows> RelationsAsync(string ns, string rootWorkflowId, string rootRunId, CancellationToken ct)
    {
        var rows = new List<RelationRow>();
        var token = Google.Protobuf.ByteString.Empty;
        do
        {
            var page = await workflows.ListWorkflowExecutionsAsync(new ListWorkflowExecutionsRequest
            {
                Namespace = ns,
                Query = RelationsQuery(rootWorkflowId, rootRunId),
                PageSize = Math.Min(500, MaxRelations + 1 - rows.Count),
                NextPageToken = token,
            }, deadline: Deadline, cancellationToken: ct);
            rows.AddRange(page.Executions.Select(e => new RelationRow(
                e.Execution.WorkflowId, e.Execution.RunId, e.Type?.Name ?? "", e.Status,
                e.StartTime?.ToDateTimeOffset(), e.CloseTime?.ToDateTimeOffset(),
                e.ParentExecution?.WorkflowId, e.ParentExecution?.RunId)));
            token = page.NextPageToken;
        }
        while (!token.IsEmpty && rows.Count <= MaxRelations);
        bool truncated = rows.Count > MaxRelations || !token.IsEmpty;
        return new RelationRows(rows.Count > MaxRelations ? rows[..MaxRelations] : rows, truncated);
    }
}
