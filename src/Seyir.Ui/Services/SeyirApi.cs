using Google.Protobuf;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.OperatorService.V1;
using Temporalio.Api.WorkflowService.V1;

namespace Seyir.Ui.Services;

/// <summary>Listedeki bir workflow çalıştırması (görünürlük kaydından).</summary>
public sealed record WorkflowRow(
    string WorkflowId, string RunId, string Type, WorkflowExecutionStatus Status, DateTimeOffset? Start, DateTimeOffset? Close, string TaskQueue);

/// <summary>Bir liste sayfası; <see cref="NextPageToken"/> boşsa son sayfa.</summary>
public sealed record WorkflowPage(IReadOnlyList<WorkflowRow> Rows, ByteString NextPageToken)
{
    public bool HasMore => !NextPageToken.IsEmpty;
}

/// <summary>Namespace özeti (listeleme için).</summary>
public sealed record NamespaceSummary(string Name, string Id, NamespaceState State, string Description, TimeSpan Retention);

/// <summary>
/// Seyir sunucusunun Temporal gRPC API'si üstünde arayüzün kullandığı işlemler. Sunucu hatası
/// <see cref="Grpc.Core.RpcException"/> olarak çağırana geçer (sayfalar mesajını gösterir).
/// </summary>
public sealed class SeyirApi(WorkflowService.WorkflowServiceClient workflows, OperatorService.OperatorServiceClient operators)
{
    /// <summary>Operatör servisi (sonraki adımlarda search attribute ve namespace silme için).</summary>
    public OperatorService.OperatorServiceClient Operators { get; } = operators;

    /// <summary>Silinmemiş namespace'ler, ada göre.</summary>
    public async Task<IReadOnlyList<NamespaceSummary>> ListNamespacesAsync(CancellationToken ct)
    {
        var all = new List<NamespaceSummary>();
        var token = ByteString.Empty;
        do
        {
            var page = await workflows.ListNamespacesAsync(new ListNamespacesRequest { PageSize = 100, NextPageToken = token }, cancellationToken: ct);
            all.AddRange(page.Namespaces.Select(n => new NamespaceSummary(
                n.NamespaceInfo.Name, n.NamespaceInfo.Id, n.NamespaceInfo.State, n.NamespaceInfo.Description,
                n.Config?.WorkflowExecutionRetentionTtl?.ToTimeSpan() ?? TimeSpan.Zero)));
            token = page.NextPageToken;
        }
        while (!token.IsEmpty);
        return [.. all.OrderBy(n => n.Name, StringComparer.Ordinal)];
    }

    /// <summary>Görünürlük sorgusuyla (Temporal sorgu dili) bir sayfa workflow.</summary>
    public async Task<WorkflowPage> ListWorkflowsAsync(string ns, string query, int pageSize, ByteString? nextPageToken, CancellationToken ct)
    {
        var response = await workflows.ListWorkflowExecutionsAsync(new ListWorkflowExecutionsRequest
        {
            Namespace = ns,
            Query = query,
            PageSize = pageSize,
            NextPageToken = nextPageToken ?? ByteString.Empty,
        }, cancellationToken: ct);
        var rows = response.Executions.Select(e => new WorkflowRow(
            e.Execution.WorkflowId, e.Execution.RunId, e.Type?.Name ?? "", e.Status,
            e.StartTime?.ToDateTimeOffset(), e.CloseTime?.ToDateTimeOffset(), e.TaskQueue)).ToList();
        return new WorkflowPage(rows, response.NextPageToken);
    }

    /// <summary>Sorguya uyan workflow sayısı.</summary>
    public async Task<long> CountWorkflowsAsync(string ns, string query, CancellationToken ct) =>
        (await workflows.CountWorkflowExecutionsAsync(new CountWorkflowExecutionsRequest { Namespace = ns, Query = query }, cancellationToken: ct)).Count;
}
