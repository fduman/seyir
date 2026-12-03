using Google.Protobuf.WellKnownTypes;
using Grpc.Core;
using Seyir.Core.Ports;
using Seyir.Features.Node;
using Seyir.Features.WorkflowApi;
using Seyir.Protocol.Admin;
using Temporalio.Api.Common.V1;
using Temporalio.Api.WorkflowService.V1;

namespace Seyir.Features.Diagnostics;

/// <summary>
/// Yönetim servisinin workflow teşhisi ("neden takıldı?"). Ayrıntı ve son olaylar Temporal API'sinin kendi işleyicileriyle
/// (<see cref="WorkflowServiceEndpoint"/>; durumsuzdur) okunur: flow başka düğümdeyse istek oraya iletilir, hatalar API'deki
/// gibi döner. Kurallar <see cref="WorkflowRules"/>'ta; bekleyen işin alınmadığı task queue'lar için
/// <see cref="TaskQueueDiagnostics"/> da çalışır ve onun ilgili türdeki bulguları eklenir.
/// </summary>
public sealed class WorkflowDiagnostics(SeyirNode node, PeerClients peers, ClusterFormat format, ICatalogStore catalog,
    TaskQueueDiagnostics taskQueues, TimeProvider? time = null)
{
    /// <summary>Okunan son olay sayısı (son workflow task hatası, açık timer'lar, activity'lerin task queue'su için).</summary>
    public const int RecentEvents = 500;

    private readonly TimeProvider _time = time ?? TimeProvider.System;
    private readonly WorkflowServiceEndpoint _api = new(node, peers, format, catalog);

    public async Task<DiagnoseWorkflowResponse> DiagnoseAsync(DiagnoseWorkflowRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        if (string.IsNullOrEmpty(request.WorkflowId))
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "WorkflowId is required."));
        }
        var execution = new WorkflowExecution { WorkflowId = request.WorkflowId, RunId = request.RunId };
        var described = await _api.DescribeWorkflowExecution(new DescribeWorkflowExecutionRequest { Namespace = request.Namespace, Execution = execution }, context);
        string runId = described.WorkflowExecutionInfo.Execution.RunId;
        var recent = await _api.GetWorkflowExecutionHistoryReverse(new GetWorkflowExecutionHistoryReverseRequest
        {
            Namespace = request.Namespace,
            Execution = new WorkflowExecution { WorkflowId = request.WorkflowId, RunId = runId },
            MaximumPageSize = RecentEvents,
        }, context);
        var now = _time.GetUtcNow();
        var (findings, checks) = WorkflowRules.Evaluate(described, recent.History.Events, now);
        var all = new List<Finding>(findings);
        foreach (var group in checks.GroupBy(c => c.TaskQueue))
        {
            DiagnoseTaskQueueResponse? queue = null;
            try
            {
                queue = await taskQueues.DiagnoseAsync(request.Namespace, group.Key, context.CancellationToken);
            }
            catch (RpcException) when (!context.CancellationToken.IsCancellationRequested)
            {
                // Task queue okunamazsa genel "alınmadı" bulgusu kalır.
            }
            foreach (var check in group)
            {
                string scope = check.Kind == TaskKind.Activity ? "Activity görevleri" : "Workflow görevleri";
                var related = queue?.Findings.Where(f => f.Scope == scope || f.Code == "task_queue.partition_unobserved").ToList() ?? [];
                if (related.Count == 0)
                {
                    all.Add(WorkflowRules.NotPickedUp(check));
                    continue;
                }
                foreach (var finding in related.Where(f => all.All(existing => !(existing.Code == f.Code && existing.TaskQueue == group.Key))))
                {
                    var copy = finding.Clone();
                    copy.TaskQueue = group.Key;
                    copy.ActivityId = check.ActivityId ?? "";
                    copy.Scope = $"Task queue {group.Key} · {finding.Scope}";
                    copy.Detail = $"Bekleyen {check.Waiting} {WorkflowRules.Ago(check.For)}'dir alınmadı. {finding.Detail}";
                    all.Add(copy);
                }
            }
        }
        var response = new DiagnoseWorkflowResponse { AnsweredBy = node.Options.NodeId, Time = Timestamp.FromDateTimeOffset(now), RunId = runId };
        response.Findings.AddRange(all.OrderByDescending(f => f.Severity));
        return response;
    }
}
