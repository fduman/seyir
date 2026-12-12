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
    /// <summary>Bekleyen işin alınmamasını açıklayan task queue bulguları.</summary>
    private static readonly HashSet<string> Explains = new(StringComparer.Ordinal)
    {
        "task_queue.no_worker", "task_queue.pollers_stalled", "task_queue.falling_behind", "task_queue.lane_busy", "task_queue.partition_unobserved",
    };

    /// <summary>Bir teşhiste en çok bu kadar task queue'ya bakılır.</summary>
    public const int MaxTaskQueues = 8;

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
        if (await HeldByAsync(request.Namespace, described, context.CancellationToken) is { } rule)
        {
            // Durdurulan workflow'un işleri bilerek verilmiyor: "alınmadı" teşhisleri yanıltır.
            all.Insert(0, WorkflowRules.Held(rule));
            checks = [];
        }
        // Task queue'lar paralel ve en çok MaxTaskQueues tanesi teşhis edilir (uzak bölüm başına 3 sn sınırı sırayla birikmesin).
        var groups = checks.GroupBy(c => c.TaskQueue).Take(MaxTaskQueues).ToList();
        var queues = await Task.WhenAll(groups.Select(async Task<DiagnoseTaskQueueResponse?> (g) =>
        {
            try
            {
                return await taskQueues.DiagnoseAsync(request.Namespace, g.Key, context.CancellationToken);
            }
            catch (Exception) when (!context.CancellationToken.IsCancellationRequested)
            {
                return null; // task queue okunamazsa genel "alınmadı" bulgusu kalır; workflow bulguları kaybolmaz
            }
        }));
        for (int i = 0; i < groups.Count; i++)
        {
            var group = groups[i];
            var queue = queues[i];
            foreach (var check in group)
            {
                string scope = check.Kind == TaskKind.Activity ? "Activity görevleri" : "Workflow görevleri";
                // Yalnızca alınmamayı açıklayan bulgular (ör. "boşta poll var" bilgisi açıklamaz: tam tersine iş kuyruğa hiç yazılmamış olabilir).
                var related = queue?.Findings.Where(f => f.Scope == scope && Explains.Contains(f.Code)).ToList() ?? [];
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

    /// <summary>
    /// Run'ı bu düğümün kurallarına göre durduran kural (yoksa null). Zincir başlangıcı yerine run'ın başlangıcı kullanılır:
    /// continue-as-new run'ında yaklaşıktır.
    /// </summary>
    private async ValueTask<Protocol.Persistence.WorkflowRule?> HeldByAsync(string ns, DescribeWorkflowExecutionResponse described, CancellationToken ct)
    {
        var info = described.WorkflowExecutionInfo;
        if (!node.Rules.HasHolds || info is null || info.Status != Temporalio.Api.Enums.V1.WorkflowExecutionStatus.Running
            || described.WorkflowExtendedInfo?.CancelRequested == true
            || await node.Namespaces.FindAsync(ns.Length > 0 ? ns : "default", ct) is not { } realm)
        {
            return null;
        }
        // RunStart: BLOCK_START kuralının "kuraldan sonra doğmuş" ayrımı (yoksa o kuralla durdurulan run görünmezdi).
        var start = info.StartTime?.ToDateTimeOffset() ?? DateTimeOffset.MinValue;
        var subject = new Core.Rules.RuleSubject(realm.Id, info.Type?.Name ?? "", info.Execution.WorkflowId, info.TaskQueue, start, start);
        if (node.Rules.HoldOf(subject) is not { } id)
        {
            return null;
        }
        return (await node.RuleStore.LoadAsync(ct)).Rules.FirstOrDefault(r => r.Id == id && r.RealmId == realm.Id.ToString()) ?? new Protocol.Persistence.WorkflowRule { Id = id };
    }
}
