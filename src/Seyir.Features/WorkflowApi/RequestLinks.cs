using Grpc.Core;
using Seyir.Core.Nexus;
using Temporalio.Api.Common.V1;
using Temporalio.Api.Enums.V1;

namespace Seyir.Features.WorkflowApi;

/// <summary>İsteklerdeki linklerin doğrulaması (kurallar: <see cref="LinkRules"/>) ve yanıtlardaki geri linkler.</summary>
internal static class RequestLinks
{
    /// <summary>Sayı, boyut ve zorunlu alanlar; uymuyorsa <see cref="StatusCode.InvalidArgument"/> (mesajlar Temporal'ınki).</summary>
    internal static void Validate(IReadOnlyCollection<Link> links)
    {
        if (links.Count > LinkRules.MaxPerRequest)
        {
            throw Invalid($"cannot attach more than {LinkRules.MaxPerRequest} links per request, got {links.Count}");
        }
        foreach (var link in links)
        {
            if (LinkRules.ErrorOf(link) is { } error)
            {
                throw Invalid(error);
            }
        }
    }

    private static RpcException Invalid(string message) => new(new Status(StatusCode.InvalidArgument, message));

    /// <summary>Başlatma yanıtının linki: run'ın başlangıç olayı (kimliği her zaman 1).</summary>
    internal static Link Started(string ns, string workflowId, string runId) => new()
    {
        WorkflowEvent = new Link.Types.WorkflowEvent
        {
            Namespace = ns,
            WorkflowId = workflowId,
            RunId = runId,
            EventRef = new Link.Types.WorkflowEvent.Types.EventReference { EventId = 1, EventType = EventType.WorkflowExecutionStarted },
        },
    };

    /// <summary>
    /// Çalışan run'a eklenmiş isteğin linki: olay gelen kutusunda bekliyor olabileceğinden istek kimliğiyle gösterilir;
    /// okuyan olayın kimliğini Describe'ın <c>request_id_infos</c>'undan bulur.
    /// </summary>
    internal static Link Attached(string ns, string workflowId, string runId, string requestId) => new()
    {
        WorkflowEvent = new Link.Types.WorkflowEvent
        {
            Namespace = ns,
            WorkflowId = workflowId,
            RunId = runId,
            RequestIdRef = new Link.Types.WorkflowEvent.Types.RequestIdReference
            {
                RequestId = requestId, EventType = EventType.WorkflowExecutionOptionsUpdated,
            },
        },
    };
}
