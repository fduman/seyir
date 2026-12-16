using Grpc.Core;
using Temporalio.Api.Common.V1;
using Temporalio.Api.Enums.V1;

namespace Seyir.Features.WorkflowApi;

/// <summary>İsteklerdeki linklerin doğrulaması (Temporal: common/links) ve yanıtlardaki geri linkler.</summary>
internal static class RequestLinks
{
    /// <summary>İstek başına en çok link (Temporal: frontend.maxlinksPerRequest).</summary>
    internal const int MaxPerRequest = 10;

    /// <summary>Tek linkin en büyük boyutu (Temporal: frontend.linkMaxSize).</summary>
    internal const int MaxBytes = 4_000;

    /// <summary>Sayı, boyut ve zorunlu alanlar; uymuyorsa <see cref="StatusCode.InvalidArgument"/> (mesajlar Temporal'ınki).</summary>
    internal static void Validate(IReadOnlyCollection<Link> links)
    {
        if (links.Count > MaxPerRequest)
        {
            throw Invalid($"cannot attach more than {MaxPerRequest} links per request, got {links.Count}");
        }
        foreach (var link in links)
        {
            if (link.CalculateSize() is var size && size > MaxBytes)
            {
                throw Invalid($"link exceeds allowed size of {MaxBytes}, got {size}");
            }
            if (ErrorOf(link) is { } error)
            {
                throw Invalid(error);
            }
        }
    }

    private static RpcException Invalid(string message) => new(new Status(StatusCode.InvalidArgument, message));

    private static string? ErrorOf(Link link) => link.VariantCase switch
    {
        Link.VariantOneofCase.WorkflowEvent => ErrorOf(link.WorkflowEvent),
        Link.VariantOneofCase.BatchJob => link.BatchJob.JobId.Length == 0 ? "batch job link must not have an empty job ID" : null,
        Link.VariantOneofCase.Activity => FirstEmpty("activity link", ("namespace", link.Activity.Namespace),
            ("activity ID", link.Activity.ActivityId), ("run ID", link.Activity.RunId)),
        Link.VariantOneofCase.NexusOperation => FirstEmpty("nexus operation link", ("namespace", link.NexusOperation.Namespace),
            ("operation ID", link.NexusOperation.OperationId), ("run ID", link.NexusOperation.RunId)),
        Link.VariantOneofCase.Workflow => FirstEmpty("workflow link", ("namespace", link.Workflow.Namespace),
            ("workflow ID", link.Workflow.WorkflowId), ("run ID", link.Workflow.RunId)),
        Link.VariantOneofCase.Callback => ErrorOf(link.Callback),
        _ => "unsupported link variant",
    };

    private static string? FirstEmpty(string link, params ReadOnlySpan<(string Name, string Value)> fields)
    {
        foreach (var (name, value) in fields)
        {
            if (value.Length == 0)
            {
                return $"{link} must not have an empty {name} field";
            }
        }
        return null;
    }

    private static string? ErrorOf(Link.Types.WorkflowEvent e)
    {
        if (FirstEmpty("workflow event link", ("namespace", e.Namespace), ("workflow ID", e.WorkflowId), ("run ID", e.RunId)) is { } empty)
        {
            return empty;
        }
        if (e.EventRef is { EventType: EventType.Unspecified, EventId: not 0 })
        {
            return "workflow event link ref cannot have an unspecified event type and a non-zero event ID";
        }
        return e.RequestIdRef switch
        {
            { RequestId.Length: 0 } => "workflow event request ID ref must not have an empty request ID",
            { EventType: EventType.Unspecified } => "workflow event request ID ref must not have an unspecified event type",
            _ => null,
        };
    }

    private static string? ErrorOf(Link.Types.Callback c) => c switch
    {
        { Namespace.Length: 0 } => "callback link must have a namespace",
        { Execution: null } => "callback link must have an execution",
        { Execution.Type: ExecutionType.Unspecified } => "callback link execution must have a type",
        _ when !Enum.IsDefined(c.Execution.Type) => "callback link execution type is unknown",
        { Execution.BusinessId.Length: 0 } => "callback link execution must have a business ID",
        { Execution.RunId.Length: 0 } => "callback link execution must have a run ID",
        { RequestId.Length: 0 } => "callback link must have a request ID",
        _ => null,
    };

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
