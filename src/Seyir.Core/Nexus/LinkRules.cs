using Temporalio.Api.Common.V1;
using Temporalio.Api.Enums.V1;

namespace Seyir.Core.Nexus;

/// <summary>
/// Bir linkin kuralları (Temporal: common/links). İstemcinin isteğinde uymayan link isteği reddettirir; Nexus handler'ının
/// cevabında yalnızca o link düşer (<see cref="Sanitize"/>): cevap link yüzünden kaybedilmez.
/// </summary>
public static class LinkRules
{
    /// <summary>İstek (ya da cevap) başına en çok link (Temporal: frontend.maxlinksPerRequest).</summary>
    public const int MaxPerRequest = 10;

    /// <summary>Tek linkin en büyük boyutu (Temporal: frontend.linkMaxSize).</summary>
    public const int MaxBytes = 4_000;

    /// <summary>Uymayan linkler atılır, kalanların ilk <see cref="MaxPerRequest"/>'i alınır.</summary>
    public static IReadOnlyList<Link> Sanitize(IEnumerable<Link> links) => [.. links.Where(l => ErrorOf(l) is null).Take(MaxPerRequest)];

    /// <summary>Boyut ve zorunlu alanlar; uyuyorsa null (mesajlar Temporal'ınki).</summary>
    public static string? ErrorOf(Link link)
    {
        ArgumentNullException.ThrowIfNull(link);
        return link.CalculateSize() is var size && size > MaxBytes ? $"link exceeds allowed size of {MaxBytes}, got {size}" : FieldErrorOf(link);
    }

    private static string? FieldErrorOf(Link link) => link.VariantCase switch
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
}
