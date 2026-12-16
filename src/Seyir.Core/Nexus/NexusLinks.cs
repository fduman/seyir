using System.Globalization;
using System.Text.RegularExpressions;
using Temporalio.Api.Common.V1;
using Temporalio.Api.Enums.V1;
using NexusLink = Temporalio.Api.Nexus.V1.Link;

namespace Seyir.Core.Nexus;

/// <summary>
/// Temporal linkleri (çağıran ile handler'ın birbirini gösterdiği kayıtlar) ile Nexus'un URL biçimi arasındaki çeviri
/// (Temporal: common/nexus/link_converter). SDK'lar da aynı biçimi okur.
/// </summary>
public static partial class NexusLinks
{
    private const string WorkflowEventType = "temporal.api.common.v1.Link.WorkflowEvent";
    private const string WorkflowType = "temporal.api.common.v1.Link.Workflow";
    private const string ActivityType = "temporal.api.common.v1.Link.Activity";
    private const string NexusOperationType = "temporal.api.common.v1.Link.NexusOperation";

    /// <summary>Çağıran workflow'un olayını gösteren link; istekle handler'a gider.</summary>
    public static NexusLink ToEvent(string realmName, string flowId, string runId, long eventId, EventType type) => new()
    {
        Type = WorkflowEventType,
        Url = string.Create(CultureInfo.InvariantCulture,
            $"temporal:///namespaces/{Uri.EscapeDataString(realmName)}/workflows/{Uri.EscapeDataString(flowId)}/{Uri.EscapeDataString(runId)}/history" +
            $"?eventID={eventId}&eventType={type}&referenceType=EventReference"),
    };

    /// <summary>Handler'ın linkleri; tanınmayan ya da bozuk olan atlanır (linkler yalnızca bilgidir).</summary>
    public static IReadOnlyList<Link> ToTemporal(IEnumerable<NexusLink> links)
    {
        ArgumentNullException.ThrowIfNull(links);
        List<Link>? result = null;
        foreach (var link in links)
        {
            if (Convert(link) is { } converted)
            {
                (result ??= []).Add(converted);
            }
        }
        return result ?? [];
    }

    private static Link? Convert(NexusLink link)
    {
        if (!Uri.TryCreate(link.Url, UriKind.Absolute, out var url) || url.Scheme != "temporal")
        {
            return null;
        }
        // AbsolutePath kaçışları (%2F) korur: kimlikteki '/' yol ayracı sayılmaz.
        var path = PathPattern().Match(url.AbsolutePath);
        if (!path.Success)
        {
            return null;
        }
        string ns = Uri.UnescapeDataString(path.Groups[1].Value);
        string id = Uri.UnescapeDataString(path.Groups[3].Value);
        string runId = Uri.UnescapeDataString(path.Groups[4].Value);
        return (link.Type, path.Groups[2].Value, path.Groups[5].Value) switch
        {
            (WorkflowEventType, "workflows", "history") => EventLink(ns, id, runId, url.Query),
            // Olay değil workflow'un kendisi (ör. query'nin cevapladığı run): yolun sonu yok.
            (WorkflowType, "workflows", "") =>
                new Link { Workflow = new Link.Types.Workflow { Namespace = ns, WorkflowId = id, RunId = runId, Reason = Query(url.Query).GetValueOrDefault("reason", "") } },
            (ActivityType, "activities", "details") =>
                new Link { Activity = new Link.Types.Activity { Namespace = ns, ActivityId = id, RunId = runId } },
            (NexusOperationType, "nexus-operations", "details") =>
                new Link { NexusOperation = new Link.Types.NexusOperation { Namespace = ns, OperationId = id, RunId = runId } },
            _ => null,
        };
    }

    private static Dictionary<string, string> Query(string query)
    {
        var values = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (string pair in query.TrimStart('?').Split('&', StringSplitOptions.RemoveEmptyEntries))
        {
            int at = pair.IndexOf('=', StringComparison.Ordinal);
            if (at > 0)
            {
                values[pair[..at]] = Uri.UnescapeDataString(pair[(at + 1)..].Replace('+', ' '));
            }
        }
        return values;
    }

    private static Link? EventLink(string ns, string workflowId, string runId, string query)
    {
        var values = Query(query);
        if (TypeOf(values.GetValueOrDefault("eventType", "")) is not { } type)
        {
            return null;
        }
        var e = new Link.Types.WorkflowEvent { Namespace = ns, WorkflowId = workflowId, RunId = runId };
        switch (values.GetValueOrDefault("referenceType"))
        {
            case "EventReference":
                long eventId = 0;
                if (values.TryGetValue("eventID", out string? text) && !long.TryParse(text, NumberStyles.None, CultureInfo.InvariantCulture, out eventId))
                {
                    return null;
                }
                e.EventRef = new Link.Types.WorkflowEvent.Types.EventReference { EventId = eventId, EventType = type };
                break;
            case "RequestIdReference":
                e.RequestIdRef = new Link.Types.WorkflowEvent.Types.RequestIdReference { RequestId = values.GetValueOrDefault("requestID", ""), EventType = type };
                break;
            default:
                return null;
        }
        return new Link { WorkflowEvent = e };
    }

    /// <summary>Olay türü "WorkflowExecutionStarted" ya da "EVENT_TYPE_WORKFLOW_EXECUTION_STARTED" biçiminde gelir.</summary>
    private static EventType? TypeOf(string name)
    {
        if (name.StartsWith("EVENT_TYPE_", StringComparison.Ordinal))
        {
            name = name["EVENT_TYPE_".Length..].Replace("_", "", StringComparison.Ordinal);
        }
        return name.Length > 0 && char.IsAsciiLetter(name[0]) && Enum.TryParse<EventType>(name, ignoreCase: true, out var type) ? type : null;
    }

    [GeneratedRegex("^/namespaces/([^/]+)/([^/]+)/([^/]+)/([^/]+)(?:/([^/]+))?$")]
    private static partial Regex PathPattern();
}
