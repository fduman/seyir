using System.Globalization;
using Google.Protobuf;
using Seyir.Core.Flows;
using Seyir.Protocol.Node;
using Seyir.Protocol.Persistence;
using Temporalio.Api.Common.V1;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.Failure.V1;
using Temporalio.Api.History.V1;

namespace Seyir.Core.Nexus;

/// <summary>
/// Küme içi geri çağrının iki ucu: çağıranın işlemini tanımlayan adres (istekle handler'a gider, handler onu başlattığı
/// workflow'un <c>completion_callbacks</c>'ine koyar) ve o workflow bitince adrese giden sonuç.
/// </summary>
public static class NexusCallbacks
{
    /// <summary>Sonucun ağ dışına çıkmadan küme içinde teslim edileceğini söyleyen ayrılmış adres (Temporal: SystemCallbackURL).</summary>
    public const string SystemUrl = "temporal://system";

    /// <summary>İşlemin adresini taşıyan başlık (Temporal: CallbackTokenHeader).</summary>
    public const string TokenHeader = "temporal-callback-token";

    /// <summary>Handler'ın işleme verdiği jeton; SDK geri çağrının başlıklarına koyar.</summary>
    private const string OperationTokenHeader = "nexus-operation-token";

    private const int TokenVersion = 1;

    public static string TokenOf(FlowRef caller, NexusOperationInfo operation)
    {
        ArgumentNullException.ThrowIfNull(operation);
        return new NexusCallbackToken
        {
            Version = TokenVersion,
            RealmId = caller.Realm.ToString(),
            FlowId = caller.FlowId,
            RunId = caller.RunId.ToString(),
            ScheduledEventId = operation.ScheduledEventId,
            RequestId = operation.RequestId,
        }.ToByteString().ToBase64();
    }

    /// <summary>Geri çağrının gösterdiği işlem; adres bu kümenin değilse ya da jeton okunamıyorsa null (kalıcı hata).</summary>
    public static NexusCallbackToken? TargetOf(Callback callback)
    {
        ArgumentNullException.ThrowIfNull(callback);
        if (callback.Nexus is not { Url: SystemUrl } nexus || HeaderOf(nexus, TokenHeader) is not { Length: > 0 } encoded)
        {
            return null;
        }
        try
        {
            var token = NexusCallbackToken.Parser.ParseFrom(ByteString.FromBase64(encoded));
            return token is { Version: TokenVersion, FlowId.Length: > 0, RequestId.Length: > 0 }
                && Guid.TryParseExact(token.RealmId, "N", out _) && Guid.TryParse(token.RunId, CultureInfo.InvariantCulture, out _)
                ? token
                : null;
        }
        catch (Exception ex) when (ex is FormatException or InvalidProtocolBufferException)
        {
            return null;
        }
    }

    private static string? HeaderOf(Callback.Types.Nexus callback, string name)
    {
        foreach (var (key, value) in callback.Header)
        {
            if (string.Equals(key, name, StringComparison.OrdinalIgnoreCase))
            {
                return value;
            }
        }
        return null;
    }

    /// <summary>
    /// Kapanış olayından işlemin sonucu (Temporal: GetNexusCompletion). Sonlandırma ve zaman aşımının nedeni çağırana
    /// söylenmez, yalnızca türü. Kapanış olayı değilse null.
    /// </summary>
    /// <param name="start">Workflow'un başladığı an ve çağıranın başlama olayına yazılacak link (başladığı yazılmadıysa).</param>
    public static DeliverNexusCompletion? CompletionOf(HistoryEvent close, NexusCallbackToken target, Callback callback,
        (Google.Protobuf.WellKnownTypes.Timestamp Time, Link Link) start)
    {
        ArgumentNullException.ThrowIfNull(close);
        ArgumentNullException.ThrowIfNull(target);
        ArgumentNullException.ThrowIfNull(callback);
        var completion = new DeliverNexusCompletion
        {
            ScheduledEventId = target.ScheduledEventId,
            OperationToken = HeaderOf(callback.Nexus, OperationTokenHeader) ?? "",
            StartTime = start.Time,
            Links = { start.Link },
        };
        switch (close.AttributesCase)
        {
            case HistoryEvent.AttributesOneofCase.WorkflowExecutionCompletedEventAttributes:
                // Nexus işleminin tek sonucu vardır (Temporal da ilkini alır).
                completion.Completed = new NexusCompletionResult
                {
                    Result = close.WorkflowExecutionCompletedEventAttributes.Result?.Payloads_.FirstOrDefault(),
                };
                break;
            case HistoryEvent.AttributesOneofCase.WorkflowExecutionFailedEventAttributes:
                completion.Failed = close.WorkflowExecutionFailedEventAttributes.Failure ?? new Failure { Message = "operation failed" };
                break;
            case HistoryEvent.AttributesOneofCase.WorkflowExecutionCanceledEventAttributes:
                completion.Canceled = new Failure
                {
                    Message = "operation canceled",
                    CanceledFailureInfo = new CanceledFailureInfo { Details = close.WorkflowExecutionCanceledEventAttributes.Details },
                };
                break;
            case HistoryEvent.AttributesOneofCase.WorkflowExecutionTerminatedEventAttributes:
                completion.Failed = new Failure { Message = "operation terminated", TerminatedFailureInfo = new TerminatedFailureInfo() };
                break;
            case HistoryEvent.AttributesOneofCase.WorkflowExecutionTimedOutEventAttributes:
                completion.Failed = new Failure { Message = "operation exceeded internal timeout", TimeoutFailureInfo = new TimeoutFailureInfo() };
                break;
            default:
                return null;
        }
        return completion;
    }

    /// <summary>Geri çağrıyı getiren isteği gösteren link: run'ın başlangıcı ya da (sonradan eklendiyse) ekleme olayı.</summary>
    public static Link StartLink(string realmName, FlowRef flow, string? attachedRequestId)
    {
        var e = new Link.Types.WorkflowEvent { Namespace = realmName, WorkflowId = flow.FlowId, RunId = flow.RunId.ToString() };
        if (attachedRequestId is null)
        {
            e.EventRef = new Link.Types.WorkflowEvent.Types.EventReference { EventId = 1, EventType = EventType.WorkflowExecutionStarted };
        }
        else
        {
            // Olay kapanışta gelen kutusunda kalmış olabilir: kimliği yerine istek kimliğiyle gösterilir.
            e.RequestIdRef = new Link.Types.WorkflowEvent.Types.RequestIdReference
            {
                RequestId = attachedRequestId, EventType = EventType.WorkflowExecutionOptionsUpdated,
            };
        }
        return new Link { WorkflowEvent = e };
    }
}
