using System.Collections.Concurrent;
using System.Diagnostics;
using Google.Protobuf;
using Google.Protobuf.Reflection;
using Grpc.Core;
using Grpc.Core.Interceptors;
using Seyir.Features.WorkflowApi;
using Seyir.Observability;
using Temporalio.Api.WorkflowService.V1;

namespace Seyir.Server;

/// <summary>
/// Her RPC'yi <c>service_requests</c>, <c>service_latency</c> ve hata metriklerine yazar (Temporal: TelemetryInterceptor
/// ve RequestErrorHandler). <c>operation</c> RPC adı; long poll'lu history okuması Temporal gibi
/// <c>PollWorkflowExecutionHistory</c>. <c>namespace</c> isteğin namespace alanı; boşsa ya da sınır aşıldıysa
/// <c>_unknown_</c>. İstemci kaynaklı durum kodları (Temporal: isExpectedErrorByStatusCode) <c>service_errors</c>'a
/// sayılmaz. İç porttan gelen istekler (başka düğümün ilettiği WorkflowService çağrıları ve düğüm servisi)
/// <c>service_name=history</c>: Temporal'da frontend'in history'ye yaptığı çağrı gibi, istek bir kez frontend sayılır.
/// </summary>
public sealed class TelemetryInterceptor(SeyirMetrics metrics, PeerClients peers) : Interceptor
{
    /// <summary>
    /// Etiketlenen en fazla ayrı namespace. Seyir'de namespace kaydı yok, adı istemci verir: sınırsız etiket OTel'in
    /// seri sınırını doldurup gerçek serileri taşma kovasına iterdi. Sınırdan sonra gelen yeni adlar <c>_unknown_</c>.
    /// </summary>
    internal const int MaxNamespaces = 1000;

    private static readonly ConcurrentDictionary<string, string> Operations = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, byte> _namespaces = new(StringComparer.Ordinal);

    public override async Task<TResponse> UnaryServerHandler<TRequest, TResponse>(TRequest request, ServerCallContext context,
        UnaryServerMethod<TRequest, TResponse> continuation)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(continuation);
        long start = Stopwatch.GetTimestamp();
        string service = peers.IsInternal(context) ? SeyirMetrics.History : SeyirMetrics.Frontend;
        string operation = request is GetWorkflowExecutionHistoryRequest { WaitNewEvent: true }
            ? "PollWorkflowExecutionHistory"
            : Operations.GetOrAdd(context.Method, static m => m[(m.LastIndexOf('/') + 1)..]);
        string ns = Bounded(NamespaceField<TRequest>.Read(request));
        metrics.RecordRequestStarted(service, operation, ns);
        try
        {
            var response = await continuation(request, context).ConfigureAwait(false);
            metrics.RecordRequestFinished(service, operation, ns, MeteredStores.Elapsed(start));
            return response;
        }
        catch (Exception ex)
        {
            var (type, expected) = ErrorTypeOf(ex, context.Deadline <= DateTime.UtcNow);
            metrics.RecordRequestFinished(service, operation, ns, MeteredStores.Elapsed(start), type, expected);
            throw;
        }
    }

    private string Bounded(string ns)
    {
        if (ns.Length == 0)
        {
            return SeyirMetrics.Unknown;
        }
        if (_namespaces.ContainsKey(ns))
        {
            return ns;
        }
        if (_namespaces.Count >= MaxNamespaces)
        {
            return SeyirMetrics.Unknown;
        }
        _namespaces.TryAdd(ns, 0);
        return ns;
    }

    /// <summary>İsteğin "namespace" alanı; tip başına bir kez bulunur (kapanış ya da delegate allocation'ı yok).</summary>
    private static class NamespaceField<TRequest>
    {
        private static FieldDescriptor? _field;
        private static bool _resolved;

        public static string Read(TRequest request)
        {
            if (request is not IMessage message)
            {
                return "";
            }
            if (!Volatile.Read(ref _resolved))
            {
                _field = message.Descriptor.FindFieldByName("namespace") is { FieldType: FieldType.String } f ? f : null;
                Volatile.Write(ref _resolved, true);
            }
            return _field?.Accessor.GetValue(message) as string ?? "";
        }
    }

    /// <summary>
    /// Temporal'ın hata türü adı (Go tipi, <c>*</c> kırpılmış: serviceerror.NotFound, context.Canceled) ve hatanın
    /// istemci kaynaklı olup olmadığı. <paramref name="deadlinePassed"/>: iptal istemcinin süresi dolduğu için mi
    /// (Temporal: DeadlineExceeded beklenmeyen hata sayılır).
    /// </summary>
    public static (string Type, bool Expected) ErrorTypeOf(Exception error, bool deadlinePassed)
    {
        if (error is not RpcException rpc)
        {
            return error switch
            {
                OperationCanceledException when deadlinePassed => ("context.DeadlineExceeded", false),
                OperationCanceledException => ("context.Canceled", true),
                _ => ("serviceerror.Unknown", false), // Grpc.AspNetCore bunu Unknown durumuyla döner
            };
        }
        var code = rpc.StatusCode;
        string type = code switch
        {
            StatusCode.AlreadyExists when HasDetail(rpc, "WorkflowExecutionAlreadyStartedFailure") => "serviceerror.WorkflowExecutionAlreadyStarted",
            StatusCode.Cancelled => "serviceerror.Canceled",
            _ => "serviceerror." + code,
        };
        bool expected = code is StatusCode.Cancelled or StatusCode.InvalidArgument or StatusCode.NotFound or StatusCode.AlreadyExists
            or StatusCode.PermissionDenied or StatusCode.FailedPrecondition or StatusCode.OutOfRange or StatusCode.Unauthenticated;
        return (type, expected);
    }

    private static bool HasDetail(RpcException rpc, string failureName)
    {
        var details = rpc.Trailers.GetValueBytes("grpc-status-details-bin");
        if (details is null)
        {
            return false;
        }
        try
        {
            return Seyir.Protocol.Rpc.Status.Parser.ParseFrom(details).Details.Any(d => d.TypeUrl.EndsWith(failureName, StringComparison.Ordinal));
        }
        catch (InvalidProtocolBufferException)
        {
            return false;
        }
    }
}
