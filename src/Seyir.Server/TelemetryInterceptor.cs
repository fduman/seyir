using System.Collections.Concurrent;
using System.Diagnostics;
using Google.Protobuf;
using Google.Protobuf.Reflection;
using Grpc.Core;
using Grpc.Core.Interceptors;
using Seyir.Observability;

namespace Seyir.Server;

/// <summary>
/// Her RPC'yi <c>service_requests</c>, <c>service_latency</c> ve hata metriklerine yazar (Temporal: TelemetryInterceptor
/// ve RequestErrorHandler). <c>operation</c> RPC adı, <c>namespace</c> isteğin namespace alanı (yoksa boş).
/// İstemci kaynaklı durum kodları (Temporal: isExpectedErrorByStatusCode) <c>service_errors</c>'a sayılmaz. Başka
/// düğüme iletilen istek iki düğümde de sayılır (Temporal'da frontend ve history gibi).
/// </summary>
public sealed class TelemetryInterceptor(SeyirMetrics metrics) : Interceptor
{
    private static readonly ConcurrentDictionary<string, (string Service, string Operation)> Methods = new(StringComparer.Ordinal);
    private static readonly ConcurrentDictionary<Type, FieldDescriptor?> NamespaceFields = new();

    public override async Task<TResponse> UnaryServerHandler<TRequest, TResponse>(TRequest request, ServerCallContext context,
        UnaryServerMethod<TRequest, TResponse> continuation)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(continuation);
        long start = Stopwatch.GetTimestamp();
        var (service, operation) = Methods.GetOrAdd(context.Method, Describe);
        string ns = NamespaceOf(request);
        try
        {
            var response = await continuation(request, context).ConfigureAwait(false);
            metrics.RecordRequest(service, operation, ns, MeteredStores.Elapsed(start));
            return response;
        }
        catch (Exception ex)
        {
            var (type, expected) = ErrorTypeOf(ex);
            metrics.RecordRequest(service, operation, ns, MeteredStores.Elapsed(start), type, expected);
            throw;
        }
    }

    /// <summary>"/temporal.api.workflowservice.v1.WorkflowService/StartWorkflowExecution" → (frontend, StartWorkflowExecution).</summary>
    private static (string, string) Describe(string method)
    {
        int slash = method.LastIndexOf('/');
        string operation = slash >= 0 ? method[(slash + 1)..] : method;
        string service = method.Contains(".WorkflowService/", StringComparison.Ordinal) ? SeyirMetrics.Frontend : SeyirMetrics.History;
        return (service, operation);
    }

    private static string NamespaceOf<TRequest>(TRequest request)
    {
        if (request is not IMessage message)
        {
            return "";
        }
        var field = NamespaceFields.GetOrAdd(typeof(TRequest), _ => message.Descriptor.FindFieldByName("namespace") is { FieldType: FieldType.String } f ? f : null);
        return field?.Accessor.GetValue(message) as string ?? "";
    }

    /// <summary>Temporal'ın hata türü adı (serviceerror tipi) ve hatanın istemci kaynaklı olup olmadığı.</summary>
    internal static (string Type, bool Expected) ErrorTypeOf(Exception error)
    {
        if (error is not RpcException rpc)
        {
            return error is OperationCanceledException ? ("Canceled", true) : ("Internal", false);
        }
        var code = rpc.StatusCode;
        string type = code switch
        {
            StatusCode.AlreadyExists when HasDetail(rpc, "WorkflowExecutionAlreadyStartedFailure") => "WorkflowExecutionAlreadyStarted",
            StatusCode.Cancelled => "Canceled",
            _ => code.ToString(),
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
