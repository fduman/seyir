using System.Collections.Concurrent;
using System.Diagnostics;
using Google.Protobuf;
using Google.Protobuf.Reflection;
using Grpc.Core;
using Grpc.Core.Interceptors;
using Seyir.Core;
using Seyir.Features.WorkflowApi;
using Seyir.Observability;
using Seyir.Protocol.Wire;
using Temporalio.Api.Common.V1;
using Temporalio.Api.WorkflowService.V1;

namespace Seyir.Server;

/// <summary>
/// Her RPC'yi <c>service_requests</c>, <c>service_latency</c> ve hata metriklerine yazar (Temporal: TelemetryInterceptor
/// ve RequestErrorHandler). <c>operation</c> RPC adı; long poll'lu history okuması Temporal gibi
/// <c>PollWorkflowExecutionHistory</c>; OperatorService ve AdminService RPC'leri Temporal gibi <c>Operator</c>/<c>Admin</c>
/// önekli. <c>namespace</c> isteğin namespace alanı (boşsa uç noktalar gibi "default"); kayıtlı değilse, alanı yoksa ya da
/// sınır aşıldıysa <c>_unknown_</c>. İstemci kaynaklı durum kodları (Temporal: isExpectedErrorByStatusCode) <c>service_errors</c>'a
/// sayılmaz. İç porttan gelen istekler (başka düğümün ilettiği WorkflowService çağrıları ve düğüm servisi)
/// <c>service_name=history</c>: Temporal'da frontend'in history'ye yaptığı çağrı gibi, istek bir kez frontend sayılır.
/// Bir trace dinleyicisi bağlıysa her RPC bir sunucu span'ı açar (<see cref="StartSpan{TRequest}"/>).
/// </summary>
public sealed class TelemetryInterceptor(SeyirMetrics metrics, PeerClients peers, ILogger<TelemetryInterceptor> log) : Interceptor
{
    private static readonly ConcurrentDictionary<string, string> Operations = new(StringComparer.Ordinal);

    public override async Task<TResponse> UnaryServerHandler<TRequest, TResponse>(TRequest request, ServerCallContext context,
        UnaryServerMethod<TRequest, TResponse> continuation)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(continuation);
        long start = Stopwatch.GetTimestamp();
        string service = peers.IsInternal(context) ? SeyirMetrics.History : SeyirMetrics.Frontend;
        string operation = request is GetWorkflowExecutionHistoryRequest { WaitNewEvent: true }
            ? "PollWorkflowExecutionHistory"
            : Operations.GetOrAdd(context.Method, OperationOf);
        // Boş namespace uç noktalardaki gibi "default"; ama kimlikle adreslenen namespace isteği (namespace_id) adını taşımaz.
        string? name = NamespaceField<TRequest>.Read(request) is { } field
            ? field.Length > 0 ? field : NamespaceField<TRequest>.HasId(request) ? null : RealmNames.Default
            : null;
        string ns = name is null ? SeyirMetrics.Unknown : metrics.BoundNamespace(name);
        // Bu düğüm listeyi henüz tazelemediyse (yeni kaydedilmiş namespace) istek çözülünce yeniden bakılır; sayaç o zaman yazılır.
        bool recheck = name is not null && ns == SeyirMetrics.Unknown;
        if (!recheck)
        {
            metrics.RecordRequestStarted(service, operation, ns);
        }
        using var span = SeyirTracing.Source.HasListeners() ? StartSpan(context, request) : null;
        try
        {
            var response = await continuation(request, context).ConfigureAwait(false);
            ns = Recheck(service, operation, name, ns, recheck);
            recheck = false; // sonraki bir istisnada sayaç ikinci kez yazılmasın
            metrics.RecordRequestFinished(service, operation, ns, MeteredStores.Elapsed(start));
            if (span is { IsAllDataRequested: true })
            {
                WorkflowTags<TResponse>.Annotate(span, response);
                span.SetTag("rpc.grpc.status_code", (int)StatusCode.OK);
            }
            return response;
        }
        catch (Exception error)
        {
            // Veritabanına geçici olarak ulaşılamıyor (bağlantı koptu, ağ bölündü, zaman aşımı): Temporal gibi Unavailable,
            // istemci ve ileten düğüm yeniden dener. Yoksa Grpc.AspNetCore Unknown dönerdi ("Exception was thrown by handler").
            var ex = TransientStoreError(error) is { } store ? Unavailable(store, context) : error;
            bool deadlinePassed = context.Deadline <= DateTime.UtcNow;
            var (type, expected) = ErrorTypeOf(ex, deadlinePassed);
            ns = Recheck(service, operation, name, ns, recheck);
            metrics.RecordRequestFinished(service, operation, ns, MeteredStores.Elapsed(start), type, expected);
            if (span is { IsAllDataRequested: true })
            {
                var code = StatusCodeOf(ex, deadlinePassed);
                span.SetTag("rpc.grpc.status_code", (int)code);
                SeyirTracing.Fail(span, ex, !IsServerError(code));
            }
            if (ReferenceEquals(ex, error))
            {
                throw;
            }
            throw ex;
        }
    }

    /// <summary>İstisna ya da iç istisnalarından biri geçici bir veritabanı hatası mı (<see cref="System.Data.Common.DbException.IsTransient"/>).</summary>
    public static System.Data.Common.DbException? TransientStoreError(Exception error)
    {
        for (var e = error; e is not null; e = e.InnerException)
        {
            if (e is RpcException)
            {
                return null; // durumu zaten seçilmiş
            }
            if (e is System.Data.Common.DbException { IsTransient: true } db)
            {
                return db;
            }
        }
        return null;
    }

    private RpcException Unavailable(System.Data.Common.DbException store, ServerCallContext context)
    {
        StoreLog.Unavailable(log, context.Method, store.Message);
        return new RpcException(new Status(StatusCode.Unavailable, "Persistence is temporarily unavailable; retry.", store));
    }

    /// <summary>
    /// RPC'nin sunucu span'ı (Temporal: otelgrpc server handler; ad <c>paket.Servis/Metot</c>). Ebeveyn, istekle gelen
    /// W3C <c>traceparent</c>'tır (iletilmiş istekte ileten düğümün istemci span'ı); yoksa span kök olur. ASP.NET
    /// Core'un kendi istek activity'si (dışa aktarılmaz) ebeveyn yapılmaz: trace'te var olmayan bir span'a bağlanırdı.
    /// </summary>
    private static Activity? StartSpan<TRequest>(ServerCallContext context, TRequest request)
    {
        var rpc = RpcName.Of(context.Method);
        _ = ActivityContext.TryParse(context.RequestHeaders.GetValue("traceparent"), context.RequestHeaders.GetValue("tracestate"),
            isRemote: true, out var parent);
        if (Activity.Current is not null)
        {
            Activity.Current = null; // yalnızca bu async metodun bağlamında
        }
        var span = SeyirTracing.Source.StartActivity(rpc.SpanName, ActivityKind.Server, parent);
        if (span is { IsAllDataRequested: true }) // yalnızca bağlam taşıyan (örneklenmemiş) span'a etiket yazılmaz
        {
            rpc.Tag(span);
            WorkflowTags<TRequest>.Annotate(span, request);
        }
        return span;
    }

    private string Recheck(string service, string operation, string? name, string ns, bool recheck)
    {
        if (!recheck)
        {
            return ns;
        }
        ns = metrics.BoundNamespace(name!);
        metrics.RecordRequestStarted(service, operation, ns);
        return ns;
    }

    /// <summary>Metodun operation adı: Temporal gibi OperatorService ve AdminService RPC'leri önekli.</summary>
    private static string OperationOf(string method)
    {
        string name = method[(method.LastIndexOf('/') + 1)..];
        return method.Contains(".OperatorService/", StringComparison.Ordinal) ? "Operator" + name
            : method.Contains(".AdminService/", StringComparison.Ordinal) ? "Admin" + name
            : name;
    }

    private static StatusCode StatusCodeOf(Exception error, bool deadlinePassed) => error switch
    {
        RpcException rpc => rpc.StatusCode,
        OperationCanceledException => deadlinePassed ? StatusCode.DeadlineExceeded : StatusCode.Cancelled,
        _ => StatusCode.Unknown,
    };

    /// <summary>OTel RPC semantik kuralları: sunucu span'ı yalnızca sunucu kaynaklı kodlarda hatalıdır.</summary>
    private static bool IsServerError(StatusCode code) => code is StatusCode.Unknown or StatusCode.DeadlineExceeded
        or StatusCode.Unimplemented or StatusCode.Internal or StatusCode.Unavailable or StatusCode.DataLoss;

    /// <summary>
    /// Span'a workflow ve run kimliği (Temporal: temporalWorkflowID, temporalRunID; SDK'ların kullandığı adlar). Mesajın
    /// workflow_execution/execution alanından, workflow_id/run_id alanlarından ya da görev jetonundan; tip başına
    /// alanlar bir kez bulunur.
    /// </summary>
    private static class WorkflowTags<TMessage>
    {
        private static FieldDescriptor? _execution;
        private static FieldDescriptor? _workflowId;
        private static FieldDescriptor? _runId;
        private static FieldDescriptor? _taskToken;
        private static bool _resolved;

        public static void Annotate(Activity span, TMessage value)
        {
            if (value is not IMessage message)
            {
                return;
            }
            if (!Volatile.Read(ref _resolved))
            {
                var fields = message.Descriptor;
                var executionField = Field(fields, "workflow_execution", FieldType.Message) ?? Field(fields, "execution", FieldType.Message);
                _execution = executionField?.MessageType.FullName == WorkflowExecution.Descriptor.FullName ? executionField : null;
                _workflowId = Field(fields, "workflow_id", FieldType.String);
                _runId = Field(fields, "run_id", FieldType.String);
                _taskToken = Field(fields, "task_token", FieldType.Bytes);
                Volatile.Write(ref _resolved, true);
            }
            string? workflowId = _workflowId?.Accessor.GetValue(message) as string;
            string? runId = _runId?.Accessor.GetValue(message) as string;
            if (_execution?.Accessor.GetValue(message) is WorkflowExecution execution)
            {
                workflowId = execution.WorkflowId is { Length: > 0 } w ? w : workflowId;
                runId = execution.RunId is { Length: > 0 } r ? r : runId;
            }
            if (string.IsNullOrEmpty(workflowId) && _taskToken?.Accessor.GetValue(message) is ByteString { IsEmpty: false } bytes)
            {
                try
                {
                    var token = TaskToken.Parser.ParseFrom(bytes);
                    (workflowId, runId) = (token.FlowId, token.RunId);
                }
                catch (InvalidProtocolBufferException)
                {
                    // geçersiz jeton: işleyici InvalidArgument döner
                }
            }
            if (!string.IsNullOrEmpty(workflowId))
            {
                span.SetTag(SeyirTracing.WorkflowIdKey, workflowId);
            }
            if (!string.IsNullOrEmpty(runId))
            {
                span.SetTag(SeyirTracing.RunIdKey, runId);
            }
        }

        private static FieldDescriptor? Field(MessageDescriptor message, string name, FieldType type) =>
            message.FindFieldByName(name) is { IsRepeated: false } f && f.FieldType == type ? f : null;
    }

    /// <summary>İsteğin "namespace" alanı; tip başına bir kez bulunur (kapanış ya da delegate allocation'ı yok).</summary>
    private static class NamespaceField<TRequest>
    {
        private static FieldDescriptor? _field;
        private static FieldDescriptor? _id;
        private static bool _resolved;

        /// <summary>Mesajın dolu bir namespace_id alanı var mı (DescribeNamespace, DeleteNamespace kimlikle).</summary>
        public static bool HasId(TRequest request) =>
            request is IMessage message && _id?.Accessor.GetValue(message) is string { Length: > 0 };

        /// <summary>Namespace alanının değeri; mesajın namespace alanı yoksa null.</summary>
        public static string? Read(TRequest request)
        {
            if (request is not IMessage message)
            {
                return null;
            }
            if (!Volatile.Read(ref _resolved))
            {
                _field = message.Descriptor.FindFieldByName("namespace") is { FieldType: FieldType.String } f ? f : null;
                _id = message.Descriptor.FindFieldByName("id") is { FieldType: FieldType.String } i ? i
                    : message.Descriptor.FindFieldByName("namespace_id") is { FieldType: FieldType.String } nid ? nid : null;
                Volatile.Write(ref _resolved, true);
            }
            return _field is null ? null : _field.Accessor.GetValue(message) as string ?? "";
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
            StatusCode.AlreadyExists when HasDetail(rpc, "NamespaceAlreadyExistsFailure") => "serviceerror.NamespaceAlreadyExists",
            StatusCode.NotFound when HasDetail(rpc, "NamespaceNotFoundFailure") => "serviceerror.NamespaceNotFound",
            StatusCode.FailedPrecondition when HasDetail(rpc, "NamespaceInvalidStateFailure") => "serviceerror.NamespaceInvalidState",
            StatusCode.Cancelled => "serviceerror.Canceled",
            _ => "serviceerror." + code,
        };
        // Temporal: ResourceExhausted da beklenen hatadır (yalnızca service_errors_resource_exhausted'e sayılır).
        bool expected = code is StatusCode.Cancelled or StatusCode.InvalidArgument or StatusCode.NotFound or StatusCode.AlreadyExists
            or StatusCode.PermissionDenied or StatusCode.FailedPrecondition or StatusCode.OutOfRange or StatusCode.Unauthenticated
            or StatusCode.ResourceExhausted;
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
            return Protocol.Rpc.Status.Parser.ParseFrom(details).Details.Any(d => d.TypeUrl.EndsWith(failureName, StringComparison.Ordinal));
        }
        catch (InvalidProtocolBufferException)
        {
            return false;
        }
    }
}

internal static partial class StoreLog
{
    [LoggerMessage(EventId = 1903, Level = LogLevel.Warning, Message = "{Method} failed: the database is temporarily unreachable ({Reason}); answered Unavailable.")]
    public static partial void Unavailable(ILogger logger, string method, string reason);
}
