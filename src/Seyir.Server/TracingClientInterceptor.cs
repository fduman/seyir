using System.Collections.Concurrent;
using System.Diagnostics;
using Grpc.Core;
using Grpc.Core.Interceptors;
using Seyir.Core;

namespace Seyir.Server;

/// <summary>
/// Düğümler arası isteklerin istemci span'ı (Temporal: otelgrpc client handler). Span yaprak olarak açılır ve W3C
/// <c>traceparent</c>/<c>tracestate</c> başlıklarıyla karşı düğüme taşınır: karşı düğümün sunucu span'ı bunun
/// altına bağlanır, iletilen istek tek trace'te görünür. Dinleyici yoksa çağrıya dokunulmaz.
/// </summary>
public sealed class TracingClientInterceptor : Interceptor
{
    public override AsyncUnaryCall<TResponse> AsyncUnaryCall<TRequest, TResponse>(TRequest request,
        ClientInterceptorContext<TRequest, TResponse> context, AsyncUnaryCallContinuation<TRequest, TResponse> continuation)
    {
        ArgumentNullException.ThrowIfNull(continuation);
        if (!SeyirTracing.Source.HasListeners())
        {
            return continuation(request, context);
        }
        var rpc = RpcName.Of(context.Method.FullName);
        var span = SeyirTracing.StartLeaf(rpc.SpanName, ActivityKind.Client);
        if (span is null)
        {
            // Örneklenmedi: bağlam yine de taşınsın, karşı düğüm yeni bir kök trace başlatıp örneklemeyi bozmasın.
            return Activity.Current is { IsStopped: false } current && current.Source == SeyirTracing.Source
                ? continuation(request, WithTraceHeaders(context, current))
                : continuation(request, context);
        }
        rpc.Tag(span);
        AsyncUnaryCall<TResponse> call;
        try
        {
            call = continuation(request, WithTraceHeaders(context, span));
        }
        catch (Exception ex)
        {
            SeyirTracing.Fail(span, ex, expected: false);
            span.Stop();
            throw;
        }
        return new AsyncUnaryCall<TResponse>(FinishAsync(call.ResponseAsync, span), call.ResponseHeadersAsync, call.GetStatus,
            call.GetTrailers, call.Dispose);
    }

    private static ClientInterceptorContext<TRequest, TResponse> WithTraceHeaders<TRequest, TResponse>(
        ClientInterceptorContext<TRequest, TResponse> context, Activity span)
        where TRequest : class
        where TResponse : class
    {
        var headers = new Metadata();
        if (context.Options.Headers is { } existing)
        {
            foreach (var entry in existing)
            {
                headers.Add(entry);
            }
        }
        headers.Add("traceparent", span.Id!);
        if (span.TraceStateString is { Length: > 0 } state)
        {
            headers.Add("tracestate", state);
        }
        return new ClientInterceptorContext<TRequest, TResponse>(context.Method, context.Host, context.Options.WithHeaders(headers));
    }

    /// <summary>OTel RPC semantik kuralları: istemci span'ı OK dışındaki her kodda hatalıdır.</summary>
    private static async Task<TResponse> FinishAsync<TResponse>(Task<TResponse> response, Activity span)
    {
        try
        {
            var result = await response.ConfigureAwait(false);
            span.SetTag("rpc.grpc.status_code", (int)StatusCode.OK);
            return result;
        }
        catch (RpcException ex)
        {
            span.SetTag("rpc.grpc.status_code", (int)ex.StatusCode);
            SeyirTracing.Fail(span, ex, expected: false);
            throw;
        }
        catch (Exception ex)
        {
            SeyirTracing.Fail(span, ex, expected: false);
            throw;
        }
        finally
        {
            span.Stop();
        }
    }
}

/// <summary>gRPC metot adından span adı ve OTel RPC öznitelikleri (rpc.system, rpc.service, rpc.method); metot başına bir kez.</summary>
internal sealed class RpcName
{
    private static readonly ConcurrentDictionary<string, RpcName> Names = new(StringComparer.Ordinal);

    private RpcName(string fullMethod)
    {
        SpanName = fullMethod.TrimStart('/');
        int slash = SpanName.LastIndexOf('/');
        Service = slash < 0 ? "" : SpanName[..slash];
        Method = SpanName[(slash + 1)..];
    }

    public string SpanName { get; }

    public string Service { get; }

    public string Method { get; }

    public static RpcName Of(string fullMethod) => Names.GetOrAdd(fullMethod, static m => new RpcName(m));

    public void Tag(Activity span)
    {
        span.SetTag("rpc.system", "grpc");
        span.SetTag("rpc.service", Service);
        span.SetTag("rpc.method", Method);
    }
}
