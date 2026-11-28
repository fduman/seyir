using System.Collections.Concurrent;
using Grpc.Core;
using Grpc.Net.Client;
using Seyir.Features.Node;
using Temporalio.Api.WorkflowService.V1;

namespace Seyir.Features.WorkflowApi;

/// <summary>
/// Diğer düğümlere açık gRPC kanalları (Grpc.Net.Client). Kanal adres başına bir kez kurulur ve paylaşılır: HTTP/2
/// bağlantıları havuzda kalır, her istek yeni bağlantı açmaz. Düğümler arası iletişim düz metin HTTP/2'dir (TLS Faz 2
/// sonunda gelir).
/// </summary>
public sealed class PeerClients(SeyirNodeOptions options) : IDisposable
{
    /// <summary>İletilmiş isteği işaretleyen başlık; değeri ileten düğümün adıdır. İletilmiş istek bir daha iletilmez.</summary>
    public const string ForwardedHeader = "seyir-forwarded-by";

    private readonly ConcurrentDictionary<string, GrpcChannel> _channels = new(StringComparer.Ordinal);

    public static bool IsForwarded(ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(context);
        return context.RequestHeaders.Get(ForwardedHeader) is not null;
    }

    public GrpcChannel ChannelTo(string address)
    {
        ArgumentException.ThrowIfNullOrEmpty(address);
        return _channels.GetOrAdd(address, static a => GrpcChannel.ForAddress($"http://{a}", new GrpcChannelOptions
        {
            HttpHandler = new SocketsHttpHandler
            {
                // Long poll'lar ve eşzamanlı istekler tek bağlantının akış sınırına takılmasın.
                EnableMultipleHttp2Connections = true,
                PooledConnectionIdleTimeout = TimeSpan.FromMinutes(5),
                KeepAlivePingDelay = TimeSpan.FromSeconds(30),
                KeepAlivePingTimeout = TimeSpan.FromSeconds(10),
                ConnectTimeout = TimeSpan.FromSeconds(5),
            },
            // Payload sınırı 2 MB, bir olay en çok iki payload taşır; tam history yanıtları daha büyük olabilir.
            MaxReceiveMessageSize = 64 * 1024 * 1024,
            MaxSendMessageSize = 64 * 1024 * 1024,
        }));
    }

    /// <summary>
    /// İsteği <paramref name="address"/>'teki düğüme iletir: süre sınırı, iptal ve istemcinin başlıkları korunur.
    /// Karşı düğümün hatası durum kodu, mesajı ve ayrıntı trailer'larıyla (ör. WorkflowExecutionAlreadyStarted)
    /// istemciye olduğu gibi döner.
    /// </summary>
    public async Task<TResponse> ForwardAsync<TResponse>(string address, ServerCallContext context,
        Func<WorkflowService.WorkflowServiceClient, CallOptions, AsyncUnaryCall<TResponse>> call)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(call);
        var headers = new Metadata { { ForwardedHeader, options.NodeId } };
        foreach (var entry in context.RequestHeaders)
        {
            if (!IsTransportHeader(entry.Key))
            {
                headers.Add(entry);
            }
        }
        var callOptions = new CallOptions(headers, context.Deadline == DateTime.MaxValue ? null : context.Deadline, context.CancellationToken);
        try
        {
            return await call(new WorkflowService.WorkflowServiceClient(ChannelTo(address)), callOptions);
        }
        catch (RpcException ex)
        {
            var trailers = new Metadata();
            foreach (var entry in ex.Trailers)
            {
                if (!IsTransportHeader(entry.Key))
                {
                    trailers.Add(entry);
                }
            }
            throw new RpcException(ex.Status, trailers);
        }
    }

    /// <summary>gRPC/HTTP'nin kendi başlıkları: yeniden yazılırlar, kopyalanmaz.</summary>
    private static bool IsTransportHeader(string key) =>
        key.StartsWith("grpc-", StringComparison.Ordinal) && !key.EndsWith("-bin", StringComparison.Ordinal)
        || key is "content-type" or "te" or "user-agent" or "host" or ForwardedHeader
        || key.StartsWith(':');

    public void Dispose()
    {
        foreach (var channel in _channels.Values)
        {
            channel.Dispose();
        }
        _channels.Clear();
    }
}
