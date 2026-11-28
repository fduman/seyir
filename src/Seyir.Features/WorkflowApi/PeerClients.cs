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
public sealed class PeerClients(SeyirNode node) : IDisposable
{
    /// <summary>İletilmiş isteği işaretleyen başlık; değeri ileten düğümün adıdır. İletilmiş istek bir daha iletilmez.</summary>
    public const string ForwardedHeader = "seyir-forwarded-by";

    private readonly ConcurrentDictionary<string, Lazy<Peer>> _peers = new(StringComparer.Ordinal);
    private volatile bool _disposed;

    /// <summary>Bir düğüme açık kanal ve onun üstündeki istemci (istemciler kanal başına bir kez kurulur).</summary>
    private sealed record Peer(GrpcChannel Channel, WorkflowService.WorkflowServiceClient Workflow);

    public static bool IsForwarded(ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(context);
        return context.RequestHeaders.Get(ForwardedHeader) is not null;
    }

    public GrpcChannel ChannelTo(string address) => PeerOf(address).Channel;

    private Peer PeerOf(string address)
    {
        ArgumentException.ThrowIfNullOrEmpty(address);
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (_peers.TryGetValue(address, out var existing))
        {
            return existing.Value;
        }
        // Yeni bir adres: üyelikten çıkmış düğümlerin kanallarını kapat (adresler değiştikçe kanallar birikmesin).
        Retain(node.LiveAddresses);
        // Lazy: GetOrAdd yarışında fazladan kanal açılıp sızmasın.
        return _peers.GetOrAdd(address, static a => new Lazy<Peer>(() => Open(a))).Value;
    }

    private static Peer Open(string address)
    {
        var channel = GrpcChannel.ForAddress($"http://{address}", new GrpcChannelOptions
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
        });
        return new Peer(channel, new WorkflowService.WorkflowServiceClient(channel));
    }

    /// <summary>Artık üye olmayan düğümlerin kanallarını kapatır.</summary>
    private void Retain(IReadOnlySet<string> liveAddresses)
    {
        ArgumentNullException.ThrowIfNull(liveAddresses);
        foreach (var (address, peer) in _peers)
        {
            if (!liveAddresses.Contains(address) && _peers.TryRemove(address, out _) && peer.IsValueCreated)
            {
                peer.Value.Channel.Dispose();
            }
        }
    }

    /// <summary>
    /// İsteği <paramref name="address"/>'teki düğüme iletir: süre sınırı, iptal ve istemcinin uygulama başlıkları korunur.
    /// Karşı düğümün hatası durum kodu, mesajı ve ayrıntı trailer'larıyla (ör. WorkflowExecutionAlreadyStarted)
    /// istemciye olduğu gibi döner; bağlantı kurulamazsa Unavailable (istemci yeniden dener).
    /// </summary>
    public async Task<TResponse> ForwardAsync<TResponse>(string address, ServerCallContext context,
        Func<WorkflowService.WorkflowServiceClient, CallOptions, AsyncUnaryCall<TResponse>> call)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(call);
        var headers = new Metadata { { ForwardedHeader, node.Options.NodeId } };
        foreach (var entry in context.RequestHeaders)
        {
            if (IsApplicationHeader(entry.Key))
            {
                headers.Add(entry);
            }
        }
        var callOptions = new CallOptions(headers, context.Deadline == DateTime.MaxValue ? null : context.Deadline, context.CancellationToken);
        try
        {
            return await call(PeerOf(address).Workflow, callOptions);
        }
        catch (RpcException ex)
        {
            var trailers = new Metadata();
            foreach (var entry in ex.Trailers)
            {
                // Yalnızca uygulamanın trailer'ları (ör. grpc-status-details-bin); HTTP/gRPC başlıkları yeniden yazılır.
                if (entry.IsBinary || IsApplicationHeader(entry.Key))
                {
                    trailers.Add(entry);
                }
            }
            throw new RpcException(ex.Status, trailers);
        }
        catch (Exception ex) when (ex is not OperationCanceledException && ex is not OutOfMemoryException)
        {
            // Bozuk adres, kapanış sırasında kanal: istemciye "yeniden dene".
            throw new RpcException(new Status(StatusCode.Unavailable, "Owner node is not reachable; retry."));
        }
    }

    /// <summary>
    /// Uygulamaya ait başlık mı: gRPC/HTTP'nin kendi başlıkları ve izleme başlıkları (bu düğümün çağrısı yeni bir
    /// span açar) kopyalanmaz.
    /// </summary>
    private static bool IsApplicationHeader(string key) =>
        !key.StartsWith(':')
        && !key.StartsWith("grpc-", StringComparison.Ordinal)
        && key is not ("content-type" or "content-length" or "te" or "user-agent" or "host" or "accept-encoding"
            or "date" or "server" or "traceparent" or "tracestate" or "baggage" or ForwardedHeader);

    public void Dispose()
    {
        _disposed = true;
        foreach (var peer in _peers.Values)
        {
            if (peer.IsValueCreated)
            {
                peer.Value.Channel.Dispose();
            }
        }
        _peers.Clear();
    }
}
