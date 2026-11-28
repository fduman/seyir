using System.Collections.Concurrent;
using Grpc.Core;
using Grpc.Net.Client;
using Seyir.Core.Lanes;
using Seyir.Core.Ports;
using Seyir.Features.Node;
using Seyir.Protocol.Node;
using Seyir.Protocol.Persistence;
using Temporalio.Api.WorkflowService.V1;

namespace Seyir.Features.WorkflowApi;

/// <summary>
/// Diğer düğümlere açık gRPC kanalları (Grpc.Net.Client). Kanal adres başına bir kez kurulur ve paylaşılır: HTTP/2
/// bağlantıları havuzda kalır, her istek yeni bağlantı açmaz. Aynı kanal hem SDK isteklerinin iletilmesini
/// (<see cref="ForwardAsync{TResponse}"/>) hem iç servisi (<see cref="IPeerNodes"/>) taşır. Düğümler arası iletişim
/// düz metin HTTP/2'dir (TLS Faz 2 sonunda gelir).
/// </summary>
/// <param name="nodeId">Bu düğümün adı (iletilen isteklere işaret olarak eklenir).</param>
/// <param name="liveAddresses">Canlı üyelerin adresleri; artık üye olmayanların kanalları kapatılır.</param>
public sealed class PeerClients(string nodeId, Func<IReadOnlySet<string>> liveAddresses) : IPeerNodes, IDisposable
{
    /// <summary>
    /// Lane'e teslim süre sınırı. Senkron eşleşmede teslim içinden başlatma çağrılır; bu yüzden
    /// <see cref="StartTimeout"/>'tan (iki denemesiyle) belirgin uzundur.
    /// </summary>
    private static readonly TimeSpan OfferTimeout = TimeSpan.FromSeconds(30);

    /// <summary>Başlatma süre sınırı: erişilemeyen bir sahip poll'u uzun süre tutmasın.</summary>
    private static readonly TimeSpan StartTimeout = TimeSpan.FromSeconds(10);

    /// <summary>İletilen poll'un bölümü (seçimi ilk düğüm yapar, alıcı yeniden seçmez).</summary>
    public const string PartitionHeader = "seyir-partition";

    /// <summary>İletilmiş isteği işaretleyen başlık; değeri ileten düğümün adıdır. İletilmiş istek bir daha iletilmez.</summary>
    public const string ForwardedHeader = "seyir-forwarded-by";

    private readonly ConcurrentDictionary<string, Lazy<Peer>> _peers = new(StringComparer.Ordinal);
    private volatile bool _disposed;

    /// <summary>Bir düğüme açık kanal ve onun üstündeki istemci (istemciler kanal başına bir kez kurulur).</summary>
    private sealed record Peer(GrpcChannel Channel, WorkflowService.WorkflowServiceClient Workflow, NodeService.NodeServiceClient Node);

    /// <summary>
    /// İletilmiş isteğin bölümü; iletilmemişse ya da başlık yoksa/geçersizse null. Not: iç işaret başlıkları
    /// (iletildi, bölüm) şimdilik kimlik doğrulamasız; düğümler arası TLS ile birlikte yalnızca küme düğümlerinden
    /// kabul edilecek.
    /// </summary>
    public static int? ForwardedPartition(ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(context);
        return IsForwarded(context)
            && int.TryParse(context.RequestHeaders.GetValue(PartitionHeader), System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out int p)
            && LanePartitions.IsValidPartition(p)
            ? p
            : null;
    }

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
        Retain(liveAddresses());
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
        return new Peer(channel, new WorkflowService.WorkflowServiceClient(channel), new NodeService.NodeServiceClient(channel));
    }

    /// <summary>Artık üye olmayan düğümlerin kanallarını kapatır.</summary>
    private void Retain(IReadOnlySet<string> live)
    {
        ArgumentNullException.ThrowIfNull(live);
        foreach (var (address, peer) in _peers)
        {
            if (!live.Contains(address) && _peers.TryRemove(address, out _) && peer.IsValueCreated)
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
        Func<WorkflowService.WorkflowServiceClient, CallOptions, AsyncUnaryCall<TResponse>> call, int? partition = null)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(call);
        var headers = new Metadata { { ForwardedHeader, nodeId } };
        if (partition is { } p)
        {
            headers.Add(PartitionHeader, p.ToString(System.Globalization.CultureInfo.InvariantCulture));
        }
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

    public async ValueTask OfferAsync(string address, LaneKey lane, DispatchRecord record, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(record);
        try
        {
            await PeerOf(address).Node.OfferTaskAsync(new OfferTaskRequest { Record = record, Partition = LanePartitions.PartitionOf(lane) },
                InternalCall(OfferTimeout, ct));
        }
        catch (Exception ex) when (IsUnreachable(ex, ct))
        {
            throw new LaneUnavailableException($"The owner of task queue {record.TaskQueue} is not reachable.", ex);
        }
    }

    public async ValueTask<StartedTask?> StartAsync(string address, DispatchRecord record, PollRequest poll, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(record);
        ArgumentNullException.ThrowIfNull(poll);
        var flow = FlowTaskStarter.FlowOf(record);
        StartTaskResponse response;
        try
        {
            // Poller'ın iptali geçilmez (yalnızca süre sınırı): sahipte başlamış iş yarıda bırakılmasın. Yanıt
            // gelmeden poller gitmişse iş, yerel yoldaki gibi zaman aşımıyla yeniden denenir.
            response = await PeerOf(address).Node.StartTaskAsync(
                new StartTaskRequest { Record = record, Identity = poll.Identity, RequestId = poll.RequestId }, InternalCall(StartTimeout, CancellationToken.None));
        }
        catch (Exception ex) when (IsUnreachable(ex, CancellationToken.None))
        {
            throw new TaskStartUnavailableException(flow, ex);
        }
        return response.StartedCase switch
        {
            StartTaskResponse.StartedOneofCase.Turn => new Core.Lanes.StartedTurn(flow, response.Turn.WorkflowType,
                response.Turn.ScheduledEventId, response.Turn.StartedEventId, response.Turn.Attempt, response.Turn.PreviousStartedEventId,
                response.Turn.ScheduledTime.ToDateTimeOffset(), response.Turn.StartedTime.ToDateTimeOffset(), response.Turn.History),
            StartTaskResponse.StartedOneofCase.Step => new Core.Lanes.StartedStep(flow, response.Step.WorkflowType,
                response.Step.Step, response.Step.StartedTime.ToDateTimeOffset()),
            _ => null,
        };
    }

    /// <summary>İç çağrı seçenekleri: süre sınırı, iptal ve iletildi işareti (karşı taraf yeniden iletmez).</summary>
    private CallOptions InternalCall(TimeSpan timeout, CancellationToken ct) =>
        new(_internalHeaders, DateTime.UtcNow + timeout, ct);

    /// <summary>İç çağrıların ortak başlıkları (yalnızca okunur; her çağrıda yeniden ayrılmaz).</summary>
    private readonly Metadata _internalHeaders = new() { { ForwardedHeader, nodeId } };

    /// <summary>
    /// Geçici mi: karşı düğüme ulaşılamadı, karşı düğüm şu an yapamıyor (sahip değil, cell devralınıyor, aşırı yük)
    /// ya da iç servisi henüz tanımıyor (karışık sürümlü küme). Yalnızca isteğin kendisinden kaynaklanan hatalar
    /// (InvalidArgument, Internal, Unknown...) kalıcıdır ve olduğu gibi yükselir (park kararına girer).
    /// </summary>
    private static bool IsUnreachable(Exception ex, CancellationToken ct) => ex switch
    {
        RpcException rpc => rpc.StatusCode is StatusCode.Unavailable or StatusCode.DeadlineExceeded or StatusCode.Unimplemented
                or StatusCode.ResourceExhausted or StatusCode.Aborted
            || (rpc.StatusCode == StatusCode.Cancelled && !ct.IsCancellationRequested),
        OperationCanceledException => !ct.IsCancellationRequested,
        ObjectDisposedException or HttpRequestException => true,
        _ => false,
    };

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
