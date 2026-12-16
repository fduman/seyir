using System.Collections.Concurrent;
using System.Diagnostics;
using Grpc.Core;
using Grpc.Core.Interceptors;
using Grpc.Net.Client;
using Seyir.Core.Flows;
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
/// düz metin HTTP/2'dir (TLS henüz yok).
/// Düğümler birbirine yalnızca iç porttan bağlanır (üyelikteki adres iç porttur). İç servis ve iç işaret başlıkları
/// (iletildi, bölüm) yalnızca o porttan gelen isteklerde geçerlidir: SDK portu dışarıya açık olsa bile iç port
/// güvenlik duvarıyla küme ağına kapatılabilir (Temporal'daki ayrı history/matching portları gibi).
/// </summary>
/// <param name="nodeId">Bu düğümün adı (iletilen isteklere işaret olarak eklenir).</param>
/// <param name="internalPort">Düğümler arası trafiğin dinlendiği port.</param>
/// <param name="liveAddresses">Canlı üyelerin adresleri; artık üye olmayanların kanalları kapatılır.</param>
/// <param name="interceptor">
/// Giden çağrıları saran interceptor (tracing: istemci span'ı ve trace başlıkları). Verilirse HttpClient'ın kendi trace
/// başlığı yazımı kapatılır: başlığı interceptor yazar, iki ayrı ebeveyn gitmez.
/// </param>
public sealed class PeerClients(string nodeId, int internalPort, Func<IReadOnlySet<string>> liveAddresses,
    Interceptor? interceptor = null) : IPeerNodes, IDisposable
{
    /// <summary>
    /// Lane'e teslim süre sınırı. Senkron eşleşmede teslim içinden başlatma çağrılır; bu yüzden
    /// <see cref="StartTimeout"/>'tan (iki denemesiyle) belirgin uzundur.
    /// </summary>
    private static readonly TimeSpan OfferTimeout = TimeSpan.FromSeconds(30);

    /// <summary>Başlatma süre sınırı: erişilemeyen bir sahip poll'u uzun süre tutmasın.</summary>
    private static readonly TimeSpan StartTimeout = TimeSpan.FromSeconds(10);

    /// <summary>Relay teslimi süre sınırı: erişilemeyen bir sahip relay kuyruğunu uzun süre tutmasın.</summary>
    private static readonly TimeSpan DeliverTimeout = TimeSpan.FromSeconds(10);

    /// <summary>Başlatma yanıtının poll yanıtına dönüşüp istemciye ulaşması için bırakılan pay.</summary>
    private static readonly TimeSpan StartSafetyMargin = TimeSpan.FromSeconds(2);

    /// <summary>İletilen poll'un bölümü (seçimi ilk düğüm yapar, alıcı yeniden seçmez).</summary>
    public const string PartitionHeader = "seyir-partition";

    /// <summary>İletilmiş isteği işaretleyen başlık; değeri ileten düğümün adıdır. İletilmiş istek bir daha iletilmez.</summary>
    public const string ForwardedHeader = "seyir-forwarded-by";

    private readonly ConcurrentDictionary<string, Lazy<Peer>> _peers = new(StringComparer.Ordinal);
    private volatile bool _disposed;

    /// <summary>Bir düğüme açık kanal ve onun üstündeki istemci (istemciler kanal başına bir kez kurulur).</summary>
    private sealed record Peer(GrpcChannel Channel, WorkflowService.WorkflowServiceClient Workflow, NodeService.NodeServiceClient Node);

    /// <summary>
    /// İstek iç porttan mı geldi (bağlantının gerçek yerel portuna bakılır; istemcinin yazdığı Host/authority'ye
    /// değil). Not: iç port şimdilik kimlik doğrulamasız; düğümler arası mTLS ile yalnızca küme düğümleri kabul
    /// edilecek.
    /// </summary>
    public bool IsInternal(ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(context);
        return context.GetHttpContext().Connection.LocalPort == internalPort;
    }

    /// <summary>İletilmiş isteğin bölümü; iletilmemişse ya da başlık yoksa/geçersizse null.</summary>
    public int? ForwardedPartition(ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(context);
        return IsForwarded(context)
            && int.TryParse(context.RequestHeaders.GetValue(PartitionHeader), System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out int p)
            && LanePartitions.IsValidPartition(p)
            ? p
            : null;
    }

    /// <summary>Başka bir düğümün ilettiği istek mi: iç porttan geldi ve iletildi işaretini taşıyor.</summary>
    public bool IsForwarded(ServerCallContext context) =>
        IsInternal(context) && context.RequestHeaders.Get(ForwardedHeader) is not null;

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
        return _peers.GetOrAdd(address, static (a, self) => new Lazy<Peer>(() => self.Open(a)), this).Value;
    }

    private Peer Open(string address)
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
                ActivityHeadersPropagator = interceptor is null ? DistributedContextPropagator.Current : null,
            },
            // Payload sınırı 2 MB, bir olay en çok iki payload taşır; tam history yanıtları daha büyük olabilir.
            MaxReceiveMessageSize = 64 * 1024 * 1024,
            MaxSendMessageSize = 64 * 1024 * 1024,
        });
        var invoker = interceptor is null ? channel.CreateCallInvoker() : channel.Intercept(interceptor);
        return new Peer(channel, new WorkflowService.WorkflowServiceClient(invoker), new NodeService.NodeServiceClient(invoker));
    }

    /// <summary>
    /// Artık üye olmayan düğümlerin kanallarını havuzdan çıkarır. Kanal hemen kapatılmaz: üstünde uçuştaki çağrılar
    /// (en uzunu long poll, ≈70 sn) <see cref="StatusCode.Cancelled"/> ile kesilip istemciye hata olarak dönmesin.
    /// </summary>
    private void Retain(IReadOnlySet<string> live)
    {
        ArgumentNullException.ThrowIfNull(live);
        foreach (var entry in _peers)
        {
            // Değeriyle birlikte silinir: yarışta aynı adrese yeni eklenen kanal silinip sızmasın.
            if (!live.Contains(entry.Key) && _peers.TryRemove(entry) && entry.Value.IsValueCreated)
            {
                var channel = entry.Value.Value.Channel;
                _ = Task.Delay(RetiredChannelGrace).ContinueWith(_ => channel.Dispose(), TaskScheduler.Default);
            }
        }
    }

    /// <summary>Havuzdan çıkarılan kanalın kapatılmadan önce uçuştaki çağrılarını bitirmesi için süre.</summary>
    private static readonly TimeSpan RetiredChannelGrace = TimeSpan.FromMinutes(2);

    /// <summary>İstemci süre sınırı göndermediyse iletimin üst sınırı (asılı bir karşı düğüm isteği sonsuza dek tutmasın).</summary>
    private static readonly TimeSpan DefaultForwardDeadline = TimeSpan.FromMinutes(2);

    /// <summary>
    /// İsteği <paramref name="address"/>'teki düğüme iletir: süre sınırı, iptal ve istemcinin uygulama başlıkları korunur.
    /// Karşı düğümün hatası durum kodu, mesajı ve ayrıntı trailer'larıyla (ör. WorkflowExecutionAlreadyStarted)
    /// istemciye olduğu gibi döner; bağlantı kurulamazsa Unavailable (istemci yeniden dener).
    /// </summary>
    public async Task<TResponse> ForwardAsync<TResponse>(string address, ServerCallContext context,
        Func<WorkflowService.WorkflowServiceClient, CallOptions, AsyncUnaryCall<TResponse>> call, int? partition = null,
        CancellationToken? cancellation = null)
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
        var deadline = context.Deadline == DateTime.MaxValue ? DateTime.UtcNow + DefaultForwardDeadline : context.Deadline;
        var callOptions = new CallOptions(headers, deadline, cancellation ?? context.CancellationToken);
        try
        {
            return await call(PeerOf(address).Workflow, callOptions);
        }
        catch (RpcException ex) when (ex.StatusCode == StatusCode.Cancelled && !context.CancellationToken.IsCancellationRequested)
        {
            // İstemci iptal etmedi: kanal ya da bağlantı bu taraftan kesildi. İstemci yeniden deneyebilsin.
            throw new RpcException(new Status(StatusCode.Unavailable, "Forwarded call was interrupted; retry."));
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
        catch (RpcException ex) when (record.Sticky && ex.StatusCode == StatusCode.FailedPrecondition)
        {
            throw new StickyUnavailableException(ex.Status.Detail);
        }
        catch (RpcException ex) when (ex.StatusCode is StatusCode.ResourceExhausted or StatusCode.Unimplemented)
        {
            // Unimplemented: lane sahibi bu iş türünü tanımıyor (daha eski sürüm). Sahip ulaşılabilir: yalnızca bu iş
            // ertelenir, task queue bekleme süresine alınmaz (aynı kuyruğun bilinen işleri beklemesin).
            throw new LaneBusyException(ex.Status.Detail, ex);
        }
        catch (Exception ex) when (IsUnreachable(ex, ct))
        {
            throw new LaneUnavailableException($"The owner of task queue {record.TaskQueue} is not reachable.", ex);
        }
    }

    /// <summary>StartTask yanıtında: iş bir workflow kuralıyla durdurulan run'ın (<see cref="TaskHeldException"/>).</summary>
    public const string HeldTrailer = "seyir-held";

    public async ValueTask<StartedTask?> StartAsync(string address, DispatchRecord record, PollRequest poll, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(record);
        ArgumentNullException.ThrowIfNull(poll);
        var flow = FlowTaskStarter.FlowOf(record);
        // Poll'un kalan süresine sığmayan başlatma denenmez: iş backlog'da kalır, sonraki poll'a verilir.
        var timeout = StartTimeout;
        if (poll.Remaining is { } remaining)
        {
            remaining -= StartSafetyMargin;
            if (remaining <= TimeSpan.Zero)
            {
                throw new TaskStartUnavailableException(flow);
            }
            timeout = remaining < timeout ? remaining : timeout;
        }
        StartTaskResponse response;
        try
        {
            // Poller'ın iptali geçilmez (yalnızca süre sınırı): sahipte başlamış iş yarıda bırakılmasın. Yanıt
            // gelmeden poller gitmişse iş, yerel yoldaki gibi zaman aşımıyla yeniden denenir.
            response = await PeerOf(address).Node.StartTaskAsync(
                new StartTaskRequest { Record = record, Identity = poll.Identity, RequestId = poll.RequestId }, InternalCall(timeout, CancellationToken.None));
        }
        catch (RpcException ex) when (ex.Trailers.GetValue(HeldTrailer) is not null)
        {
            throw new TaskHeldException(flow, ex); // run'ın sahibi bir workflow kuralının onu durdurduğunu söyledi
        }
        catch (Exception ex) when (IsUnreachable(ex, CancellationToken.None))
        {
            throw new TaskStartUnavailableException(flow, ex);
        }
        return response.StartedCase switch
        {
            StartTaskResponse.StartedOneofCase.Turn => new Core.Lanes.StartedTurn(flow, response.Turn.WorkflowType,
                response.Turn.ScheduledEventId, response.Turn.StartedEventId, response.Turn.Attempt, response.Turn.PreviousStartedEventId,
                response.Turn.ScheduledTime.ToDateTimeOffset(), response.Turn.StartedTime.ToDateTimeOffset(), response.Turn.History)
            {
                Queries = response.Turn.Queries.Count > 0 ? response.Turn.Queries : null,
                Messages = response.Turn.Messages.Count > 0 ? response.Turn.Messages : null,
                TaskQueue = response.Turn.TaskQueue,
                Continuation = response.Turn.Continuation,
            },
            StartTaskResponse.StartedOneofCase.Step => new Core.Lanes.StartedStep(flow, response.Step.WorkflowType,
                response.Step.Step, response.Step.StartedTime.ToDateTimeOffset())
            {
                Priority = response.Step.Priority, // eski düğüm boş bırakır: activity'ninki
            },
            _ => null,
        };
    }

    public async ValueTask<DeliverResponse> DeliverAsync(string address, Delivery delivery, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(delivery);
        DeliverResponse response;
        try
        {
            response = await PeerOf(address).Node.DeliverAsync(delivery, InternalCall(DeliverTimeout, ct));
        }
        catch (Exception ex) when (IsUnreachable(ex, ct))
        {
            throw new RelayUnavailableException($"The owner of workflow {delivery.FlowId} is not reachable.", ex);
        }
        return response.Outcome is DeliverOutcome.Delivered or DeliverOutcome.NotFound or DeliverOutcome.SignalLimitExceeded or DeliverOutcome.AlreadyStarted
            ? response
            : throw new InvalidOperationException($"Unknown delivery outcome {response.Outcome} from {address}.");
    }

    /// <summary>
    /// Query'yi <paramref name="address"/>'teki lane sahibine verir ve runner'ın cevabını bekler (<paramref name="deadline"/>'a
    /// kadar). Lane sahibinin kararları aynı istisnalarla döner (<see cref="NoRecentPollerException"/>,
    /// <see cref="QueryLimitExceededException"/>); sahip ulaşılamıyorsa ya da lane'i tutmuyorsa
    /// <see cref="LaneUnavailableException"/>; süre dolarsa DeadlineExceeded; <paramref name="ct"/> iptal edilirse
    /// <see cref="OperationCanceledException"/>. Karşı tarafın iç hata metni istemciye geçmez.
    /// </summary>
    public async ValueTask<Temporalio.Api.Query.V1.WorkflowQueryResult> QueryAsync(string address, OfferQueryRequest request, DateTime deadline, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(request);
        OfferQueryResponse response;
        try
        {
            response = await PeerOf(address).Node.OfferQueryAsync(request, new CallOptions(_internalHeaders, deadline, ct));
        }
        catch (Exception ex) when (ct.IsCancellationRequested && ex is RpcException or OperationCanceledException)
        {
            throw new OperationCanceledException(ct);
        }
        catch (RpcException ex) when (ex.StatusCode == StatusCode.FailedPrecondition)
        {
            throw new NoRecentPollerException(ex.Status.Detail);
        }
        catch (RpcException ex) when (ex.StatusCode == StatusCode.ResourceExhausted)
        {
            throw new QueryLimitExceededException(ex.Status.Detail);
        }
        catch (RpcException ex) when (ex.StatusCode == StatusCode.DeadlineExceeded)
        {
            throw new RpcException(new Status(StatusCode.DeadlineExceeded, "No worker answered the query in time."));
        }
        catch (Exception ex) when (IsUnreachable(ex, ct))
        {
            throw new LaneUnavailableException($"The owner of task queue {request.TaskQueue} is not reachable.", ex);
        }
        catch (RpcException)
        {
            throw new RpcException(new Status(StatusCode.Internal, "Query could not be dispatched."));
        }
        return response.Result ?? throw new InvalidOperationException($"Empty query result from {address}.");
    }

    /// <summary>Nexus cevabının yolda geçireceği süre: sahip süre aşımını kendisi söyleyebilsin.</summary>
    private static readonly TimeSpan NexusReplyMargin = TimeSpan.FromSeconds(2);

    public async ValueTask<NexusOfferResult> OfferNexusAsync(string address, LaneKey lane, NexusTask task, TimeSpan timeout, CancellationToken ct)
    {
        var request = new OfferNexusRequest
        {
            RealmId = lane.Realm.ToString(),
            TaskQueue = LanePartitions.TaskQueueOf(lane),
            Partition = LanePartitions.PartitionOf(lane),
            Task = task,
            Timeout = Google.Protobuf.WellKnownTypes.Duration.FromTimeSpan(timeout),
        };
        OfferNexusResponse response;
        try
        {
            response = await PeerOf(address).Node.OfferNexusAsync(request, InternalCall(timeout + NexusReplyMargin, ct));
        }
        catch (Exception ex) when (ct.IsCancellationRequested && ex is RpcException or OperationCanceledException)
        {
            throw new OperationCanceledException(ct);
        }
        catch (RpcException ex) when (ex.StatusCode == StatusCode.ResourceExhausted)
        {
            throw new LaneBusyException(ex.Status.Detail, ex);
        }
        catch (Exception ex) when (ex is RpcException { StatusCode: StatusCode.Unimplemented } || IsUnreachable(ex, ct))
        {
            // Unimplemented: sahip daha eski sürüm, yükseltilince ya da lane taşınınca çalışır.
            throw new LaneUnavailableException($"The owner of task queue {request.TaskQueue} is not reachable.", ex);
        }
        return response.OutcomeCase switch
        {
            OfferNexusResponse.OutcomeOneofCase.Response => new NexusOfferResult(response.Response, null, null),
            OfferNexusResponse.OutcomeOneofCase.HandlerError => new NexusOfferResult(null, response.HandlerError, null),
            OfferNexusResponse.OutcomeOneofCase.Failure => new NexusOfferResult(null, null, response.Failure),
            OfferNexusResponse.OutcomeOneofCase.Timeout => new NexusOfferResult(null, null, null, TimedOut: true, response.Timeout.Delivered),
            _ => throw new InvalidOperationException($"Unknown Nexus outcome from {address}."),
        };
    }

    /// <summary>
    /// Query görevi için run'ın history'sini <paramref name="address"/>'teki flow sahibinden okur. Run yoksa null; sahibe
    /// ulaşılamazsa ya da cell'i tutmuyorsa istisna (çağıran query'yi başarısız sayar).
    /// </summary>
    public async ValueTask<QueryHistory?> ReadQueryHistoryAsync(string address, Core.FlowRef flow, CancellationToken ct)
    {
        var response = await PeerOf(address).Node.ReadQueryHistoryAsync(new ReadQueryHistoryRequest
        {
            RealmId = flow.Realm.ToString(),
            FlowId = flow.FlowId,
            RunId = flow.RunId.ToString(),
        }, new CallOptions(_internalHeaders, cancellationToken: ct));
        return response.Found ? new QueryHistory(response.WorkflowType, response.PreviousStartedEventId, response.History) : null;
    }

    /// <inheritdoc/>
    public async ValueTask RefreshMembershipAsync(string address, string fromNodeId, CancellationToken ct)
    {
        try
        {
            await PeerOf(address).Node.RefreshMembershipAsync(new RefreshMembershipRequest { FromNodeId = fromNodeId }, InternalCall(RefreshTimeout, ct));
        }
        catch (Exception ex) when (ex is RpcException or HttpRequestException or ObjectDisposedException or OperationCanceledException)
        {
            // en iyi çaba: eski sürüm (Unimplemented), ulaşılamayan düğüm ya da süre dolması; heartbeat yine yakınsar
        }
    }

    /// <summary>Üyelik dürtüsünün süre sınırı (kapanışı bekletmesin).</summary>
    private static readonly TimeSpan RefreshTimeout = TimeSpan.FromSeconds(1);

    /// <summary>
    /// <paramref name="address"/>'teki düğümün yönetim görüntüsü (yönetim servisi için). Hatalar olduğu gibi yükselir;
    /// çağıran üyeyi ulaşılamadı sayar.
    /// </summary>
    public async Task<DescribeNodeResponse> DescribeNodeAsync(string address, TimeSpan timeout, CancellationToken ct) =>
        await PeerOf(address).Node.DescribeNodeAsync(new DescribeNodeRequest(), InternalCall(timeout, ct));

    /// <summary>
    /// <paramref name="address"/>'teki düğümdeki lane'in teşhis gözlemi (yönetim servisinin task queue teşhisi). Hatalar
    /// olduğu gibi yükselir; çağıran bölümü gözlenemedi sayar.
    /// </summary>
    public async Task<DescribeLaneResponse> DescribeLaneAsync(string address, DescribeLaneRequest request, TimeSpan timeout, CancellationToken ct) =>
        await PeerOf(address).Node.DescribeLaneAsync(request, InternalCall(timeout, ct));

    /// <summary><paramref name="address"/>'teki düğümün son yük örnekleri (yönetim servisinin küme analizi).</summary>
    public async Task<DescribeLoadResponse> DescribeLoadAsync(string address, DescribeLoadRequest request, TimeSpan timeout, CancellationToken ct) =>
        await PeerOf(address).Node.DescribeLoadAsync(request, InternalCall(timeout, ct));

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
        && !key.StartsWith("seyir-", StringComparison.Ordinal) // iç işaretler istemciden gelemez, yalnızca bu düğüm koyar
        && key is not ("content-type" or "content-length" or "te" or "user-agent" or "host" or "accept-encoding"
            or "date" or "server" or "traceparent" or "tracestate" or "baggage");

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
