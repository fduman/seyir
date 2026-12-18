using System.Globalization;
using Google.Protobuf;
using Google.Protobuf.WellKnownTypes;
using Grpc.Core;
using Seyir.Core;
using Seyir.Core.Flows;
using Seyir.Core.Lanes;
using Seyir.Core.Ports;
using Seyir.Core.Queues;
using Seyir.Core.Realms;
using Seyir.Core.Visibility;
using Seyir.Features.Node;
using Seyir.Protocol.Wire;
using Temporalio.Api.Common.V1;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.ErrorDetails.V1;
using Temporalio.Api.History.V1;
using Temporalio.Api.WorkflowService.V1;

namespace Seyir.Features.WorkflowApi;

/// <summary>
/// Temporal WorkflowService'in Faz 1 alt kümesi: resmî SDK'ların (Go, Java, .NET, Python, TypeScript) bir workflow'u
/// başlatıp worker ile çalıştırması, activity yürütmesi, signal göndermesi ve sonucu beklemesi için gerekenler.
/// Desteklenmeyen RPC'ler taban sınıfın Unimplemented yanıtını döner.
/// </summary>
public sealed partial class WorkflowServiceEndpoint(SeyirNode node, PeerClients peers, ClusterFormat format, ICatalogStore catalog)
    : WorkflowService.WorkflowServiceBase
{
    private const int TurnToken = 1;
    private const int StepToken = 2;
    private static readonly TimeSpan HistoryLongPoll = TimeSpan.FromSeconds(20);

    /// <summary>
    /// Bekleyen isteklerde (GetResult, history, activity) bildirim gelmese de durumun yeniden okunma aralığı (güvence: cell
    /// devri). Yük birikince binlerce istek bekler ve her okuma flow'u önbellekte taze tutar: sık okuma kümeyi en dolu anında yorar.
    /// </summary>
    private static readonly TimeSpan HistoryRecheck = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Lane'in sahibi bilinmiyorsa (üyelik yakınsıyor) ya da iletilmiş poll'u bu düğüm sahiplenmiyorsa poll bu kadar
    /// bekleyip boş döner: SDK sıcak döngüye girmeden yeniden poll eder ve o arada halka yakınsar.
    /// </summary>
    private static readonly TimeSpan NotOwnedPollWait = TimeSpan.FromSeconds(1);

    // ------------------------------------------------------------------ küme ve realm

    /// <summary>SDK'ların sürüm kontrolleri için Temporal uyumlu bir sürüm.</summary>
    public const string ServerVersion = "1.25.0-seyir.0";

    /// <summary>
    /// Küme bilgisi (Temporal arayüzü ve CLI). Tek kümelidir: failover sürümleri Temporal'ın tek küme varsayılanları; history
    /// shard sayısı cell sayısıdır. Görünürlük aynı depodadır.
    /// </summary>
    public override async Task<GetClusterInfoResponse> GetClusterInfo(GetClusterInfoRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(context);
        var snapshot = node.Snapshot();
        if (!snapshot.Ready)
        {
            throw new RpcException(new Status(StatusCode.Unavailable, "Node is not ready yet."));
        }
        return new GetClusterInfoResponse
        {
            ServerVersion = ServerVersion,
            ClusterId = await node.ClusterIdAsync(context.CancellationToken),
            ClusterName = node.Options.ClusterName,
            VersionInfo = new Temporalio.Api.Version.V1.VersionInfo { Current = new Temporalio.Api.Version.V1.ReleaseInfo { Version = ServerVersion } },
            HistoryShardCount = snapshot.CellCount,
            PersistenceStore = node.Options.PersistenceStore,
            VisibilityStore = node.Options.PersistenceStore,
            InitialFailoverVersion = 1,
            FailoverVersionIncrement = 10,
        };
    }

    public override Task<GetSystemInfoResponse> GetSystemInfo(GetSystemInfoRequest request, ServerCallContext context) =>
        Task.FromResult(new GetSystemInfoResponse
        {
            ServerVersion = ServerVersion,
            Capabilities = new GetSystemInfoResponse.Types.Capabilities
            {
                SignalAndQueryHeader = true,
                InternalErrorDifferentiation = true,
                EncodedFailureAttributes = true,
                SdkMetadata = true,
                // Başarısız activity'nin son heartbeat ayrıntıları saklanır, sonraki denemeye verilir.
                ActivityFailureIncludeHeartbeat = true,
                UpsertMemo = true, // ModifyWorkflowProperties
                EagerWorkflowStart = true, // ilk workflow task başlatma yanıtında (request_eager_execution)
                // Eski düğümler güncellenene kadar kapalı: işlem ve geri çağrı kayıtları henüz yazılamaz (RequireFormat).
                Nexus = node.NexusEndpoints is not null && format.Supports(RecordFormats.NexusCallback), // endpoint kaydı, worker poll'u, işlemler ve geri çağrılar
                CountGroupByExecutionStatus = true, // CountWorkflowExecutions ... GROUP BY ExecutionStatus
            },
        });

    // ------------------------------------------------------------------ başlatma ve signal

    public override Task<StartWorkflowExecutionResponse> StartWorkflowExecution(StartWorkflowExecutionRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        if (string.IsNullOrEmpty(request.RequestId))
        {
            // İletimden önce: belirsiz bir iletimden sonra istemcinin yeniden denemesi idempotent kalsın.
            request.RequestId = Guid.CreateVersion7().ToString();
        }
        return RoutedAsync(context, () => StartWorkflowExecutionLocalAsync(request, context), (client, options) => client.StartWorkflowExecutionAsync(request, options));
    }

    private async Task<StartWorkflowExecutionResponse> StartWorkflowExecutionLocalAsync(StartWorkflowExecutionRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        if (request.ContinuedFailure is not null || request.LastCompletionResult is not null)
        {
            throw new RpcException(new Status(StatusCode.Unimplemented, "ContinuedFailure/LastCompletionResult are not supported by this Seyir server yet."));
        }
        var fields = new StartFields(request.Namespace, request.WorkflowId, request.WorkflowType, request.TaskQueue, request.Input,
            request.WorkflowExecutionTimeout, request.WorkflowRunTimeout, request.WorkflowTaskTimeout, request.Identity, request.RequestId,
            request.WorkflowIdReusePolicy, request.WorkflowIdConflictPolicy, request.RetryPolicy, request.CronSchedule, request.Memo,
            request.SearchAttributes, request.Header, request.WorkflowStartDelay)
        {
            UserMetadata = request.UserMetadata, Priority = request.Priority, Links = request.Links, OnConflict = request.OnConflictOptions,
            Callbacks = request.CompletionCallbacks, NexusContext = request.PropagatedNexusSerializationContext,
        };
        var (engine, start) = await PrepareStartAsync(fields, signal: null, context);
        bool eager = request.RequestEagerExecution && start.FirstTurnDelay is null && start.CronSchedule is null;
        if (eager)
        {
            // Poll kimliği başlatma isteğinden: yanıtı kaybolan istek yeniden denenince aynı task yeniden kurulur (Temporal gibi).
            start = start with { EagerTurn = new FlowEagerTurn(request.Identity, "eager-" + start.RequestId) };
        }
        var result = await engine.StartAsync(start, context.CancellationToken);
        var response = result.Status switch
        {
            FlowCallStatus.Ok => new StartWorkflowExecutionResponse
            {
                RunId = result.RunId.ToString(),
                Started = result.Started,
                Status = result.RunStatus,
                FirstExecutionRunId = result.FirstRunId ?? "",
                Link = StartLink(request.Namespace, start, result),
            },
            FlowCallStatus.Invalid => throw new RpcException(new Status(StatusCode.FailedPrecondition,
                "Cannot attach the request to the running workflow: its attached request, callback or history limit was reached.")),
            FlowCallStatus.AlreadyRunning => throw AlreadyStarted(request.WorkflowId, result),
            FlowCallStatus.ReuseRejected => throw AlreadyStarted(request.WorkflowId, result, reuse: true),
            FlowCallStatus.Blocked => throw Blocked(result),
            _ => throw Failure(result.Status),
        };
        if (eager && result.Started)
        {
            response.EagerWorkflowTask = await EagerTurnAsync(engine, new FlowRef(start.Realm, start.FlowId, result.RunId), start.EagerTurn!,
                NamespaceOf(request.Namespace), context);
        }
        return response;
    }

    /// <summary>
    /// Eager başlatma (Temporal: request_eager_execution): yeni run'ın ilk workflow task'ı başlatma yazısında bu isteğe
    /// başlatılmıştır ve başlatan istemcinin worker'ına yanıtta verilir; kuyruktaki dağıtım kaydı bayat bulunup atılır.
    /// Task kurulamazsa (cell el değiştirdi) null: worker almazsa turn zaman aşımıyla yeniden dağıtılır (Temporal gibi).
    /// </summary>
    private static async Task<PollWorkflowTaskQueueResponse?> EagerTurnAsync(FlowEngine engine, FlowRef flow, FlowEagerTurn eager, string ns,
        ServerCallContext context)
    {
        try
        {
            // Turn başlatma yazısında bu poll'a başlatıldı; aynı poll kimliğiyle başlatma tekrarı onun task'ını kurar.
            var record = await engine.ReadAsync(flow, m => m.Info.Turn is { } started && started.RequestId == eager.RequestId
                ? new Protocol.Persistence.DispatchRecord
                {
                    RealmId = m.Info.RealmId,
                    FlowId = m.Info.FlowId,
                    RunId = m.Info.RunId,
                    TaskQueue = started.TaskQueue,
                    NormalTaskQueue = m.Info.TaskQueue,
                    Turn = new Protocol.Persistence.TurnDispatch { ScheduledEventId = started.ScheduledEventId, Attempt = started.Attempt },
                }
                : null, context.CancellationToken);
            if (record is null)
            {
                return null;
            }
            var started = await FlowTaskStarter.StartAsync(engine, record, new PollRequest(eager.Identity, eager.RequestId), context.CancellationToken);
            return started is StartedTurn turn ? TurnTask(ns, turn, record.TaskQueue) : null;
        }
        catch (Exception ex) when (ex is CellLostException or TaskStartUnavailableException)
        {
            return null;
        }
    }

    /// <summary>
    /// Signal-with-start: run çalışıyorsa signal ona verilir (varsayılan çakışma politikası UseExisting), yoksa yeni run
    /// başlangıç olayının hemen ardından signal'la doğar.
    /// </summary>
    public override Task<SignalWithStartWorkflowExecutionResponse> SignalWithStartWorkflowExecution(SignalWithStartWorkflowExecutionRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        if (string.IsNullOrEmpty(request.RequestId))
        {
            request.RequestId = Guid.CreateVersion7().ToString(); // iletimden önce: yeniden deneme idempotent kalsın
        }
        return RoutedAsync(context, () => SignalWithStartLocalAsync(request, context), (client, options) => client.SignalWithStartWorkflowExecutionAsync(request, options));
    }

    private async Task<SignalWithStartWorkflowExecutionResponse> SignalWithStartLocalAsync(SignalWithStartWorkflowExecutionRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        Require(!string.IsNullOrEmpty(request.SignalName), "SignalName is required.");
        Require(request.WorkflowIdConflictPolicy != WorkflowIdConflictPolicy.Fail, "WorkflowIdConflictPolicy Fail is not supported by SignalWithStart.");
        // Varsayılan (UseExisting) PrepareStartAsync'te uygulanır: açık bir politikayla eski TerminateIfRunning ayırt edilsin.
        int maxPayload = node.Options.Engine.MachineLimits.MaxPayloadBytes;
        Require((request.SignalInput?.CalculateSize() ?? 0) <= maxPayload, "SignalInput exceeds size limit.");
        var fields = new StartFields(request.Namespace, request.WorkflowId, request.WorkflowType, request.TaskQueue, request.Input,
            request.WorkflowExecutionTimeout, request.WorkflowRunTimeout, request.WorkflowTaskTimeout, request.Identity, request.RequestId,
            request.WorkflowIdReusePolicy, request.WorkflowIdConflictPolicy, request.RetryPolicy, request.CronSchedule, request.Memo,
            request.SearchAttributes, request.Header, request.WorkflowStartDelay) { UserMetadata = request.UserMetadata, Priority = request.Priority, Links = request.Links };
        // Signal'ın istek kimliği başlatmanınkiyle aynıdır: yeniden deneme signal'ı ikinci kez yazmaz.
        var signal = new FlowSignal(request.SignalName, request.SignalInput, request.Header, request.Identity, request.RequestId) { Links = request.Links };
        var (engine, start) = await PrepareStartAsync(fields, signal, context);
        var result = await engine.StartAsync(start, context.CancellationToken);
        return result.Status switch
        {
            FlowCallStatus.Ok => new SignalWithStartWorkflowExecutionResponse
            {
                RunId = result.RunId.ToString(), Started = result.Started, FirstExecutionRunId = result.FirstRunId ?? "",
            },
            FlowCallStatus.ReuseRejected => throw AlreadyStarted(request.WorkflowId, result, reuse: true),
            FlowCallStatus.Invalid => throw new RpcException(new Status(StatusCode.InvalidArgument,
                "Signal rejected: the execution's signal or history limit was reached.")),
            FlowCallStatus.LimitExceeded => throw new RpcException(new Status(StatusCode.ResourceExhausted,
                "Limit exceeded: too many pending signals, or the new run's history or state is too large.")),
            FlowCallStatus.Blocked => throw Blocked(result),
            _ => throw Failure(result.Status),
        };
    }

    private const int MaxNexusNameLength = 1_000;

    /// <summary>StartWorkflowExecution ve SignalWithStart'ın ortak başlatma alanları.</summary>
    private sealed record StartFields(string Namespace, string WorkflowId, WorkflowType? WorkflowType, Temporalio.Api.TaskQueue.V1.TaskQueue? TaskQueue,
        Payloads? Input, Duration? ExecutionTimeout, Duration? RunTimeout, Duration? TaskTimeout, string Identity, string RequestId,
        WorkflowIdReusePolicy ReusePolicy, WorkflowIdConflictPolicy ConflictPolicy, RetryPolicy? RetryPolicy, string CronSchedule, Memo? Memo,
        SearchAttributes? SearchAttributes, Header? Header, Duration? StartDelay)
    {
        public Temporalio.Api.Sdk.V1.UserMetadata? UserMetadata { get; init; }

        public Priority? Priority { get; init; }

        public Google.Protobuf.Collections.RepeatedField<Link> Links { get; init; } = [];

        public Temporalio.Api.Workflow.V1.OnConflictOptions? OnConflict { get; init; }

        public Google.Protobuf.Collections.RepeatedField<Callback> Callbacks { get; init; } = [];

        public Temporalio.Api.Nexus.V1.PropagatedSerializationContext? NexusContext { get; init; }
    }

    /// <summary>Başlatma yanıtının linki (Temporal): run'ın başlangıç olayı ya da isteğin eklendiği olay.</summary>
    private static Link StartLink(string ns, FlowStartRequest start, FlowCallResult result) => result.Attached
        ? RequestLinks.Attached(NamespaceOf(ns), start.FlowId, result.RunId.ToString(), start.RequestId)
        : RequestLinks.Started(NamespaceOf(ns), start.FlowId, result.RunId.ToString());

    /// <summary>Doğrulama (Temporal'ın başlatma kuralları) ve motor isteği; flow'un motoru da burada bulunur (yönlendirme).</summary>
    private async ValueTask<(FlowEngine Engine, FlowStartRequest Start)> PrepareStartAsync(StartFields f, FlowSignal? signal, ServerCallContext context)
    {
        Require(!string.IsNullOrEmpty(f.WorkflowId), "WorkflowId is required.");
        Require(!FlowMachine.IsSystemFlowId(f.WorkflowId), "WorkflowId is reserved.");
        Require(!string.IsNullOrEmpty(f.WorkflowType?.Name), "WorkflowType is required.");
        Require(!string.IsNullOrEmpty(f.TaskQueue?.Name), "TaskQueue is required.");
        Require(LanePartitions.IsValidName(f.TaskQueue!.Name), "TaskQueue name is reserved.");
        RequireValidPriority(f.Priority);
        RequestLinks.Validate(f.Links);
        var callbacks = CompletionCallbacks.Validate(f.Callbacks, node.Options.Engine.MachineLimits.MaxCallbacks);
        if (callbacks.Count > 0)
        {
            // Geçici hata: SDK'ların Nexus handler'ı FailedPrecondition'ı kalıcı sayar ve yükseltme sürerken işlem başarısız olurdu.
            RequireFormat(RecordFormats.NexusCallback, "CompletionCallbacks", StatusCode.Unavailable);
        }
        if (f.NexusContext is { } nexus)
        {
            // Temporal: sınır maxIDLength.
            RequireNexusName("endpoint", nexus.Endpoint);
            RequireNexusName("service", nexus.Service);
            RequireNexusName("operation", nexus.Operation);
            static void RequireNexusName(string field, string value) =>
                Require(value.Length <= MaxNexusNameLength, $"Nexus serialization context {field} field too long (max {MaxNexusNameLength} characters).");
        }
        Require(f.OnConflict is not { AttachCompletionCallbacks: true, AttachRequestId: false },
            "attaching request ID is required for attaching completion callbacks");
        var realm = await RealmAsync(f.Namespace, context, startsWork: true);
        if (f.SearchAttributes?.IndexedFields.TryGetValue(VisibilityQueries.NamespaceDivisionName, out var division) == true
            && division.Data.ToStringUtf8() is var value
            && (value.Contains(VisibilityQueries.ActivityDivision, StringComparison.Ordinal) || value.Contains(VisibilityQueries.ScheduleDivision, StringComparison.Ordinal)))
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "TemporalNamespaceDivision value is reserved."));
        }
        if (f.SearchAttributes is { IndexedFields.Count: > 0 })
        {
            var schema = await node.SearchAttributes.GetAsync(realm, f.SearchAttributes.IndexedFields.Keys, context.CancellationToken,
                force: peers.IsForwarded(context));
            if (schema.Validate(f.SearchAttributes, SearchAttributeLimits.Default) is { } badAttributes)
            {
                throw new RpcException(new Status(StatusCode.InvalidArgument, badAttributes.Message));
            }
        }
        int maxPayload = node.Options.Engine.MachineLimits.MaxPayloadBytes;
        Require((f.Input?.CalculateSize() ?? 0) <= maxPayload, "Input exceeds size limit.");
        Require((f.Header?.CalculateSize() ?? 0) <= maxPayload, "Header exceeds size limit.");
        Require((f.Memo?.CalculateSize() ?? 0) <= maxPayload, "Memo exceeds size limit.");
        Require((f.UserMetadata?.CalculateSize() ?? 0) <= maxPayload, "UserMetadata exceeds size limit.");
        if (FlowMachine.ValidateRetryPolicy(f.RetryPolicy, node.Options.Engine.MachineLimits) is { } badRetry)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, badRetry));
        }
        if (!string.IsNullOrEmpty(f.CronSchedule))
        {
            if (CronValidation.Validate(f.CronSchedule, node.Options.Time.GetUtcNow()) is { } cronError)
            {
                throw new RpcException(new Status(StatusCode.InvalidArgument, cronError));
            }
            Require(PositiveOrNull(f.StartDelay) is null, "CronSchedule and WorkflowStartDelay cannot be used together.");
        }

        // Temporal: TerminateIfRunning (eski) = çakışmada TerminateExisting + kapanmışta AllowDuplicate.
        var reuse = f.ReusePolicy;
        var conflict = f.ConflictPolicy;
        bool fromTerminateIfRunning = false;
#pragma warning disable CS0612 // eski değer, SDK'lar hâlâ gönderebilir
        if (reuse == WorkflowIdReusePolicy.TerminateIfRunning)
#pragma warning restore CS0612
        {
            Require(conflict == WorkflowIdConflictPolicy.Unspecified,
                "WorkflowIdReusePolicy TerminateIfRunning cannot be combined with a WorkflowIdConflictPolicy.");
            reuse = WorkflowIdReusePolicy.AllowDuplicate;
            conflict = WorkflowIdConflictPolicy.TerminateExisting;
            fromTerminateIfRunning = true;
        }
        else if (conflict == WorkflowIdConflictPolicy.Unspecified && signal is not null)
        {
            conflict = WorkflowIdConflictPolicy.UseExisting; // signal-with-start'ın varsayılanı
        }
        Require(!(reuse == WorkflowIdReusePolicy.RejectDuplicate && conflict == WorkflowIdConflictPolicy.TerminateExisting),
            "WorkflowIdReusePolicy RejectDuplicate cannot be combined with WorkflowIdConflictPolicy TerminateExisting.");

        var engine = await EngineAsync(realm, f.WorkflowId, context);
        var start = new FlowStartRequest(
            realm,
            f.WorkflowId,
            string.IsNullOrEmpty(f.RequestId) ? Guid.CreateVersion7().ToString() : f.RequestId,
            f.WorkflowType!.Name,
            f.TaskQueue!.Name,
            f.Input,
            PositiveOrNull(f.RunTimeout),
            PositiveOrNull(f.TaskTimeout) ?? TimeSpan.Zero,
            f.Identity,
            f.Header)
        {
            ExecutionTimeout = PositiveOrNull(f.ExecutionTimeout),
            FirstTurnDelay = PositiveOrNull(f.StartDelay),
            Memo = f.Memo is { Fields.Count: > 0 } ? f.Memo : null,
            SearchAttributes = f.SearchAttributes is { IndexedFields.Count: > 0 } ? f.SearchAttributes : null,
            RetryPolicy = f.RetryPolicy,
            CronSchedule = string.IsNullOrEmpty(f.CronSchedule) ? null : f.CronSchedule,
            ReusePolicy = reuse,
            ConflictPolicy = conflict,
            InitialSignal = signal,
            FromTerminateIfRunning = fromTerminateIfRunning,
            RealmName = NamespaceOf(f.Namespace),
            UserMetadata = f.UserMetadata,
            Priority = f.Priority,
            Links = signal is null ? CompletionCallbacks.WithoutDuplicates(f.Links, callbacks) : [], // signal-with-start'ta linkler signal olayına yazılır (Temporal)
            OnConflict = f.OnConflict is { } attach ? new FlowAttachOptions(attach.AttachRequestId, attach.AttachLinks, attach.AttachCompletionCallbacks) : null,
            Callbacks = callbacks,
            NexusContext = f.NexusContext,
        };
        return (engine, start);
    }

    public override Task<SignalWorkflowExecutionResponse> SignalWorkflowExecution(SignalWorkflowExecutionRequest request, ServerCallContext context) =>
        RoutedAsync(context, () => SignalWorkflowExecutionLocalAsync(request, context), (client, options) => client.SignalWorkflowExecutionAsync(request, options));

    private async Task<SignalWorkflowExecutionResponse> SignalWorkflowExecutionLocalAsync(SignalWorkflowExecutionRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        Require(!string.IsNullOrEmpty(request.WorkflowExecution?.WorkflowId), "WorkflowExecution.WorkflowId is required.");
        if (FlowMachine.IsSystemFlowId(request.WorkflowExecution!.WorkflowId))
        {
            // Schedule ve standalone activity'nin iç flow'ları workflow değildir (öbür workflow RPC'leri gibi).
            throw new RpcException(new Status(StatusCode.NotFound, "Workflow execution not found or already completed."));
        }
        RequestLinks.Validate(request.Links);
        var realm = await RealmAsync(request.Namespace, context);
        var engine = await EngineAsync(realm, request.WorkflowExecution!.WorkflowId, context);
        FlowOpResult Op(FlowMachine m, DateTimeOffset now) =>
            m.Signal(request.SignalName, request.Input, request.Header, request.Identity, request.RequestId, now, links: request.Links);

        var execution = request.WorkflowExecution!;
        var result = string.IsNullOrEmpty(execution.RunId)
            ? await engine.UpdateCurrentAsync(realm, execution.WorkflowId, Op, context.CancellationToken)
            : await engine.UpdateAsync(new FlowRef(realm, execution.WorkflowId, ParseRunId(execution.RunId)), Op, context.CancellationToken);
        return result.Status switch
        {
            FlowCallStatus.Ok => new SignalWorkflowExecutionResponse(),
            // Stale: turn'ü olmayan flow (savunma; sistem flow'ları yukarıda reddedilir).
            FlowCallStatus.Closed or FlowCallStatus.NotFound or FlowCallStatus.Stale => throw new RpcException(new Status(StatusCode.NotFound, "Workflow execution not found or already completed.")),
            FlowCallStatus.Invalid => throw new RpcException(new Status(StatusCode.InvalidArgument,
                "Signal rejected: input or header exceeds size limit, or the execution's signal or history limit was reached.")),
            FlowCallStatus.LimitExceeded => throw new RpcException(new Status(StatusCode.ResourceExhausted, "Too many pending signals; retry later.")),
            _ => throw Failure(result.Status),
        };
    }

    // ------------------------------------------------------------------ iptal, sonlandırma ve durum

    /// <summary>İptal isteği: workflow'a WorkflowExecutionCancelRequested olarak iletilir; kapanışı workflow'un kararıdır.</summary>
    public override Task<RequestCancelWorkflowExecutionResponse> RequestCancelWorkflowExecution(RequestCancelWorkflowExecutionRequest request, ServerCallContext context) =>
        RoutedAsync(context, () => RequestCancelWorkflowExecutionLocalAsync(request, context), (client, options) => client.RequestCancelWorkflowExecutionAsync(request, options));

    private async Task<RequestCancelWorkflowExecutionResponse> RequestCancelWorkflowExecutionLocalAsync(RequestCancelWorkflowExecutionRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        var result = await UpdateExecutionAsync(request.Namespace, request.WorkflowExecution, request.FirstExecutionRunId,
            (m, now) => m.RequestCancel(request.Reason, request.Identity, now), context);
        return result.Status switch
        {
            // Temporal: kapanmış workflow'a iptal başarılı bir işlemsizliktir (temizlik kodundaki CancelAsync atmasın).
            FlowCallStatus.Ok or FlowCallStatus.Closed => new RequestCancelWorkflowExecutionResponse(),
            FlowCallStatus.Invalid => throw new RpcException(new Status(StatusCode.InvalidArgument, "Reason or identity exceeds size limit.")),
            _ => throw ExecutionFailure(result.Status),
        };
    }

    public override Task<TerminateWorkflowExecutionResponse> TerminateWorkflowExecution(TerminateWorkflowExecutionRequest request, ServerCallContext context) =>
        RoutedAsync(context, () => TerminateWorkflowExecutionLocalAsync(request, context), (client, options) => client.TerminateWorkflowExecutionAsync(request, options));

    private async Task<TerminateWorkflowExecutionResponse> TerminateWorkflowExecutionLocalAsync(TerminateWorkflowExecutionRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        var result = await UpdateExecutionAsync(request.Namespace, request.WorkflowExecution, request.FirstExecutionRunId,
            (m, now) => m.Terminate(request.Reason, request.Details, request.Identity, now), context);
        return result.Status switch
        {
            FlowCallStatus.Ok => new TerminateWorkflowExecutionResponse(),
            FlowCallStatus.Invalid => throw new RpcException(new Status(StatusCode.InvalidArgument, "Details, reason or identity exceeds size limit.")),
            _ => throw ExecutionFailure(result.Status),
        };
    }

    /// <summary>
    /// Temporal: DeleteWorkflowExecution. Run (run ID yoksa güncel run) çalışıyorsa önce sonlandırılır, sonra eşzamansız
    /// silinir: durum, journal ve görünürlük kaydı (kapanış işleri bittikten sonra).
    /// </summary>
    public override Task<DeleteWorkflowExecutionResponse> DeleteWorkflowExecution(DeleteWorkflowExecutionRequest request, ServerCallContext context) =>
        RoutedAsync(context, () => DeleteWorkflowExecutionLocalAsync(request, context), (client, options) => client.DeleteWorkflowExecutionAsync(request, options));

    private async Task<DeleteWorkflowExecutionResponse> DeleteWorkflowExecutionLocalAsync(DeleteWorkflowExecutionRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        var execution = request.WorkflowExecution;
        Require(!string.IsNullOrEmpty(execution?.WorkflowId), "WorkflowExecution.WorkflowId is required.");
        if (FlowMachine.IsSystemFlowId(execution!.WorkflowId))
        {
            throw new RpcException(new Status(StatusCode.NotFound, "workflow execution not found"));
        }
        var status = await DeleteFlowAsync(request.Namespace, execution.WorkflowId, execution.RunId, context);
        return status == FlowCallStatus.Ok ? new DeleteWorkflowExecutionResponse() : throw ExecutionFailure(status);
    }

    /// <summary>Run'ı (run ID yoksa güncel run'ı) silmeye işaretler; çalışıyorsa önce sonlandırılır.</summary>
    private async ValueTask<FlowCallStatus> DeleteFlowAsync(string ns, string flowId, string runId, ServerCallContext context)
    {
        var realm = await RealmAsync(ns, context);
        var engine = await EngineAsync(realm, flowId, context);
        var result = string.IsNullOrEmpty(runId)
            ? await engine.UpdateCurrentAsync(realm, flowId, (m, now) => m.RequestDeletion(now), context.CancellationToken)
            : await engine.UpdateAsync(new FlowRef(realm, flowId, ParseRunId(runId)), (m, now) => m.RequestDeletion(now), context.CancellationToken);
        return result.Status;
    }

    /// <summary>
    /// Reset (Temporal: ResetWorkflowExecution): yeni run base'in geçmişinden turn sonu olayında çatallanır, güncel run
    /// çalışıyorsa sonlandırılır. Signal'lar ve update'ler yeniden uygulanır (ResetReapplyType ya da ExcludeTypes hariç
    /// tutmadıkça); reset sonrası işlemler henüz yok.
    /// </summary>
    public override Task<ResetWorkflowExecutionResponse> ResetWorkflowExecution(ResetWorkflowExecutionRequest request, ServerCallContext context) =>
        RoutedAsync(context, () => ResetWorkflowExecutionLocalAsync(request, context), (client, options) => client.ResetWorkflowExecutionAsync(request, options));

    private async Task<ResetWorkflowExecutionResponse> ResetWorkflowExecutionLocalAsync(ResetWorkflowExecutionRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        Require(!string.IsNullOrEmpty(request.WorkflowExecution?.WorkflowId), "WorkflowExecution.WorkflowId is required.");
        Require(!string.IsNullOrEmpty(request.RequestId), "RequestId is not set."); // Temporal: errRequestIDNotSet
        if (FlowMachine.IsSystemFlowId(request.WorkflowExecution!.WorkflowId))
        {
            throw new RpcException(new Status(StatusCode.NotFound, "workflow execution not found")); // schedule ve standalone activity
        }
        if (request.PostResetOperations.Count > 0)
        {
            throw new RpcException(new Status(StatusCode.Unimplemented, "PostResetOperations are not supported."));
        }
        var realm = await RealmAsync(request.Namespace, context);
        var execution = request.WorkflowExecution!;
        var engine = await EngineAsync(realm, execution.WorkflowId, context);
#pragma warning disable CS0612 // ResetReapplyType Temporal'da kullanımdan kalktı; eski istemciler yine gönderiyor
        // Temporal: GetResetReapplyExcludeTypes (SIGNAL türü update'i, NONE ikisini de hariç tutar).
        bool reapplySignals = request.ResetReapplyType != ResetReapplyType.None
            && !request.ResetReapplyExcludeTypes.Contains(ResetReapplyExcludeType.Signal);
        bool reapplyUpdates = request.ResetReapplyType is not (ResetReapplyType.None or ResetReapplyType.Signal)
            && !request.ResetReapplyExcludeTypes.Contains(ResetReapplyExcludeType.Update);
#pragma warning restore CS0612
        var result = await engine.ResetAsync(new FlowResetRequest(realm, execution.WorkflowId,
            string.IsNullOrEmpty(execution.RunId) ? null : ParseRunId(execution.RunId), request.WorkflowTaskFinishEventId,
            request.Reason, request.RequestId, reapplySignals, reapplyUpdates,
            ReapplyNexus: !request.ResetReapplyExcludeTypes.Contains(ResetReapplyExcludeType.Nexus)), context.CancellationToken);
        return result.Status switch
        {
            FlowCallStatus.Ok => new ResetWorkflowExecutionResponse { RunId = result.RunId.ToString() },
            FlowCallStatus.Invalid => throw new RpcException(new Status(StatusCode.InvalidArgument, result.Error ?? "Reset rejected.")),
            _ => throw ExecutionFailure(result.Status),
        };
    }

    public override Task<DescribeWorkflowExecutionResponse> DescribeWorkflowExecution(DescribeWorkflowExecutionRequest request, ServerCallContext context) =>
        RoutedAsync(context, () => DescribeWorkflowExecutionLocalAsync(request, context), (client, options) => client.DescribeWorkflowExecutionAsync(request, options));

    private async Task<DescribeWorkflowExecutionResponse> DescribeWorkflowExecutionLocalAsync(DescribeWorkflowExecutionRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        Require(!string.IsNullOrEmpty(request.Execution?.WorkflowId), "Execution.WorkflowId is required.");
        var realm = await RealmAsync(request.Namespace, context);
        var engine = await EngineAsync(realm, request.Execution!.WorkflowId, context);
        var flow = await ResolveRunAsync(engine, realm, request.Execution, context);
        return await engine.ReadAsync(flow, m => FlowDescription.Of(m, endpoint => node.NexusBreakers.IsTripped(new(m.Info.RealmId, endpoint))), context.CancellationToken)
            ?? throw new RpcException(new Status(StatusCode.NotFound, "workflow execution not found"));
    }

    /// <summary>
    /// Run ID'si verilmişse o çalıştırmaya, verilmemişse güncel çalıştırmaya işlem uygular. <paramref name="firstExecutionRunId"/>
    /// verilmişse hedef o zincirin çalıştırması olmalı (Temporal); değilse sonuç <see cref="FlowCallStatus.Stale"/>.
    /// </summary>
    private async ValueTask<FlowCallResult> UpdateExecutionAsync(string ns, WorkflowExecution? execution, string firstExecutionRunId,
        Func<FlowMachine, DateTimeOffset, FlowOpResult> op, ServerCallContext context)
    {
        Require(!string.IsNullOrEmpty(execution?.WorkflowId), "WorkflowExecution.WorkflowId is required.");
        if (FlowMachine.IsSystemFlowId(execution!.WorkflowId))
        {
            return new FlowCallResult(FlowCallStatus.NotFound); // standalone activity'nin alanı: workflow işlemleri dokunmaz
        }
        var realm = await RealmAsync(ns, context);
        var engine = await EngineAsync(realm, execution.WorkflowId, context);
        Guid? first = string.IsNullOrEmpty(firstExecutionRunId) ? null : ParseRunId(firstExecutionRunId);
        // Temporal sırası: önce kapanış, sonra zincir denetimi.
        FlowOpResult Guarded(FlowMachine m, DateTimeOffset now) =>
            !m.IsRunning ? FlowOpResult.Closed
            : first is { } f && Guid.Parse(m.Info.FirstRunId, CultureInfo.InvariantCulture) != f ? FlowOpResult.Stale
            : op(m, now);
        return string.IsNullOrEmpty(execution.RunId)
            ? await engine.UpdateCurrentAsync(realm, execution.WorkflowId, Guarded, context.CancellationToken)
            : await engine.UpdateAsync(new FlowRef(realm, execution.WorkflowId, ParseRunId(execution.RunId)), Guarded, context.CancellationToken);
    }

    /// <summary>
    /// Temporal: kapanmış çalıştırmaya iptal ya da sonlandırma "already completed"; bulunamayan ya da
    /// <c>first_execution_run_id</c> zincirine ait olmayan çalıştırma "not found" (ikisi de NotFound).
    /// </summary>
    private static RpcException ExecutionFailure(FlowCallStatus status) => status switch
    {
        FlowCallStatus.Closed => new RpcException(new Status(StatusCode.NotFound, "workflow execution already completed")),
        FlowCallStatus.NotFound or FlowCallStatus.Stale => new RpcException(new Status(StatusCode.NotFound, "workflow execution not found")),
        _ => Failure(status),
    };

    /// <summary>
    /// Özellik, kümedeki bütün düğümler onu tanıyana kadar kapalı (<see cref="ClusterFormat"/>): kademeli yükseltme
    /// sürerken eski bir düğüm yazılanı yanlış okurdu. Yeni bir contract adımıyla gelen özellik
    /// bununla açılır. Bekleyen bir contract adımı sonraki expand adımlarını da bekletir: bir özellik o adımlardan birinin
    /// tablosuna dayanıyorsa <see cref="ClusterFormat.AppliedVersion"/>'a da bakmalı.
    /// </summary>
    private void RequireFormat(int level, string feature, StatusCode code = StatusCode.FailedPrecondition)
    {
        if (!format.Supports(level))
        {
            throw new RpcException(new Status(code,
                $"{feature} is unavailable until every node in the cluster is upgraded (cluster format {format.Level}, needs {level})."));
        }
    }

    // ------------------------------------------------------------------ workflow task'ları

    public override async Task<PollWorkflowTaskQueueResponse> PollWorkflowTaskQueue(PollWorkflowTaskQueueRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        string ns = NamespaceOf(request.Namespace);
        Require(!string.IsNullOrEmpty(request.TaskQueue?.Name), "TaskQueue is required.");
        // Sticky kuyruk: worker'ın kendi kuyruğu, bellekteki lane (bölümsüz).
        var kind = request.TaskQueue!.Kind == TaskQueueKind.Sticky ? LaneKind.StickyTurn : LaneKind.Turn;
        Require(kind != LaneKind.StickyTurn || IsValidStickyName(request.TaskQueue.Name), "Invalid sticky task queue name.");
        var (response, started) = await PollLaneAsync(ns, request.TaskQueue.Name, kind, request.Identity, context,
            (client, options) => client.PollWorkflowTaskQueueAsync(request, options));
        if (response is not null)
        {
            return response; // başka düğüme iletildi ya da sahip bilinmiyor
        }
        if (started is StartedQuery query)
        {
            return await QueryTaskResponseAsync(ns, query, request.TaskQueue.Name, context);
        }
        if (started is not StartedTurn turn)
        {
            return new PollWorkflowTaskQueueResponse(); // süre doldu: boş yanıt (SDK yeniden poll eder)
        }

        return TurnTask(ns, turn, request.TaskQueue.Name);
    }

    /// <summary>Lane'in poller ölçekleme önerisi (Temporal: PollerScalingDecision); öneri yoksa null.</summary>
    private static Temporalio.Api.TaskQueue.V1.PollerScalingDecision? ScalingDecision(StartedTask task) =>
        task.ScalingDelta == 0 ? null : new() { PollRequestDeltaSuggestion = task.ScalingDelta };

    /// <summary>Başlatılmış turn'ün workflow task'ı (poll yanıtı ya da turn tamamlanırken dönen yeni task).</summary>
    private static PollWorkflowTaskQueueResponse TurnTask(string ns, StartedTurn turn, string pollQueue)
    {
        var history = new History();
        history.Events.AddRange(turn.History);
        var task = new PollWorkflowTaskQueueResponse
        {
            TaskToken = Token(ns, turn.Flow, TurnToken, turn.ScheduledEventId, turn.StartedEventId, turn.Attempt, turn.StartedTime.UtcTicks),
            WorkflowExecution = Execution(turn.Flow),
            WorkflowType = new WorkflowType { Name = turn.WorkflowType },
            PreviousStartedEventId = turn.PreviousStartedEventId,
            StartedEventId = turn.StartedEventId,
            Attempt = turn.Attempt,
            History = history,
            WorkflowExecutionTaskQueue = new Temporalio.Api.TaskQueue.V1.TaskQueue
            {
                Name = string.IsNullOrEmpty(turn.TaskQueue) ? pollQueue : turn.TaskQueue,
                Kind = TaskQueueKind.Normal,
            },
            ScheduledTime = Timestamp.FromDateTimeOffset(turn.ScheduledTime),
            StartedTime = Timestamp.FromDateTimeOffset(turn.StartedTime),
            NextPageToken = turn.Continuation is { } continuation ? TurnHistoryToken(continuation) : ByteString.Empty,
            PollerScalingDecision = ScalingDecision(turn),
        };
        foreach (var (id, buffered) in turn.Queries ?? Empty)
        {
            task.Queries.Add(id, buffered);
        }
        if (turn.Messages is { } messages)
        {
            task.Messages.AddRange(messages);
        }
        return task;
    }

    /// <summary>
    /// Komutların hedef namespace'leri (child, dış signal, dış iptal) kayıttan çözülür; kayıtsız hedef turn'ü
    /// NamespaceNotFound ile reddeder (Temporal: namespace registry hatası).
    /// </summary>
    private async ValueTask<IReadOnlyDictionary<string, RealmId>?> TargetRealmsAsync(IEnumerable<Temporalio.Api.Command.V1.Command> commands,
        ServerCallContext context)
    {
        Dictionary<string, RealmId>? targets = null;
        foreach (var c in commands)
        {
#pragma warning disable CS0612 // namespace alanları Temporal'da kullanımdan kalktı; SDK'lar hâlâ gönderir
            string? ns = c.CommandType switch
            {
                CommandType.StartChildWorkflowExecution => c.StartChildWorkflowExecutionCommandAttributes?.Namespace,
                CommandType.SignalExternalWorkflowExecution => c.SignalExternalWorkflowExecutionCommandAttributes?.Namespace,
                CommandType.RequestCancelExternalWorkflowExecution => c.RequestCancelExternalWorkflowExecutionCommandAttributes?.Namespace,
                _ => null,
            };
#pragma warning restore CS0612
            if (string.IsNullOrEmpty(ns) || targets?.ContainsKey(ns) == true)
            {
                continue;
            }
            targets ??= new Dictionary<string, RealmId>(StringComparer.Ordinal);
            targets[ns] = await RealmAsync(ns, context);
        }
        return targets;
    }

    /// <summary>Turn'ün komutlarındaki search attribute adları (şema yalnızca varsa okunur).</summary>
    private static HashSet<string> SearchAttributeNames(IEnumerable<Temporalio.Api.Command.V1.Command> commands)
    {
        var names = new HashSet<string>(StringComparer.Ordinal);
        foreach (var c in commands)
        {
            var attributes = c.CommandType switch
            {
                CommandType.UpsertWorkflowSearchAttributes => c.UpsertWorkflowSearchAttributesCommandAttributes?.SearchAttributes,
                CommandType.StartChildWorkflowExecution => c.StartChildWorkflowExecutionCommandAttributes?.SearchAttributes,
                CommandType.ContinueAsNewWorkflowExecution => c.ContinueAsNewWorkflowExecutionCommandAttributes?.SearchAttributes,
                _ => null,
            };
            if (attributes is not null)
            {
                names.UnionWith(attributes.IndexedFields.Keys);
            }
        }
        return names;
    }

    public override Task<RespondWorkflowTaskCompletedResponse> RespondWorkflowTaskCompleted(RespondWorkflowTaskCompletedRequest request, ServerCallContext context) =>
        RoutedAsync(context, () => RespondWorkflowTaskCompletedLocalAsync(request, context), (client, options) => client.RespondWorkflowTaskCompletedAsync(request, options));

    private async Task<RespondWorkflowTaskCompletedResponse> RespondWorkflowTaskCompletedLocalAsync(RespondWorkflowTaskCompletedRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        var token = await ReadLiveTokenAsync(request.TaskToken, TurnToken, request.Namespace, context);
        string? stickyQueue = node.Options.StickyExecution ? request.StickyAttributes?.WorkerTaskQueue?.Name : null;
        Require(string.IsNullOrEmpty(stickyQueue) || IsValidStickyName(stickyQueue), "Invalid sticky task queue name.");
        var engine = await EngineAsync(FlowOf(token), context);
        var completion = new TurnCompletion([.. request.Commands], request.Identity)
        {
            SdkMetadata = request.SdkMetadata,
            MeteringMetadata = request.MeteringMetadata,
            Messages = [.. request.Messages],
            // Temporal: sticky öznitelikleri yoksa sticky kapanır.
            StickyQueue = stickyQueue,
            DiscardSpeculativeWithEvents = request.Capabilities?.DiscardSpeculativeWorkflowTaskWithEvents == true,
            ForceNewTurn = request.ForceCreateNewWorkflowTask,
            ReturnNewTurn = request.ReturnNewWorkflowTask,
            EagerActivities = node.Options.EagerActivityExecution,
            StartedTime = StartedTimeOf(token),
            StickyScheduleToStart = PositiveOrNull(request.StickyAttributes?.ScheduleToStartTimeout) ?? TimeSpan.Zero,
            SearchAttributeSchema = SearchAttributeNames(request.Commands) is { Count: > 0 } names
                ? await node.SearchAttributes.GetAsync(FlowOf(token).Realm, names, context.CancellationToken, force: peers.IsForwarded(context))
                : null,
            TargetRealms = await TargetRealmsAsync(request.Commands, context),
            NexusEndpoints = await NexusEndpointsAsync(request.Commands, context),
        };
        var result = await engine.CompleteTurnAsync(FlowOf(token), token.StartedEventId, completion, request.QueryResults, context.CancellationToken);
        return result.Status switch
        {
            // Spekülatif turn atıldıysa worker olay sayacını geri alır (Temporal: reset_history_event_id).
            FlowCallStatus.Ok => new RespondWorkflowTaskCompletedResponse
            {
                ResetHistoryEventId = result.ResetHistoryEventId,
                // Yeni turn aynı yazıda başlatıldıysa worker'a burada döner (Temporal: workflow_task).
                WorkflowTask = result.InlineTurn is { } inline ? await InlineTaskAsync(engine, token, inline) : null,
                // Aynı yazıda başlatılan eager activity'ler (Temporal: activity_tasks): worker poll etmeden çalıştırır.
                ActivityTasks =
                {
                    (result.EagerSteps ?? []).Select(step => ActivityTask(token.RealmName,
                        new StartedStep(FlowOf(token), result.WorkflowType ?? "", step, step.StartedTime.ToDateTimeOffset())
                        {
                            Priority = Priorities.Merge(result.RunPriority, step.Scheduled.Priority),
                        })),
                },
            },
            // Temporal gibi: başarısızlık yazıldı, runner hatayı görüp önbelleğini atmalı.
            // sdk-core "UnhandledCommand" metnini sessiz yola sokar (bekleyen olaylar var: yeniden çalış); diğerleri uyarıyla.
            FlowCallStatus.Rejected when result.Rejection is { HeartbeatTimedOut: true } =>
                throw new RpcException(new Status(StatusCode.NotFound, "workflow task heartbeat timeout")),
            FlowCallStatus.Paused => throw new RpcException(new Status(StatusCode.FailedPrecondition,
                "Workflow is paused and force create new workflow task is not allowed.")),
            FlowCallStatus.Rejected => throw new RpcException(new Status(StatusCode.InvalidArgument,
                result.Rejection is { Cause: WorkflowTaskFailedCause.UnhandledCommand } ? "UnhandledCommand" : result.Rejection?.Message ?? "Workflow task rejected.")),
            _ => throw TaskFailure(result.Status, "Workflow task"),
        };
    }

    /// <summary>
    /// Aynı yazıda başlatılan turn'ün task'ı. Kurulamazsa Unavailable: turn başladı ama runner'a ulaşmadı; runner run'ı
    /// atar, turn tamamlama süresiyle yeniden denenir (Temporal: kayıttan sonra hata döner).
    /// </summary>
    private static async Task<PollWorkflowTaskQueueResponse> InlineTaskAsync(FlowEngine engine, TaskToken token, InlineTurn inline)
    {
        using var read = new CancellationTokenSource(TimeSpan.FromSeconds(10)); // turn başladı: çağıranın iptaline bağlı değil
        try
        {
            return TurnTask(token.RealmName, await FlowTaskStarter.InlineTurnAsync(engine, FlowOf(token), inline, read.Token), "");
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            throw new RpcException(new Status(StatusCode.Unavailable, "The new workflow task could not be returned; it will be retried."));
        }
    }

    public override Task<RespondWorkflowTaskFailedResponse> RespondWorkflowTaskFailed(RespondWorkflowTaskFailedRequest request, ServerCallContext context) =>
        RoutedAsync(context, () => RespondWorkflowTaskFailedLocalAsync(request, context), (client, options) => client.RespondWorkflowTaskFailedAsync(request, options));

    private async Task<RespondWorkflowTaskFailedResponse> RespondWorkflowTaskFailedLocalAsync(RespondWorkflowTaskFailedRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        var token = await ReadLiveTokenAsync(request.TaskToken, TurnToken, request.Namespace, context);
        var engine = await EngineAsync(FlowOf(token), context);
        var result = await engine.UpdateAsync(FlowOf(token),
            (m, now) => m.FailTurnByRunner(token.StartedEventId, request.Cause, request.Failure, request.Identity, now, StartedTimeOf(token)),
            context.CancellationToken);
        return result.Status == FlowCallStatus.Ok ? new RespondWorkflowTaskFailedResponse() : throw TaskFailure(result.Status, "Workflow task");
    }

    // ------------------------------------------------------------------ activity task'ları

    public override async Task<PollActivityTaskQueueResponse> PollActivityTaskQueue(PollActivityTaskQueueRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        string ns = NamespaceOf(request.Namespace);
        Require(!string.IsNullOrEmpty(request.TaskQueue?.Name), "TaskQueue is required.");
        var (response, started) = await PollLaneAsync(ns, request.TaskQueue!.Name, LaneKind.Step, request.Identity, context,
            (client, options) => client.PollActivityTaskQueueAsync(request, options), request.TaskQueueMetadata?.MaxTasksPerSecond ?? 0);
        if (response is not null)
        {
            return response;
        }
        if (started is not StartedStep step)
        {
            return new PollActivityTaskQueueResponse();
        }

        var task = ActivityTask(ns, step);
        task.PollerScalingDecision = ScalingDecision(step);
        return task;
    }

    /// <summary>Başlatılmış step'in activity task'ı (poll yanıtı ve eager activity için ortak).</summary>
    private static PollActivityTaskQueueResponse ActivityTask(string ns, StartedStep step)
    {
        var scheduled = step.Step.Scheduled;
        // Standalone activity'de workflow yok: yürütmenin run kimliği activity_run_id'de (Temporal gibi).
        bool standalone = FlowMachine.IsActivityFlowId(step.Flow.FlowId);
        return new PollActivityTaskQueueResponse
        {
            TaskToken = Token(ns, step.Flow, StepToken, step.Step.ScheduledEventId, 0, step.Step.Attempt),
            WorkflowNamespace = ns,
            WorkflowType = standalone ? null : new WorkflowType { Name = step.WorkflowType },
            WorkflowExecution = standalone ? null : Execution(step.Flow),
            ActivityRunId = standalone ? step.Flow.RunId.ToString() : "",
            ActivityType = scheduled.ActivityType,
            ActivityId = step.Step.ActivityId,
            Header = scheduled.Header,
            Input = scheduled.Input,
            ScheduledTime = step.Step.ScheduledTime,
            CurrentAttemptScheduledTime = step.Step.AttemptScheduledTime ?? step.Step.ScheduledTime,
            HeartbeatDetails = step.Step.HeartbeatDetails, // önceki denemenin son heartbeat'i (ilerlemeden devam)
            StartedTime = Timestamp.FromDateTimeOffset(step.StartedTime),
            Attempt = step.Step.Attempt,
            ScheduleToCloseTimeout = scheduled.ScheduleToCloseTimeout ?? new Duration(), // TypeScript SDK boş süreyi kabul etmez (Temporal boşsa 0 ya da run süresi yazar)
            StartToCloseTimeout = scheduled.StartToCloseTimeout ?? new Duration(),
            HeartbeatTimeout = scheduled.HeartbeatTimeout,
            RetryPolicy = scheduled.RetryPolicy,
            Priority = step.Priority ?? scheduled.Priority, // Temporal: Merge(run, activity)
        };
    }

    public override Task<RespondActivityTaskCompletedResponse> RespondActivityTaskCompleted(RespondActivityTaskCompletedRequest request, ServerCallContext context) =>
        RoutedAsync(context, () => RespondActivityTaskCompletedLocalAsync(request, context), (client, options) => client.RespondActivityTaskCompletedAsync(request, options));

    private async Task<RespondActivityTaskCompletedResponse> RespondActivityTaskCompletedLocalAsync(RespondActivityTaskCompletedRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        RequireIdentity(request.Identity);
        var token = await ReadLiveTokenAsync(request.TaskToken, StepToken, request.Namespace, context);
        await UpdateStepAsync(token, (m, now) => m.CompleteStep(token.ScheduledEventId, request.Result, request.Identity, now, token.Attempt), context);
        return new RespondActivityTaskCompletedResponse();
    }

    public override Task<RespondActivityTaskFailedResponse> RespondActivityTaskFailed(RespondActivityTaskFailedRequest request, ServerCallContext context) =>
        RoutedAsync(context, () => RespondActivityTaskFailedLocalAsync(request, context), (client, options) => client.RespondActivityTaskFailedAsync(request, options));

    private async Task<RespondActivityTaskFailedResponse> RespondActivityTaskFailedLocalAsync(RespondActivityTaskFailedRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        RequireIdentity(request.Identity);
        var token = await ReadLiveTokenAsync(request.TaskToken, StepToken, request.Namespace, context);
        await UpdateStepAsync(token, (m, now) => m.FailStep(token.ScheduledEventId,
            request.Failure ?? new Temporalio.Api.Failure.V1.Failure(), request.Identity, now, token.Attempt, request.LastHeartbeatDetails), context);
        return new RespondActivityTaskFailedResponse();
    }

    public override Task<RespondActivityTaskCanceledResponse> RespondActivityTaskCanceled(RespondActivityTaskCanceledRequest request, ServerCallContext context) =>
        RoutedAsync(context, () => RespondActivityTaskCanceledLocalAsync(request, context), (client, options) => client.RespondActivityTaskCanceledAsync(request, options));

    private async Task<RespondActivityTaskCanceledResponse> RespondActivityTaskCanceledLocalAsync(RespondActivityTaskCanceledRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        RequireIdentity(request.Identity);
        var token = await ReadLiveTokenAsync(request.TaskToken, StepToken, request.Namespace, context);
        await UpdateStepAsync(token, (m, now) => m.CancelStep(token.ScheduledEventId, request.Details, request.Identity, now, token.Attempt), context);
        return new RespondActivityTaskCanceledResponse();
    }

    /// <summary>
    /// Heartbeat kaydedilir (heartbeat zaman aşımı buna göre ölçülür; ayrıntı sonraki denemeye taşınır). Yanıt iptal
    /// isteğini taşır.
    /// </summary>
    public override Task<RecordActivityTaskHeartbeatResponse> RecordActivityTaskHeartbeat(RecordActivityTaskHeartbeatRequest request, ServerCallContext context) =>
        RoutedAsync(context, () => RecordActivityTaskHeartbeatLocalAsync(request, context), (client, options) => client.RecordActivityTaskHeartbeatAsync(request, options));

    private async Task<RecordActivityTaskHeartbeatResponse> RecordActivityTaskHeartbeatLocalAsync(RecordActivityTaskHeartbeatRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        var token = await ReadLiveTokenAsync(request.TaskToken, StepToken, request.Namespace, context);
        var engine = await EngineAsync(FlowOf(token), context);
        StepHeartbeatSignal signal = default;
        var result = await engine.UpdateAsync(FlowOf(token),
            (m, now) => m.RecordStepHeartbeat(token.ScheduledEventId, request.Details, now, out signal, token.Attempt),
            context.CancellationToken);
        return result.Status switch
        {
            FlowCallStatus.Ok => new RecordActivityTaskHeartbeatResponse { CancelRequested = signal.CancelRequested, ActivityPaused = signal.Paused, ActivityReset = signal.Reset },
            FlowCallStatus.Invalid => throw new RpcException(new Status(StatusCode.InvalidArgument, "Heartbeat details exceed size limit.")),
            _ => throw TaskFailure(result.Status, "Activity task"),
        };
    }

    // ------------------------------------------------------------------ history

    /// <summary>
    /// History, run'a bağlı bir jetonla <c>MaximumPageSize</c> (verilmezse ya da büyükse <see cref="MaxHistoryPageSize"/>)
    /// olaylık sayfalarla döner. <c>CloseEvent</c> yalnızca kapanış olayını okur (beklemesiz istekte duraklatılmış run için Temporal gibi son olayı; bekleyen istek kapanışı bekler). <c>WaitNewEvent</c> + <c>CloseEvent</c> (istemcinin sonucu beklemesi):
    /// çalıştırma kapanana ya da süre dolana kadar bekler; süre dolarsa boş sayfa ve aynı isteği tekrarlatan bir sayfa
    /// jetonu döner.
    /// </summary>
    public override Task<GetWorkflowExecutionHistoryResponse> GetWorkflowExecutionHistory(GetWorkflowExecutionHistoryRequest request, ServerCallContext context) =>
        request.WaitNewEvent
            ? RoutedLongPollAsync(context, () => GetWorkflowExecutionHistoryLocalAsync(request, context),
                (client, options) => client.GetWorkflowExecutionHistoryAsync(request, options),
                () => DrainedHistoryPage(request))
            : RoutedAsync(context, () => GetWorkflowExecutionHistoryLocalAsync(request, context), (client, options) => client.GetWorkflowExecutionHistoryAsync(request, options));

    /// <summary>Bekleyen history isteğinin kapanışta döndüğü boş sayfa (yereldeki boşaltma dalıyla aynı jeton).</summary>
    private static GetWorkflowExecutionHistoryResponse DrainedHistoryPage(GetWorkflowExecutionHistoryRequest request) => new()
    {
        History = new History(),
        NextPageToken = request.HistoryEventFilterType == HistoryEventFilterType.CloseEvent ? ByteString.CopyFromUtf8("wait") : request.NextPageToken,
    };

    private async Task<GetWorkflowExecutionHistoryResponse> GetWorkflowExecutionHistoryLocalAsync(GetWorkflowExecutionHistoryRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        Require(!string.IsNullOrEmpty(request.Execution?.WorkflowId), "Execution.WorkflowId is required.");
        if (FlowMachine.IsSystemFlowId(request.Execution!.WorkflowId))
        {
            // Sayfa jetonlu istek ResolveRunAsync'i atlar: sistem flow'u burada da bulunamaz.
            throw new RpcException(new Status(StatusCode.NotFound, "workflow execution not found"));
        }
        var realm = await RealmAsync(request.Namespace, context);
        var execution = request.Execution!;
        var engine = await EngineAsync(realm, execution.WorkflowId, context);
        bool closeOnly = request.HistoryEventFilterType == HistoryEventFilterType.CloseEvent;
        if (!closeOnly && request.NextPageToken.Span.StartsWith(TurnHistoryPrefixBytes))
        {
            return await TurnHistoryPageAsync(engine, realm, execution, request, context);
        }
        // Sayfa jetonu run'a bağlıdır: run verilmeden sayfalanırken araya continue-as-new ya da reset girse de sonraki
        // sayfalar aynı run'dan gelir (Temporal da jetonda run kimliğini taşır).
        var (tokenRun, from, fromTxn) = closeOnly ? (null, 1, null) : HistoryPageStart(request.NextPageToken, HistoryPagePrefix);
        if (tokenRun is { } pinned && !string.IsNullOrEmpty(execution.RunId) && ParseRunId(execution.RunId) != pinned)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "NextPageToken belongs to another run."));
        }
        var flow = tokenRun is { } run ? new FlowRef(realm, execution.WorkflowId, run) : await ResolveRunAsync(engine, realm, execution, context);
        if (request.WaitNewEvent && !closeOnly)
        {
            // Temporal: sayfanın başı history'nin sonundaysa ve run sürüyorsa yeni bir olay (ya da kapanış) beklenir; süre
            // dolarsa boş sayfa ve aynı jeton döner (istemci yeniden sorar).
            var deadline = HistoryPollDeadline(context);
            using var wake = CancellationTokenSource.CreateLinkedTokenSource(context.CancellationToken, node.Draining);
            while (true)
            {
                using var watch = engine.WatchChange(flow);
                var (next, running) = await engine.ReadAsync(flow, static m => (m.NextEventId, m.IsRunning), context.CancellationToken);
                if (next == 0 || from < next || !running)
                {
                    break;
                }
                var left = deadline - node.Options.Time.GetUtcNow();
                if (left <= TimeSpan.Zero || node.IsDraining) // kapanışta beklemeden döner (istemci başka düğümde sorar)
                {
                    return new GetWorkflowExecutionHistoryResponse { History = new History(), NextPageToken = request.NextPageToken };
                }
                await WaitForSignalAsync(watch, left, wake.Token, context.CancellationToken);
            }
        }
        if (request.WaitNewEvent && closeOnly)
        {
            var deadline = HistoryPollDeadline(context);
            using var wake = CancellationTokenSource.CreateLinkedTokenSource(context.CancellationToken, node.Draining);
            while (true)
            {
                // Önce izleyici, sonra durum: arada commit edilen kapanış kaçmaz. Kapanış bu düğümde commit edilince hemen
                // uyanılır; bildirim gelmeyen durumlar (cell devri) için durum en geç HistoryRecheck'te yeniden okunur.
                using var watch = engine.WatchClose(flow);
                if (!await engine.ReadAsync(flow, m => m.IsRunning, context.CancellationToken))
                {
                    break;
                }
                var left = deadline - node.Options.Time.GetUtcNow();
                if (left <= TimeSpan.Zero || node.IsDraining) // kapanışta beklemeden döner (istemci başka düğümde sorar)
                {
                    return new GetWorkflowExecutionHistoryResponse { History = new History(), NextPageToken = ByteString.CopyFromUtf8("wait") };
                }
                await WaitForSignalAsync(watch, left, wake.Token, context.CancellationToken);
            }
        }

        if (closeOnly)
        {
            // Yalnızca son düğüm okunur (SDK'ların GetResult'u ve arayüz bu yolu kullanır; bütün history okunmaz). Okuma bir
            // düğüm başından başlamalı: kapanış olayı çok olaylı bir düğümün sonunda olabilir.
            var (next, lastNode, paused, nexus) = await engine.ReadAsync(flow,
                static m => (m.NextEventId, m.Info.LastJournalNodeId, m.IsRunning && m.IsPaused, m.Info.NexusSerializationContext),
                context.CancellationToken);
            if (next == 0)
            {
                throw new RpcException(new Status(StatusCode.NotFound, "workflow execution not found"));
            }
            var last = await engine.ReadHistoryAsync(flow, lastNode is > 0 && lastNode < next ? lastNode : 1, next, context.CancellationToken)
                ?? throw new RpcException(new Status(StatusCode.NotFound, "workflow execution not found"));
            var closed = new History();
            // Temporal yalnızca RUNNING durumunu çalışıyor sayar: duraklatılmış run'da son olay döner (CLI describe onu okur).
            if (last.Count > 0 && (IsCloseEvent(last[^1].EventType) || paused))
            {
                closed.Events.Add(last[^1]);
            }
            // SDK sonucu bununla çözer: kapanış olayı başlatan Nexus çağrısının adlarını taşımaz.
            return new GetWorkflowExecutionHistoryResponse { History = closed, PropagatedNexusSerializationContext = nexus };
        }
        // Temporal: sayfa boyu verilmezse ya da sınırı aşarsa sınır kullanılır (tek yanıtta bütün history yok). Sayfalar bütün
        // journal düğümlerinden oluşur: sonraki sayfa bir düğüm başından okunur.
        var page = await ReadHistoryPageAsync(() => engine.ReadHistoryPageAsync(flow, from, fromTxn, PageSize(request.MaximumPageSize), context.CancellationToken));
        var response = new GetWorkflowExecutionHistoryResponse
        {
            History = new History { Events = { page.Events } },
            PropagatedNexusSerializationContext = from == 1 && page.Events.Count > 0
                ? page.Events[0].WorkflowExecutionStartedEventAttributes?.PropagatedNexusSerializationContext : null,
        };
        if (page.Next is { } nextFrom)
        {
            response.NextPageToken = HistoryPageToken(HistoryPagePrefix, flow.RunId, nextFrom, page.NextTxn!.Value);
        }
        else if (request.WaitNewEvent)
        {
            // Sona varıldı: run sürüyorsa (ya da okuma sırasında yeni olay geldiyse) istemci bir sonraki olayı bekleyerek sorar.
            var (next, running) = await engine.ReadAsync(flow, static m => (m.NextEventId, m.IsRunning), context.CancellationToken);
            if (running || next > page.Resume)
            {
                response.NextPageToken = HistoryPageToken(HistoryPagePrefix, flow.RunId, page.Resume, page.ResumeTxn);
            }
        }
        return response;
    }

    /// <summary>History long poll'unun son anı: en çok <see cref="HistoryLongPoll"/>, çağıranın süresinden bir saniye önce.</summary>
    private DateTimeOffset HistoryPollDeadline(ServerCallContext context)
    {
        var wait = HistoryLongPoll;
        if (context.Deadline != DateTime.MaxValue && context.Deadline - DateTime.UtcNow - TimeSpan.FromSeconds(1) < wait)
        {
            wait = context.Deadline - DateTime.UtcNow - TimeSpan.FromSeconds(1);
        }
        return node.Options.Time.GetUtcNow() + wait;
    }

    /// <summary>
    /// Bildirimi en çok <paramref name="left"/> ve <see cref="HistoryRecheck"/> kadar bekler; çağıran sonra durumu yeniden okur.
    /// Sürenin dolması olağandır, istisna fırlatılmaz (binlerce bekleyende pahalı). <paramref name="wake"/> istemcinin iptaline
    /// ve düğümün kapanışına bağlıdır: kapanışta hemen dönülür, istemci iptalinde atılır.
    /// </summary>
    private async Task WaitForSignalAsync(FlowCloseWatch watch, TimeSpan left, CancellationToken wake, CancellationToken ct)
    {
        await watch.Closed.WaitAsync(left < HistoryRecheck ? left : HistoryRecheck, node.Options.Time, wake)
            .ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        ct.ThrowIfCancellationRequested();
    }

    /// <summary>
    /// History tersten (en yeni olay başta; Temporal arayüzü son olayları böyle okur), run'a bağlı jetonla
    /// <c>MaximumPageSize</c> olaylık sayfalarla.
    /// </summary>
    public override Task<GetWorkflowExecutionHistoryReverseResponse> GetWorkflowExecutionHistoryReverse(GetWorkflowExecutionHistoryReverseRequest request,
        ServerCallContext context) =>
        RoutedAsync(context, () => GetWorkflowExecutionHistoryReverseLocalAsync(request, context),
            (client, options) => client.GetWorkflowExecutionHistoryReverseAsync(request, options));

    private async Task<GetWorkflowExecutionHistoryReverseResponse> GetWorkflowExecutionHistoryReverseLocalAsync(GetWorkflowExecutionHistoryReverseRequest request,
        ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        Require(!string.IsNullOrEmpty(request.Execution?.WorkflowId), "Execution.WorkflowId is required.");
        if (FlowMachine.IsSystemFlowId(request.Execution!.WorkflowId))
        {
            // Sayfa jetonlu istek ResolveRunAsync'i atlar: sistem flow'u burada da bulunamaz.
            throw new RpcException(new Status(StatusCode.NotFound, "workflow execution not found"));
        }
        var realm = await RealmAsync(request.Namespace, context);
        var execution = request.Execution!;
        var engine = await EngineAsync(realm, execution.WorkflowId, context);
        var (tokenRun, before, beforeTxn) = HistoryPageStart(request.NextPageToken, HistoryReversePagePrefix);
        if (tokenRun is { } pinned && !string.IsNullOrEmpty(execution.RunId) && ParseRunId(execution.RunId) != pinned)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "NextPageToken belongs to another run."));
        }
        var flow = tokenRun is { } run ? new FlowRef(realm, execution.WorkflowId, run) : await ResolveRunAsync(engine, realm, execution, context);
        var page = await ReadHistoryPageAsync(() => engine.ReadHistoryPageReverseAsync(flow, tokenRun is null ? null : before, beforeTxn,
            PageSize(request.MaximumPageSize), context.CancellationToken));
        var response = new GetWorkflowExecutionHistoryReverseResponse { History = new History { Events = { page.Events } } };
        if (page.Next is { } next)
        {
            response.NextPageToken = HistoryPageToken(HistoryReversePagePrefix, flow.RunId, next, page.NextTxn!.Value);
        }
        return response;
    }

    /// <summary>
    /// Workflow task geçmişinin sonraki sayfası (poll yanıtının jetonuyla; Temporal: HistoryContinuation). Aralık turn'ün
    /// başlatma olayında biter; son sayfaya journal'da olmayan (spekülatif turn'ün) olaylar eklenir. Yeni olay beklenmez.
    /// </summary>
    private static async Task<GetWorkflowExecutionHistoryResponse> TurnHistoryPageAsync(FlowEngine engine, RealmId realm, WorkflowExecution execution,
        GetWorkflowExecutionHistoryRequest request, ServerCallContext context)
    {
        Seyir.Protocol.Node.HistoryContinuation continuation;
        try
        {
            continuation = Protocol.Node.HistoryContinuation.Parser.ParseFrom(request.NextPageToken.Span[TurnHistoryPrefixBytes.Length..]);
        }
        catch (InvalidProtocolBufferException)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "Invalid NextPageToken."));
        }
        if (!Guid.TryParse(continuation.RunId, out var run) || continuation.FromEventId < 1 || continuation.EndEventId <= continuation.FromEventId
            || (!string.IsNullOrEmpty(execution.RunId) && ParseRunId(execution.RunId) != run))
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "Invalid NextPageToken."));
        }
        var flow = new FlowRef(realm, execution.WorkflowId, run);
        var page = await ReadHistoryPageAsync(() => engine.ReadHistoryPageAsync(flow, continuation.FromEventId, continuation.AnchorTxnId,
            PageSize(request.MaximumPageSize), context.CancellationToken, continuation.EndEventId));
        var response = new GetWorkflowExecutionHistoryResponse { History = new History { Events = { page.Events } } };
        if (page.Next is { } next)
        {
            var rest = continuation.Clone();
            rest.FromEventId = next;
            rest.AnchorTxnId = page.NextTxn!.Value;
            response.NextPageToken = TurnHistoryToken(rest);
        }
        else
        {
            // Turn bu arada normal turn'e çevrildiyse olayları journal'dadır: yalnızca okunmayanlar eklenir.
            long last = page.Events.Count > 0 ? page.Events[^1].EventId : continuation.FromEventId - 1;
            response.History.Events.Add(continuation.Transient.Where(e => e.EventId > last && e.EventId < continuation.EndEventId));
        }
        return response;
    }

    private static ByteString TurnHistoryToken(Seyir.Protocol.Node.HistoryContinuation continuation)
    {
        var bytes = new byte[TurnHistoryPrefixBytes.Length + continuation.CalculateSize()];
        TurnHistoryPrefixBytes.CopyTo(bytes);
        continuation.WriteTo(bytes.AsSpan(TurnHistoryPrefixBytes.Length));
        return ByteString.CopyFrom(bytes);
    }

    /// <summary>Workflow task geçmişinin devam jetonunun öneki (ardından HistoryContinuation baytları).</summary>
    private static ReadOnlySpan<byte> TurnHistoryPrefixBytes => "seyir-turn-history:"u8;

    private static int PageSize(int requested) => requested is > 0 and <= MaxHistoryPageSize ? requested : MaxHistoryPageSize;

    private static async Task<HistoryPage> ReadHistoryPageAsync(Func<ValueTask<HistoryPage?>> read)
    {
        try
        {
            return await read() ?? throw new RpcException(new Status(StatusCode.NotFound, "workflow execution not found"));
        }
        catch (HistoryPageStartException)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "Invalid NextPageToken."));
        }
    }

    private static ByteString HistoryPageToken(string prefix, Guid run, long eventId, long txn) =>
        ByteString.CopyFromUtf8(string.Create(CultureInfo.InvariantCulture, $"{prefix}{run:N}:{eventId}:{txn}"));

    /// <summary>Bir history sayfasının en çok olay sayısı (Temporal: frontend.historyMaxPageSize).</summary>
    public const int MaxHistoryPageSize = 1000;

    private const string HistoryPagePrefix = "seyir-history:";
    private const string HistoryReversePagePrefix = "seyir-history-reverse:";

    /// <summary>Sayfa jetonundaki run ve olay kimliği (ileri: ilk olay, tersten: üst sınır; boş jeton: run yok, baştan).</summary>
    private static (Guid? Run, long From, long? Txn) HistoryPageStart(ByteString token, string prefix)
    {
        if (token.IsEmpty)
        {
            return (null, 1, null);
        }
        // <önek><run>:<olay>:<txn>: sonraki okuma o txn'e bağlanır (sahipsiz journal düğümleri karışmaz).
        string text = token.ToStringUtf8();
        string[] parts = text.StartsWith(prefix, StringComparison.Ordinal) ? text[prefix.Length..].Split(':') : [];
        return parts.Length == 3
               && Guid.TryParseExact(parts[0], "N", out var run)
               && long.TryParse(parts[1], NumberStyles.None, CultureInfo.InvariantCulture, out long from) && from >= 1
               && long.TryParse(parts[2], NumberStyles.None, CultureInfo.InvariantCulture, out long txn)
            ? (run, from, txn)
            : throw new RpcException(new Status(StatusCode.InvalidArgument, "Invalid NextPageToken."));
    }

    /// <summary>
    /// Worker kapanışı (Temporal: sticky kuyruğun bölümünü boşaltır). Sticky lane'i sahibinde kapatır; bellekteki işleri
    /// normal kuyruğa geçer ve sonraki turn'ler bekletilmeden normal kuyruğa gider. En iyi çaba: hata dönmez.
    /// </summary>
    public override async Task<ShutdownWorkerResponse> ShutdownWorker(ShutdownWorkerRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        try
        {
            await ShutdownStickyAsync(request, context);
        }
        finally
        {
            await RecordShutdownHeartbeatAsync(request, context);
        }
        return new ShutdownWorkerResponse();
    }

    private async ValueTask ShutdownStickyAsync(ShutdownWorkerRequest request, ServerCallContext context)
    {
        if (string.IsNullOrEmpty(request.StickyTaskQueue) || !LanePartitions.IsValidName(request.StickyTaskQueue))
        {
            return;
        }
        if (await node.Namespaces.FindAsync(NamespaceOf(request.Namespace), context.CancellationToken) is not { } registered)
        {
            return;
        }
        var key = new LaneKey(registered.Id, request.StickyTaskQueue, LaneKind.StickyTurn);
        try
        {
            var route = await RouteLaneAsync(key, context);
            if (route.IsLocal)
            {
                (await LanesAsync(context)).Remove(key);
            }
            else if (route.OwnerAddress is { } owner && !peers.IsForwarded(context))
            {
                await peers.ForwardAsync(owner, context, (client, options) => client.ShutdownWorkerAsync(request, options));
            }
        }
        catch (Exception ex) when (ex is RpcException or NodeUnavailableException or OperationCanceledException)
        {
            // Lane kapanmadıysa da işler sticky alarmıyla normal kuyruğa geçer.
        }
    }

    /// <summary>
    /// Sticky'yi kapatır (Temporal: ResetStickyTaskQueue; worker run'ı önbelleğinden attı). Sticky yoksa da başarılı.
    /// </summary>
    public override Task<ResetStickyTaskQueueResponse> ResetStickyTaskQueue(ResetStickyTaskQueueRequest request, ServerCallContext context) =>
        RoutedAsync(context, () => ResetStickyTaskQueueLocalAsync(request, context), (client, options) => client.ResetStickyTaskQueueAsync(request, options));

    private async Task<ResetStickyTaskQueueResponse> ResetStickyTaskQueueLocalAsync(ResetStickyTaskQueueRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        var result = await UpdateExecutionAsync(request.Namespace, request.Execution, "", (m, _) => m.ResetSticky(), context);
        return result.Status switch
        {
            FlowCallStatus.Ok or FlowCallStatus.Stale => new ResetStickyTaskQueueResponse(),
            _ => throw ExecutionFailure(result.Status),
        };
    }

    // ------------------------------------------------------------------ yardımcılar

    /// <summary>Sticky kuyruk adı geçerli mi: ayrılmış önekle başlamıyor ve kimlik boyut sınırında.</summary>
    private bool IsValidStickyName(string name) => LanePartitions.IsValidName(name)
        && System.Text.Encoding.UTF8.GetByteCount(name) <= node.Options.Engine.MachineLimits.MaxIdBytes;

    private async ValueTask IdleAsync(ServerCallContext context, TimeSpan? max = null)
    {
        var wait = max ?? node.Options.LongPollTimeout;
        if (context.Deadline != DateTime.MaxValue && context.Deadline - DateTime.UtcNow - TimeSpan.FromSeconds(2) < wait)
        {
            wait = context.Deadline - DateTime.UtcNow - TimeSpan.FromSeconds(2);
        }
        if (wait <= TimeSpan.Zero || node.IsDraining)
        {
            return;
        }
        using var cancel = CancellationTokenSource.CreateLinkedTokenSource(context.CancellationToken, node.Draining);
        try
        {
            await Task.Delay(wait, node.Options.Time, cancel.Token);
        }
        catch (OperationCanceledException) when (cancel.IsCancellationRequested)
        {
            // istemci gitti ya da düğüm kapanıyor
        }
    }

    /// <summary>Sıfır ya da yok: ayarlanmamış (Go/Java ayarsız süreyi 0 gönderir). Geçersiz süre InvalidArgument.</summary>
    private static TimeSpan? PositiveOrNull(Duration? d)
    {
        if (d is null)
        {
            return null;
        }
        if (d.Seconds < 0 || d.Nanos < 0 || d.Nanos > 999_999_999 || d.Seconds > 3_153_600_000L)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "Invalid duration."));
        }
        var t = d.ToTimeSpan();
        return t > TimeSpan.Zero ? t : null;
    }

    /// <summary>
    /// SDK'ların WorkflowAlreadyStarted hatası için beklediği zengin ayrıntı (grpc-status-details-bin). <paramref name="reuse"/>:
    /// çalışan run yok ama kapanmış run'ın ID'si politika gereği yeniden kullanılamıyor (Temporal ile aynı hata).
    /// </summary>
    private static RpcException AlreadyStarted(string workflowId, FlowCallResult existing, bool reuse = false)
    {
        var runId = existing.RunId;
        string message = reuse
            ? $"Workflow execution already finished and its ID cannot be reused by the WorkflowIdReusePolicy. WorkflowId: {workflowId}, RunId: {runId}."
            : $"Workflow execution is already running. WorkflowId: {workflowId}, RunId: {runId}.";
        var details = new Seyir.Protocol.Rpc.Status { Code = (int)StatusCode.AlreadyExists, Message = message };
        details.Details.Add(Any.Pack(new WorkflowExecutionAlreadyStartedFailure
        {
            RunId = runId.ToString(), StartRequestId = existing.StartRequestId ?? "", FirstExecutionRunId = existing.FirstRunId ?? "",
        }));
        var trailers = new Metadata { { "grpc-status-details-bin", details.ToByteArray() } };
        return new RpcException(new Status(StatusCode.AlreadyExists, message), trailers);
    }

    /// <summary>
    /// Poll'u task queue bölümünün sahibine yönlendirir. Lane bu düğümdeyse iş bekler ve (null, iş) döner; başka
    /// düğümdeyse poll'u iletir ve (yanıt, null) döner. Sahip bilinmiyorsa, iletilmiş poll'u bu düğüm sahiplenmiyorsa
    /// ya da düğüm kapanıyorsa kısa bekleyip boş yanıt döner (SDK sıcak döngüye girmeden yeniden poll eder).
    /// </summary>
    private async Task<(TResponse? Response, StartedTask? Started)> PollLaneAsync<TResponse>(string ns, string taskQueue, LaneKind kind,
        string identity, ServerCallContext context, Func<WorkflowService.WorkflowServiceClient, CallOptions, AsyncUnaryCall<TResponse>> forward,
        double ratePerSecond = 0)
        where TResponse : class, new()
    {
        Require(LanePartitions.IsValidName(taskQueue), "TaskQueue name is reserved.");
        if (node.IsDraining)
        {
            return (new TResponse(), null); // kapanış: poll'lar hemen boş döner, düğüm beklemeden durabilsin
        }
        int partition = kind == LaneKind.StickyTurn ? 0 : peers.ForwardedPartition(context) ?? LanePartitions.Pick(); // sticky: bölümsüz
        var key = LanePartitions.KeyOf(await RealmAsync(ns, context), taskQueue, kind, partition);
        var route = await RouteLaneAsync(key, context);
        if (route.IsLocal)
        {
            return (null, await PollAsync((await LanesAsync(context)).Get(key), identity, ratePerSecond, context));
        }
        if (route.OwnerAddress is { } owner && !peers.IsForwarded(context))
        {
            using var cancel = CancellationTokenSource.CreateLinkedTokenSource(context.CancellationToken, node.Draining);
            try
            {
                return (await peers.ForwardAsync(owner, context, forward, partition, cancel.Token), null);
            }
            catch (RpcException) when (node.Draining.IsCancellationRequested && !context.CancellationToken.IsCancellationRequested)
            {
                return (new TResponse(), null); // bu düğüm kapanıyor: iletilmiş poll'u bırak
            }
        }
        await IdleAsync(context, NotOwnedPollWait);
        return (new TResponse(), null);
    }

    private async ValueTask<StartedTask?> PollAsync(Lane lane, string identity, double ratePerSecond, ServerCallContext context)
    {
        // Poll isteği başına yeni istek ID'si: aynı turn'ü başka bir poll'a ikinci kez vermez.
        var timeout = node.Options.LongPollTimeout;
        var remaining = context.Deadline == DateTime.MaxValue ? timeout : context.Deadline - DateTime.UtcNow - TimeSpan.FromSeconds(1);
        if (remaining < timeout)
        {
            timeout = remaining > TimeSpan.Zero ? remaining : TimeSpan.Zero;
        }
        var poll = new PollRequest(identity, Guid.CreateVersion7().ToString(), DateTime.UtcNow + timeout) { RatePerSecond = ratePerSecond };
        try
        {
            return await lane.PollAsync(poll, timeout, context.CancellationToken);
        }
        catch (OperationCanceledException) when (context.CancellationToken.IsCancellationRequested)
        {
            return null; // istemci gitti
        }
        catch (Exception ex) when (ex is TaskStartUnavailableException or LaneLostException or LaneUnavailableException or RpcException)
        {
            // RpcException: başka düğümün iç hatası; iç ayrıntı SDK'ya sızmasın, worker kalıcı hatayla durmasın.
            // İş backlog'da kaldı (flow'un sahibine ulaşılamadı ya da lane devredildi): SDK geri çekilip yeniden poll eder.
            throw new RpcException(new Status(StatusCode.Unavailable, "Task could not be delivered yet; retry."));
        }
    }

    private async ValueTask UpdateStepAsync(TaskToken token, Func<FlowMachine, DateTimeOffset, FlowOpResult> op, ServerCallContext context)
    {
        var engine = await EngineAsync(FlowOf(token), context);
        var result = await engine.UpdateAsync(FlowOf(token), op, context.CancellationToken);
        if (result.Status != FlowCallStatus.Ok)
        {
            throw TaskFailure(result.Status, "Activity task");
        }
    }

    /// <summary>Run ID'si verilmişse o çalıştırma, verilmemişse güncel çalıştırma (yoksa NotFound).</summary>
    /// <param name="standalone">Hedef standalone activity olabilir (activity'ye özgü yollar); değilse o alan bulunamaz.</param>
    private static async ValueTask<FlowRef> ResolveRunAsync(FlowEngine engine, RealmId realm, WorkflowExecution execution, ServerCallContext context,
        bool standalone = false)
    {
        if (standalone ? FlowMachine.IsScheduleFlowId(execution.WorkflowId) || FlowMachine.IsBatchFlowId(execution.WorkflowId) : FlowMachine.IsSystemFlowId(execution.WorkflowId))
        {
            throw new RpcException(new Status(StatusCode.NotFound, "workflow execution not found")); // standalone activity'nin alanı
        }
        if (!string.IsNullOrEmpty(execution.RunId))
        {
            return new FlowRef(realm, execution.WorkflowId, ParseRunId(execution.RunId));
        }
        var current = await engine.GetCurrentAsync(realm, execution.WorkflowId, context.CancellationToken)
            ?? throw new RpcException(new Status(StatusCode.NotFound, "workflow execution not found"));
        return new FlowRef(realm, execution.WorkflowId, current.RunId);
    }

    private static string NamespaceOf(string ns) => string.IsNullOrEmpty(ns) ? RealmNames.Default : ns;

    private static Guid ParseRunId(string runId) =>
        Guid.TryParse(runId, CultureInfo.InvariantCulture, out var id)
            ? id
            : throw new RpcException(new Status(StatusCode.InvalidArgument, $"Invalid RunId '{runId}'."));

    private static WorkflowExecution Execution(FlowRef flow) => new() { WorkflowId = flow.FlowId, RunId = flow.RunId.ToString() };

    private static ByteString Token(string ns, FlowRef flow, int kind, long scheduledEventId, long startedEventId, int attempt, long startedTimeTicks = 0) =>
        new TaskToken
        {
            StartedTimeTicks = startedTimeTicks,
            RealmName = ns,
            RealmId = flow.Realm.ToString(),
            FlowId = flow.FlowId,
            RunId = flow.RunId.ToString(),
            Kind = kind,
            ScheduledEventId = scheduledEventId,
            StartedEventId = startedEventId,
            Attempt = attempt,
        }.ToByteString();

    /// <summary>Jetondaki turn başlatma zamanı (eski jetonda yok).</summary>
    private static DateTimeOffset? StartedTimeOf(TaskToken token) =>
        token.StartedTimeTicks > 0 ? new DateTimeOffset(token.StartedTimeTicks, TimeSpan.Zero) : null;

    /// <summary>
    /// Jetonu okur ve namespace'inin silinmediğini doğrular (Temporal: jetonlu RPC'lerde namespace durumu denetlenir;
    /// silinmiş namespace NamespaceInvalidState). İstekteki namespace boşsa jetonunki kullanılır; doluysa jetonun realm'iyle
    /// aynı namespace olmalı (Temporal: NamespaceValidatorInterceptor). Jeton imzasız protobuf'tur, istemci her alanını
    /// yazabilir: karşılaştırma jetondaki ada değil, realm kimliğine göre yapılır.
    /// </summary>
    private async ValueTask<TaskToken> ReadLiveTokenAsync(ByteString bytes, int kind, string requestNamespace, ServerCallContext context)
    {
        var token = ReadToken(bytes, kind);
        var realm = new RealmId(Guid.ParseExact(token.RealmId, "N"));
        NamespaceRecord? record;
        NamespaceRecord? requested = null;
        // İletilmiş istekte karar giriş düğümünündür (orada sayıldı ya da reddedildi).
        bool check = !string.IsNullOrEmpty(requestNamespace) && !peers.IsForwarded(context);
        try
        {
            record = await node.Namespaces.FindAsync(realm, context.CancellationToken);
            // Sıcak yol: ad jetonun realm kaydının adıysa ek arama yok (kayıt adları realm başına tektir). Değilse ad
            // önbellekteki listeden kimliğe çevrilir; bilinmeyen ad tabloyu en çok MissRefreshInterval'da bir yeniden okutur.
            if (check && record?.Name != requestNamespace)
            {
                requested = await node.Namespaces.FindAsync(requestNamespace, context.CancellationToken);
            }
        }
        catch (Exception ex) when (NamespaceErrors.ToRpc(ex) is { } rpc)
        {
            throw rpc;
        }
        if (record is { State: NamespaceState.Deleted })
        {
            throw NamespaceErrors.ToRpc(new NamespaceInvalidStateException(record.Name, record.State,
                [NamespaceState.Registered, NamespaceState.Deprecated]))!;
        }
        if (check && record?.Name != requestNamespace && requested?.Id != realm)
        {
            bool enforced = node.Options.EnforceTokenNamespace;
            node.Events.TaskTokenNamespaceMismatch(context.Method, requestNamespace, record?.Name ?? token.RealmId, enforced);
            if (enforced)
            {
                throw new RpcException(new Status(StatusCode.InvalidArgument, "Operation requested with a token from a different namespace."));
            }
        }
        return token;
    }

    private static TaskToken ReadToken(ByteString bytes, int kind)
    {
        TaskToken token;
        try
        {
            token = TaskToken.Parser.ParseFrom(bytes);
        }
        catch (InvalidProtocolBufferException)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "Invalid task token."));
        }
        if (token.Kind != kind || !Guid.TryParseExact(token.RealmId, "N", out _) || !Guid.TryParse(token.RunId, CultureInfo.InvariantCulture, out _))
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "Invalid task token."));
        }
        return token;
    }

    /// <summary>Temporal: Identity length exceeds limit (kimlik olaya yazılır).</summary>
    private void RequireIdentity(string identity) =>
        Require(System.Text.Encoding.UTF8.GetByteCount(identity) <= node.Options.Engine.MachineLimits.MaxIdBytes, "Identity length exceeds limit.");

    private static FlowRef FlowOf(TaskToken token) =>
        new(new RealmId(Guid.ParseExact(token.RealmId, "N")), token.FlowId, Guid.Parse(token.RunId, CultureInfo.InvariantCulture));

    private static bool IsCloseEvent(EventType type) => type is EventType.WorkflowExecutionCompleted or EventType.WorkflowExecutionFailed
        or EventType.WorkflowExecutionTimedOut or EventType.WorkflowExecutionCanceled or EventType.WorkflowExecutionTerminated
        or EventType.WorkflowExecutionContinuedAsNew;

    private ValueTask<FlowEngine> EngineAsync(FlowRef flow, ServerCallContext context) => EngineAsync(flow.Realm, flow.FlowId, context);

    /// <summary>
    /// Flow'un motoru. Cell başka düğümdeyse ve istek henüz yönlendirilmemişse <see cref="ForwardToOwnerException"/>
    /// (<see cref="RoutedAsync{TResponse}"/> isteği sahibine iletir); düğüm kapanıyorsa ya da sahip bilinmiyorsa
    /// Unavailable: istemci yeniden dener. Her handler'da ilk iş budur: yönlendirme hiçbir yerel yan etkiden önce olur.
    /// </summary>
    private async ValueTask<FlowEngine> EngineAsync(RealmId realm, string flowId, ServerCallContext context)
    {
        try
        {
            return await node.EngineForAsync(realm, flowId, context.CancellationToken);
        }
        catch (CellNotOwnedException ex) when (ex.OwnerAddress is not null && !peers.IsForwarded(context))
        {
            throw new ForwardToOwnerException(ex.OwnerAddress);
        }
        catch (CellNotOwnedException)
        {
            // İç adres istemciye sızmasın.
            throw new RpcException(new Status(StatusCode.Unavailable, "Workflow execution is owned by another node that is not reachable yet; retry."));
        }
        catch (NodeUnavailableException ex)
        {
            throw new RpcException(new Status(StatusCode.Unavailable, ex.Message));
        }
    }

    /// <summary>
    /// Flow'a bağlı bir RPC: yerelde çalıştırır; cell başka düğümdeyse aynı isteği sahibine iletir ve yanıtını (ya da
    /// hatasını, ayrıntılarıyla) olduğu gibi döner. İletilen istek bir daha iletilmez.
    /// </summary>
    private async Task<TResponse> RoutedAsync<TResponse>(ServerCallContext context, Func<Task<TResponse>> local,
        Func<WorkflowService.WorkflowServiceClient, CallOptions, AsyncUnaryCall<TResponse>> remote)
    {
        try
        {
            return await local();
        }
        catch (ForwardToOwnerException forward)
        {
            return await peers.ForwardAsync(forward.Address, context, remote);
        }
        catch (CellLostException)
        {
            // Okuma sırasında cell başka düğüme geçti: istemci yeniden dener, yeni sahibe yönlenir.
            throw new RpcException(new Status(StatusCode.Unavailable, "Workflow execution moved to another node; retry."));
        }
    }

    /// <summary>
    /// Uzun bekleyen (long poll) flow RPC'si için <see cref="RoutedAsync{TResponse}"/>: sahibine iletilen istek bu düğümün
    /// boşaltılmasına bağlanır. Düğüm kapanırken iletilmiş bekleme <paramref name="drained"/> yanıtıyla (yerel beklemenin
    /// kapanışta döndüğü boş yanıt) hemen biter; istemci yeniden sorar ve yük dengeleyici onu başka düğüme gönderir. Yoksa
    /// sunucu kapanışı, sahibi başka düğümde olan beklemelerin bitmesini beklerdi.
    /// </summary>
    private async Task<TResponse> RoutedLongPollAsync<TResponse>(ServerCallContext context, Func<Task<TResponse>> local,
        Func<WorkflowService.WorkflowServiceClient, CallOptions, AsyncUnaryCall<TResponse>> remote, Func<TResponse> drained)
    {
        try
        {
            return await local();
        }
        catch (ForwardToOwnerException forward)
        {
            if (node.IsDraining)
            {
                return drained();
            }
            using var cancel = CancellationTokenSource.CreateLinkedTokenSource(context.CancellationToken, node.Draining);
            try
            {
                return await peers.ForwardAsync(forward.Address, context, remote, cancellation: cancel.Token);
            }
            catch (Exception) when (node.Draining.IsCancellationRequested && !context.CancellationToken.IsCancellationRequested)
            {
                return drained();
            }
        }
        catch (CellLostException)
        {
            throw new RpcException(new Status(StatusCode.Unavailable, "Workflow execution moved to another node; retry."));
        }
    }

    /// <summary>Cell'in sahibi başka düğüm; istek oraya iletilmeli (yalnızca handler'lar arasında kullanılır).</summary>
    private sealed class ForwardToOwnerException(string address) : Exception($"Forward to {address}.")
    {
        public string Address { get; } = address;
    }

    private async ValueTask<LaneRoute> RouteLaneAsync(LaneKey lane, ServerCallContext context)
    {
        try
        {
            return await node.RouteLaneAsync(lane, context.CancellationToken);
        }
        catch (NodeUnavailableException ex)
        {
            throw new RpcException(new Status(StatusCode.Unavailable, ex.Message));
        }
    }

    private async ValueTask<LaneRegistry> LanesAsync(ServerCallContext context)
    {
        try
        {
            return await node.LanesAsync(context.CancellationToken);
        }
        catch (NodeUnavailableException ex)
        {
            throw new RpcException(new Status(StatusCode.Unavailable, ex.Message));
        }
    }

    /// <summary>Öncelik geçersizse InvalidArgument (Temporal: <c>priorities.Validate</c>).</summary>
    private static void RequireValidPriority(Priority? priority)
    {
        if (Priorities.Validate(priority) is { } invalid)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, invalid));
        }
    }

    private static void Require(bool condition, string message)
    {
        if (!condition)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, message));
        }
    }

    /// <summary>Görev yanıtı reddedildi: Temporal gibi NotFound (görev artık geçerli değil).</summary>
    private static RpcException TaskFailure(FlowCallStatus status, string what) => status switch
    {
        FlowCallStatus.Stale or FlowCallStatus.Closed or FlowCallStatus.NotFound or FlowCallStatus.Invalid =>
            new RpcException(new Status(StatusCode.NotFound, $"{what} not found.")),
        // Temporal: consts.ErrActivityTaskNotCancelRequested (InvalidArgument; workflow ve standalone activity'de aynı).
        FlowCallStatus.Rejected => new RpcException(new Status(StatusCode.InvalidArgument,
            "unable to mark activity as canceled without activity being request canceled first")),
        _ => Failure(status),
    };

    /// <summary>Yeni başlatmayı bir workflow kuralı engelledi (Seyir'e özgü; çağıran yeniden denememeli).</summary>
    private static RpcException Blocked(FlowCallResult result) => new(new Status(StatusCode.FailedPrecondition,
        $"Starting this workflow is blocked by workflow rule '{result.BlockedBy}'; new starts are rejected until the rule is removed."));

    private static RpcException Failure(FlowCallStatus status) => status switch
    {
        FlowCallStatus.CellLost => new RpcException(new Status(StatusCode.Unavailable, "Shard ownership lost; retry.")),
        FlowCallStatus.LimitExceeded => new RpcException(new Status(StatusCode.ResourceExhausted, "Limit exceeded.")),
        FlowCallStatus.Conflict => new RpcException(new Status(StatusCode.Aborted, "Concurrent update; retry.")),
        FlowCallStatus.NotFound => new RpcException(new Status(StatusCode.NotFound, "workflow execution not found")),
        _ => new RpcException(new Status(StatusCode.Internal, $"Unexpected result: {status}.")),
    };
}
