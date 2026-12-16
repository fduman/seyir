using System.Globalization;
using System.Text;
using System.Text.Json;
using Google.Protobuf;
using Grpc.Core;
using Seyir.Core;
using Seyir.Core.Lanes;
using Seyir.Core.Ports;
using Seyir.Core.Queues;
using Seyir.Protocol.Wire;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.WorkflowService.V1;

namespace Seyir.Features.WorkflowApi;

/// <summary>
/// Nexus görevlerinin worker tarafı (Temporal: PollNexusTaskQueue, RespondNexusTaskCompleted, RespondNexusTaskFailed). Görev
/// kalıcı değildir: task queue'nun Nexus lane'inde cevabı beklenen bir istektir (<see cref="Lane.OfferNexusAsync"/>), cevap görev
/// jetonundaki lane'e yönlendirilir ve orada bekleyen çağırana verilir.
/// </summary>
public sealed partial class WorkflowServiceEndpoint
{
    private const int NexusToken = 4;

    /// <summary>Eşzamansız işlemin jetonunun en büyük boyutu (Temporal: component.nexusoperations.limit.operation.token.length).</summary>
    private const int MaxOperationTokenBytes = Core.Nexus.NexusOutboundHandler.MaxTokenBytes;

    private const string NexusTaskNotFound = "Nexus task not found or already expired";

    public override async Task<PollNexusTaskQueueResponse> PollNexusTaskQueue(PollNexusTaskQueueRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        string ns = NamespaceOf(request.Namespace);
        Require(!string.IsNullOrEmpty(request.TaskQueue?.Name), "TaskQueue is required.");
        RequireIdentity(request.Identity);
        await RecordPolledHeartbeatsAsync(request, context);
        PollNexusTaskQueueResponse? response;
        StartedTask? started;
        try
        {
            (response, started) = await PollLaneAsync(ns, request.TaskQueue!.Name, LaneKind.Nexus, request.Identity, context,
                (client, options) => client.PollNexusTaskQueueAsync(request, options));
        }
        catch (RpcException ex) when (ex.StatusCode == StatusCode.Unimplemented)
        {
            // Lane'in sahibi Nexus'u bilmeyen eski bir düğüm (kademeli yükseltme): worker kalıcı hatayla durmasın.
            await IdleAsync(context, NotOwnedPollWait);
            return new PollNexusTaskQueueResponse();
        }
        if (response is not null)
        {
            return response;
        }
        if (started is not StartedNexus nexus)
        {
            return new PollNexusTaskQueueResponse();
        }
        if (context.CancellationToken.IsCancellationRequested)
        {
            (await LanesAsync(context)).TryGet(nexus.Lane)?.ReturnNexus(nexus); // poller gitti: görev bir sonrakine
            return new PollNexusTaskQueueResponse();
        }
        var task = nexus.Task.Request.Clone(); // görev geri konursa başlıklar yeniden hesaplanır
        string requestTimeout = Remaining(nexus.Deadline);
        task.Header["request-timeout"] = requestTimeout;
        task.Header["Request-Timeout"] = requestTimeout; // Java SDK bu biçimi okur (Temporal da ikisini yazar)
        if (nexus.OperationDeadline is { } operation)
        {
            task.Header["operation-timeout"] = Remaining(operation);
        }
        return new PollNexusTaskQueueResponse
        {
            TaskToken = new TaskToken
            {
                RealmName = ns,
                RealmId = nexus.Lane.Realm.ToString(),
                RunId = Guid.Empty.ToString(),
                Kind = NexusToken,
                LaneName = nexus.Lane.Name,
                QueryId = nexus.Task.TaskId,
            }.ToByteString(),
            Request = task,
            PollerScalingDecision = ScalingDecision(nexus),
        };
    }

    public override async Task<RespondNexusTaskCompletedResponse> RespondNexusTaskCompleted(RespondNexusTaskCompletedRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        var start = request.Response?.StartOperation;
#pragma warning disable CS0612 // eski SDK'ların alanları: Temporal hâlâ kabul ediyor
        if (start?.AsyncSuccess is { } started)
        {
            string token = string.IsNullOrEmpty(started.OperationToken) ? started.OperationId : started.OperationToken;
            Require(!string.IsNullOrEmpty(token), "missing operation token in response");
            int length = Encoding.UTF8.GetByteCount(token);
            Require(length <= MaxOperationTokenBytes, $"operation token length exceeds allowed limit ({length}/{MaxOperationTokenBytes})");
        }
        RequireJsonDetails(start?.OperationError?.Failure);
#pragma warning restore CS0612
        return await AnswerNexusAsync(request.TaskToken, request.Namespace, new NexusOfferResult(request.Response ?? new(), null, null),
            new RespondNexusTaskCompletedResponse(), (client, options) => client.RespondNexusTaskCompletedAsync(request, options), context);
    }

    public override async Task<RespondNexusTaskFailedResponse> RespondNexusTaskFailed(RespondNexusTaskFailedRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
#pragma warning disable CS0612 // eski SDK'ların alanı
        var error = request.Error;
#pragma warning restore CS0612
        Require(error is not null || request.Failure is not null, "request must contain error or failure");
        RequireJsonDetails(error?.Failure);
        Require(request.Failure is null || request.Failure.FailureInfoCase == Temporalio.Api.Failure.V1.Failure.FailureInfoOneofCase.NexusHandlerFailureInfo,
            "request Failure must contain error or failure with NexusHandlerFailureInfo");
        return await AnswerNexusAsync(request.TaskToken, request.Namespace, new NexusOfferResult(null, error, error is null ? request.Failure : null),
            new RespondNexusTaskFailedResponse(), (client, options) => client.RespondNexusTaskFailedAsync(request, options), context);
    }

    /// <summary>
    /// Komutların Nexus endpoint'leri, kayıttan. null: turn'de Nexus komutu yok ya da kümede bütün düğümler Nexus
    /// işlemlerini ve geri çağrılarını henüz tanımıyor (komut FeatureDisabled ile reddedilir). İşlem eşzamansız başlayabilir: geri çağrı
    /// düzeyi de gelmeden zamanlanmaz.
    /// </summary>
    private async ValueTask<IReadOnlyDictionary<string, Guid>?> NexusEndpointsAsync(IEnumerable<Temporalio.Api.Command.V1.Command> commands,
        ServerCallContext context)
    {
        Dictionary<string, Guid>? found = null;
        foreach (var command in commands)
        {
            if (command.CommandType != CommandType.ScheduleNexusOperation)
            {
                continue;
            }
            if (node.NexusEndpoints is not { } endpoints || !format.Supports(RecordFormats.NexusCallback))
            {
                return null;
            }
            found ??= new Dictionary<string, Guid>(StringComparer.Ordinal);
            if (command.ScheduleNexusOperationCommandAttributes?.Endpoint is { } name && !found.ContainsKey(name)
                && await endpoints.FindAsync(name, context.CancellationToken) is { } endpoint)
            {
                found[name] = endpoint.Id;
            }
        }
        return found;
    }

    /// <summary>Cevabı görevin beklendiği lane'e (bu düğüm ya da sahibi) ulaştırır.</summary>
    private async Task<TResponse> AnswerNexusAsync<TResponse>(ByteString taskToken, string ns, NexusOfferResult result, TResponse accepted,
        Func<WorkflowService.WorkflowServiceClient, CallOptions, AsyncUnaryCall<TResponse>> forward, ServerCallContext context)
        where TResponse : class
    {
        var token = await ReadLiveTokenAsync(taskToken, NexusToken, ns, context);
        Require(!string.IsNullOrEmpty(token.QueryId) && !string.IsNullOrEmpty(token.LaneName), "Invalid task token.");
        var key = new LaneKey(new RealmId(Guid.ParseExact(token.RealmId, "N")), token.LaneName, LaneKind.Nexus);
        var route = await RouteLaneAsync(key, context);
        if (route.IsLocal)
        {
            return (await LanesAsync(context)).TryGet(key)?.AnswerNexus(token.QueryId, result) == true
                ? accepted
                : throw new RpcException(new Status(StatusCode.NotFound, NexusTaskNotFound));
        }
        if (route.OwnerAddress is { } owner && !peers.IsForwarded(context))
        {
            return await peers.ForwardAsync(owner, context, forward);
        }
        throw new RpcException(new Status(StatusCode.Unavailable, "Task queue owner is not known yet; retry."));
    }

    /// <summary>Poll'la gelen worker heartbeat'leri kayda işlenir (Temporal gibi en iyi çaba); poll'u düşürmez.</summary>
    private async Task RecordPolledHeartbeatsAsync(PollNexusTaskQueueRequest request, ServerCallContext context)
    {
        if (request.WorkerHeartbeat.Count == 0 || peers.IsForwarded(context))
        {
            return;
        }
        var record = new RecordWorkerHeartbeatRequest { Namespace = request.Namespace, Identity = request.Identity, WorkerHeartbeat = { request.WorkerHeartbeat } };
        request.WorkerHeartbeat.Clear(); // lane'in sahibine taşınmaz
        try
        {
            await RecordWorkerHeartbeat(record, context);
        }
        catch (RpcException)
        {
            // heartbeat bir sonraki poll'da ya da RecordWorkerHeartbeat'te yeniden gelir
        }
    }

    /// <summary>Eski hata biçiminin ayrıntısı JSON olmalı (Temporal ile aynı).</summary>
    private static void RequireJsonDetails(Temporalio.Api.Nexus.V1.Failure? failure)
    {
        if (failure is null || failure.Details.IsEmpty)
        {
            return;
        }
        try
        {
            using var _ = JsonDocument.Parse(failure.Details.Memory);
        }
        catch (JsonException)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "failure details must be JSON serializable"));
        }
    }

    /// <summary>Ana kalan süre, Nexus başlıklarının biçiminde (milisaniye).</summary>
    private static string Remaining(DateTime deadline) =>
        Math.Max(0, (long)(deadline - DateTime.UtcNow).TotalMilliseconds).ToString(CultureInfo.InvariantCulture) + "ms";
}
