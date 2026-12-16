extern alias protocol;
using Google.Protobuf;
using Google.Protobuf.WellKnownTypes;
using Grpc.Core;
using Microsoft.Extensions.DependencyInjection;
using NexusRpc;
using NexusRpc.Handlers;
using Seyir.Core;
using Seyir.Core.Lanes;
using Seyir.Features.Node;
using Temporalio.Worker;
using protocol::Seyir.Protocol.Node;
using protocol::Temporalio.Api.Enums.V1;
using protocol::Temporalio.Api.Nexus.V1;
using protocol::Temporalio.Api.WorkflowService.V1;
using WorkflowServiceClient = protocol::Temporalio.Api.WorkflowService.V1.WorkflowService.WorkflowServiceClient;

namespace Seyir.Sdk.Tests;

[NexusService]
public interface IEchoNexus
{
    [NexusOperation("echo")]
    string Echo(string value);

    [NexusOperation("headers")]
    string Headers(string value);
}

[NexusServiceHandler(typeof(IEchoNexus))]
public sealed class EchoNexusHandler
{
    private int _flaky;

    [NexusOperationHandler]
    public IOperationHandler<string, string> Echo() => OperationHandler.Sync<string, string>((_, value) => value switch
    {
        "bad" => throw new HandlerException(HandlerErrorType.BadRequest, "kötü istek"),
        "flaky" when Interlocked.Increment(ref _flaky) < 3 => throw new HandlerException(HandlerErrorType.Unavailable, "birazdan"),
        "fail" => throw OperationException.CreateFailed("işlem olmadı"),
        _ => value + "!",
    });

    [NexusOperationHandler]
    public IOperationHandler<string, string> Headers() => OperationHandler.Sync<string, string>((context, _) =>
        string.Join(',', context.Headers!.Keys.Select(k => k.ToLowerInvariant()).Distinct().Order(StringComparer.Ordinal)));
}

/// <summary>
/// Nexus görevlerinin worker tarafı: düğümün iç yoluyla verilen istek gerçek SDK worker'ından döner; jeton, doğrulama ve gözlem.
/// </summary>
public sealed class NexusTaskTests
{
    internal static NexusTask StartTask(string operation, string input) => new()
    {
        TaskId = Guid.NewGuid().ToString(),
        OperationTimeout = Duration.FromTimeSpan(TimeSpan.FromMinutes(5)),
        Request = new Request
        {
            Capabilities = new() { TemporalFailureResponses = true },
            Endpoint = "orders",
            StartOperation = new StartOperationRequest
            {
                Service = "EchoNexus",
                Operation = operation,
                RequestId = Guid.NewGuid().ToString(),
                Payload = new() { Metadata = { ["encoding"] = ByteString.CopyFromUtf8("json/plain") }, Data = ByteString.CopyFromUtf8($"\"{input}\"") },
            },
        },
    };

    private static readonly RealmId Realm = RealmNames.IdOf(RealmNames.Default);

    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(30);

    [Fact]
    public async Task A_request_offered_to_the_task_queue_returns_from_a_real_worker()
    {
        await using var server = await TestServer.StartAsync();
        var node = server.Services.GetRequiredService<SeyirNode>();
        string queue = $"nexus-{Guid.NewGuid():N}";
        using var channel = server.OpenChannel();
        var api = new WorkflowServiceClient(channel);
        using var worker = new TemporalWorker(await server.ConnectAsync(), new TemporalWorkerOptions(queue).AddNexusService(new EchoNexusHandler()));
        await worker.ExecuteAsync(() => Within(async () =>
        {
            var echo = await node.OfferNexusAsync(Realm, queue, StartTask("echo", "selam"), Timeout, Ct);
            Assert.Equal("\"selam!\"", echo.Response!.StartOperation.SyncSuccess.Payload.Data.ToStringUtf8());

            var headers = await node.OfferNexusAsync(Realm, queue, StartTask("headers", ""), Timeout, Ct);
            Assert.Equal("\"operation-timeout,request-timeout\"", headers.Response!.StartOperation.SyncSuccess.Payload.Data.ToStringUtf8());

            var failed = await node.OfferNexusAsync(Realm, queue, StartTask("echo", "fail"), Timeout, Ct);
            Assert.Equal("işlem olmadı", failed.Response!.StartOperation.Failure.Message);

            var bad = await node.OfferNexusAsync(Realm, queue, StartTask("echo", "bad"), Timeout, Ct);
            Assert.Equal("BAD_REQUEST", bad.Failure!.NexusHandlerFailureInfo.Type);

            var described = await TaskQueueTests.WaitAsync(() => TaskQueueTests.DescribeAsync(api, queue, TaskQueueType.Nexus, stats: true),
                r => r.Pollers.Count > 0);
            Assert.Single(described.Pollers);
            Assert.True(described.Stats.TasksAddRate > 0 && described.Stats.TasksDispatchRate > 0);
            Assert.Equal(0, described.Stats.ApproximateBacklogCount);
        }), Ct);
    }

    [Fact]
    public async Task Polled_task_is_answered_once_with_its_token_and_invalid_answers_are_rejected()
    {
        await using var server = await TestServer.StartAsync();
        var node = server.Services.GetRequiredService<SeyirNode>();
        string queue = $"nexus-{Guid.NewGuid():N}";
        using var channel = server.OpenChannel();
        var api = new WorkflowServiceClient(channel);
        await Within(async () =>
        {
            async Task<(PollNexusTaskQueueResponse Task, Task<NexusOfferResult> Offer)> PollAsync()
            {
                var offer = node.OfferNexusAsync(Realm, queue, StartTask("echo", "x"), Timeout, Ct).AsTask();
                var task = await api.PollNexusTaskQueueAsync(new() { Namespace = "default", TaskQueue = new() { Name = queue }, Identity = "w" }, cancellationToken: Ct);
                return (task, offer);
            }
            async Task RejectedAsync(StatusCode code, string message, Func<Task> call)
            {
                var error = await Assert.ThrowsAsync<RpcException>(call);
                Assert.Equal((code, message), (error.StatusCode, error.Status.Detail));
            }

            var (polled, pending) = await PollAsync();
            Assert.Equal("orders", polled.Request.Endpoint);
            Assert.EndsWith("ms", polled.Request.Header["request-timeout"], StringComparison.Ordinal);
            Assert.Equal(polled.Request.Header["request-timeout"], polled.Request.Header["Request-Timeout"]);

            RespondNexusTaskCompletedRequest Completed(Response response) => new() { Namespace = "default", TaskToken = polled.TaskToken, Response = response };
            await RejectedAsync(StatusCode.InvalidArgument, "missing operation token in response",
                async () => await api.RespondNexusTaskCompletedAsync(Completed(new() { StartOperation = new() { AsyncSuccess = new() } }), cancellationToken: Ct));
            await RejectedAsync(StatusCode.InvalidArgument, "operation token length exceeds allowed limit (4097/4096)",
                async () => await api.RespondNexusTaskCompletedAsync(Completed(new() { StartOperation = new() { AsyncSuccess = new() { OperationToken = new string('t', 4097) } } }), cancellationToken: Ct));
            await RejectedAsync(StatusCode.InvalidArgument, "request must contain error or failure",
                async () => await api.RespondNexusTaskFailedAsync(new() { Namespace = "default", TaskToken = polled.TaskToken }, cancellationToken: Ct));
            await RejectedAsync(StatusCode.InvalidArgument, "request Failure must contain error or failure with NexusHandlerFailureInfo",
                async () => await api.RespondNexusTaskFailedAsync(new() { Namespace = "default", TaskToken = polled.TaskToken, Failure = new() { Message = "x" } }, cancellationToken: Ct));
            Assert.False(pending.IsCompleted); // reddedilen cevaplar görevi harcamaz

            var answer = new Response { StartOperation = new() { AsyncSuccess = new() { OperationToken = "op-1" } } };
            await api.RespondNexusTaskCompletedAsync(Completed(answer), cancellationToken: Ct);
            Assert.Equal(answer, (await pending).Response);
            await RejectedAsync(StatusCode.NotFound, "Nexus task not found or already expired",
                async () => await api.RespondNexusTaskCompletedAsync(Completed(answer), cancellationToken: Ct));

            // Eski SDK'ların hata biçimi.
            (polled, pending) = await PollAsync();
#pragma warning disable CS0612
            await RejectedAsync(StatusCode.InvalidArgument, "failure details must be JSON serializable", async () => await api.RespondNexusTaskFailedAsync(new()
            {
                Namespace = "default", TaskToken = polled.TaskToken,
                Error = new HandlerError { ErrorType = "INTERNAL", Failure = new Failure { Details = ByteString.CopyFromUtf8("{") } },
            }, cancellationToken: Ct));
            await api.RespondNexusTaskFailedAsync(new()
            {
                Namespace = "default", TaskToken = polled.TaskToken, Error = new HandlerError { ErrorType = "INTERNAL", Failure = new Failure { Message = "eski" } },
            }, cancellationToken: Ct);
#pragma warning restore CS0612
            Assert.Equal(("INTERNAL", "eski"), ((await pending).HandlerError!.ErrorType, (await pending).HandlerError!.Failure.Message));
        });
    }
}
