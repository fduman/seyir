extern alias protocol;
extern alias sdk;
using Microsoft.Extensions.DependencyInjection;
using NexusRpc;
using NexusRpc.Handlers;
using Temporalio.Client;
using Temporalio.Exceptions;
using Temporalio.Nexus;
using Temporalio.Worker;
using Temporalio.Workflows;
using OperatorServiceClient = protocol::Temporalio.Api.OperatorService.V1.OperatorService.OperatorServiceClient;
using ResetRequest = protocol::Temporalio.Api.WorkflowService.V1.ResetWorkflowExecutionRequest;
using ConflictPolicy = sdk::Temporalio.Api.Enums.V1.WorkflowIdConflictPolicy;
using WorkflowServiceClient = protocol::Temporalio.Api.WorkflowService.V1.WorkflowService.WorkflowServiceClient;

namespace Seyir.Sdk.Tests;

/// <summary>Arkasında workflow çalışan (eşzamansız) işlem.</summary>
[NexusService]
public interface IOrderNexus
{
    /// <summary>Girdi "workflow kimliği|davranış".</summary>
    [NexusOperation("process")]
    string Process(string order);
}

[NexusServiceHandler(typeof(IOrderNexus))]
public sealed class OrderNexusHandler
{
    [NexusOperationHandler]
    public IOperationHandler<string, string> Process() => WorkflowRunOperationHandler.FromHandleFactory<string, string>((context, order) =>
        context.StartWorkflowAsync((NexusOrderWorkflow w) => w.RunAsync(order),
            new() { Id = order.Split('|')[0], IdConflictPolicy = ConflictPolicy.UseExisting }));
}

[Workflow]
public class NexusOrderWorkflow
{
    private bool _finish;

    [WorkflowRun]
    public async Task<string> RunAsync(string order)
    {
        switch (order.Split('|')[1])
        {
            case "fail":
                throw new ApplicationFailureException("stok yok", errorType: "Stock");
            case "continue":
                throw Workflow.CreateContinueAsNewException((NexusOrderWorkflow w) => w.RunAsync(order.Replace("continue", "devam", StringComparison.Ordinal)));
            case "wait":
                await Workflow.WaitConditionAsync(() => _finish);
                break;
        }
        return "bitti:" + order.Split('|')[1];
    }

    [WorkflowSignal]
    public Task FinishAsync()
    {
        _finish = true;
        return Task.CompletedTask;
    }
}

/// <summary>Bekleyen işlemi verilen iptal türüyle iptal eder; "sonuç|geçmişteki iptal olayı görülmüş mü" döner.</summary>
[Workflow]
public class NexusOrderCancelingWorkflow
{
#pragma warning disable CA1849 // CancelAsync workflow'un zamanlayıcısı dışında çalışır
    [WorkflowRun]
    public async Task<string> RunAsync(string endpoint, string order, NexusOperationCancellationType type, bool startFirst)
    {
        using var cancel = CancellationTokenSource.CreateLinkedTokenSource(Workflow.CancellationToken);
        var options = new NexusWorkflowOperationOptions { CancellationType = type, CancellationToken = cancel.Token };
        var client = Workflow.CreateNexusWorkflowClient<IOrderNexus>(endpoint);
        try
        {
            if (startFirst)
            {
                var handle = await client.StartNexusOperationAsync(s => s.Process(order), options);
                cancel.Cancel();
                return await handle.GetResultAsync();
            }
            var pending = client.ExecuteNexusOperationAsync(s => s.Process(order), options);
            await Workflow.DelayAsync(1); // komut gönderilsin; işlem başlamış da olabilir, olmamış da
            cancel.Cancel();
            return await pending;
        }
        catch (NexusOperationFailureException ex) when (ex.InnerException is CanceledFailureException)
        {
            return "iptal";
        }
    }
#pragma warning restore CA1849
}

[Workflow]
public class NexusOrderCallerWorkflow
{
    [WorkflowRun]
    public async Task<string> RunAsync(string endpoint, string order)
    {
        try
        {
            return await Workflow.CreateNexusWorkflowClient<IOrderNexus>(endpoint).ExecuteNexusOperationAsync(s => s.Process(order));
        }
        catch (NexusOperationFailureException ex)
        {
            return $"{ex.InnerException?.GetType().Name}:{ex.InnerException?.Message}:{ex.InnerException?.InnerException?.Message}";
        }
    }
}

/// <summary>Eşzamansız Nexus işlemi uçtan uca: çağıran ile handler ayrı namespace'lerde, gerçek SDK worker'larıyla.</summary>
public sealed class NexusAsyncOperationTests
{
    [Fact]
    public async Task Operation_backed_by_a_workflow_returns_its_result()
    {
        await using var server = await TestServer.StartAsync();
        await WithWorkersAsync(server, async (caller, handler, endpoint, queue) =>
        {
            async Task<(string Result, List<string> Events)> RunAsync(string behaviour)
            {
                var handle = await StartAsync(caller, endpoint, queue, $"order-{Guid.NewGuid():N}|{behaviour}");
                string result = await handle.GetResultAsync();
                return (result, [.. (await handle.FetchHistoryAsync()).Events.Select(e => e.EventType.ToString()).Where(e => e.StartsWith("Nexus", StringComparison.Ordinal))]);
            }

            var (result, events) = await RunAsync("hemen");
            Assert.Equal("bitti:hemen", result);
            Assert.Equal(["NexusOperationScheduled", "NexusOperationStarted", "NexusOperationCompleted"], events);
            Assert.Equal("bitti:devam", (await RunAsync("continue")).Result); // sonuç zincirin son run'ından
            Assert.Contains("stok yok", (await RunAsync("fail")).Result, StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task Callers_sharing_a_workflow_get_its_result_even_after_it_is_reset()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = server.OpenChannel();
        await WithWorkersAsync(server, async (caller, handler, endpoint, queue) =>
        {
            string id = $"order-{Guid.NewGuid():N}";
            var first = await StartAsync(caller, endpoint, queue, id + "|wait");
            await StartedAsync(first);
            var second = await StartAsync(caller, endpoint, queue, id + "|wait");
            await StartedAsync(second);

            var order = handler.GetWorkflowHandle<NexusOrderWorkflow>(id);
            var history = (await order.FetchHistoryAsync()).Events.ToList();
            Assert.Single(history, e => e.EventType.ToString() == "WorkflowExecutionOptionsUpdated"); // ikinci çağıran eklendi
            var api = new WorkflowServiceClient(channel);
            await api.ResetWorkflowExecutionAsync(new ResetRequest
            {
                Namespace = handler.Options.Namespace,
                WorkflowExecution = new() { WorkflowId = id },
                WorkflowTaskFinishEventId = history.First(e => e.EventType.ToString() == "WorkflowTaskCompleted").EventId,
                Reason = "deneme",
                RequestId = Guid.NewGuid().ToString(),
            }, cancellationToken: Ct);
            await order.SignalAsync(w => w.FinishAsync());
            Assert.Equal("bitti:wait", await first.GetResultAsync());
            Assert.Equal("bitti:wait", await second.GetResultAsync());
        });
    }

    [Theory]
    [InlineData(NexusOperationCancellationType.WaitCancellationCompleted, true)]
    [InlineData(NexusOperationCancellationType.WaitCancellationCompleted, false)]
    [InlineData(NexusOperationCancellationType.WaitCancellationRequested, true)]
    [InlineData(NexusOperationCancellationType.TryCancel, true)]
    [InlineData(NexusOperationCancellationType.Abandon, true)]
    public async Task Canceled_operation_follows_the_cancellation_type(NexusOperationCancellationType type, bool startFirst)
    {
        await using var server = await TestServer.StartAsync();
        await WithWorkersAsync(server, async (caller, handler, endpoint, queue) =>
        {
            string id = $"order-{Guid.NewGuid():N}";
            var handle = await caller.StartWorkflowAsync((NexusOrderCancelingWorkflow w) => w.RunAsync(endpoint, id + "|wait", type, startFirst),
                new(id: $"caller-{Guid.NewGuid():N}", taskQueue: queue));
            Assert.Equal("iptal", await handle.GetResultAsync());
            var events = (await handle.FetchHistoryAsync()).Events.Select(e => e.EventType.ToString()).ToList();
            Assert.Equal(type != NexusOperationCancellationType.Abandon, events.Contains("NexusOperationCancelRequested"));
            var order = handler.GetWorkflowHandle<NexusOrderWorkflow>(id);
            if (type == NexusOperationCancellationType.WaitCancellationCompleted)
            {
                Assert.Contains("NexusOperationCanceled", events);
                Assert.Equal("Canceled", (await order.DescribeAsync()).Status.ToString());
            }
            else if (type == NexusOperationCancellationType.WaitCancellationRequested)
            {
                Assert.Contains("NexusOperationCancelRequestCompleted", events);
            }
            else if (type == NexusOperationCancellationType.Abandon)
            {
                Assert.Equal("Running", (await order.DescribeAsync()).Status.ToString());
                await order.TerminateAsync();
            }
        });
    }

    [Fact]
    public async Task Describe_metrics_and_a_reset_caller_follow_the_operation()
    {
        await using var server = await TestServer.StartAsync();
        using var recorder = new MetricsTests.Recorder(server.Services.GetRequiredService<Observability.SeyirMetrics>().Meter);
        using var channel = server.OpenChannel();
        var api = new WorkflowServiceClient(channel);
        Assert.True((await api.GetSystemInfoAsync(new(), cancellationToken: Ct)).Capabilities.Nexus);
        await WithWorkersAsync(server, async (caller, handler, endpoint, queue) =>
        {
            async Task<protocol::Temporalio.Api.WorkflowService.V1.DescribeWorkflowExecutionResponse> DescribeAsync(ITemporalClient client, string id) =>
                await api.DescribeWorkflowExecutionAsync(new() { Namespace = client.Options.Namespace, Execution = new() { WorkflowId = id } }, cancellationToken: Ct);

            string id = $"order-{Guid.NewGuid():N}";
            var handle = await StartAsync(caller, endpoint, queue, id + "|wait");
            await StartedAsync(handle);
            var pending = Assert.Single((await DescribeAsync(caller, handle.Id)).PendingNexusOperations);
            Assert.Equal((endpoint, "Started", 1), (pending.Endpoint, pending.State.ToString(), pending.Attempt));
            Assert.NotEmpty(pending.OperationToken);
            Assert.Equal("Standby", Assert.Single((await DescribeAsync(handler, id)).Callbacks).State.ToString());

            var order = handler.GetWorkflowHandle<NexusOrderWorkflow>(id);
            await order.SignalAsync(w => w.FinishAsync());
            Assert.Equal("bitti:wait", await handle.GetResultAsync());
            while (Assert.Single((await DescribeAsync(handler, id)).Callbacks).State.ToString() != "Succeeded")
            {
                await Task.Delay(50, Ct); // teslimin sonucu çağıranın kapanışından sonra yazılabilir
            }

            // Sonuç yeni run'a taşınır: handler ikinci kez çağrılmaz.
            var history = (await handle.FetchHistoryAsync()).Events;
            var reset = await api.ResetWorkflowExecutionAsync(new ResetRequest
            {
                Namespace = caller.Options.Namespace,
                WorkflowExecution = new() { WorkflowId = handle.Id },
                WorkflowTaskFinishEventId = history.SkipWhile(e => e.EventType.ToString() != "NexusOperationScheduled")
                    .First(e => e.EventType.ToString() == "WorkflowTaskCompleted").EventId,
                Reason = "deneme",
                RequestId = Guid.NewGuid().ToString(),
            }, cancellationToken: Ct);
            var run = caller.GetWorkflowHandle<NexusOrderCallerWorkflow, string>(handle.Id, reset.RunId);
            Assert.Equal("bitti:wait", await run.GetResultAsync());
            Assert.Equal("Completed", (await order.DescribeAsync()).Status.ToString());

            Assert.True(recorder.Has("nexus_outbound_requests", ("namespace", caller.Options.Namespace), ("destination", endpoint), ("method", "StartOperation"), ("outcome", "pending")));
            (string, string)[] tags = [("namespace", caller.Options.Namespace), ("nexus_endpoint", endpoint), ("workflowType", "NexusOrderCallerWorkflow")];
            Assert.True(recorder.Has("nexus_operation_success", tags));
            Assert.True(recorder.Has("nexus_operation_start_to_close_latency", [.. tags, ("outcome", "succeeded")]));
        });
    }

    internal static Task<WorkflowHandle<NexusOrderCallerWorkflow, string>> StartAsync(ITemporalClient client, string endpoint, string queue, string order) =>
        client.StartWorkflowAsync((NexusOrderCallerWorkflow w) => w.RunAsync(endpoint, order), new(id: $"caller-{Guid.NewGuid():N}", taskQueue: queue));

    internal static async Task StartedAsync(WorkflowHandle handle)
    {
        while (!(await handle.FetchHistoryAsync()).Events.Any(e => e.EventType.ToString() == "NexusOperationStarted"))
        {
            await Task.Delay(50, Ct);
        }
    }

    /// <summary>Çağıran varsayılan namespace'te, handler kendi namespace'inde.</summary>
    internal static async Task WithWorkersAsync(TestServer server, Func<ITemporalClient, ITemporalClient, string, string, Task> test)
    {
        var caller = await server.ConnectAsync();
        string ns = $"handler-{Guid.NewGuid():N}";
        await Operator.RegisterNamespaceAsync(caller, ns);
        var handler = await TemporalClient.ConnectAsync(new($"localhost:{server.Port}") { Namespace = ns });
        string queue = $"nexus-{Guid.NewGuid():N}";
        string endpoint = "orders-" + Guid.NewGuid().ToString("N")[..8];
        using var channel = server.OpenChannel();
        await new OperatorServiceClient(channel).CreateNexusEndpointAsync(new() { Spec = NexusEndpointApiTests.Spec(endpoint, ns, queue) }, cancellationToken: Ct);
        using var callerWorker = new TemporalWorker(caller, new TemporalWorkerOptions(queue).AddWorkflow<NexusOrderCallerWorkflow>().AddWorkflow<NexusOrderCancelingWorkflow>());
        using var handlerWorker = new TemporalWorker(handler,
            new TemporalWorkerOptions(queue).AddNexusService(new OrderNexusHandler()).AddWorkflow<NexusOrderWorkflow>());
        await callerWorker.ExecuteAsync(() => handlerWorker.ExecuteAsync(() => Within(() => test(caller, handler, endpoint, queue)), Ct), Ct);
    }
}
