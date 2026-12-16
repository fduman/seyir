extern alias protocol;
using System.Collections.Concurrent;
using Grpc.Net.Client;
using NexusRpc;
using NexusRpc.Handlers;
using Seyir.Ui.Services;
using Temporalio.Client;
using Temporalio.Worker;
using Temporalio.Workflows;
using EventType = protocol::Temporalio.Api.Enums.V1.EventType;
using OperatorServiceClient = protocol::Temporalio.Api.OperatorService.V1.OperatorService.OperatorServiceClient;
using WorkflowServiceClient = protocol::Temporalio.Api.WorkflowService.V1.WorkflowService.WorkflowServiceClient;

namespace Seyir.Sdk.Tests;

/// <summary>Kaçıncı kez çağrıldığını dönen (eşzamanlı) işlem: yeniden çağrı sonuçtan anlaşılır. <see cref="CountingNexusHandler.Release"/> verilene kadar bekler.</summary>
[NexusService]
public interface ICountingNexus
{
    [NexusOperation("count")]
    string Count(string key);
}

[NexusServiceHandler(typeof(ICountingNexus))]
public sealed class CountingNexusHandler
{
    public ConcurrentDictionary<string, ConcurrentQueue<string>> RequestIds { get; } = new();

    public TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

    [NexusOperationHandler]
    public IOperationHandler<string, string> Count() => OperationHandler.Sync<string, string>(async (context, key) =>
    {
        var calls = RequestIds.GetOrAdd(key, _ => new());
        calls.Enqueue(context.RequestId);
        string result = $"çağrı {calls.Count}";
        await Release.Task;
        return result;
    });
}

/// <summary>Tek bir işlemin sonucunu bekleyen çağıran; işlem eşzamanlı (<c>count</c>) ya da arkasında workflow olan (<c>process</c>).</summary>
[Workflow]
public class ResetNexusCallerWorkflow
{
    [WorkflowRun]
    public async Task<string> RunAsync(string endpoint, string input, bool counting) => counting
        ? await Workflow.CreateNexusWorkflowClient<ICountingNexus>(endpoint).ExecuteNexusOperationAsync(s => s.Count(input))
        : await Workflow.CreateNexusWorkflowClient<IOrderNexus>(endpoint).ExecuteNexusOperationAsync(s => s.Process(input));

    /// <summary>İşlem sürerken bir workflow task daha: reset noktası işlemin zamanlanmasından sonra, sonucundan önce olsun.</summary>
    [WorkflowSignal]
    public Task TickAsync() => Task.CompletedTask;
}

/// <summary>Arayüzün reset'inde "Nexus işlemlerinin sonuçları" seçimi gerçek Nexus işlemleriyle: taşınan ve taşınmayan sonuç.</summary>
public sealed class UiResetNexusTests
{
    private const string Queue = "ui-reset-nexus";
    private const string Endpoint = "islemler";

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_result_is_carried_or_the_operation_is_called_again(bool carry) => await RunAsync(async (client, api, handlers) =>
    {
        string key = Guid.NewGuid().ToString("N");
        var counting = new CountingNexusHandler();
        using var handler = handlers(counting);
        await handler.ExecuteAsync(async () =>
        {
            var caller = await StartAsync(client, key, counting: true);
            while (!counting.RequestIds.ContainsKey(key))
            {
                await Task.Delay(20, Ct);
            }
            await caller.SignalAsync(w => w.TickAsync());
            long point = await PointAsync(api, caller, EventType.WorkflowExecutionSignaled);
            counting.Release.SetResult();
            Assert.Equal("çağrı 1", await caller.GetResultAsync());

            var run = await ResetAsync(client, api, caller, point, carry);
            Assert.Equal(carry ? "çağrı 1" : "çağrı 2", await run.GetResultAsync<string>());
            Assert.Equal(carry ? 1 : 2, counting.RequestIds[key].Count);
            Assert.Single(counting.RequestIds[key].Distinct()); // yeniden çağrı aynı istek kimliğini taşır
        }, Ct);
    });

    /// <summary>
    /// Arkasında workflow olan işlem sonucunu bir kez bildirir: taşınmazsa yeni run bekler (Temporal gibi). Asıl run'dan
    /// sonuçlar taşınarak yeniden reset kurtarır.
    /// </summary>
    [Theory]
    [InlineData(true, true)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(false, false)]
    public async Task An_operation_backed_by_a_finished_workflow_does_not_send_its_result_again(bool startedBeforePoint, bool carry) =>
        await RunAsync(async (client, api, handlers) =>
        {
            string order = $"siparis-{Guid.NewGuid():N}";
            var caller = await StartAsync(client, order + "|wait", counting: false);
            long point = 0;
            if (!startedBeforePoint)
            {
                while ((await api.HistoryAsync("default", caller.Id, caller.ResultRunId!, 100, Ct)).All(e => e.EventType != EventType.NexusOperationScheduled))
                {
                    await Task.Delay(20, Ct); // signal ilk workflow task'a girerse işlemden sonra tamamlanan task olmaz
                }
                await caller.SignalAsync(w => w.TickAsync()); // handler henüz yok: işlem başlayamaz
                point = await PointAsync(api, caller, EventType.NexusOperationScheduled);
            }
            using var handler = handlers(new CountingNexusHandler());
            await handler.ExecuteAsync(async () =>
            {
                if (startedBeforePoint)
                {
                    point = await PointAsync(api, caller, EventType.NexusOperationStarted);
                }
                await NexusAsyncOperationTests.StartedAsync(caller);
                await client.GetWorkflowHandle<NexusOrderWorkflow>(order).SignalAsync(w => w.FinishAsync());
                Assert.Equal("bitti:wait", await caller.GetResultAsync());

                var run = await ResetAsync(client, api, caller, point, carry);
                if (!carry)
                {
                    await NexusAsyncOperationTests.StartedAsync(run);
                    await Task.Delay(1_000, Ct); // sonuç yeniden gelseydi bu sürede gelirdi
                    var waiting = await api.DescribeAsync("default", caller.Id, run.RunId!, Ct);
                    Assert.Equal(("Running", "Started"), (waiting.WorkflowExecutionInfo.Status.ToString(), Assert.Single(waiting.PendingNexusOperations).State.ToString()));
                    run = await ResetAsync(client, api, caller, point, carry: true);
                }
                Assert.Equal("bitti:wait", await run.GetResultAsync<string>());
            }, Ct);
        });

    private static async Task RunAsync(Func<ITemporalClient, SeyirApi, Func<CountingNexusHandler, TemporalWorker>, Task> test)
    {
        await using var server = await TestServer.StartAsync();
        using var channel = GrpcChannel.ForAddress($"http://localhost:{server.Port}");
        var operators = new OperatorServiceClient(channel);
        var api = new SeyirApi(new WorkflowServiceClient(channel), operators, options: new UiOptions(ReadOnly: false));
        var client = await server.ConnectAsync();
        await operators.CreateNexusEndpointAsync(new() { Spec = NexusEndpointApiTests.Spec(Endpoint, "default", Queue + "-handler") }, cancellationToken: Ct);
        using var worker = new TemporalWorker(client, new TemporalWorkerOptions(Queue).AddWorkflow<ResetNexusCallerWorkflow>());
        await worker.ExecuteAsync(() => Within(() => test(client, api, counting => new TemporalWorker(client, new TemporalWorkerOptions(Queue + "-handler")
            .AddNexusService(counting).AddNexusService(new OrderNexusHandler()).AddWorkflow<NexusOrderWorkflow>()))), Ct);
    }

    private static Task<WorkflowHandle<ResetNexusCallerWorkflow, string>> StartAsync(ITemporalClient client, string input, bool counting) =>
        client.StartWorkflowAsync((ResetNexusCallerWorkflow w) => w.RunAsync(Endpoint, input, counting), new($"cagiran-{Guid.NewGuid():N}", Queue));

    /// <summary>Verilen olaydan sonraki ilk tamamlanmış workflow task.</summary>
    private static async Task<long> PointAsync(SeyirApi api, WorkflowHandle caller, EventType after)
    {
        while (true)
        {
            var events = await api.HistoryAsync("default", caller.Id, caller.ResultRunId!, 100, Ct);
            if (events.SkipWhile(e => e.EventType != after).FirstOrDefault(e => e.EventType == EventType.WorkflowTaskCompleted) is { } completed)
            {
                return completed.EventId;
            }
            await Task.Delay(50, Ct);
        }
    }

    /// <summary>Çağıranın ilk run'ını reset'ler; yeni run'ın tutamacı.</summary>
    private static async Task<WorkflowHandle> ResetAsync(ITemporalClient client, SeyirApi api, WorkflowHandle caller, long point, bool carry) =>
        client.GetWorkflowHandle(caller.Id, await api.ResetAsync("default", caller.Id, caller.ResultRunId!, point, "deneme",
            new ResetReapply { Nexus = carry }, Guid.NewGuid().ToString(), Ct));
}
