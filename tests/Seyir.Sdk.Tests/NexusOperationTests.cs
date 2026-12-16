extern alias protocol;
using Temporalio.Client;
using Temporalio.Exceptions;
using Temporalio.Worker;
using Temporalio.Workflows;
using OperatorServiceClient = protocol::Temporalio.Api.OperatorService.V1.OperatorService.OperatorServiceClient;

namespace Seyir.Sdk.Tests;

[Workflow]
public class NexusCallerWorkflow
{
    /// <summary>İşlemin sonucu ya da hatasının zinciri ("tür:ileti").</summary>
    [WorkflowRun]
    public async Task<string> RunAsync(string endpoint, string value, double timeoutSeconds)
    {
        var client = Workflow.CreateNexusWorkflowClient<IEchoNexus>(endpoint);
        try
        {
            return await client.ExecuteNexusOperationAsync(s => s.Echo(value),
                new() { ScheduleToCloseTimeout = TimeSpan.FromSeconds(timeoutSeconds) });
        }
        catch (NexusOperationFailureException ex)
        {
            return ex.InnerException switch
            {
                NexusRpc.Handlers.HandlerException handler => $"handler:{handler.ErrorType}",
                TimeoutFailureException timeout => $"timeout:{timeout.TimeoutType}",
                { } inner => $"{inner.GetType().Name}:{inner.Message}",
                null => "yok",
            };
        }
    }
}

/// <summary>Workflow'dan Nexus işlemi, gerçek SDK worker'ıyla: sonuç, hata, süre aşımı ve geçmiş.</summary>
public sealed class NexusOperationTests
{
    [Fact]
    public async Task Workflow_calls_an_operation_and_sees_its_result_or_failure()
    {
        await using var server = await TestServer.StartAsync();
        var client = await server.ConnectAsync();
        using var channel = server.OpenChannel();
        string queue = $"nexus-{Guid.NewGuid():N}";
        var operators = new OperatorServiceClient(channel);
        await operators.CreateNexusEndpointAsync(new() { Spec = NexusEndpointApiTests.Spec("echo", queue: queue) }, cancellationToken: Ct);
        await operators.CreateNexusEndpointAsync(new() { Spec = NexusEndpointApiTests.Spec("nobody", queue: queue + "-bos") }, cancellationToken: Ct);

        using var worker = new TemporalWorker(client, new TemporalWorkerOptions(queue).AddNexusService(new EchoNexusHandler()).AddWorkflow<NexusCallerWorkflow>());
        await worker.ExecuteAsync(() => Within(async () =>
        {
            async Task<(string Result, WorkflowHandle Handle)> RunAsync(string endpoint, string value, double timeout = 60)
            {
                var handle = await client.StartWorkflowAsync((NexusCallerWorkflow w) => w.RunAsync(endpoint, value, timeout),
                    new(id: $"caller-{Guid.NewGuid():N}", taskQueue: queue));
                return (await handle.GetResultAsync(), handle);
            }

            var (result, caller) = await RunAsync("echo", "selam");
            Assert.Equal("selam!", result);
            var events = (await caller.FetchHistoryAsync()).Events.Select(e => e.EventType.ToString()).ToList();
            int scheduled = events.IndexOf("NexusOperationScheduled");
            Assert.True(scheduled > 0);
            Assert.Equal("NexusOperationCompleted", events[scheduled + 1]);

            Assert.Equal("flaky!", (await RunAsync("echo", "flaky")).Result); // iki geri çekilmeden sonra
            Assert.Contains("işlem olmadı", (await RunAsync("echo", "fail")).Result, StringComparison.Ordinal);
            Assert.Equal("handler:BadRequest", (await RunAsync("echo", "bad")).Result);
            Assert.Equal("timeout:ScheduleToClose", (await RunAsync("nobody", "x", 3)).Result);
        }), Ct);
    }
}
