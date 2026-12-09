using Temporalio.Activities;
using Temporalio.Client;
using Temporalio.Worker;
using Temporalio.Workflows;

namespace Seyir.Sdk.Tests;

/// <summary>
/// Eager activity (Temporal: request_eager_execution → RespondWorkflowTaskCompletedResponse.activity_tasks): SDK isteği
/// varsayılan olarak gönderir; sunucu activity'yi turn'ü tamamlayan yazıda başlatıp cevapta verir, worker poll etmez.
/// </summary>
public sealed class EagerActivityTests
{
    /// <summary>Sunucunun eager başlattığı activity'nin istek kimliği (FlowMachine.EagerStepRequestId).</summary>
    private const string EagerRequestId = "eager-from-RespondWorkflowTaskCompleted";

    [Fact]
    public async Task Activity_is_started_eagerly_and_completes()
    {
        await using var server = await TestServer.StartAsync();
        var requestId = await RunAsync(server, disableOnWorker: false);
        Assert.Equal(EagerRequestId, requestId);
    }

    [Fact]
    public async Task Server_switch_turns_eager_activities_off()
    {
        await using var server = await TestServer.StartAsync(TestServer.NewDatabasePath(), TestServer.FreePort(), deleteOnDispose: true,
            "--Seyir:EagerActivityExecution=false");
        var requestId = await RunAsync(server, disableOnWorker: false);
        Assert.NotEqual(EagerRequestId, requestId);
    }

    [Fact]
    public async Task Worker_that_does_not_ask_gets_its_activity_from_the_queue()
    {
        await using var server = await TestServer.StartAsync();
        var requestId = await RunAsync(server, disableOnWorker: true);
        Assert.NotEqual(EagerRequestId, requestId);
    }

    /// <summary>Workflow'u koşturur, sonucu doğrular ve ActivityTaskStarted olayının istek kimliğini döner.</summary>
    private static async Task<string?> RunAsync(TestServer server, bool disableOnWorker)
    {
        var client = await server.ConnectAsync();
        string queue = $"eager-{Guid.NewGuid():N}";
        using var worker = new TemporalWorker(client, new TemporalWorkerOptions(queue)
        {
            DisableEagerActivityExecution = disableOnWorker,
        }.AddWorkflow<EagerProbeWorkflow>().AddActivity(EagerProbeActivities.Echo));

        string? requestId = null;
        await worker.ExecuteAsync(() => Within(async () =>
        {
            var handle = await client.StartWorkflowAsync((EagerProbeWorkflow wf) => wf.RunAsync("seyir"),
                new WorkflowOptions($"eager-{Guid.NewGuid():N}", queue));
            Assert.Equal("echo seyir", await handle.GetResultAsync());
            await foreach (var e in handle.FetchHistoryEventsAsync())
            {
                if (e.ActivityTaskStartedEventAttributes is { } started)
                {
                    requestId = started.RequestId;
                }
            }
        }), Ct);
        return requestId;
    }
}

[Workflow]
public class EagerProbeWorkflow
{
    [WorkflowRun]
    public Task<string> RunAsync(string input) =>
        Workflow.ExecuteActivityAsync(() => EagerProbeActivities.Echo(input), new ActivityOptions { StartToCloseTimeout = TimeSpan.FromSeconds(30) });
}

public static class EagerProbeActivities
{
    [Activity]
    public static string Echo(string input) => $"echo {input}";
}
