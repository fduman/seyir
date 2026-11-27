using System.Net;
using System.Net.Sockets;
using Seyir.Server;
using Temporalio.Activities;
using Temporalio.Client;
using Temporalio.Worker;
using Temporalio.Workflows;

namespace Seyir.Sdk.Tests;

/// <summary>Resmî Temporal .NET SDK'sı ile uçtan uca: start, activity, signal, sonuç.</summary>
public sealed class DotnetSdkTests
{
    [Fact(Timeout = 120_000)]
    public async Task Workflow_with_an_activity_and_a_signal_completes()
    {
        int port = FreePort();
        string db = Path.Combine(Path.GetTempPath(), $"seyir-sdk-{Guid.NewGuid():N}.db");
        await using var app = await SeyirHost.BuildAsync([$"--Seyir:Port={port}", "--Seyir:Bind=loopback", $"--Seyir:Sqlite:ConnectionString=Data Source={db}"]);
        await app.StartAsync(Ct);
        try
        {
            var client = await TemporalClient.ConnectAsync(new TemporalClientConnectOptions($"localhost:{port}"));
            using var worker = new TemporalWorker(client, new TemporalWorkerOptions("sdk-sample")
                .AddWorkflow<GreetingWorkflow>()
                .AddActivity(GreetingActivities.Greet));

            string? result = null;
            await worker.ExecuteAsync(async () =>
            {
                var handle = await client.StartWorkflowAsync(
                    (GreetingWorkflow wf) => wf.RunAsync("Seyir"),
                    new WorkflowOptions(id: $"greeting-{Guid.NewGuid():N}", taskQueue: "sdk-sample"));
                await handle.SignalAsync(wf => wf.GoAsync());
                result = await handle.GetResultAsync().WaitAsync(TimeSpan.FromSeconds(60), Ct);
            }, Ct);

            Assert.Equal("Merhaba Seyir!", result);
        }
        finally
        {
            await app.StopAsync(CancellationToken.None);
            Microsoft.Data.Sqlite.SqliteConnection.ClearAllPools();
            foreach (var suffix in new[] { "", "-wal", "-shm" })
            {
                File.Delete(db + suffix);
            }
        }
    }

    private static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}

[Workflow]
public class GreetingWorkflow
{
    private bool _go;

    [WorkflowRun]
    public async Task<string> RunAsync(string name)
    {
        var greeting = await Workflow.ExecuteActivityAsync(
            () => GreetingActivities.Greet(name),
            new ActivityOptions { StartToCloseTimeout = TimeSpan.FromSeconds(30) });
        await Workflow.WaitConditionAsync(() => _go);
        return greeting + "!";
    }

    [WorkflowSignal]
    public Task GoAsync()
    {
        _go = true;
        return Task.CompletedTask;
    }
}

public static class GreetingActivities
{
    [Activity]
    public static string Greet(string name) => $"Merhaba {name}";
}
