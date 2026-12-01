using Seyir.Server;
using Temporalio.Client;
using Temporalio.Worker;
using Temporalio.Workflows;

namespace Seyir.Sdk.Tests;

/// <summary>Update-with-start (ExecuteMultiOperation) resmî .NET SDK ile.</summary>
public sealed class UpdateWithStartTests
{
    private const string TaskQueue = "update-with-start";

    [Fact]
    public async Task New_run_receives_the_update_in_its_first_workflow_task()
    {
        // Workflow ilk turn'de hemen biter: update ilk turn'e girmeseydi "workflow completed" ile başarısız olurdu.
        await using var server = await TestServer.StartAsync();
        var client = await server.ConnectAsync();
        using var worker = NewWorker(client);

        await worker.ExecuteAsync(() => Within(async () =>
        {
            var start = WithStartWorkflowOperation.Create((ImmediateWorkflow wf) => wf.RunAsync(),
                Conflict(new WorkflowOptions($"uws-new-{Guid.NewGuid():N}", TaskQueue), "Fail"));
            string result = await client.ExecuteUpdateWithStartWorkflowAsync((ImmediateWorkflow wf) => wf.SetAsync("a"),
                new WorkflowUpdateWithStartOptions(start));
            Assert.Equal("ok:a", result);
            var handle = await start.GetHandleAsync();
            Assert.Equal("bitti", await handle.GetResultAsync());
        }), Ct);
    }

    [Fact]
    public async Task Running_workflow_gets_the_update_with_use_existing_and_rejects_it_with_fail()
    {
        await using var server = await TestServer.StartAsync();
        var client = await server.ConnectAsync();
        using var worker = NewWorker(client);

        await worker.ExecuteAsync(() => Within(async () =>
        {
            string id = $"uws-running-{Guid.NewGuid():N}";
            var existing = await client.StartWorkflowAsync((CounterWorkflow wf) => wf.RunAsync(), new WorkflowOptions(id, TaskQueue));

            var reuse = WithStartWorkflowOperation.Create((CounterWorkflow wf) => wf.RunAsync(),
                Conflict(new WorkflowOptions(id, TaskQueue), "UseExisting"));
            Assert.Equal(1, await client.ExecuteUpdateWithStartWorkflowAsync((CounterWorkflow wf) => wf.IncrementAsync(),
                new WorkflowUpdateWithStartOptions("first", reuse)));
            Assert.Equal(existing.ResultRunId, (await reuse.GetHandleAsync()).ResultRunId);

            // Aynı update kimliği: yeniden uygulanmaz, kayıtlı sonuç döner.
            var again = WithStartWorkflowOperation.Create((CounterWorkflow wf) => wf.RunAsync(),
                Conflict(new WorkflowOptions(id, TaskQueue), "UseExisting"));
            Assert.Equal(1, await client.ExecuteUpdateWithStartWorkflowAsync((CounterWorkflow wf) => wf.IncrementAsync(),
                new WorkflowUpdateWithStartOptions("first", again)));

            var fail = WithStartWorkflowOperation.Create((CounterWorkflow wf) => wf.RunAsync(),
                Conflict(new WorkflowOptions(id, TaskQueue), "Fail"));
            await Assert.ThrowsAsync<Temporalio.Exceptions.WorkflowAlreadyStartedException>(() =>
                client.ExecuteUpdateWithStartWorkflowAsync((CounterWorkflow wf) => wf.IncrementAsync(), new WorkflowUpdateWithStartOptions(fail)));

            await existing.SignalAsync(wf => wf.FinishAsync());
            Assert.Equal(1, await existing.GetResultAsync());
        }), Ct);
    }

    [Fact]
    public async Task Closed_workflow_is_replaced_by_a_new_run_that_gets_the_update()
    {
        await using var server = await TestServer.StartAsync();
        var client = await server.ConnectAsync();
        using var worker = NewWorker(client);

        await worker.ExecuteAsync(() => Within(async () =>
        {
            string id = $"uws-closed-{Guid.NewGuid():N}";
            var first = await client.StartWorkflowAsync((CounterWorkflow wf) => wf.RunAsync(), new WorkflowOptions(id, TaskQueue));
            await first.SignalAsync(wf => wf.FinishAsync());
            await first.GetResultAsync();

            var start = WithStartWorkflowOperation.Create((CounterWorkflow wf) => wf.RunAsync(),
                Conflict(new WorkflowOptions(id, TaskQueue), "UseExisting"));
            Assert.Equal(1, await client.ExecuteUpdateWithStartWorkflowAsync((CounterWorkflow wf) => wf.IncrementAsync(),
                new WorkflowUpdateWithStartOptions(start)));
            var handle = await start.GetHandleAsync();
            Assert.NotEqual(first.ResultRunId, handle.ResultRunId);
            await handle.SignalAsync(wf => wf.FinishAsync());
            Assert.Equal(1, await handle.GetResultAsync());
        }), Ct);
    }

    [Fact]
    public async Task Terminate_existing_starts_a_new_run_that_gets_the_update_first()
    {
        await using var server = await TestServer.StartAsync();
        var client = await server.ConnectAsync();
        using var worker = NewWorker(client);

        await worker.ExecuteAsync(() => Within(async () =>
        {
            string id = $"uws-terminate-{Guid.NewGuid():N}";
            var old = await client.StartWorkflowAsync((CounterWorkflow wf) => wf.RunAsync(), new WorkflowOptions(id, TaskQueue));
            Assert.Equal(1, await old.ExecuteUpdateAsync(wf => wf.IncrementAsync()));

            var start = WithStartWorkflowOperation.Create((ImmediateWorkflow wf) => wf.RunAsync(),
                Conflict(new WorkflowOptions(id, TaskQueue), "TerminateExisting"));
            Assert.Equal("ok:b", await client.ExecuteUpdateWithStartWorkflowAsync((ImmediateWorkflow wf) => wf.SetAsync("b"),
                new WorkflowUpdateWithStartOptions(start)));
            var handle = await start.GetHandleAsync();
            Assert.NotEqual(old.ResultRunId, handle.ResultRunId);
            Assert.Equal("bitti", await handle.GetResultAsync());
            var described = await client.GetWorkflowHandle(id, runId: old.ResultRunId).DescribeAsync();
            Assert.Equal("Terminated", described.Status.ToString());
        }), Ct);
    }

    [Fact]
    public async Task Completed_update_on_a_closed_run_returns_its_result_without_a_new_run()
    {
        await using var server = await TestServer.StartAsync();
        var client = await server.ConnectAsync();
        using var worker = NewWorker(client);

        await worker.ExecuteAsync(() => Within(async () =>
        {
            string id = $"uws-recorded-{Guid.NewGuid():N}";
            var first = WithStartWorkflowOperation.Create((CounterWorkflow wf) => wf.RunAsync(),
                Conflict(new WorkflowOptions(id, TaskQueue), "Fail"));
            Assert.Equal(1, await client.ExecuteUpdateWithStartWorkflowAsync((CounterWorkflow wf) => wf.IncrementAsync(),
                new WorkflowUpdateWithStartOptions("u1", first)));
            var handle = await first.GetHandleAsync();
            await handle.SignalAsync(wf => wf.FinishAsync());
            Assert.Equal(1, await handle.GetResultAsync());

            // Aynı update kimliği kapanmış run'da kayıtlı: başlatma denenmez, kayıtlı sonuç döner.
            var again = WithStartWorkflowOperation.Create((CounterWorkflow wf) => wf.RunAsync(),
                Conflict(new WorkflowOptions(id, TaskQueue), "UseExisting"));
            Assert.Equal(1, await client.ExecuteUpdateWithStartWorkflowAsync((CounterWorkflow wf) => wf.IncrementAsync(),
                new WorkflowUpdateWithStartOptions("u1", again)));
            Assert.Equal(handle.ResultRunId, (await again.GetHandleAsync()).ResultRunId);
            Assert.Equal(handle.ResultRunId, (await client.GetWorkflowHandle(id).DescribeAsync()).RunId);
        }), Ct);
    }

    private static TemporalWorker NewWorker(TemporalClient client) => new(client, new TemporalWorkerOptions(TaskQueue)
        .AddWorkflow<ImmediateWorkflow>()
        .AddWorkflow<CounterWorkflow>());

    /// <summary>WorkflowIdConflictPolicy adı yazılmadan (Temporalio.Api.* iki derlemede de var, CS0433).</summary>
    private static WorkflowOptions Conflict(WorkflowOptions options, string policy)
    {
        var property = typeof(WorkflowOptions).GetProperty(nameof(WorkflowOptions.IdConflictPolicy))!;
        var type = Nullable.GetUnderlyingType(property.PropertyType) ?? property.PropertyType;
        property.SetValue(options, Enum.Parse(type, policy));
        return options;
    }
}

/// <summary>İlk turn'de hemen biter; update o turn'de gelmeli.</summary>
[Workflow]
public class ImmediateWorkflow
{
    [WorkflowRun]
    public Task<string> RunAsync() => Task.FromResult("bitti");

    [WorkflowUpdate]
    public Task<string> SetAsync(string value) => Task.FromResult($"ok:{value}");
}

/// <summary>Update'leri sayar; signal'la biter.</summary>
[Workflow]
public class CounterWorkflow
{
    private int _count;
    private bool _finish;

    [WorkflowRun]
    public async Task<int> RunAsync()
    {
        await Workflow.WaitConditionAsync(() => _finish);
        return _count;
    }

    [WorkflowUpdate]
    public Task<int> IncrementAsync() => Task.FromResult(++_count);

    [WorkflowSignal]
    public Task FinishAsync()
    {
        _finish = true;
        return Task.CompletedTask;
    }
}
