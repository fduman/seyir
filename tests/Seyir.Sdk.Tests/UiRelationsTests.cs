extern alias protocol;
using Grpc.Net.Client;
using Seyir.Ui.Services;
using protocol::Temporalio.Api.Enums.V1;
using Temporalio.Client;
using Temporalio.Worker;
using Temporalio.Workflows;
using OperatorServiceClient = protocol::Temporalio.Api.OperatorService.V1.OperatorService.OperatorServiceClient;
using WorkflowServiceClient = protocol::Temporalio.Api.WorkflowService.V1.WorkflowService.WorkflowServiceClient;

namespace Seyir.Sdk.Tests;

/// <summary>Arayüzün ilişki ağacı (plan G2): kökün altındaki child'lar tek görünürlük sorgusuyla, ağaç olarak.</summary>
public sealed class UiRelationsTests
{
    [Workflow]
    public sealed class Leaf
    {
        [WorkflowRun]
        public Task<string> RunAsync(string name) => Task.FromResult(name);
    }

    [Workflow]
    public sealed class Middle
    {
        [WorkflowRun]
        public async Task<string> RunAsync(string id) =>
            await Workflow.ExecuteChildWorkflowAsync((Leaf l) => l.RunAsync("torun"), new ChildWorkflowOptions { Id = $"{id}-torun" });
    }

    [Workflow]
    public sealed class Root
    {
        private bool _done;

        [WorkflowRun]
        public async Task RunAsync(string id)
        {
            await Workflow.ExecuteChildWorkflowAsync((Middle m) => m.RunAsync($"{id}-a"), new ChildWorkflowOptions { Id = $"{id}-a" });
            await Workflow.ExecuteChildWorkflowAsync((Leaf l) => l.RunAsync("b"), new ChildWorkflowOptions { Id = $"{id}-b" });
            await Workflow.WaitConditionAsync(() => _done);
        }

        [WorkflowSignal]
        public Task FinishAsync()
        {
            _done = true;
            return Task.CompletedTask;
        }
    }

    [Fact]
    public async Task The_tree_holds_the_root_its_children_and_grandchildren()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = GrpcChannel.ForAddress($"http://localhost:{server.Port}");
        var api = new SeyirApi(new WorkflowServiceClient(channel), new OperatorServiceClient(channel));
        var client = await TemporalClient.ConnectAsync(new TemporalClientConnectOptions($"localhost:{server.Port}"));
        string queue = $"ui-rel-{Guid.NewGuid():N}";
        using var worker = new TemporalWorker(client, new TemporalWorkerOptions(queue).AddWorkflow<Root>().AddWorkflow<Middle>().AddWorkflow<Leaf>());
        await worker.ExecuteAsync(() => Within(async () =>
        {
            string id = $"rel-{Guid.NewGuid():N}";
            var handle = await client.StartWorkflowAsync((Root w) => w.RunAsync(id), new WorkflowOptions(id, queue));
            string run = handle.ResultRunId!;

            RelationRows rows;
            do
            {
                await Task.Delay(100, Ct);
                rows = await api.RelationsAsync("default", id, run, Ct);
            }
            while (rows.Rows.Count < 4 || rows.Rows.Count(r => r.Status == WorkflowExecutionStatus.Completed) < 3);

            Assert.False(rows.Truncated);
            var tree = RelationTree.Build(rows.Rows, id, run);
            var root = Assert.Single(tree.Roots);
            Assert.Empty(tree.Orphans);
            Assert.Equal((id, 4), (root.Row.WorkflowId, root.Size));
            Assert.Equal([$"{id}-a", $"{id}-b"], root.Children.Select(c => c.Row.WorkflowId));
            Assert.Equal($"{id}-a-torun", Assert.Single(root.Children[0].Children).Row.WorkflowId);
            Assert.Equal("Middle", root.Children[0].Row.Type);
            Assert.Equal(new Dictionary<WorkflowExecutionStatus, int> { [WorkflowExecutionStatus.Running] = 1, [WorkflowExecutionStatus.Completed] = 3 }, tree.Counts);

            // Torunun sayfasından da aynı ağaç: kökü Describe verir.
            var grandchild = rows.Rows.Single(r => r.WorkflowId == $"{id}-a-torun");
            var described = await api.DescribeAsync("default", grandchild.WorkflowId, grandchild.RunId, Ct);
            Assert.Equal((id, run), (described.WorkflowExecutionInfo.RootExecution.WorkflowId, described.WorkflowExecutionInfo.RootExecution.RunId));
            Assert.Equal([(id, run), ($"{id}-a", root.Children[0].Row.RunId), (grandchild.WorkflowId, grandchild.RunId)],
                tree.PathTo(grandchild.WorkflowId, grandchild.RunId).OrderBy(p => p.WorkflowId.Length));

            await handle.SignalAsync(w => w.FinishAsync());
            await handle.GetResultAsync();
        }), Ct);
    }

    private static RelationRow Row(string id, string? parent = null, int minute = 0) =>
        new(id, $"{id}-run", "T", WorkflowExecutionStatus.Completed, DateTimeOffset.UnixEpoch.AddMinutes(minute), null,
            parent, parent is null ? null : $"{parent}-run");

    [Fact]
    public void Siblings_are_ordered_by_start_and_rows_without_a_listed_parent_are_kept_apart()
    {
        var tree = RelationTree.Build(
            [Row("c2", "r", 2), Row("r"), Row("c1", "r", 1), Row("g", "c1", 3), Row("lost", "deleted", 4), Row("c1", "r", 1)],
            "r", "r-run");

        var root = Assert.Single(tree.Roots);
        Assert.Equal(["c1", "c2"], root.Children.Select(c => c.Row.WorkflowId));
        Assert.Equal(4, root.Size);
        Assert.Equal("lost", Assert.Single(tree.Orphans).Row.WorkflowId);
        Assert.Equal(5, tree.Total); // yinelenen satır bir kez sayılır
        Assert.Empty(tree.PathTo("yok", "yok"));
        Assert.Equal(["lost"], tree.PathTo("lost", "lost-run").Select(p => p.WorkflowId));
    }

    [Fact]
    public void The_query_quotes_the_root()
    {
        Assert.Equal("RootWorkflowId = 'a''b' AND RootRunId = 'r'", SeyirApi.RelationsQuery("a'b", "r"));
    }
}
