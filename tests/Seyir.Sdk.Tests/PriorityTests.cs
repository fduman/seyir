extern alias protocol;
using Grpc.Net.Client;
using protocol::Temporalio.Api.Enums.V1;
using protocol::Temporalio.Api.WorkflowService.V1;
using Temporalio.Client;
using TaskQueue = protocol::Temporalio.Api.TaskQueue.V1.TaskQueue;
using WorkflowServiceClient = protocol::Temporalio.Api.WorkflowService.V1.WorkflowService.WorkflowServiceClient;

namespace Seyir.Sdk.Tests;

/// <summary>Öncelikli eşleşme: backlog'daki işler önce priority_key'e (1 en yüksek), aynı seviyede lane'e geliş sırasına göre verilir.</summary>
public sealed class PriorityTests
{
    [Fact]
    public async Task Backlogged_tasks_are_handed_out_by_priority_key_and_described_per_key()
    {
        await using var server = await TestServer.StartAsync();
        var client = await server.ConnectAsync();
        using var channel = GrpcChannel.ForAddress($"http://localhost:{server.Port}");
        var workflows = new WorkflowServiceClient(channel);
        string queue = $"priority-{Guid.NewGuid():N}";
        await Within(async () =>
        {
            // Worker yokken: işler backlog'a. Anahtar 0 (verilmedi) varsayılan seviye 3'tür, 7 son seviyeye (5) kırpılır.
            (string Id, int Key)[] started = [("a", 5), ("b", 3), ("c", 1), ("d", 0), ("e", 7), ("f", 2), ("g", 1)];
            foreach (var (id, key) in started)
            {
                var options = new WorkflowOptions($"{queue}-{id}", queue);
                if (key != 0)
                {
                    options.Priority = new Temporalio.Common.Priority(priorityKey: key);
                }
                await client.StartWorkflowAsync("NoWorker", [], options);
            }

            var described = await TaskQueueTests.WaitAsync(() => TaskQueueTests.DescribeAsync(workflows, queue, TaskQueueType.Workflow, stats: true),
                r => r.Stats.ApproximateBacklogCount == started.Length);
            Assert.Equal(new Dictionary<int, long> { [1] = 2, [2] = 1, [3] = 2, [5] = 2 },
                described.StatsByPriorityKey.ToDictionary(s => s.Key, s => s.Value.ApproximateBacklogCount));
            Assert.Empty((await TaskQueueTests.DescribeAsync(workflows, queue, TaskQueueType.Workflow, stats: false)).StatsByPriorityKey);

            var order = new List<string>();
            for (int i = 0; i < started.Length; i++)
            {
                var polled = await workflows.PollWorkflowTaskQueueAsync(new PollWorkflowTaskQueueRequest
                {
                    Namespace = "default", TaskQueue = new TaskQueue { Name = queue }, Identity = "raw-poller",
                }, cancellationToken: Ct);
                order.Add(polled.WorkflowExecution.WorkflowId[(queue.Length + 1)..]);
            }
            // Farklı flow'ların işleri lane'e gönderildikleri sırayla gelmeyebilir: aynı seviyenin içi sırasız denetlenir.
            var level = started.ToDictionary(s => s.Id, s => s.Key switch { 0 => 3, > 5 => 5, var k => k });
            Assert.Equal([1, 1, 2, 3, 3, 5, 5], order.Select(id => level[id]));
            Assert.Equal(started.Select(s => s.Id).Order(), order.Order());
        });
    }
}
