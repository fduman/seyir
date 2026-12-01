using Temporalio.Client;
using Temporalio.Exceptions;

namespace Seyir.Sdk.Tests;

/// <summary>
/// DeleteWorkflowExecution (Temporal): çalışan run önce sonlandırılır, sonra eşzamansız silinir; durum, geçmiş ve görünürlük
/// kaydı gider. Saklama süresiyle silme aynı yolu kullanır (kapanışta kurulan alarm).
/// </summary>
public sealed class DeleteWorkflowTests
{
    [Fact]
    public async Task Deleted_workflows_are_terminated_and_removed_with_their_history_and_visibility()
    {
        await using var server = await TestServer.StartAsync();
        var client = await TemporalClient.ConnectAsync(new TemporalClientConnectOptions($"localhost:{server.Port}"));
        await Within(async () =>
        {
            string id = $"delete-{Guid.NewGuid():N}";
            string request = $$$"""{"namespace":"default","workflowExecution":{"workflowId":"{{{id}}}"}}""";
            var handle = await client.StartWorkflowAsync("Absent", [], new WorkflowOptions(id, "delete-queue"));
            while ((await client.CountWorkflowsAsync($"WorkflowId = '{id}'")).Count == 0)
            {
                await Task.Delay(50, Ct);
            }

            await Operator.CallWorkflowServiceAsync(client, "DeleteWorkflowExecution", request);
            while (true)
            {
                try
                {
                    await handle.DescribeAsync();
                }
                catch (RpcException e) when (e.Code == RpcException.StatusCode.NotFound)
                {
                    break;
                }
                await Task.Delay(50, Ct);
            }
            var history = await Assert.ThrowsAsync<RpcException>(() => handle.FetchHistoryAsync());
            Assert.Equal(RpcException.StatusCode.NotFound, history.Code);
            while ((await client.CountWorkflowsAsync($"WorkflowId = '{id}'")).Count != 0)
            {
                await Task.Delay(50, Ct);
            }
            var again = await Assert.ThrowsAsync<RpcException>(() => Operator.CallWorkflowServiceAsync(client, "DeleteWorkflowExecution", request));
            Assert.Equal((RpcException.StatusCode.NotFound, "Workflow execution not found."), (again.Code, again.Message));
        });
    }
}
