using Temporalio.Client;
using Temporalio.Exceptions;

namespace Seyir.Sdk.Tests;

/// <summary>
/// Namespace kaydı Temporal gibi zorunlu: "default" hazır, kayıtsız namespace NamespaceNotFound alır; Register, Describe,
/// List, Update ve Deprecate Temporal'ın kurallarıyla.
/// </summary>
public sealed class NamespaceTests
{
    [Fact]
    public async Task Namespaces_must_be_registered_and_follow_temporal_rules()
    {
        await using var server = await TestServer.StartAsync();
        string ns = $"orders-{Guid.NewGuid():N}";
        var client = await TemporalClient.ConnectAsync(new TemporalClientConnectOptions($"localhost:{server.Port}") { Namespace = ns });
        await Within(async () =>
        {
            // Kayıtsız namespace.
            var missing = await Assert.ThrowsAsync<RpcException>(() => client.StartWorkflowAsync("Absent", [], new WorkflowOptions("ns-1", "ns-queue")));
            Assert.Equal((RpcException.StatusCode.NotFound, $"Namespace {ns} is not found."), (missing.Code, missing.Message));

            await Operator.CallWorkflowServiceAsync(client, "RegisterNamespace",
                $$$"""{"namespace":"{{{ns}}}","description":"siparişler","ownerEmail":"ops@example.com","workflowExecutionRetentionPeriod":"172800s","data":{"team":"pay"}}""");
            var exists = await Assert.ThrowsAsync<RpcException>(() => Operator.RegisterNamespaceAsync(client, ns));
            Assert.Equal(RpcException.StatusCode.AlreadyExists, exists.Code);
            var tooShort = await Assert.ThrowsAsync<RpcException>(() => Operator.CallWorkflowServiceAsync(client, "RegisterNamespace",
                """{"namespace":"short-retention","workflowExecutionRetentionPeriod":"60s"}"""));
            Assert.Equal("A valid retention period is not set on request.", tooShort.Message);

            string described = await Operator.CallWorkflowServiceAsync(client, "DescribeNamespace", $$$"""{"namespace":"{{{ns}}}"}""");
            Assert.Contains("\"description\": \"siparişler\"", described, StringComparison.Ordinal);
            Assert.Contains("\"state\": \"NAMESPACE_STATE_REGISTERED\"", described, StringComparison.Ordinal);
            Assert.Contains("\"workflowExecutionRetentionTtl\": \"172800s\"", described, StringComparison.Ordinal);
            string listed = await Operator.CallWorkflowServiceAsync(client, "ListNamespaces", "{}");
            Assert.Contains($"\"name\": \"{ns}\"", listed, StringComparison.Ordinal);
            Assert.Contains("\"name\": \"default\"", listed, StringComparison.Ordinal);

            var handle = await client.StartWorkflowAsync("Absent", [], new WorkflowOptions("ns-1", "ns-queue"));

            // Güncelleme: veri birleşir, boş açıklama değiştirmez.
            string updated = await Operator.CallWorkflowServiceAsync(client, "UpdateNamespace",
                $$$"""{"namespace":"{{{ns}}}","updateInfo":{"ownerEmail":"new@example.com","data":{"tier":"gold"}},"config":{"workflowExecutionRetentionTtl":"259200s"}}""");
            Assert.Contains("\"ownerEmail\": \"new@example.com\"", updated, StringComparison.Ordinal);
            Assert.Contains("\"team\": \"pay\"", updated, StringComparison.Ordinal);
            Assert.Contains("\"tier\": \"gold\"", updated, StringComparison.Ordinal);
            Assert.Contains("\"description\": \"siparişler\"", updated, StringComparison.Ordinal);

            // Deprecated: yeni iş başlatılamaz, var olan run'lar yönetilebilir; geri alınamaz.
            await Operator.CallWorkflowServiceAsync(client, "DeprecateNamespace", $$$"""{"namespace":"{{{ns}}}"}""");
            var deprecated = await Assert.ThrowsAsync<RpcException>(() => client.StartWorkflowAsync("Absent", [], new WorkflowOptions("ns-2", "ns-queue")));
            Assert.Equal(RpcException.StatusCode.FailedPrecondition, deprecated.Code);
            await handle.TerminateAsync("bitti");
            var revive = await Assert.ThrowsAsync<RpcException>(() => Operator.CallWorkflowServiceAsync(client, "UpdateNamespace",
                $$$"""{"namespace":"{{{ns}}}","updateInfo":{"state":"NAMESPACE_STATE_REGISTERED"}}"""));
            Assert.Equal("Invalid namespace state update.", revive.Message);
        });
    }
}
