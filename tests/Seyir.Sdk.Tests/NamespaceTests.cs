using Seyir.Persistence.Sqlite;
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

    [Fact]
    public async Task Changing_calls_need_an_explicit_namespace_and_capabilities_are_reported()
    {
        await using var server = await TestServer.StartAsync();
        var client = await server.ConnectAsync();
        await Within(async () =>
        {
            // Boş namespace'li bir istek varsayılanı kullanımdan kaldırmamalı (Python SDK'nın bütün RPC'leri boş istekle denemesi).
            foreach (string rpc in new[] { "DeprecateNamespace", "UpdateNamespace" })
            {
                var empty = await Assert.ThrowsAsync<RpcException>(() => Operator.CallWorkflowServiceAsync(client, rpc, "{}"));
                Assert.Equal((RpcException.StatusCode.InvalidArgument, "Namespace not set on request."), (empty.Code, empty.Message));
            }
            string described = await Operator.CallWorkflowServiceAsync(client, "DescribeNamespace", """{"namespace":"default"}""");
            Assert.Contains("NAMESPACE_STATE_REGISTERED", described, StringComparison.Ordinal);
            Assert.Contains("\"eagerWorkflowStart\": true", described, StringComparison.Ordinal);
            Assert.Contains("\"asyncUpdate\": true", described, StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task Deleted_namespaces_are_renamed_refused_and_purged_and_the_name_can_be_registered_again()
    {
        string db = TestServer.NewDatabasePath();
        await using var server = await TestServer.StartAsync(db, TestServer.FreePort(), deleteOnDispose: true,
            "--Seyir:Testing:NamespaceDeleteGrace=1", "--Seyir:Namespaces:PurgeInterval=0.2");
        string ns = $"doomed-{Guid.NewGuid():N}";
        var client = await TemporalClient.ConnectAsync(new TemporalClientConnectOptions($"localhost:{server.Port}") { Namespace = ns });
        await Within(async () =>
        {
            await Operator.RegisterNamespaceAsync(client, ns);
            var handle = await client.StartWorkflowAsync("Absent", [], new WorkflowOptions("doomed-1", "doomed-queue"));
            string described = await Operator.CallWorkflowServiceAsync(client, "DescribeNamespace", $$$"""{"namespace":"{{{ns}}}"}""");
            string id = described.Split("\"id\": \"")[1].Split('"')[0];

            // Temporal'ın doğrulamaları.
            var both = await Assert.ThrowsAsync<RpcException>(() => Operator.CallAsync(client, "DeleteNamespace",
                $$$"""{"namespace":"{{{ns}}}","namespaceId":"{{{id}}}"}"""));
            Assert.Equal((RpcException.StatusCode.InvalidArgument, "only one of namespace or namespace ID must be set"), (both.Code, both.Message));

            string deleted = await Operator.CallAsync(client, "DeleteNamespace", $$$"""{"namespace":"{{{ns}}}"}""");
            string newName = $"{ns}-deleted-{id[..5]}";
            Assert.Contains($"\"deletedNamespace\": \"{newName}\"", deleted, StringComparison.Ordinal);

            // Eski ad bulunmaz, yeni adı silinmiş görünür; listede ancak istenirse.
            var missing = await Assert.ThrowsAsync<RpcException>(() => client.StartWorkflowAsync("Absent", [], new WorkflowOptions("doomed-2", "doomed-queue")));
            Assert.Equal(RpcException.StatusCode.NotFound, missing.Code);
            string tomb = await Operator.CallWorkflowServiceAsync(client, "DescribeNamespace", $$$"""{"namespace":"{{{newName}}}"}""");
            Assert.Contains("\"state\": \"NAMESPACE_STATE_DELETED\"", tomb, StringComparison.Ordinal);
            Assert.DoesNotContain(newName, await Operator.CallWorkflowServiceAsync(client, "ListNamespaces", "{}"), StringComparison.Ordinal);
            Assert.Contains(newName, await Operator.CallWorkflowServiceAsync(client, "ListNamespaces", """{"namespaceFilter":{"includeDeleted":true}}"""),
                StringComparison.Ordinal);
            // Eski adla istek: NotFound (yeni adla InvalidState olurdu).
            var gone = await Assert.ThrowsAsync<RpcException>(() => handle.DescribeAsync());
            Assert.Equal(RpcException.StatusCode.NotFound, gone.Code);

            // Temizlik: run'lar, görünürlük ve kayıt işaretlenir; sonra ad yeniden kaydedilebilir.
            var deadline = DateTime.UtcNow.AddSeconds(60);
            while (true)
            {
                Microsoft.Data.Sqlite.SqliteConnection.ClearAllPools();
                await using var sqlite = new SqliteDatabase($"Data Source={db}");
                await using var conn = await sqlite.OpenAsync(Ct);
                await using var check = conn.CreateCommand();
                check.CommandText = "SELECT (SELECT purged_at FROM namespaces WHERE former_name = $ns), " +
                                    "(SELECT COUNT(*) FROM flow_run), (SELECT COUNT(*) FROM executions_visibility)";
                check.Parameters.AddWithValue("$ns", ns);
                await using var r = await check.ExecuteReaderAsync(Ct);
                await r.ReadAsync(Ct);
                if (!r.IsDBNull(0))
                {
                    Assert.Equal((0L, 0L), (r.GetInt64(1), r.GetInt64(2)));
                    break;
                }
                Assert.True(DateTime.UtcNow < deadline, "the deleted namespace was not purged");
                await Task.Delay(200, Ct);
            }
            await Operator.RegisterNamespaceAsync(client, ns);
            await client.StartWorkflowAsync("Absent", [], new WorkflowOptions("doomed-1", "doomed-queue"));
        });
    }
}
