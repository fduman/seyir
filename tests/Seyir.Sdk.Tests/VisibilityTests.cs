using Seyir.Persistence.Sqlite;
using Temporalio.Client;
using Temporalio.Common;
using Temporalio.Exceptions;

namespace Seyir.Sdk.Tests;

/// <summary>
/// Görünürlük kaydı catalog kuyruğundan eşzamansız yazılır: başlatılan ve kapanan run'lar kısa bir gecikmeyle
/// ListWorkflows ve CountWorkflows'ta görünür; çalışanlar önde, kapanmışlar kapanış bilgileriyle. Namespace'ler ayrıdır.
/// </summary>
public sealed class VisibilityTests
{
    [Fact]
    public async Task Started_and_closed_runs_are_listed_and_counted_per_namespace()
    {
        await using var server = await TestServer.StartAsync();
        string ns = $"visibility-{Guid.NewGuid():N}";
        var client = await TemporalClient.ConnectAsync(new TemporalClientConnectOptions($"localhost:{server.Port}") { Namespace = ns });
        var other = await TemporalClient.ConnectAsync(new TemporalClientConnectOptions($"localhost:{server.Port}") { Namespace = ns + "-other" });
        await Operator.RegisterNamespaceAsync(client, ns);
        await Operator.RegisterNamespaceAsync(client, ns + "-other");
        await Within(async () =>
        {
            var closed = await client.StartWorkflowAsync("Absent", [], new WorkflowOptions("vis-closed", "vis-queue"));
            await closed.TerminateAsync("bitti");
            var running = await client.StartWorkflowAsync("Absent", [], new WorkflowOptions("vis-running", "vis-queue"));
            await other.StartWorkflowAsync("Absent", [], new WorkflowOptions("vis-other", "vis-queue"));

            List<WorkflowExecution> listed = [];
            var deadline = DateTime.UtcNow.AddSeconds(30);
            while (DateTime.UtcNow < deadline)
            {
                listed = [];
                await foreach (var e in client.ListWorkflowsAsync(""))
                {
                    listed.Add(e);
                }
                if (listed.Count == 2 && listed.Any(e => e.CloseTime is not null))
                {
                    break;
                }
                await Task.Delay(50, Ct);
            }

            Assert.Equal(["vis-running", "vis-closed"], listed.Select(e => e.Id));
            Assert.Equal(running.ResultRunId, listed[0].RunId);
            Assert.Equal("Running", listed[0].Status.ToString());
            Assert.Null(listed[0].CloseTime);
            Assert.Equal("Absent", listed[0].WorkflowType);
            Assert.Equal("vis-queue", listed[0].TaskQueue);
            Assert.Equal("Terminated", listed[1].Status.ToString());
            Assert.NotNull(listed[1].CloseTime);
            Assert.True(listed[1].HistoryLength > 0);
            Assert.Equal(2, (await client.CountWorkflowsAsync("")).Count);

            // Sorgu dili (Temporal SQL visibility kuralları).
            var byId = new List<string>();
            await foreach (var e in client.ListWorkflowsAsync("WorkflowId = 'vis-running' AND ExecutionStatus = 'Running'"))
            {
                byId.Add(e.Id);
            }
            Assert.Equal(["vis-running"], byId);
            Assert.Equal(1, (await client.CountWorkflowsAsync("ExecutionStatus = 'Terminated' AND CloseTime IS NOT NULL")).Count);
            var grouped = await client.CountWorkflowsAsync("GROUP BY ExecutionStatus");
            Assert.Equal(2, grouped.Count);
            Assert.Equal(2, grouped.Groups.Count);
            Assert.All(grouped.Groups, g => Assert.Equal(1, g.Count));

            var query = await Assert.ThrowsAsync<RpcException>(async () =>
            {
                await foreach (var _ in client.ListWorkflowsAsync("Foo = 'bar'"))
                {
                }
            });
            Assert.Equal(RpcException.StatusCode.InvalidArgument, query.Code);
            Assert.Equal("invalid query: invalid search attribute: Foo", query.Message);
            await running.TerminateAsync("bitti");
        });
    }

    /// <summary>Görünürlük kaydı olmayan run'lar (catalog görevinden önce yazılmış) cell devralınınca taramayla yazılır.</summary>
    [Fact]
    public async Task Runs_without_visibility_rows_are_backfilled_when_the_cell_is_taken_over()
    {
        string db = TestServer.NewDatabasePath();
        string ns = $"backfill-{Guid.NewGuid():N}";
        try
        {
            await using (var first = await TestServer.StartAsync(db, TestServer.FreePort(), deleteOnDispose: false))
            {
                var client = await TemporalClient.ConnectAsync(new TemporalClientConnectOptions($"localhost:{first.Port}") { Namespace = ns });
                await Operator.RegisterNamespaceAsync(client, ns);
                var handle = await client.StartWorkflowAsync("Absent", [], new WorkflowOptions("old-run", "vis-queue"));
                await handle.TerminateAsync("bitti");
                await WaitForCountAsync(client, 1);
            }
            // Yükseltmeden önceki durum: run'lar var, görünürlük kaydı ve tarama işareti yok.
            await using (var sqlite = new SqliteDatabase($"Data Source={db}"))
            await using (var conn = await sqlite.OpenAsync(Ct))
            {
                await using var clear = conn.CreateCommand();
                clear.CommandText = "DELETE FROM executions_visibility; DELETE FROM catalog_backfill;";
                await clear.ExecuteNonQueryAsync(Ct);
            }
            Microsoft.Data.Sqlite.SqliteConnection.ClearAllPools();

            await using var second = await TestServer.StartAsync(db, TestServer.FreePort(), deleteOnDispose: false);
            var again = await TemporalClient.ConnectAsync(new TemporalClientConnectOptions($"localhost:{second.Port}") { Namespace = ns });
            await WaitForCountAsync(again, 1);
            await foreach (var e in again.ListWorkflowsAsync(""))
            {
                Assert.Equal("old-run", e.Id);
                Assert.Equal("Terminated", e.Status.ToString());
            }
        }
        finally
        {
            Microsoft.Data.Sqlite.SqliteConnection.ClearAllPools();
            foreach (var suffix in new[] { "", "-wal", "-shm" })
            {
                File.Delete(db + suffix);
            }
        }
    }

    /// <summary>
    /// Özel search attribute'lar OperatorService ile kaydedilir; başlatmada ve workflow'un upsert'inde doğrulanır,
    /// görünürlüğe ayrılmış sütunlarına yazılır ve sorguda takma adla kullanılır.
    /// </summary>
    [Fact]
    public async Task Registered_search_attributes_are_validated_written_and_queried()
    {
        await using var server = await TestServer.StartAsync();
        string ns = $"attributes-{Guid.NewGuid():N}";
        var client = await TemporalClient.ConnectAsync(new TemporalClientConnectOptions($"localhost:{server.Port}") { Namespace = ns });
        await Operator.RegisterNamespaceAsync(client, ns);
        var customer = SearchAttributeKey.CreateKeyword("CustomerId");
        var amount = SearchAttributeKey.CreateLong("Amount");
        var tags = SearchAttributeKey.CreateKeywordList("Tags");
        var due = SearchAttributeKey.CreateDateTimeOffset("DueAt");
        await Within(async () =>
        {
            string add = $$$"""
                {"namespace":"{{{ns}}}","searchAttributes":{"CustomerId":"INDEXED_VALUE_TYPE_KEYWORD","Amount":"INDEXED_VALUE_TYPE_INT",
                 "Tags":"INDEXED_VALUE_TYPE_KEYWORD_LIST","DueAt":"INDEXED_VALUE_TYPE_DATETIME"}}
                """;
            await Operator.CallAsync(client, "AddSearchAttributes", add);
            await Operator.CallAsync(client, "AddSearchAttributes", add); // zaten kayıtlı: atlanır
            string listed = await Operator.CallAsync(client, "ListSearchAttributes", $$$"""{"namespace":"{{{ns}}}"}""");
            Assert.Contains("\"CustomerId\": \"INDEXED_VALUE_TYPE_KEYWORD\"", listed, StringComparison.Ordinal);
            Assert.Contains("\"WorkflowId\": \"INDEXED_VALUE_TYPE_KEYWORD\"", listed, StringComparison.Ordinal);

            var reserved = await Assert.ThrowsAsync<RpcException>(() => Operator.CallAsync(client, "AddSearchAttributes",
                $$$"""{"namespace":"{{{ns}}}","searchAttributes":{"WorkflowId":"INDEXED_VALUE_TYPE_KEYWORD"}}"""));
            Assert.Equal(("Search attribute WorkflowId is reserved by system.", RpcException.StatusCode.InvalidArgument), (reserved.Message, reserved.Code));
            // Temporal SQL: kayıtlı olmayan ad sessizce geçilir, sistem adı reddedilir; boş namespace reddedilir.
            await Operator.CallAsync(client, "RemoveSearchAttributes", $$$"""{"namespace":"{{{ns}}}","searchAttributes":["Nope"]}""");
            var system = await Assert.ThrowsAsync<RpcException>(() => Operator.CallAsync(client, "RemoveSearchAttributes",
                $$$"""{"namespace":"{{{ns}}}","searchAttributes":["WorkflowId"]}"""));
            Assert.Equal("Unable to remove non-custom search attributes: [WorkflowId].", system.Message);
            var noNamespace = await Assert.ThrowsAsync<RpcException>(() => Operator.CallAsync(client, "ListSearchAttributes", "{}"));
            Assert.Equal("Namespace is not set on request.", noNamespace.Message);

            var options = new WorkflowOptions("sa-1", "vis-queue")
            {
                TypedSearchAttributes = new SearchAttributeCollection.Builder()
                    .Set(customer, "c-1").Set(amount, 42).Set(tags, ["a", "b"]).Set(due, new DateTimeOffset(2026, 12, 1, 9, 0, 0, TimeSpan.Zero))
                    .ToSearchAttributeCollection(),
            };
            var handle = await client.StartWorkflowAsync("Absent", [], options);
            var undefined = await Assert.ThrowsAsync<RpcException>(() => client.StartWorkflowAsync("Absent", [], new WorkflowOptions("sa-2", "vis-queue")
            {
                TypedSearchAttributes = new SearchAttributeCollection.Builder().Set(SearchAttributeKey.CreateKeyword("Nope"), "x").ToSearchAttributeCollection(),
            }));
            Assert.Equal(("search attribute Nope is not defined", RpcException.StatusCode.InvalidArgument), (undefined.Message, undefined.Code));

            foreach (string query in new[]
                     {
                         "CustomerId = 'c-1'", "Amount > 40 AND Amount < 50", "Tags = 'b'", "DueAt >= '2026-12-01T09:00:00Z'", "CustomerId STARTS_WITH 'c'",
                     })
            {
                var deadline = DateTime.UtcNow.AddSeconds(30);
                while ((await client.CountWorkflowsAsync(query)).Count != 1)
                {
                    Assert.True(DateTime.UtcNow < deadline, $"no match for {query}");
                    await Task.Delay(50, Ct);
                }
            }
            Assert.Equal(0, (await client.CountWorkflowsAsync("CustomerId = 'c-2'")).Count);
            var described = await handle.DescribeAsync();
            Assert.Equal("c-1", described.TypedSearchAttributes.Get(customer));
            await handle.TerminateAsync("bitti");
        });
    }

    private static async Task WaitForCountAsync(TemporalClient client, long count)
    {
        var deadline = DateTime.UtcNow.AddSeconds(30);
        while ((await client.CountWorkflowsAsync("")).Count != count)
        {
            Assert.True(DateTime.UtcNow < deadline, $"visibility count did not reach {count}");
            await Task.Delay(50, Ct);
        }
    }
}

/// <summary>
/// SDK istemcisiyle ham RPC çağrıları (OperatorService, WorkflowService). İstek ve yanıt tipleri yazılmaz:
/// Temporalio.Api.* hem SDK'da hem Seyir.Protocol'de var (CS0433); istek JSON'dan kurulur, yanıt JSON olarak döner.
/// </summary>
internal static class Operator
{
    public static Task<string> CallAsync(TemporalClient client, string rpc, string json) =>
        CallAsync(client.Connection.OperatorService, rpc, json);

    public static Task<string> CallWorkflowServiceAsync(TemporalClient client, string rpc, string json) =>
        CallAsync(client.Connection.WorkflowService, rpc, json);

    /// <summary>Namespace'i kaydeder (Temporal'da kayıt zorunlu).</summary>
    public static Task RegisterNamespaceAsync(TemporalClient client, string ns) =>
        CallWorkflowServiceAsync(client, "RegisterNamespace", $$$"""{"namespace":"{{{ns}}}","workflowExecutionRetentionPeriod":"86400s"}""");

    private static async Task<string> CallAsync(object service, string rpc, string json)
    {
        var method = service.GetType().GetMethod(rpc + "Async") ?? throw new InvalidOperationException(rpc);
        var parameters = method.GetParameters();
        var descriptor = (Google.Protobuf.Reflection.MessageDescriptor)parameters[0].ParameterType
            .GetProperty("Descriptor", System.Reflection.BindingFlags.Public | System.Reflection.BindingFlags.Static)!.GetValue(null)!;
        var args = new object?[parameters.Length];
        args[0] = Google.Protobuf.JsonParser.Default.Parse(json, descriptor);
        var task = (Task)method.Invoke(service, args)!;
        await task;
        var response = (Google.Protobuf.IMessage)task.GetType().GetProperty("Result")!.GetValue(task)!;
        return Google.Protobuf.JsonFormatter.Default.Format(response);
    }
}
