using Seyir.Persistence.Sqlite;
using Temporalio.Client;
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
