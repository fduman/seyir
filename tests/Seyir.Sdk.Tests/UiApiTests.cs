extern alias protocol;
using Grpc.Net.Client;
using protocol::Temporalio.Api.Enums.V1;
using OperatorServiceClient = protocol::Temporalio.Api.OperatorService.V1.OperatorService.OperatorServiceClient;
using WorkflowServiceClient = protocol::Temporalio.Api.WorkflowService.V1.WorkflowService.WorkflowServiceClient;
using Seyir.Ui.Services;
using Temporalio.Client;

namespace Seyir.Sdk.Tests;

/// <summary>Arayüzün gRPC katmanı gerçek bir Seyir sunucusuna karşı: namespace listesi, sorgu, durum filtresi ve sayfalama.</summary>
public sealed class UiApiTests
{
    [Fact]
    public async Task The_ui_lists_namespaces_and_pages_through_queried_workflows()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = GrpcChannel.ForAddress($"http://localhost:{server.Port}");
        var api = new SeyirApi(new WorkflowServiceClient(channel), new OperatorServiceClient(channel));
        var client = await TemporalClient.ConnectAsync(new TemporalClientConnectOptions($"localhost:{server.Port}"));
        await Within(async () =>
        {
            Assert.Contains(await api.ListNamespacesAsync(Ct), n => n.Name == "default" && n.State == NamespaceState.Registered);

            string type = $"UiFlow{Guid.NewGuid():N}";
            var handles = new List<WorkflowHandle>();
            for (int i = 0; i < 3; i++)
            {
                handles.Add(await client.StartWorkflowAsync(type, [], new WorkflowOptions($"{type}-{i}", "ui-queue")));
            }
            await handles[0].TerminateAsync("bitti");
            string query = $"WorkflowType = '{type}'";
            string terminated = WorkflowQueries.Combine(query, WorkflowExecutionStatus.Terminated);
            while (await api.CountWorkflowsAsync("default", query, Ct) < 3 || await api.CountWorkflowsAsync("default", terminated, Ct) < 1)
            {
                await Task.Delay(50, Ct);
            }

            var first = await api.ListWorkflowsAsync("default", query, 2, null, Ct);
            Assert.Equal(2, first.Rows.Count);
            Assert.True(first.HasMore);
            var second = await api.ListWorkflowsAsync("default", query, 2, first.NextPageToken, Ct);
            Assert.False(second.HasMore);
            Assert.Equal(handles.Select(h => h.Id).Order(), first.Rows.Concat(second.Rows).Select(r => r.WorkflowId).Order());

            var row = Assert.Single((await api.ListWorkflowsAsync("default", terminated, 10, null, Ct)).Rows);
            Assert.Equal((handles[0].Id, WorkflowExecutionStatus.Terminated, type), (row.WorkflowId, row.Status, row.Type));
        });
    }

    [Fact]
    public async Task The_ui_describes_a_workflow_and_reads_its_history_with_readable_payloads()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = GrpcChannel.ForAddress($"http://localhost:{server.Port}");
        var api = new SeyirApi(new WorkflowServiceClient(channel), new OperatorServiceClient(channel));
        var client = await TemporalClient.ConnectAsync(new TemporalClientConnectOptions($"localhost:{server.Port}"));
        await Within(async () =>
        {
            string id = $"ui-detail-{Guid.NewGuid():N}";
            var handle = await client.StartWorkflowAsync("UiDetail", ["merhaba"], new WorkflowOptions(id, "ui-queue"));
            var running = await api.DescribeAsync("default", id, "", Ct);
            Assert.Equal((WorkflowExecutionStatus.Running, handle.ResultRunId), (running.WorkflowExecutionInfo.Status, running.WorkflowExecutionInfo.Execution.RunId));

            await handle.TerminateAsync("yeter");
            var events = await api.HistoryAsync("default", id, handle.ResultRunId!, 100, Ct);
            Assert.Equal(EventType.WorkflowExecutionStarted, events[0].EventType);
            Assert.Equal("\"merhaba\"", PayloadText.Of(events[0].WorkflowExecutionStartedEventAttributes.Input));
            string started = PayloadText.AttributesOf(events[0]);
            Assert.Contains("\"\\\"merhaba\\\"\"", started, StringComparison.Ordinal); // payload okunur metin, base64 değil
            Assert.Contains("UiDetail", started, StringComparison.Ordinal);
            Assert.Equal(EventType.WorkflowExecutionTerminated, events[^1].EventType);
            Assert.Single(await api.HistoryAsync("default", id, handle.ResultRunId!, 1, Ct));
        });
    }

    [Fact]
    public async Task The_ui_signals_cancels_terminates_and_deletes_workflows()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = GrpcChannel.ForAddress($"http://localhost:{server.Port}");
        var api = new SeyirApi(new WorkflowServiceClient(channel), new OperatorServiceClient(channel));
        var client = await TemporalClient.ConnectAsync(new TemporalClientConnectOptions($"localhost:{server.Port}"));
        await Within(async () =>
        {
            string id = $"ui-actions-{Guid.NewGuid():N}";
            var handle = await client.StartWorkflowAsync("UiActions", [], new WorkflowOptions(id, "ui-queue"));
            string run = handle.ResultRunId!;
            const string input = """{"tutar": 42, "para": "₺"}""";

            await api.SignalAsync("default", id, run, "fiyat", input, Ct);
            await Assert.ThrowsAnyAsync<System.Text.Json.JsonException>(() => api.SignalAsync("default", id, run, "fiyat", "{bozuk", Ct));
            await api.CancelAsync("default", id, run, "kullanıcı istedi", Ct);
            await api.TerminateAsync("default", id, run, "yeter", Ct);

            var events = await api.HistoryAsync("default", id, run, 100, Ct);
            var signaled = events.Single(e => e.EventType == EventType.WorkflowExecutionSignaled).WorkflowExecutionSignaledEventAttributes;
            Assert.Equal(("fiyat", input, SeyirApi.Identity), (signaled.SignalName, PayloadText.Of(signaled.Input), signaled.Identity));
            Assert.Contains(events, e => e.EventType == EventType.WorkflowExecutionCancelRequested);
            var terminated = events[^1].WorkflowExecutionTerminatedEventAttributes;
            Assert.Equal(("yeter", SeyirApi.Identity), (terminated.Reason, terminated.Identity));

            await api.DeleteAsync("default", id, run, Ct);
            while (true)
            {
                try
                {
                    await api.DescribeAsync("default", id, run, Ct);
                    await Task.Delay(50, Ct);
                }
                catch (Grpc.Core.RpcException e) when (e.StatusCode == Grpc.Core.StatusCode.NotFound)
                {
                    break;
                }
            }
        });
    }

    [Theory]
    [InlineData(null, true)]
    [InlineData("false", false)]
    [InlineData("True", true)]
    public void The_ui_is_read_only_unless_configured_otherwise(string? value, bool readOnly) =>
        Assert.Equal(readOnly, UiOptions.From(value).ReadOnly);

    [Fact]
    public void A_misspelled_read_only_setting_is_refused() =>
        Assert.Throws<InvalidOperationException>(() => UiOptions.From("hayir"));

    [Theory]
    [InlineData(null, null, "")]
    [InlineData("WorkflowType = 'A'", null, "WorkflowType = 'A'")]
    [InlineData("", WorkflowExecutionStatus.Running, "ExecutionStatus = 'Running'")]
    [InlineData(" WorkflowType = 'A' ", WorkflowExecutionStatus.ContinuedAsNew, "(WorkflowType = 'A') AND ExecutionStatus = 'ContinuedAsNew'")]
    [InlineData("A = 1 OR B = 2", WorkflowExecutionStatus.Failed, "(A = 1 OR B = 2) AND ExecutionStatus = 'Failed'")]
    [InlineData("   ", WorkflowExecutionStatus.TimedOut, "ExecutionStatus = 'TimedOut'")]
    public void Status_filters_are_combined_with_the_query(string? query, WorkflowExecutionStatus? status, string expected) =>
        Assert.Equal(expected, WorkflowQueries.Combine(query, status));

    [Fact]
    public void Links_carry_workflow_ids_and_queries_in_the_query_string()
    {
        Assert.Equal("/namespaces/a%20b/workflow?id=orders%2F42&run=r1", Links.Workflow("a b", "orders/42", "r1"));
        Assert.Equal("/namespaces/default/workflows?query=X%20%3D%20%271%27&status=Running", Links.Workflows("default", " X = '1' ", "Running"));
        Assert.Equal("/namespaces/default/workflows", Links.Workflows("default", "  ", null));
        Assert.Equal(WorkflowExecutionStatus.ContinuedAsNew, WorkflowQueries.Parse("ContinuedAsNew"));
        Assert.Null(WorkflowQueries.Parse("Bogus"));
    }

    [Fact]
    public async Task Calls_to_an_unreachable_server_fail_within_the_timeout_with_a_readable_message()
    {
        using var channel = GrpcChannel.ForAddress($"http://localhost:{TestServer.FreePort()}");
        var api = new SeyirApi(new WorkflowServiceClient(channel), new OperatorServiceClient(channel), TimeSpan.FromSeconds(2));
        var error = await Assert.ThrowsAsync<Grpc.Core.RpcException>(() => api.ListNamespacesAsync(Ct));
        Assert.Contains(UiErrors.Of(error), new[] { "Seyir sunucusuna ulaşılamıyor.", "Seyir sunucusu zamanında yanıt vermedi." });
    }
}
