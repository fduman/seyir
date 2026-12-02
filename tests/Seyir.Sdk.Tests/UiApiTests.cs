extern alias protocol;
using Grpc.Net.Client;
using protocol::Temporalio.Api.Enums.V1;
using protocol::Temporalio.Api.WorkflowService.V1;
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

            var counts = await api.CountByStatusAsync("default", query, Ct);
            Assert.Equal((3L, 2L, 1L, 0L), (counts.Total, counts.Of(WorkflowExecutionStatus.Running), counts.Of(WorkflowExecutionStatus.Terminated),
                counts.Of(WorkflowExecutionStatus.Failed)));
            // Filtre alanlarından kurulan sorgu sunucunun sorgu diliyle çalışır (STARTS_WITH, tırnak, zaman aralığı).
            var filter = new WorkflowFilter(WorkflowId: $"{type}-", Type: type, TaskQueue: "ui-queue", Range: "1h");
            Assert.Equal(3, await api.CountWorkflowsAsync("default", filter.Build(DateTimeOffset.UtcNow), Ct));
            Assert.Equal(0, await api.CountWorkflowsAsync("default", (filter with { Type = "O'Brien" }).Build(DateTimeOffset.UtcNow), Ct));
            Assert.Equal(1, (await api.CountByStatusAsync("default", (filter with { WorkflowId = $"{type}-0" }).Build(DateTimeOffset.UtcNow), Ct)).Total);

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
            Assert.Contains("\"data\": \"merhaba\"", started, StringComparison.Ordinal); // payload ham JSON, base64 değil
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
        var api = Writable(channel);
        var client = await TemporalClient.ConnectAsync(new TemporalClientConnectOptions($"localhost:{server.Port}"));
        await Within(async () =>
        {
            string id = $"ui-actions-{Guid.NewGuid():N}";
            var handle = await client.StartWorkflowAsync("UiActions", [], new WorkflowOptions(id, "ui-queue"));
            string run = handle.ResultRunId!;
            const string input = """{"tutar": 42, "para": "₺"}""";

            // Aynı diyalogdan iki deneme (çift tıklama): tek signal, tek iptal isteği.
            string signal = Guid.NewGuid().ToString(), cancel = Guid.NewGuid().ToString();
            await api.SignalAsync("default", id, run, "fiyat", input, signal, Ct);
            await api.SignalAsync("default", id, run, "fiyat", input, signal, Ct);
            await Assert.ThrowsAnyAsync<System.Text.Json.JsonException>(() => api.SignalAsync("default", id, run, "fiyat", "{bozuk", Guid.NewGuid().ToString(), Ct));
            await api.CancelAsync("default", id, run, "kullanıcı istedi", cancel, Ct);
            await api.CancelAsync("default", id, run, "kullanıcı istedi", cancel, Ct);
            await api.TerminateAsync("default", id, run, "yeter", Ct);
            var closed = await Assert.ThrowsAsync<Grpc.Core.RpcException>(() =>
                api.SignalAsync("default", id, run, "geç", null, Guid.NewGuid().ToString(), Ct));
            Assert.Equal(Grpc.Core.StatusCode.NotFound, closed.StatusCode);

            var events = await api.HistoryAsync("default", id, run, 100, Ct);
            var signaled = events.Single(e => e.EventType == EventType.WorkflowExecutionSignaled).WorkflowExecutionSignaledEventAttributes;
            Assert.Equal(("fiyat", input, SeyirApi.Identity), (signaled.SignalName, PayloadText.Of(signaled.Input), signaled.Identity));
            Assert.Single(events, e => e.EventType == EventType.WorkflowExecutionCancelRequested);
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

    [Fact]
    public async Task History_pages_follow_the_requested_size_and_bad_tokens_are_refused()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = GrpcChannel.ForAddress($"http://localhost:{server.Port}");
        var workflows = new WorkflowServiceClient(channel);
        var api = new SeyirApi(workflows, new OperatorServiceClient(channel), options: new UiOptions(ReadOnly: false));
        var client = await TemporalClient.ConnectAsync(new TemporalClientConnectOptions($"localhost:{server.Port}"));
        await Within(async () =>
        {
            string id = $"ui-pages-{Guid.NewGuid():N}";
            var handle = await client.StartWorkflowAsync("UiPages", [], new WorkflowOptions(id, "ui-queue"));
            for (int i = 0; i < 4; i++)
            {
                await api.SignalAsync("default", id, handle.ResultRunId!, $"s{i}", null, Guid.NewGuid().ToString(), Ct);
            }
            await api.TerminateAsync("default", id, handle.ResultRunId!, "bitti", Ct);

            var whole = await api.HistoryAsync("default", id, handle.ResultRunId!, 1000, Ct);
            var paged = await api.HistoryAsync("default", id, handle.ResultRunId!, 1000, Ct, pageSize: 2);
            Assert.Equal(whole.Select(e => e.EventId), paged.Select(e => e.EventId));
            Assert.Equal(Enumerable.Range(1, whole.Count).Select(i => (long)i), whole.Select(e => e.EventId));
            Assert.Equal(3, (await api.HistoryAsync("default", id, handle.ResultRunId!, 3, Ct, pageSize: 2)).Count);
            var close = await api.CloseEventAsync("default", id, handle.ResultRunId!, Ct);
            Assert.Equal(EventType.WorkflowExecutionTerminated, close!.EventType);

            var bad = await Assert.ThrowsAsync<Grpc.Core.RpcException>(async () => await workflows.GetWorkflowExecutionHistoryAsync(
                new GetWorkflowExecutionHistoryRequest
                {
                    Namespace = "default",
                    Execution = new protocol::Temporalio.Api.Common.V1.WorkflowExecution { WorkflowId = id },
                    MaximumPageSize = 2,
                    NextPageToken = Google.Protobuf.ByteString.CopyFromUtf8("bozuk"),
                }, cancellationToken: Ct));
            Assert.Equal(Grpc.Core.StatusCode.InvalidArgument, bad.StatusCode);

            // Run verilmeden sayfalanırken aynı kimlikle yeni bir run başlasa da sonraki sayfa ilk run'dan gelir.
            GetWorkflowExecutionHistoryRequest Page(string runId, Google.Protobuf.ByteString token) => new()
            {
                Namespace = "default",
                Execution = new protocol::Temporalio.Api.Common.V1.WorkflowExecution { WorkflowId = id, RunId = runId },
                MaximumPageSize = 2,
                NextPageToken = token,
            };
            var first = await workflows.GetWorkflowExecutionHistoryAsync(Page("", Google.Protobuf.ByteString.Empty), cancellationToken: Ct);
            var next = await client.StartWorkflowAsync("UiPages", [], new WorkflowOptions(id, "ui-queue"));
            var second = await workflows.GetWorkflowExecutionHistoryAsync(Page("", first.NextPageToken), cancellationToken: Ct);
            Assert.Equal([3L, 4L], second.History.Events.Select(e => e.EventId));
            Assert.Equal(whole[2].EventType, second.History.Events[0].EventType);
            var foreign = await Assert.ThrowsAsync<Grpc.Core.RpcException>(async () =>
                await workflows.GetWorkflowExecutionHistoryAsync(Page(next.ResultRunId!, first.NextPageToken), cancellationToken: Ct));
            Assert.Equal(Grpc.Core.StatusCode.InvalidArgument, foreign.StatusCode);
            await api.TerminateAsync("default", id, next.ResultRunId!, "bitti", Ct);
        });
    }

    [Fact]
    public void Payloads_in_event_details_are_readable_and_other_fields_are_left_alone()
    {
        static protocol::Temporalio.Api.Common.V1.Payload Json(string encoding, string data) => new()
        {
            Metadata = { ["encoding"] = Google.Protobuf.ByteString.CopyFromUtf8(encoding) },
            Data = Google.Protobuf.ByteString.CopyFromUtf8(data),
        };
        var e = new protocol::Temporalio.Api.History.V1.HistoryEvent
        {
            EventId = 5,
            EventType = EventType.WorkflowExecutionSignaled,
            WorkflowExecutionSignaledEventAttributes = new()
            {
                SignalName = "fiyat",
                Identity = "MTIz", // "123"ün base64'ü: payload sanılıp değiştirilmemeli
                Input = new() { Payloads_ = { Json("json/plain", "123"), Json("json/protobuf", """{"a": "ş"}"""), Json("binary/null", "") } },
            },
        };
        string json = PayloadText.AttributesOf(e);
        Assert.Contains("\"identity\": \"MTIz\"", json, StringComparison.Ordinal);
        Assert.Contains("\"data\": 123", json, StringComparison.Ordinal);
        Assert.Contains("\"data\": {\"a\": \"ş\"}", json, StringComparison.Ordinal);
        Assert.Contains("\"data\": null", json, StringComparison.Ordinal);
        Assert.Contains("\"encoding\": \"json/protobuf\"", json, StringComparison.Ordinal);
        Assert.Equal("<custom/x, 3 bayt>", PayloadText.Of(Json("custom/x", "abc")));
        Assert.Equal("YWJj", PayloadText.Of(Json("binary/plain", "abc")));
    }

    [Fact]
    public void Outcomes_show_the_failure_chain_and_the_next_run()
    {
        var failed = new protocol::Temporalio.Api.History.V1.HistoryEvent
        {
            EventType = EventType.WorkflowExecutionFailed,
            WorkflowExecutionFailedEventAttributes = new()
            {
                NewExecutionRunId = "next-run",
                Failure = new()
                {
                    Message = "Activity task failed",
                    ActivityFailureInfo = new(),
                    Cause = new() { Message = "kart reddedildi", ApplicationFailureInfo = new() { Type = "PaymentError" }, StackTrace = "at Pay()" },
                },
            },
        };
        var outcome = WorkflowOutcome.Of(failed);
        Assert.Equal(("Hata", "next-run"), (outcome.Label, outcome.NextRunId));
        Assert.Contains("[PaymentError] kart reddedildi", outcome.Text, StringComparison.Ordinal);
        Assert.Contains("at Pay()", outcome.Text, StringComparison.Ordinal);
        Assert.Same(WorkflowOutcome.None, WorkflowOutcome.Of(null));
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

    [Fact]
    public async Task A_read_only_ui_refuses_actions_before_calling_the_server()
    {
        using var channel = GrpcChannel.ForAddress($"http://localhost:{TestServer.FreePort()}");
        var api = new SeyirApi(new WorkflowServiceClient(channel), new OperatorServiceClient(channel));
        Assert.True(api.ReadOnly);
        await Assert.ThrowsAsync<InvalidOperationException>(() => api.TerminateAsync("default", "w", "", "", Ct));
        await Assert.ThrowsAsync<InvalidOperationException>(() => api.CancelAsync("default", "w", "", "", "r", Ct));
        await Assert.ThrowsAsync<InvalidOperationException>(() => api.SignalAsync("default", "w", "", "s", null, "r", Ct));
        await Assert.ThrowsAsync<InvalidOperationException>(() => api.ResetAsync("default", "w", "", 3, "", true, "r", Ct));
        await Assert.ThrowsAsync<InvalidOperationException>(() => api.DeleteAsync("default", "w", "", Ct));
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("  \n ")]
    public void Empty_signal_input_sends_no_payload(string? input) => Assert.Null(PayloadText.JsonPayloads(input));

    [Fact]
    public void Signal_input_is_one_trimmed_json_payload()
    {
        var payloads = PayloadText.JsonPayloads("  {\"a\": 1}\n")!;
        var payload = Assert.Single(payloads.Payloads_);
        Assert.Equal(("json/plain", "{\"a\": 1}"), (payload.Metadata["encoding"].ToStringUtf8(), payload.Data.ToStringUtf8()));
    }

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

    [Fact]
    public async Task The_ui_describes_a_namespace_and_the_cluster()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = GrpcChannel.ForAddress($"http://localhost:{server.Port}");
        var api = new SeyirApi(new WorkflowServiceClient(channel), new OperatorServiceClient(channel));
        var cluster = new ClusterApi(new Seyir.Protocol.Admin.AdminService.AdminServiceClient(channel));
        await Within(async () =>
        {
            var ns = await api.DescribeNamespaceAsync("default", Ct);
            Assert.Equal(("default", NamespaceState.Registered), (ns.NamespaceInfo.Name, ns.NamespaceInfo.State));
            var attributes = await api.SearchAttributesAsync("default", Ct);
            Assert.Contains("WorkflowType", attributes.SystemAttributes.Keys);
            var missing = await Assert.ThrowsAsync<Grpc.Core.RpcException>(() => api.DescribeNamespaceAsync("yok-boyle-bir-namespace", Ct));
            Assert.Equal(Grpc.Core.StatusCode.NotFound, missing.StatusCode);

            var described = await cluster.DescribeAsync(Ct);
            var self = Assert.Single(described.Members);
            Assert.Equal(Seyir.Protocol.Admin.Reachability.Reachable, self.Reachability);
            Assert.Equal("Çalışıyor", ClusterApi.StateOf(self));
            Assert.Equal(described.CellCount, described.Cells.Count);
            Assert.All(described.Cells, c => Assert.Equal(self.NodeId, c.RingOwner));
        });
    }

    [Fact]
    public void Cell_health_compares_the_holders_with_the_ring_owner()
    {
        static Seyir.Protocol.Admin.CellInfo Cell(string owner, bool known, params string[] holders)
        {
            var cell = new Seyir.Protocol.Admin.CellInfo { Cell = 1, RingOwner = owner, OwnerKnown = known };
            // "!" ile biten tutan kirayı bırakıyor.
            cell.Holders.AddRange(holders.Select(h => new Seyir.Protocol.Admin.CellHolder { NodeId = h.TrimEnd('!'), Epoch = 3, Stopping = h.EndsWith('!') }));
            return cell;
        }
        Assert.Equal(CellHealth.Settled, ClusterApi.HealthOf(Cell("a", true, "a")));
        Assert.Equal(CellHealth.Moving, ClusterApi.HealthOf(Cell("a", true)));
        Assert.Equal(CellHealth.Moving, ClusterApi.HealthOf(Cell("a", true, "b")));
        Assert.Equal(CellHealth.Moving, ClusterApi.HealthOf(Cell("a", true, "a", "b!")));
        Assert.Equal(CellHealth.Moving, ClusterApi.HealthOf(Cell("a", true, "a!")));
        Assert.Equal(CellHealth.Contested, ClusterApi.HealthOf(Cell("a", true, "a", "b")));
        Assert.Equal(CellHealth.Unknown, ClusterApi.HealthOf(Cell("a", false)));
        Assert.Equal(CellHealth.Unknown, ClusterApi.HealthOf(Cell("", false)));
        Assert.Equal(CellHealth.Contested, ClusterApi.HealthOf(Cell("a", false, "b", "c")));
    }

    [Theory]
    [InlineData(30 * 24 * 3600.0, "30 gün")]
    [InlineData(12 * 3600.0, "12 sa")]
    [InlineData(90.0, "90 sn")]
    [InlineData(120.0, "2 dk")]
    [InlineData(0.0, "—")]
    [InlineData(-5.0, "—")]
    [InlineData(36 * 3600.0, "36 sa")]
    [InlineData(1.5, "1.5 sn")]
    public void Durations_are_short(double seconds, string expected) => Assert.Equal(expected, Durations.Format(TimeSpan.FromSeconds(seconds)));

    private static SeyirApi Writable(GrpcChannel channel) =>
        new(new WorkflowServiceClient(channel), new OperatorServiceClient(channel), options: new UiOptions(ReadOnly: false));
}
