extern alias protocol;
using Api = protocol::Temporalio.Api;
using Microsoft.Extensions.DependencyInjection;
using Seyir.Core;
using Seyir.Core.Cells;
using Seyir.Core.Lanes;
using Seyir.Core.Ports;
using Seyir.Features.Node;
using Temporalio.Client;
using Temporalio.Exceptions;
using Temporalio.Worker;

namespace Seyir.Sdk.Tests;

/// <summary>
/// İki düğüm aynı veritabanını paylaşır (senaryolar SQLite ve PostgreSQL için aynıdır; alt sınıflar veritabanını verir). İstemci yalnızca birine bağlanır; cell'i diğer düğümde olan workflow'un
/// başlatma, signal ve history istekleri sahibine iletilir; hatalar ayrıntılarıyla (AlreadyStarted) geri döner.
/// Task queue'nun lane'i, workflow'ların cell'leri ve worker'ın bağlandığı düğüm farklı olsa da işler eşleşir.
/// </summary>
public abstract class MultiNodeTests : IAsyncLifetime
{
    private const int Cells = 8;

    /// <summary>Bu testin veritabanına bağlı yeni bir düğüm başlatır.</summary>
    protected abstract Task<TestServer> StartNodeAsync(string nodeId, params string[] extra);

    public virtual ValueTask InitializeAsync() => ValueTask.CompletedTask;

    public virtual ValueTask DisposeAsync() => ValueTask.CompletedTask;

    /// <summary>İki düğüm cell'leri bölüşene kadar bekler.</summary>
    protected static async Task<(SeyirNode A, SeyirNode B)> SplitAsync(TestServer a, TestServer b)
    {
        var nodeA = a.Services.GetRequiredService<SeyirNode>();
        var nodeB = b.Services.GetRequiredService<SeyirNode>();
        await WaitUntilAsync(() => nodeA.HostedCells.Count > 0 && nodeB.HostedCells.Count > 0
            && nodeA.HostedCells.Count + nodeB.HostedCells.Count == Cells && !nodeA.HostedCells.Intersect(nodeB.HostedCells).Any());
        return (nodeA, nodeB);
    }

    protected static string[] NodeArgs(string nodeId, string[] extra) => ["--Seyir:NodeId=" + nodeId, $"--Seyir:CellCount={Cells}", .. extra];

    [Fact]
    public async Task Worker_heartbeats_sent_to_either_node_reach_the_same_registry()
    {
        await using var a = await StartNodeAsync("node-a");
        await using var b = await StartNodeAsync("node-b");
        await SplitAsync(a, b);
        using var channelA = a.OpenChannel();
        using var channelB = b.OpenChannel();
        var viaA = new protocol::Temporalio.Api.WorkflowService.V1.WorkflowService.WorkflowServiceClient(channelA);
        var viaB = new protocol::Temporalio.Api.WorkflowService.V1.WorkflowService.WorkflowServiceClient(channelB);
        string queue = $"hb-{Guid.NewGuid():N}";
        await Within(async () =>
        {
            await viaA.RecordWorkerHeartbeatAsync(new protocol::Temporalio.Api.WorkflowService.V1.RecordWorkerHeartbeatRequest
            {
                Namespace = "default", WorkerHeartbeat = { WorkerHeartbeatTests.Heartbeat("from-a", queue) },
            }, cancellationToken: Ct);
            await viaB.RecordWorkerHeartbeatAsync(new protocol::Temporalio.Api.WorkflowService.V1.RecordWorkerHeartbeatRequest
            {
                Namespace = "default", WorkerHeartbeat = { WorkerHeartbeatTests.Heartbeat("from-b", queue) },
            }, cancellationToken: Ct);
            foreach (var client in new[] { viaA, viaB })
            {
                var count = await client.CountWorkersAsync(new protocol::Temporalio.Api.WorkflowService.V1.CountWorkersRequest
                {
                    Namespace = "default", Query = $"TaskQueue = '{queue}'",
                }, cancellationToken: Ct);
                Assert.Equal(2, count.Count);
            }
        });
    }

    [Fact]
    public async Task A_nexus_endpoint_changed_on_one_node_is_seen_by_the_other_at_once()
    {
        await using var a = await StartNodeAsync("node-a");
        await using var b = await StartNodeAsync("node-b");
        var (_, nodeB) = await SplitAsync(a, b);
        using var channel = a.OpenChannel();
        var viaA = new protocol::Temporalio.Api.OperatorService.V1.OperatorService.OperatorServiceClient(channel);
        await Within(async () =>
        {
            // B listeyi önceden okumuş olsun: değişiklik bildirimi beklemeden görülmeli (RefreshInterval 5 sn).
            Assert.Null(await nodeB.NexusEndpoints!.FindAsync("orders", Ct));
            var created = (await viaA.CreateNexusEndpointAsync(new() { Spec = NexusEndpointApiTests.Spec("orders", "default", "q1") }, cancellationToken: Ct)).Endpoint;
            Assert.Equal("q1", (await nodeB.NexusEndpoints.FindAsync("orders", Ct))!.Data.Worker.TaskQueue);

            await viaA.UpdateNexusEndpointAsync(new()
            {
                Id = created.Id, Version = 1, Spec = NexusEndpointApiTests.Spec("orders", "default", "q2"),
            }, cancellationToken: Ct);
            Assert.Equal("q2", (await nodeB.NexusEndpoints.FindAsync("orders", Ct))!.Data.Worker.TaskQueue);

            await viaA.DeleteNexusEndpointAsync(new() { Id = created.Id, Version = 2 }, cancellationToken: Ct);
            Assert.Null(await nodeB.NexusEndpoints.FindAsync("orders", Ct));
        });
    }

    [Fact]
    public async Task A_nexus_request_offered_on_either_node_returns_from_the_worker_of_the_other()
    {
        await using var a = await StartNodeAsync("node-a");
        await using var b = await StartNodeAsync("node-b");
        var (nodeA, nodeB) = await SplitAsync(a, b);
        var client = await a.ConnectAsync(); // worker yalnızca node-a'ya bağlı; lane ikisinden birinde
        string queue = $"nexus-{Guid.NewGuid():N}";
        using var worker = new TemporalWorker(client, new TemporalWorkerOptions(queue).AddNexusService(new EchoNexusHandler()));
        await worker.ExecuteAsync(() => Within(async () =>
        {
            foreach (var node in new[] { nodeA, nodeB })
            {
                var result = await node.OfferNexusAsync(RealmNames.IdOf(RealmNames.Default), queue, NexusTaskTests.StartTask("echo", "selam"), TimeSpan.FromSeconds(30), Ct);
                Assert.Equal("\"selam!\"", result.Response?.StartOperation?.SyncSuccess?.Payload.Data.ToStringUtf8());
            }
        }), Ct);
    }

    [Fact]
    public async Task Nexus_operations_finish_when_the_caller_and_the_handler_live_on_different_nodes()
    {
        await using var a = await StartNodeAsync("node-a");
        await using var b = await StartNodeAsync("node-b");
        await SplitAsync(a, b);
        await NexusAsyncOperationTests.WithWorkersAsync(a, async (caller, _, endpoint, queue) =>
        {
            // Kimlikler rastgele: çağıran ile handler'ın cell'leri iki düğüme dağılır, sonuçların bir kısmı düğüm değiştirir.
            var handles = await Task.WhenAll(Enumerable.Range(0, 12).Select(i =>
                NexusAsyncOperationTests.StartAsync(caller, endpoint, queue, $"order-{Guid.NewGuid():N}|{i}")));
            var results = await Task.WhenAll(handles.Select(h => h.GetResultAsync()));
            Assert.Equal(Enumerable.Range(0, 12).Select(i => $"bitti:{i}"), results);
        });
    }

    [Fact]
    public async Task Nexus_operations_survive_a_node_leaving_while_they_run()
    {
        await using var a = await StartNodeAsync("node-a");
        await using var b = await StartNodeAsync("node-b");
        var (nodeA, nodeB) = await SplitAsync(a, b);
        await NexusAsyncOperationTests.WithWorkersAsync(a, async (caller, handler, endpoint, queue) =>
        {
            // Dört konumun hepsi: çağıran ve handler'ın workflow'u, ikisi de ayrılan ya da kalan düğümde.
            var router = new CellRouter(Cells);
            string IdOn(SeyirNode node, string ns) => Enumerable.Range(0, 1_000).Select(_ => $"n-{Guid.NewGuid():N}")
                .First(x => node.HostedCells.Contains(router.Route(RealmNames.IdOf(ns), x)));
            var realm = await nodeA.Namespaces.FindAsync(handler.Options.Namespace, Ct);
            string HandlerOn(SeyirNode node) => Enumerable.Range(0, 1_000).Select(_ => $"order-{Guid.NewGuid():N}")
                .First(x => node.HostedCells.Contains(router.Route(realm!.Id, x)));
            var waiting = new List<(WorkflowHandle<NexusOrderCallerWorkflow, string> Caller, string Order)>();
            foreach (var callerNode in new[] { nodeA, nodeB })
            {
                foreach (var handlerNode in new[] { nodeA, nodeB })
                {
                    string order = HandlerOn(handlerNode);
                    waiting.Add((await caller.StartWorkflowAsync((NexusOrderCallerWorkflow w) => w.RunAsync(endpoint, order + "|wait"),
                        new(IdOn(callerNode, RealmNames.Default), queue)), order));
                }
            }
            foreach (var (handle, _) in waiting)
            {
                await NexusAsyncOperationTests.StartedAsync(handle);
            }

            // Çağrısı henüz yolda olan işlemler de düğümün ayrılmasına denk gelsin.
            var moving = await Task.WhenAll(Enumerable.Range(0, 12).Select(i =>
                NexusAsyncOperationTests.StartAsync(caller, endpoint, queue, $"order-{Guid.NewGuid():N}|{i}")));
            await b.DisposeAsync();
            await WaitUntilAsync(() => nodeA.HostedCells.Count == Cells);

            foreach (var (_, order) in waiting)
            {
                await handler.GetWorkflowHandle<NexusOrderWorkflow>(order).SignalAsync(w => w.FinishAsync());
            }
            foreach (var (handle, _) in waiting)
            {
                Assert.Equal("bitti:wait", await handle.GetResultAsync());
            }
            Assert.Equal(Enumerable.Range(0, 12).Select(i => $"bitti:{i}"), await Task.WhenAll(moving.Select(h => h.GetResultAsync())));
            foreach (var handle in waiting.Select(w => w.Caller).Concat(moving))
            {
                var events = (await handle.FetchHistoryAsync()).Events;
                Assert.Single(events, e => e.NexusOperationStartedEventAttributes is not null);
                Assert.Single(events, e => e.NexusOperationCompletedEventAttributes is not null);
            }
        });
    }

    [Fact]
    public async Task Requests_for_a_flow_owned_by_another_node_are_forwarded_to_it()
    {
        using var spans = new SpanRecorder();
        await using var a = await StartNodeAsync("node-a");
        await using var b = await StartNodeAsync("node-b");
        var (_, nodeB) = await SplitAsync(a, b);

        // node-b'ye düşen bir workflow kimliği (varsayılan namespace).
        var router = new CellRouter(Cells);
        string id = Enumerable.Range(0, 200).Select(i => $"forwarded-{i}")
            .First(x => nodeB.HostedCells.Contains(router.Route(RealmNames.IdOf(RealmNames.Default), x)));

        var client = await a.ConnectAsync(); // yalnızca node-a'ya bağlı
        await Within(async () =>
        {
            var handle = await client.StartWorkflowAsync((GreetingWorkflow wf) => wf.RunAsync("Seyir"), new WorkflowOptions(id, "forwarding"));
            await handle.SignalAsync(wf => wf.GoAsync());

            // Olay tipinin adı yazılmaz: Temporalio.Api.* hem SDK'da hem Seyir.Protocol'de var (CS0433).
            bool started = false, signaled = false;
            await foreach (var e in handle.FetchHistoryEventsAsync())
            {
                started |= e.WorkflowExecutionStartedEventAttributes is not null;
                signaled |= e.WorkflowExecutionSignaledEventAttributes is not null;
            }
            Assert.True(started);
            Assert.True(signaled);

            // Karşı düğümün zengin hatası (grpc-status-details-bin) iletimden sonra da SDK'nın tanıdığı istisnadır.
            await Assert.ThrowsAsync<WorkflowAlreadyStartedException>(() =>
                client.StartWorkflowAsync((GreetingWorkflow wf) => wf.RunAsync("Seyir"), new WorkflowOptions(id, "forwarding")));

            // İletim tek trace: node-a'nın sunucu span'ı > iletimin istemci span'ı > node-b'nin sunucu span'ı.
            const string start = "temporal.api.workflowservice.v1.WorkflowService/StartWorkflowExecution";
            var owner = await spans.WaitAsync(s => s.DisplayName == start && s.Kind == System.Diagnostics.ActivityKind.Server
                && Equals(SpanRecorder.Tag(s, SeyirTracing.WorkflowIdKey), id)
                && spans.Spans.Any(c => c.Kind == System.Diagnostics.ActivityKind.Client && c.SpanId == s.ParentSpanId), "owner span");
            var forward = await spans.WaitAsync(c => c.SpanId == owner.ParentSpanId, "forwarding span");
            Assert.Equal(start, forward.DisplayName);
            Assert.Equal(owner.TraceId, forward.TraceId);
            var entry = await spans.WaitAsync(s => s.SpanId == forward.ParentSpanId, "entry span");
            Assert.Equal(System.Diagnostics.ActivityKind.Server, entry.Kind);
            Assert.Equal(id, SpanRecorder.Tag(entry, SeyirTracing.WorkflowIdKey));
        });
    }

    [Fact]
    public async Task Forwarded_history_long_poll_ends_when_the_entry_node_drains()
    {
        await using var a = await StartNodeAsync("node-a");
        await using var b = await StartNodeAsync("node-b");
        var (nodeA, nodeB) = await SplitAsync(a, b);
        var router = new CellRouter(Cells);
        string id = Enumerable.Range(0, 200).Select(i => $"drain-poll-{i}")
            .First(x => nodeB.HostedCells.Contains(router.Route(RealmNames.IdOf(RealmNames.Default), x)));

        // Worker yok: workflow açık kalır, kapanışı bekleyen istek sahibinde (node-b) süre dolana kadar bekler.
        var client = await a.ConnectAsync();
        await client.StartWorkflowAsync((GreetingWorkflow wf) => wf.RunAsync("Seyir"), new WorkflowOptions(id, $"drain-{Guid.NewGuid():N}"));
        using var channel = a.OpenChannel();
        var viaA = new Api.WorkflowService.V1.WorkflowService.WorkflowServiceClient(channel);
        var poll = viaA.GetWorkflowExecutionHistoryAsync(new Api.WorkflowService.V1.GetWorkflowExecutionHistoryRequest
        {
            Namespace = "default",
            Execution = new Api.Common.V1.WorkflowExecution { WorkflowId = id },
            WaitNewEvent = true,
            HistoryEventFilterType = Api.Enums.V1.HistoryEventFilterType.CloseEvent,
        }, deadline: DateTime.UtcNow.AddSeconds(60), cancellationToken: Ct).ResponseAsync;
        await Task.Delay(500, Ct);
        Assert.False(poll.IsCompleted);

        // Giriş düğümü kapanmaya başlayınca iletilmiş bekleme boş sayfayla hemen biter (sunucu kapanışı onu beklemez).
        nodeA.BeginDrain();
        var page = await poll.WaitAsync(TimeSpan.FromSeconds(5), Ct);
        Assert.Empty(page.History.Events);
        Assert.Equal("wait", page.NextPageToken.ToStringUtf8());
    }

    [Fact]
    public async Task Waiting_requests_end_at_once_when_their_own_node_drains()
    {
        await using var a = await StartNodeAsync("node-a");
        var node = a.Services.GetRequiredService<SeyirNode>();
        await WaitUntilAsync(() => node.HostedCells.Count == Cells);
        string id = $"drain-local-{Guid.NewGuid():N}";
        var client = await a.ConnectAsync();
        await client.StartWorkflowAsync((GreetingWorkflow wf) => wf.RunAsync("Seyir"), new WorkflowOptions(id, id)); // worker yok: açık kalır
        using var channel = a.OpenChannel();
        var api = new Api.WorkflowService.V1.WorkflowService.WorkflowServiceClient(channel);
        var poll = api.GetWorkflowExecutionHistoryAsync(new Api.WorkflowService.V1.GetWorkflowExecutionHistoryRequest
        {
            Namespace = "default",
            Execution = new Api.Common.V1.WorkflowExecution { WorkflowId = id },
            WaitNewEvent = true,
            HistoryEventFilterType = Api.Enums.V1.HistoryEventFilterType.CloseEvent,
        }, deadline: DateTime.UtcNow.AddSeconds(60), cancellationToken: Ct).ResponseAsync;
        await Task.Delay(500, Ct);
        Assert.False(poll.IsCompleted);

        // Kapanış, durumun yeniden okunma aralığını (5 sn) beklemeden bekleyeni uyandırır.
        node.BeginDrain();
        var page = await poll.WaitAsync(TimeSpan.FromSeconds(3), Ct);
        Assert.Empty(page.History.Events);
        Assert.Equal("wait", page.NextPageToken.ToStringUtf8());
    }

    [Fact]
    public async Task Workflows_run_when_the_task_queue_and_the_flows_live_on_different_nodes()
    {
        await using var a = await StartNodeAsync("node-a");
        await using var b = await StartNodeAsync("node-b");
        var (nodeA, nodeB) = await SplitAsync(a, b);

        // Lane'i node-b'de olan bir task queue: worker yalnızca node-a'ya bağlı, poll'ları node-b'ye iletilir.
        var realm = RealmNames.IdOf(RealmNames.Default);
        string? queue = null;
        for (int i = 0; queue is null && i < 200; i++)
        {
            string candidate = $"split-{i}";
            var turn = await nodeA.RouteLaneAsync(LanePartitions.KeyOf(realm, candidate, LaneKind.Turn, 0), Ct);
            var step = await nodeA.RouteLaneAsync(LanePartitions.KeyOf(realm, candidate, LaneKind.Step, 0), Ct);
            if (turn.OwnerAddress is not null && step.OwnerAddress is not null)
            {
                queue = candidate;
            }
        }
        Assert.NotNull(queue);

        // Her iki düğümün cell'lerinden workflow'lar: node-a'dakiler için işi node-b'deki lane node-a'da başlatır.
        var router = new CellRouter(Cells);
        string[] ids = [.. Enumerable.Range(0, 400).Select(i => $"split-flow-{i}")
            .Where(x => nodeA.HostedCells.Contains(router.Route(realm, x))).Take(3),
            .. Enumerable.Range(0, 400).Select(i => $"split-flow-{i}")
            .Where(x => nodeB.HostedCells.Contains(router.Route(realm, x))).Take(3)];
        Assert.Equal(6, ids.Length);

        var client = await a.ConnectAsync();
        using var worker = new TemporalWorker(client, new TemporalWorkerOptions(queue)
            .AddWorkflow<GreetingWorkflow>()
            .AddActivity(GreetingActivities.Greet));
        string[] results = [];
        await worker.ExecuteAsync(() => Within(async () =>
        {
            var handles = await Task.WhenAll(ids.Select(id =>
                client.StartWorkflowAsync((GreetingWorkflow wf) => wf.RunAsync(id), new WorkflowOptions(id, queue))));
            await Task.WhenAll(handles.Select(h => h.SignalAsync(wf => wf.GoAsync())));
            results = await Task.WhenAll(handles.Select(h => h.GetResultAsync())).WaitAsync(TimeSpan.FromSeconds(60), Ct);
        }), Ct);

        Assert.Equal(ids.Select(id => $"Merhaba {id}!"), results);
    }

    [Fact]
    public async Task Describing_a_task_queue_on_another_node_is_forwarded_to_its_owner()
    {
        await using var a = await StartNodeAsync("node-a");
        await using var b = await StartNodeAsync("node-b");
        var (nodeA, _) = await SplitAsync(a, b);

        // Workflow lane'i node-b'de olan bir task queue; worker ve istemci yalnızca node-a'ya bağlı.
        var realm = RealmNames.IdOf(RealmNames.Default);
        string? queue = null;
        string? owner = null;
        for (int i = 0; queue is null && i < 200; i++)
        {
            string candidate = $"describe-{i}";
            if ((await nodeA.RouteLaneAsync(LanePartitions.KeyOf(realm, candidate, LaneKind.Turn, 0), Ct)).OwnerAddress is { } address)
            {
                (queue, owner) = (candidate, address);
            }
        }
        Assert.NotNull(queue);

        var client = await TemporalClient.ConnectAsync(new TemporalClientConnectOptions($"localhost:{a.Port}") { Identity = "remote-worker" });
        using var channel = Grpc.Net.Client.GrpcChannel.ForAddress($"http://localhost:{a.Port}");
        var workflows = new protocol::Temporalio.Api.WorkflowService.V1.WorkflowService.WorkflowServiceClient(channel);
        using var worker = new TemporalWorker(client, new TemporalWorkerOptions(queue).AddWorkflow<GreetingWorkflow>().AddActivity(GreetingActivities.Greet));
        await worker.ExecuteAsync(() => Within(async () =>
        {
            var described = await TaskQueueTests.WaitAsync(
                () => TaskQueueTests.DescribeAsync(workflows, queue, Api.Enums.V1.TaskQueueType.Workflow, stats: true),
                r => r.Pollers.Count > 0);
            Assert.Equal("remote-worker", Assert.Single(described.Pollers).Identity);
            Assert.NotNull(described.Stats);

            var partitions = await workflows.ListTaskQueuePartitionsAsync(new protocol::Temporalio.Api.WorkflowService.V1.ListTaskQueuePartitionsRequest
            {
                Namespace = "default", TaskQueue = new protocol::Temporalio.Api.TaskQueue.V1.TaskQueue { Name = queue },
            }, cancellationToken: Ct);
            Assert.Equal(owner, Assert.Single(partitions.WorkflowTaskQueuePartitions).OwnerHostName);
        }), Ct);
    }

    [Fact]
    public async Task Task_queue_diagnosis_reads_a_lane_owned_by_another_node()
    {
        await using var a = await StartNodeAsync("node-a");
        await using var b = await StartNodeAsync("node-b");
        var (nodeA, _) = await SplitAsync(a, b);
        var realm = RealmNames.IdOf(RealmNames.Default);
        string? queue = null;
        string? owner = null;
        for (int i = 0; queue is null && i < 200; i++)
        {
            string candidate = $"diagnose-{i}";
            if ((await nodeA.RouteLaneAsync(LanePartitions.KeyOf(realm, candidate, LaneKind.Turn, 0), Ct)).OwnerAddress is { } address)
            {
                (queue, owner) = (candidate, address);
            }
        }
        Assert.NotNull(queue);

        var client = await TemporalClient.ConnectAsync(new TemporalClientConnectOptions($"localhost:{a.Port}") { Identity = "remote-worker" });
        using var channel = Grpc.Net.Client.GrpcChannel.ForAddress($"http://localhost:{a.Port}");
        var admin = new Protocol.Admin.AdminService.AdminServiceClient(channel);
        using var worker = new TemporalWorker(client, new TemporalWorkerOptions(queue).AddWorkflow<GreetingWorkflow>().AddActivity(GreetingActivities.Greet));
        await worker.ExecuteAsync(() => Within(async () =>
        {
            Protocol.Admin.LanePart part;
            do
            {
                await Task.Delay(100, Ct);
                var diagnosed = await admin.DiagnoseTaskQueueAsync(new Protocol.Admin.DiagnoseTaskQueueRequest { Namespace = "default", TaskQueue = queue },
                    cancellationToken: Ct);
                part = diagnosed.Parts.Single(p => p.Kind == Protocol.Admin.TaskKind.Workflow);
            }
            while (!part.Observed || part.Stats.Pollers.Count == 0);
            Assert.Equal(owner, part.Owner); // iç porttan DescribeLane ile sahibinden okundu
            Assert.Equal("remote-worker", Assert.Single(part.Stats.Pollers).Identity);
        }), Ct);
    }

    [Fact]
    public async Task Cluster_analysis_reads_the_load_of_every_node()
    {
        await using var a = await StartNodeAsync("node-a");
        await using var b = await StartNodeAsync("node-b");
        await SplitAsync(a, b);
        b.Services.GetRequiredService<Features.Diagnostics.NodeLoadMonitor>().Collect();
        a.Services.GetRequiredService<Features.Diagnostics.NodeLoadMonitor>().Collect();
        using var channel = Grpc.Net.Client.GrpcChannel.ForAddress($"http://localhost:{a.Port}");
        var admin = new Protocol.Admin.AdminService.AdminServiceClient(channel);
        await Within(async () =>
        {
            var analysis = await admin.AnalyzeClusterAsync(new Protocol.Admin.AnalyzeClusterRequest { MaxSamples = 1 }, cancellationToken: Ct);
            Assert.Equal(["node-a", "node-b"], analysis.Nodes.Select(n => n.NodeId).Order(StringComparer.Ordinal));
            Assert.All(analysis.Nodes, n => Assert.True(n.Observed, n.Error)); // node-b'ninki iç porttan DescribeLoad ile
            Assert.All(analysis.Nodes, n => Assert.Single(n.Samples));
        });
    }

    [Fact]
    public async Task Workflow_diagnosis_reads_a_workflow_owned_by_another_node()
    {
        await using var a = await StartNodeAsync("node-a");
        await using var b = await StartNodeAsync("node-b");
        var (_, nodeB) = await SplitAsync(a, b);
        var router = new CellRouter(Cells);
        string id = Enumerable.Range(0, 200).Select(i => $"diagnosed-{i}")
            .First(x => nodeB.HostedCells.Contains(router.Route(RealmNames.IdOf(RealmNames.Default), x)));

        var client = await a.ConnectAsync(); // yalnızca node-a'ya bağlı; flow node-b'de
        using var channel = Grpc.Net.Client.GrpcChannel.ForAddress($"http://localhost:{a.Port}");
        var admin = new Protocol.Admin.AdminService.AdminServiceClient(channel);
        await Within(async () =>
        {
            var handle = await client.StartWorkflowAsync((GreetingWorkflow wf) => wf.RunAsync("Seyir"), new WorkflowOptions(id, "diagnosed-queue"));
            await handle.CancelAsync();
            var diagnosed = await admin.DiagnoseWorkflowAsync(new Protocol.Admin.DiagnoseWorkflowRequest { Namespace = "default", WorkflowId = id },
                cancellationToken: Ct);
            Assert.Equal(handle.ResultRunId, diagnosed.RunId); // ayrıntı ve geçmiş sahibinden okundu
            Assert.Contains(diagnosed.Findings, f => f.Code == "workflow.cancel_requested");
            await handle.TerminateAsync("bitti");
        });
    }

    [Fact]
    public async Task Queries_reach_workers_when_the_task_queue_and_the_flows_live_on_different_nodes()
    {
        await using var a = await StartNodeAsync("node-a");
        await using var b = await StartNodeAsync("node-b");
        var (nodeA, nodeB) = await SplitAsync(a, b);

        // Lane node-b'de: node-a'daki flow'un query'si iç OfferQuery ile node-b'deki lane'e gider; worker'ın cevabı
        // (node-a'ya gelir) jetondaki lane'e, node-b'ye iletilir. node-b'deki flow'un query'si ise node-b'ye iletilir.
        var realm = RealmNames.IdOf(RealmNames.Default);
        string? queue = null;
        for (int i = 0; queue is null && i < 200; i++)
        {
            string candidate = $"query-{i}";
            if ((await nodeA.RouteLaneAsync(LanePartitions.KeyOf(realm, candidate, LaneKind.Turn, 0), Ct)).OwnerAddress is not null)
            {
                queue = candidate;
            }
        }
        Assert.NotNull(queue);
        var router = new CellRouter(Cells);
        string[] ids =
        [
            Enumerable.Range(0, 400).Select(i => $"query-flow-{i}").First(x => nodeA.HostedCells.Contains(router.Route(realm, x))),
            Enumerable.Range(0, 400).Select(i => $"query-flow-{i}").First(x => nodeB.HostedCells.Contains(router.Route(realm, x))),
        ];

        var client = await a.ConnectAsync();
        using var worker = new TemporalWorker(client, new TemporalWorkerOptions(queue).AddWorkflow<QueryableWorkflow>());
        string[] states = [], renamed = [];
        await worker.ExecuteAsync(() => Within(async () =>
        {
            var handles = await Task.WhenAll(ids.Select(id => client.StartWorkflowAsync((QueryableWorkflow wf) => wf.RunAsync(), new WorkflowOptions(id, queue))));
            await Task.WhenAll(handles.Select(h => h.QueryAsync(wf => wf.State))); // ilk turn'ler
            states = await Task.WhenAll(handles.Select(h => h.QueryAsync(wf => wf.State)));
            // Update de aynı yollardan gider: istek flow'un sahibine iletilir, turn'le lane'in sahibindeki worker'a.
            renamed = await Task.WhenAll(handles.Select(h => h.ExecuteUpdateAsync(wf => wf.RenameAsync("yeni"))));
            await Task.WhenAll(handles.Select(h => h.SignalAsync(wf => wf.FinishAsync())));
            await Task.WhenAll(handles.Select(h => h.GetResultAsync())).WaitAsync(TimeSpan.FromSeconds(60), Ct);
        }), Ct);

        Assert.Equal(new[] { "bekliyor", "bekliyor" }, states);
        Assert.Equal(new[] { "bekliyor", "bekliyor" }, renamed);
    }

    [Fact]
    public async Task Workflow_signals_a_workflow_owned_by_another_node()
    {
        await using var a = await StartNodeAsync("node-a");
        await using var b = await StartNodeAsync("node-b");
        var (nodeA, nodeB) = await SplitAsync(a, b);

        // Gönderen node-a'nın, alıcı node-b'nin cell'inde: teslim iç Deliver çağrısıyla node-b'de uygulanır.
        var realm = RealmNames.IdOf(RealmNames.Default);
        var router = new CellRouter(Cells);
        string receiverId = Enumerable.Range(0, 200).Select(i => $"relay-receiver-{i}").First(x => nodeB.HostedCells.Contains(router.Route(realm, x)));
        string senderId = Enumerable.Range(0, 200).Select(i => $"relay-sender-{i}").First(x => nodeA.HostedCells.Contains(router.Route(realm, x)));

        var client = await a.ConnectAsync();
        using var worker = new TemporalWorker(client, new TemporalWorkerOptions("relay")
            .AddWorkflow<GreetingWorkflow>()
            .AddWorkflow<SignalerWorkflow>()
            .AddActivity(GreetingActivities.Greet));
        string? greeting = null, sent = null;
        await worker.ExecuteAsync(() => Within(async () =>
        {
            var receiver = await client.StartWorkflowAsync((GreetingWorkflow wf) => wf.RunAsync("Seyir"), new WorkflowOptions(receiverId, "relay"));
            sent = await client.ExecuteWorkflowAsync((SignalerWorkflow wf) => wf.RunAsync(receiverId), new WorkflowOptions(senderId, "relay"));
            greeting = await receiver.GetResultAsync().WaitAsync(TimeSpan.FromSeconds(60), Ct);
        }), Ct);

        Assert.Equal(("sent", "Merhaba Seyir!"), (sent, greeting));
    }

    [Fact]
    public async Task Reset_routed_to_the_owner_keeps_a_child_on_the_other_node_and_reapplies_an_update()
    {
        await using var a = await StartNodeAsync("node-a");
        await using var b = await StartNodeAsync("node-b");
        var (nodeA, nodeB) = await SplitAsync(a, b);

        // Ebeveyn node-b'de, child node-a'da; istekler node-a'ya gelir (reset node-b'ye yönlenir).
        var realm = RealmNames.IdOf(RealmNames.Default);
        var router = new CellRouter(Cells);
        string parentId = Enumerable.Range(0, 200).Select(i => $"reset-parent-{i}").First(x => nodeB.HostedCells.Contains(router.Route(realm, x)));
        string childId = Enumerable.Range(0, 200).Select(i => $"reset-child-{i}").First(x => nodeA.HostedCells.Contains(router.Route(realm, x)));
        string counterId = Enumerable.Range(0, 200).Select(i => $"reset-counter-{i}").First(x => nodeB.HostedCells.Contains(router.Route(realm, x)));

        var client = await a.ConnectAsync();
        using var channel = Grpc.Net.Client.GrpcChannel.ForAddress($"http://localhost:{a.Port}");
        var api = new protocol::Temporalio.Api.WorkflowService.V1.WorkflowService.WorkflowServiceClient(channel);
        using var worker = new TemporalWorker(client, new TemporalWorkerOptions("reset-multi")
            .AddWorkflow<ResetParentWorkflow>().AddWorkflow<ResetChildWorkflow>().AddWorkflow<ResetCounterWorkflow>());
        await worker.ExecuteAsync(() => Within(async () =>
        {
            async Task<Google.Protobuf.Collections.RepeatedField<protocol::Temporalio.Api.History.V1.HistoryEvent>> HistoryAsync(string id, string run) =>
                (await api.GetWorkflowExecutionHistoryAsync(new protocol::Temporalio.Api.WorkflowService.V1.GetWorkflowExecutionHistoryRequest
                {
                    Namespace = "default", Execution = new protocol::Temporalio.Api.Common.V1.WorkflowExecution { WorkflowId = id, RunId = run },
                }, cancellationToken: Ct)).History.Events;
            async Task<string> ResetAsync(string id, string run, long point) =>
                (await api.ResetWorkflowExecutionAsync(new protocol::Temporalio.Api.WorkflowService.V1.ResetWorkflowExecutionRequest
                {
                    Namespace = "default", WorkflowExecution = new protocol::Temporalio.Api.Common.V1.WorkflowExecution { WorkflowId = id, RunId = run },
                    WorkflowTaskFinishEventId = point, Reason = "deneme", RequestId = Guid.NewGuid().ToString(),
                }, cancellationToken: Ct)).RunId;

            // Bekleyen child: yeni run onu devralır, child'ın sonucu (node-a'dan) yeni run'a ulaşır.
            var parent = await client.StartWorkflowAsync((ResetParentWorkflow wf) => wf.RunAsync(childId), new WorkflowOptions(parentId, "reset-multi"));
            long point;
            while (true)
            {
                var events = await HistoryAsync(parentId, parent.ResultRunId!);
                var started = events.FirstOrDefault(e => e.EventType == Api.Enums.V1.EventType.ChildWorkflowExecutionStarted);
                if (started is not null && events.FirstOrDefault(e => e.EventId > started.EventId
                    && e.EventType == Api.Enums.V1.EventType.WorkflowTaskCompleted) is { } completed)
                {
                    point = completed.EventId;
                    break;
                }
                await Task.Delay(50, Ct);
            }
            string newParent = await ResetAsync(parentId, parent.ResultRunId!, point);
            await client.GetWorkflowHandle<ResetChildWorkflow>(childId).SignalAsync(wf => wf.FinishAsync());
            Assert.Equal("child bitti", await client.GetWorkflowHandle<ResetParentWorkflow>(parentId, runId: newParent).GetResultAsync<string>());

            // Kabul edilmiş update yeni run'a geçmişten yeniden uygulanır.
            var counter = await client.StartWorkflowAsync((ResetCounterWorkflow wf) => wf.RunAsync(), new WorkflowOptions(counterId, "reset-multi"));
            Assert.Equal(3, await counter.ExecuteUpdateAsync(wf => wf.AddAsync(3), new WorkflowUpdateOptions { Id = "add-3" }));
            long first = (await HistoryAsync(counterId, counter.ResultRunId!))
                .First(e => e.EventType == Api.Enums.V1.EventType.WorkflowTaskCompleted).EventId;
            var fresh = client.GetWorkflowHandle<ResetCounterWorkflow>(counterId, runId: await ResetAsync(counterId, counter.ResultRunId!, first));
            Assert.Equal(3, await fresh.GetUpdateHandle<int>("add-3").GetResultAsync());
            await fresh.SignalAsync(wf => wf.DoneAsync());
            Assert.Equal(3, await fresh.GetResultAsync<int>());
        }), Ct);
        // Senaryonun dayanağı: cell'ler test boyunca yer değiştirmedi (reset gerçekten diğer düğüme yönlendi).
        Assert.Contains(router.Route(realm, parentId), nodeB.HostedCells);
        Assert.Contains(router.Route(realm, childId), nodeA.HostedCells);
    }

    [Fact]
    public async Task Running_workflow_continues_on_the_surviving_node_after_its_owner_leaves()
    {
        await using var a = await StartNodeAsync("node-a");
        await using var b = await StartNodeAsync("node-b");
        var (nodeA, nodeB) = await SplitAsync(a, b);

        var realm = RealmNames.IdOf(RealmNames.Default);
        var router = new CellRouter(Cells);
        string id = Enumerable.Range(0, 200).Select(i => $"takeover-{i}").First(x => nodeB.HostedCells.Contains(router.Route(realm, x)));

        var client = await a.ConnectAsync();
        using var worker = new TemporalWorker(client, new TemporalWorkerOptions("takeover")
            .AddWorkflow<GreetingWorkflow>()
            .AddActivity(GreetingActivities.Greet));
        string? result = null;
        await worker.ExecuteAsync(() => Within(async () =>
        {
            var handle = await client.StartWorkflowAsync((GreetingWorkflow wf) => wf.RunAsync("Seyir"), new WorkflowOptions(id, "takeover"));
            await WaitForActivityCompletedAsync(handle); // workflow node-b'de, signal bekliyor
            // Activity sonucunu taşıyan turn worker'ın sticky kuyruğuna gitti ve tamamlandı (kuyruğun lane'i iki düğümden birinde).
            await WaitForStickyTurnAsync(handle);

            await b.DisposeAsync(); // node-b kapanır: cell'leri bırakır ve üyelikten ayrılır
            await WaitUntilAsync(() => nodeA.HostedCells.Count == Cells);

            // Sticky run yeni sahibinde sürer: sticky kuyruk orada açık değilse turn beklemeden normal kuyruğa gider (ScheduleToStart
            // zaman aşımı yok). Bekleyen sticky işin devri ayrı testte.
            await handle.SignalAsync(wf => wf.GoAsync());
            result = await handle.GetResultAsync().WaitAsync(TimeSpan.FromSeconds(60), Ct);
            await foreach (var e in handle.FetchHistoryEventsAsync())
            {
                Assert.Null(e.WorkflowTaskTimedOutEventAttributes);
            }
        }), Ct);

        Assert.Equal("Merhaba Seyir!", result);
    }

    private static async Task WaitForStickyTurnAsync(WorkflowHandle handle)
    {
        var deadline = DateTime.UtcNow.AddSeconds(30);
        while (DateTime.UtcNow < deadline)
        {
            long sticky = 0;
            await foreach (var e in handle.FetchHistoryEventsAsync())
            {
                if (e.WorkflowTaskScheduledEventAttributes?.TaskQueue is { } queue && (int)queue.Kind == 2) // TASK_QUEUE_KIND_STICKY
                {
                    sticky = e.EventId;
                }
                if (sticky > 0 && e.WorkflowTaskCompletedEventAttributes?.ScheduledEventId == sticky)
                {
                    return; // sticky turn tamamlandı: devir sırasında yarım turn yok
                }
            }
            await Task.Delay(100, Ct);
        }
        Assert.Fail("no workflow task went to the sticky queue");
    }

    [Fact]
    public async Task Pending_sticky_task_moves_to_the_normal_queue_when_the_sticky_lane_owner_leaves()
    {
        await using var a = await StartNodeAsync("node-a");
        await using var b = await StartNodeAsync("node-b");
        var (nodeA, nodeB) = await SplitAsync(a, b);

        // Workflow node-a'da kalır; worker'ın sticky kuyruğunun lane'i node-b'de (ad ona düşecek şekilde seçilir; ham gRPC).
        var realm = RealmNames.IdOf(RealmNames.Default);
        var router = new CellRouter(Cells);
        string id = Enumerable.Range(0, 200).Select(i => $"sticky-raw-{i}").First(x => nodeA.HostedCells.Contains(router.Route(realm, x)));
        string? sticky = null;
        for (int i = 0; i < 200 && sticky is null; i++)
        {
            string name = $"raw-worker-sticky-{i}";
            if ((await nodeB.RouteLaneAsync(new LaneKey(realm, name, LaneKind.StickyTurn), Ct)).IsLocal)
            {
                sticky = name;
            }
        }
        Assert.NotNull(sticky);
        const string queue = "sticky-raw";
        var normal = new Api.TaskQueue.V1.TaskQueue { Name = queue, Kind = Api.Enums.V1.TaskQueueKind.Normal };
        var stickyQueue = new Api.TaskQueue.V1.TaskQueue { Name = sticky, Kind = Api.Enums.V1.TaskQueueKind.Sticky, NormalName = queue };

        using var channel = Grpc.Net.Client.GrpcChannel.ForAddress($"http://localhost:{a.Port}");
        var api = new Api.WorkflowService.V1.WorkflowService.WorkflowServiceClient(channel);
        async Task<Api.WorkflowService.V1.PollWorkflowTaskQueueResponse?> PollAsync(Api.TaskQueue.V1.TaskQueue taskQueue, TimeSpan within)
        {
            var deadline = DateTime.UtcNow + within;
            while (DateTime.UtcNow < deadline)
            {
                try
                {
                    var r = await api.PollWorkflowTaskQueueAsync(new Api.WorkflowService.V1.PollWorkflowTaskQueueRequest
                    {
                        Namespace = "default", TaskQueue = taskQueue, Identity = "raw-worker",
                    }, deadline: deadline.ToUniversalTime(), cancellationToken: Ct);
                    if (r.TaskToken.Length > 0)
                    {
                        return r;
                    }
                }
                catch (Grpc.Core.RpcException e) when (e.StatusCode == Grpc.Core.StatusCode.DeadlineExceeded)
                {
                    return null;
                }
                catch (Grpc.Core.RpcException e) when (e.StatusCode == Grpc.Core.StatusCode.Unavailable)
                {
                    await Task.Delay(100, Ct); // ayrılan düğüm halkadan çıkana kadar (SDK'lar da yeniden dener)
                }
            }
            return null;
        }

        await Within(async () =>
        {
            await api.StartWorkflowExecutionAsync(new Api.WorkflowService.V1.StartWorkflowExecutionRequest
            {
                Namespace = "default", WorkflowId = id, WorkflowType = new Api.Common.V1.WorkflowType { Name = "RawFlow" }, TaskQueue = normal,
                RequestId = Guid.NewGuid().ToString(), Identity = "test",
                WorkflowTaskTimeout = Google.Protobuf.WellKnownTypes.Duration.FromTimeSpan(TimeSpan.FromSeconds(60)),
            }, cancellationToken: Ct);
            var first = await PollAsync(normal, TimeSpan.FromSeconds(30));
            Assert.NotNull(first);
            // Uzun sticky süresi: iş zaman aşımıyla değil devirle normal kuyruğa geçmeli.
            await api.RespondWorkflowTaskCompletedAsync(new Api.WorkflowService.V1.RespondWorkflowTaskCompletedRequest
            {
                Namespace = "default", TaskToken = first.TaskToken, Identity = "raw-worker",
                StickyAttributes = new Api.TaskQueue.V1.StickyExecutionAttributes
                {
                    WorkerTaskQueue = stickyQueue, ScheduleToStartTimeout = Google.Protobuf.WellKnownTypes.Duration.FromTimeSpan(TimeSpan.FromSeconds(30)),
                },
            }, cancellationToken: Ct);
            Assert.Null(await PollAsync(stickyQueue, TimeSpan.FromSeconds(1))); // sticky kuyrukta poll görüldü (iş yok)

            await api.SignalWorkflowExecutionAsync(new Api.WorkflowService.V1.SignalWorkflowExecutionRequest
            {
                Namespace = "default", WorkflowExecution = new Api.Common.V1.WorkflowExecution { WorkflowId = id }, SignalName = "go",
                Identity = "test", RequestId = Guid.NewGuid().ToString(),
            }, cancellationToken: Ct);
            long backlog = 0;
            for (int i = 0; i < 100 && backlog == 0; i++)
            {
                backlog = (await api.DescribeTaskQueueAsync(new Api.WorkflowService.V1.DescribeTaskQueueRequest
                {
                    Namespace = "default", TaskQueue = stickyQueue, TaskQueueType = Api.Enums.V1.TaskQueueType.Workflow, ReportStats = true,
                }, cancellationToken: Ct)).Stats.ApproximateBacklogCount;
                await Task.Delay(50, Ct);
            }
            Assert.Equal(1, backlog); // turn node-b'deki sticky lane'de bekliyor

            await b.DisposeAsync(); // lane sahibi düzgün kapanır: sticky backlog normal kuyruğa teslim edilir
            var moved = await PollAsync(normal, TimeSpan.FromSeconds(15)); // sticky süresi (30 sn) dolmadan
            Assert.NotNull(moved);
            Assert.Contains(moved.History.Events, e => e.EventType == Api.Enums.V1.EventType.WorkflowExecutionSignaled); // tam geçmiş
            await api.RespondWorkflowTaskCompletedAsync(new Api.WorkflowService.V1.RespondWorkflowTaskCompletedRequest
            {
                Namespace = "default", TaskToken = moved.TaskToken, Identity = "raw-worker",
                Commands =
                {
                    new Api.Command.V1.Command
                    {
                        CommandType = Api.Enums.V1.CommandType.CompleteWorkflowExecution,
                        CompleteWorkflowExecutionCommandAttributes = new Api.Command.V1.CompleteWorkflowExecutionCommandAttributes(),
                    },
                },
            }, cancellationToken: Ct);
            var history = (await api.GetWorkflowExecutionHistoryAsync(new Api.WorkflowService.V1.GetWorkflowExecutionHistoryRequest
            {
                Namespace = "default", Execution = new Api.Common.V1.WorkflowExecution { WorkflowId = id },
            }, cancellationToken: Ct)).History.Events;
            Assert.DoesNotContain(history, e => e.EventType == Api.Enums.V1.EventType.WorkflowTaskTimedOut);
            Assert.Equal(Api.Enums.V1.EventType.WorkflowExecutionCompleted, history[^1].EventType);
        });
    }

    [Fact]
    public async Task Update_survives_its_owner_leaving_while_the_speculative_task_is_in_flight()
    {
        await using var a = await StartNodeAsync("node-a");
        await using var b = await StartNodeAsync("node-b");
        var (nodeA, nodeB) = await SplitAsync(a, b);

        var realm = RealmNames.IdOf(RealmNames.Default);
        var router = new CellRouter(Cells);
        string id = Enumerable.Range(0, 200).Select(i => $"speculative-{i}").First(x => nodeB.HostedCells.Contains(router.Route(realm, x)));

        var client = await a.ConnectAsync();
        var probe = new SpeculativeProbe();
        using var worker = new TemporalWorker(client, new TemporalWorkerOptions("speculative-handover")
            .AddWorkflow<HandoverCounterWorkflow>()
            .AddAllActivities(probe));
        await worker.ExecuteAsync(() => Within(async () =>
        {
            // Uzun workflow task süresi: devir sürerken SDK turn'ü uzatmasın (uzatma spekülatif turn'ü kalıcı yapardı).
            var handle = await client.StartWorkflowAsync((HandoverCounterWorkflow wf) => wf.RunAsync(),
                new WorkflowOptions(id, "speculative-handover") { TaskTimeout = TimeSpan.FromSeconds(60) });
            await handle.QueryAsync(wf => wf.Total); // ilk turn tamamlandı: update spekülatif turn'le gider

            // Update'in spekülatif turn'ü worker'da (yerel activity sürerken) node-b kapanır: turn kaybolur, istemci yeniden
            // dener ve update yeni sahibinde (node-a) yeniden işlenir.
            var update = handle.ExecuteUpdateAsync(wf => wf.AddAsync(7), new WorkflowUpdateOptions { Id = "add-7" });
            await probe.FirstRun.Task.WaitAsync(TimeSpan.FromSeconds(30), Ct);
            await b.DisposeAsync();
            await WaitUntilAsync(() => nodeA.HostedCells.Count == Cells);
            probe.Release.TrySetResult();

            Assert.Equal(7, await update.WaitAsync(TimeSpan.FromSeconds(60), Ct));
            Assert.True(probe.Runs >= 2, "update yeniden işlenmedi");
            await handle.SignalAsync(wf => wf.DoneAsync());
            Assert.Equal(7, await handle.GetResultAsync().WaitAsync(TimeSpan.FromSeconds(60), Ct));
            int accepted = 0, completedTurns = 0;
            await foreach (var e in handle.FetchHistoryEventsAsync())
            {
                accepted += e.WorkflowExecutionUpdateAcceptedEventAttributes is not null ? 1 : 0;
                completedTurns += e.WorkflowTaskCompletedEventAttributes is not null ? 1 : 0;
                Assert.Null(e.WorkflowTaskTimedOutEventAttributes);
                Assert.Null(e.WorkflowTaskFailedEventAttributes);
            }
            // Kaybolan turn iz bırakmadı: ilk turn, update'in turn'ü ve signal'ın turn'ü.
            Assert.Equal((1, 3), (accepted, completedTurns));
        }), Ct);
    }

    private static async Task WaitForActivityCompletedAsync(WorkflowHandle handle)
    {
        var deadline = DateTime.UtcNow.AddSeconds(60);
        while (DateTime.UtcNow < deadline)
        {
            await foreach (var e in handle.FetchHistoryEventsAsync())
            {
                if (e.ActivityTaskCompletedEventAttributes is not null)
                {
                    return;
                }
            }
            await Task.Delay(100, Ct);
        }
        Assert.Fail("activity did not complete in time");
    }

    [Fact]
    public async Task Phase_four_rpcs_work_from_the_node_that_does_not_own_the_workflow()
    {
        await using var a = await StartNodeAsync("node-a");
        await using var b = await StartNodeAsync("node-b");
        var (nodeA, _) = await SplitAsync(a, b);
        string ns = $"multi-{Guid.NewGuid():N}";
        var clientA = await TemporalClient.ConnectAsync(new TemporalClientConnectOptions($"localhost:{a.Port}") { Namespace = ns });
        var clientB = await TemporalClient.ConnectAsync(new TemporalClientConnectOptions($"localhost:{b.Port}") { Namespace = ns });
        var customer = Temporalio.Common.SearchAttributeKey.CreateKeyword("Customer");
        await Within(async () =>
        {
            // B'de kaydedilen namespace ve search attribute, B'ye gelip A'ya (cell sahibi) iletilen başlatmada A'da hemen
            // kullanılabilir: iletilen istekte bilinmeyen ad A'ya tabloyu beklemeden yeniden okutur.
            await Operator.RegisterNamespaceAsync(clientB, ns);
            await Operator.CallAsync(clientB, "AddSearchAttributes",
                $$$"""{"namespace":"{{{ns}}}","searchAttributes":{"Customer":"INDEXED_VALUE_TYPE_KEYWORD"}}""");
            var router = new CellRouter(Cells);
            string id = Enumerable.Range(0, 200).Select(i => $"phase4-{i}")
                .First(x => nodeA.HostedCells.Contains(router.Route(RealmNames.IdOf(ns), x)));
            var handle = await clientB.StartWorkflowAsync("Absent", [], new WorkflowOptions(id, "phase4")
            {
                TypedSearchAttributes = new Temporalio.Common.SearchAttributeCollection.Builder().Set(customer, "c-1").ToSearchAttributeCollection(),
            });
            for (int i = 0; i < 3; i++)
            {
                await handle.SignalAsync("ping", []);
            }

            // Görünürlük her iki düğümden.
            while ((await clientB.CountWorkflowsAsync("Customer = 'c-1'")).Count != 1 || (await clientA.CountWorkflowsAsync("Customer = 'c-1'")).Count != 1)
            {
                await Task.Delay(50, Ct);
            }

            // Sayfalı history sahibi olmayan düğümden; jeton sonraki sayfada da çalışır.
            string first = await Operator.CallWorkflowServiceAsync(clientB, "GetWorkflowExecutionHistory",
                $$$"""{"namespace":"{{{ns}}}","execution":{"workflowId":"{{{id}}}"},"maximumPageSize":2}""");
            string token;
            using (var page = System.Text.Json.JsonDocument.Parse(first))
            {
                token = page.RootElement.GetProperty("nextPageToken").GetString()!;
            }
            string second = await Operator.CallWorkflowServiceAsync(clientB, "GetWorkflowExecutionHistory",
                $$$"""{"namespace":"{{{ns}}}","execution":{"workflowId":"{{{id}}}"},"maximumPageSize":2,"nextPageToken":"{{{token}}}"}""");
            Assert.Contains("\"eventId\": \"3\"", second, StringComparison.Ordinal);

            // Silme sahibi olmayan düğümden.
            await Operator.CallWorkflowServiceAsync(clientB, "DeleteWorkflowExecution",
                $$$"""{"namespace":"{{{ns}}}","workflowExecution":{"workflowId":"{{{id}}}"}}""");
            while (true)
            {
                try
                {
                    await handle.DescribeAsync();
                    await Task.Delay(50, Ct);
                }
                catch (RpcException e) when (e.Code == RpcException.StatusCode.NotFound)
                {
                    break;
                }
            }
            while ((await clientA.CountWorkflowsAsync("Customer = 'c-1'")).Count != 0)
            {
                await Task.Delay(50, Ct);
            }
        });
    }

    [Fact]
    public async Task The_admin_service_shows_both_nodes_and_which_node_holds_each_cell()
    {
        await using var a = await StartNodeAsync("node-a");
        await using var b = await StartNodeAsync("node-b");
        var (_, nodeB) = await SplitAsync(a, b);
        using var channel = Grpc.Net.Client.GrpcChannel.ForAddress($"http://localhost:{a.Port}");
        var admin = new Protocol.Admin.AdminService.AdminServiceClient(channel);
        await Within(async () =>
        {
            Protocol.Admin.DescribeClusterResponse cluster;
            while (true)
            {
                cluster = await admin.DescribeClusterAsync(new Protocol.Admin.DescribeClusterRequest(), cancellationToken: Ct);
                if (cluster.Cells.All(c => c.OwnerKnown && c.Holders.Count == 1 && c.Holders[0].NodeId == c.RingOwner && !c.Holders[0].Stopping))
                {
                    break;
                }
                await Task.Delay(50, Ct);
            }
            Assert.Equal(("node-a", Cells), (cluster.AnsweredBy, cluster.CellCount));
            Assert.Equal(Enumerable.Range(1, Cells), cluster.Cells.Select(c => c.Cell));
            Assert.Equal(["node-a", "node-b"], cluster.Members.Select(m => m.NodeId).Order(StringComparer.Ordinal));
            Assert.All(cluster.Members, m => Assert.True(
                m.Reachability == Protocol.Admin.Reachability.Reachable && m.Ready && m.MembershipFresh && m.Listed && m.CellCount == Cells,
                m.UnreachableDetail));
            Assert.True(cluster.AppliedSchemaVersion > 0);
            // node-b'nin cell'leri ona sorularak öğrenildi (cevaplayan node-a).
            var b2 = cluster.Members.Single(m => m.NodeId == "node-b");
            var running = b2.HostedCells.Where(c => c.HasEpoch && !c.Stopping).ToList();
            Assert.Equal(nodeB.HostedCells.Select(c => c.Value).Order(), running.Select(c => c.Cell).Order());
            Assert.All(running, c => Assert.True(c.Epoch > 0));
        });

        // İç servis SDK portunda sunulmaz.
        var node = new Protocol.Node.NodeService.NodeServiceClient(channel);
        var denied = await Assert.ThrowsAsync<Grpc.Core.RpcException>(async () =>
            await node.DescribeNodeAsync(new Protocol.Node.DescribeNodeRequest(), cancellationToken: Ct));
        Assert.Equal(Grpc.Core.StatusCode.PermissionDenied, denied.StatusCode);
    }

    private static async Task WaitUntilAsync(Func<bool> condition)
    {
        var deadline = DateTime.UtcNow.AddSeconds(30);
        while (!condition() && DateTime.UtcNow < deadline)
        {
            await Task.Delay(50, Ct);
        }
        Assert.True(condition(), "cells were not split between the nodes in time");
    }
}

/// <summary>İki düğüm aynı SQLite dosyasını paylaşır.</summary>
public sealed class SqliteMultiNodeTests : MultiNodeTests
{
    private readonly string _db = TestServer.NewDatabasePath();

    protected override Task<TestServer> StartNodeAsync(string nodeId, params string[] extra) =>
        TestServer.StartAsync(_db, TestServer.FreePort(), deleteOnDispose: false, NodeArgs(nodeId, extra));

    public override async ValueTask DisposeAsync()
    {
        await base.DisposeAsync();
        Microsoft.Data.Sqlite.SqliteConnection.ClearAllPools();
        foreach (var suffix in new[] { "", "-wal", "-shm" })
        {
            File.Delete(_db + suffix);
        }
    }
}

/// <summary>
/// İki düğüm aynı PostgreSQL veritabanını paylaşır (gerçek küme kurulumu): canlılık veritabanı saatiyle, kira devri ve
/// lane epoch fence'i uçtan uca. Testcontainers, Docker gerekir.
/// </summary>
[Collection(SdkPostgresCollection.Name)]
public sealed class PostgresMultiNodeTests(SdkPostgresFixture postgres) : MultiNodeTests
{
    private string _connectionString = "";

    public override async ValueTask InitializeAsync()
    {
        await base.InitializeAsync();
        _connectionString = await postgres.CreateDatabaseAsync();
    }

    protected override Task<TestServer> StartNodeAsync(string nodeId, params string[] extra) =>
        TestServer.StartAsync(TestServer.NewDatabasePath(), TestServer.FreePort(), deleteOnDispose: false,
            NodeArgs(nodeId, ["--Seyir:Store=postgres", $"--Seyir:Postgres:ConnectionString={_connectionString}", .. extra]));

    [Fact]
    public async Task A_node_stays_a_member_while_its_workload_connection_pool_is_exhausted()
    {
        _connectionString += ";Maximum Pool Size=8";
        await using var a = await StartNodeAsync("node-a");
        await using var b = await StartNodeAsync("node-b");
        var (nodeA, nodeB) = await SplitAsync(a, b);
        var cells = nodeA.HostedCells.OrderBy(c => c.Value).ToArray();

        // node-a'nın iş havuzunun bütün bağlantıları üyelik süresinden (TTL) uzun tutulur: heartbeat kendi havuzundan sürer.
        var pool = a.Services.GetRequiredService<Npgsql.NpgsqlDataSource>();
        var held = new List<Npgsql.NpgsqlConnection>();
        try
        {
            for (int i = 0; i < 8; i++)
            {
                held.Add(await pool.OpenConnectionAsync(Ct));
            }
            var until = DateTime.UtcNow + nodeA.Options.MembershipTtl + TimeSpan.FromSeconds(2);
            while (DateTime.UtcNow < until)
            {
                Assert.True(nodeA.Snapshot().MembershipFresh);
                Assert.Empty(nodeB.HostedCells.Intersect(cells)); // node-b, node-a'yı ölü sayıp cell'lerini almadı
                await Task.Delay(200, Ct);
            }
        }
        finally
        {
            foreach (var connection in held)
            {
                await connection.DisposeAsync();
            }
        }
        Assert.Equal(cells, nodeA.HostedCells.OrderBy(c => c.Value));
    }
}

/// <summary>SDK testleri için tek PostgreSQL konteyneri; her test kendi boş veritabanını alır (migration'ı sunucu yapar).</summary>
public sealed class SdkPostgresFixture : IAsyncLifetime
{
    private readonly Testcontainers.PostgreSql.PostgreSqlContainer _container =
        new Testcontainers.PostgreSql.PostgreSqlBuilder("postgres:17-alpine").Build();

    public async ValueTask InitializeAsync() => await _container.StartAsync();

    public async ValueTask DisposeAsync() => await _container.DisposeAsync();

    public async Task<string> CreateDatabaseAsync()
    {
        string name = $"seyir_{Guid.NewGuid():N}";
        await using (var admin = Npgsql.NpgsqlDataSource.Create(_container.GetConnectionString()))
        await using (var create = admin.CreateCommand($"CREATE DATABASE {name}"))
        {
            await create.ExecuteNonQueryAsync(Ct);
        }
        return new Npgsql.NpgsqlConnectionStringBuilder(_container.GetConnectionString()) { Database = name }.ConnectionString;
    }
}

[CollectionDefinition(Name)]
public sealed class SdkPostgresCollection : ICollectionFixture<SdkPostgresFixture>
{
    public const string Name = "sdk-postgres";
}

/// <summary>
/// İki düğüm aynı MongoDB veritabanını paylaşır (tek düğümlü replica set): PostgreSQL'deki küme testlerinin aynısı MongoDB
/// adaptörüyle. Testcontainers, Docker gerekir.
/// </summary>
[Collection(SdkMongoCollection.Name)]
public sealed class MongoMultiNodeTests(SdkMongoFixture mongo) : MultiNodeTests
{
    private readonly string _database = $"seyir_{Guid.NewGuid():N}";

    protected override Task<TestServer> StartNodeAsync(string nodeId, params string[] extra) =>
        TestServer.StartAsync(TestServer.NewDatabasePath(), TestServer.FreePort(), deleteOnDispose: false,
            NodeArgs(nodeId, ["--Seyir:Store=mongodb", $"--Seyir:Mongo:ConnectionString={mongo.ConnectionString}", $"--Seyir:Mongo:Database={_database}", .. extra]));
}

/// <summary>SDK testleri için tek MongoDB konteyneri (replica set); her test kendi veritabanını kullanır.</summary>
public sealed class SdkMongoFixture : IAsyncLifetime
{
    private readonly Testcontainers.MongoDb.MongoDbContainer _container =
        new Testcontainers.MongoDb.MongoDbBuilder("mongo:8.0").WithReplicaSet("rs0").Build();

    public async ValueTask InitializeAsync() => await _container.StartAsync();

    public async ValueTask DisposeAsync() => await _container.DisposeAsync();

    public string ConnectionString => _container.GetConnectionString();
}

[CollectionDefinition(Name)]
public sealed class SdkMongoCollection : ICollectionFixture<SdkMongoFixture>
{
    public const string Name = "sdk-mongo";
}
