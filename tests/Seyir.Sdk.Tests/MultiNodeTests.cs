using Microsoft.Extensions.DependencyInjection;
using Seyir.Core.Cells;
using Seyir.Core.Lanes;
using Seyir.Core.Ports;
using Seyir.Features.Node;
using Temporalio.Client;
using Temporalio.Exceptions;
using Temporalio.Worker;

namespace Seyir.Sdk.Tests;

/// <summary>
/// İki düğüm aynı veritabanını paylaşır. İstemci yalnızca birine bağlanır; cell'i diğer düğümde olan workflow'un
/// başlatma, signal ve history istekleri sahibine iletilir; hatalar ayrıntılarıyla (AlreadyStarted) geri döner.
/// Task queue'nun lane'i, workflow'ların cell'leri ve worker'ın bağlandığı düğüm farklı olsa da işler eşleşir.
/// </summary>
public sealed class MultiNodeTests
{
    private const int Cells = 8;

    [Fact]
    public async Task Requests_for_a_flow_owned_by_another_node_are_forwarded_to_it()
    {
        string db = TestServer.NewDatabasePath();
        await using var a = await TestServer.StartAsync(db, TestServer.FreePort(), deleteOnDispose: false, "--Seyir:NodeId=node-a", $"--Seyir:CellCount={Cells}");
        await using var b = await TestServer.StartAsync(db, TestServer.FreePort(), deleteOnDispose: true, "--Seyir:NodeId=node-b", $"--Seyir:CellCount={Cells}");
        var nodeA = a.Services.GetRequiredService<SeyirNode>();
        var nodeB = b.Services.GetRequiredService<SeyirNode>();
        await WaitUntilAsync(() => nodeA.HostedCells.Count > 0 && nodeB.HostedCells.Count > 0
            && nodeA.HostedCells.Count + nodeB.HostedCells.Count == Cells && !nodeA.HostedCells.Intersect(nodeB.HostedCells).Any());

        // node-b'ye düşen bir workflow kimliği (varsayılan namespace).
        var router = new CellRouter(Cells);
        string id = Enumerable.Range(0, 200).Select(i => $"forwarded-{i}")
            .First(x => nodeB.HostedCells.Contains(router.Route(RealmNames.IdOf(RealmNames.Default), x)));

        var client = await a.ConnectAsync(); // yalnızca node-a'ya bağlı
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
    }

    [Fact]
    public async Task Workflows_run_when_the_task_queue_and_the_flows_live_on_different_nodes()
    {
        string db = TestServer.NewDatabasePath();
        await using var a = await TestServer.StartAsync(db, TestServer.FreePort(), deleteOnDispose: false, "--Seyir:NodeId=node-a", $"--Seyir:CellCount={Cells}");
        await using var b = await TestServer.StartAsync(db, TestServer.FreePort(), deleteOnDispose: true, "--Seyir:NodeId=node-b", $"--Seyir:CellCount={Cells}");
        var nodeA = a.Services.GetRequiredService<SeyirNode>();
        var nodeB = b.Services.GetRequiredService<SeyirNode>();
        await WaitUntilAsync(() => nodeA.HostedCells.Count > 0 && nodeB.HostedCells.Count > 0
            && nodeA.HostedCells.Count + nodeB.HostedCells.Count == Cells && !nodeA.HostedCells.Intersect(nodeB.HostedCells).Any());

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
        await worker.ExecuteAsync(async () =>
        {
            var handles = await Task.WhenAll(ids.Select(id =>
                client.StartWorkflowAsync((GreetingWorkflow wf) => wf.RunAsync(id), new WorkflowOptions(id, queue))));
            await Task.WhenAll(handles.Select(h => h.SignalAsync(wf => wf.GoAsync())));
            results = await Task.WhenAll(handles.Select(h => h.GetResultAsync())).WaitAsync(TimeSpan.FromSeconds(60), Ct);
        }, Ct);

        Assert.Equal(ids.Select(id => $"Merhaba {id}!"), results);
    }

    [Fact]
    public async Task Running_workflow_continues_on_the_surviving_node_after_its_owner_leaves()
    {
        string db = TestServer.NewDatabasePath();
        await using var a = await TestServer.StartAsync(db, TestServer.FreePort(), deleteOnDispose: true, "--Seyir:NodeId=node-a", $"--Seyir:CellCount={Cells}");
        var b = await TestServer.StartAsync(db, TestServer.FreePort(), deleteOnDispose: false, "--Seyir:NodeId=node-b", $"--Seyir:CellCount={Cells}");
        var nodeA = a.Services.GetRequiredService<SeyirNode>();
        var nodeB = b.Services.GetRequiredService<SeyirNode>();
        await WaitUntilAsync(() => nodeA.HostedCells.Count > 0 && nodeB.HostedCells.Count > 0
            && nodeA.HostedCells.Count + nodeB.HostedCells.Count == Cells && !nodeA.HostedCells.Intersect(nodeB.HostedCells).Any());

        var realm = RealmNames.IdOf(RealmNames.Default);
        var router = new CellRouter(Cells);
        string id = Enumerable.Range(0, 200).Select(i => $"takeover-{i}").First(x => nodeB.HostedCells.Contains(router.Route(realm, x)));

        var client = await a.ConnectAsync();
        using var worker = new TemporalWorker(client, new TemporalWorkerOptions("takeover")
            .AddWorkflow<GreetingWorkflow>()
            .AddActivity(GreetingActivities.Greet));
        string? result = null;
        await worker.ExecuteAsync(async () =>
        {
            var handle = await client.StartWorkflowAsync((GreetingWorkflow wf) => wf.RunAsync("Seyir"), new WorkflowOptions(id, "takeover"));
            await WaitForActivityCompletedAsync(handle); // workflow node-b'de, signal bekliyor

            await b.DisposeAsync(); // node-b kapanır: cell'leri bırakır ve üyelikten ayrılır
            await WaitUntilAsync(() => nodeA.HostedCells.Count == Cells);

            await handle.SignalAsync(wf => wf.GoAsync());
            result = await handle.GetResultAsync().WaitAsync(TimeSpan.FromSeconds(60), Ct);
        }, Ct);

        Assert.Equal("Merhaba Seyir!", result);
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
