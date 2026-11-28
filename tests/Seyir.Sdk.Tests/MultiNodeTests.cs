using Microsoft.Extensions.DependencyInjection;
using Seyir.Core.Cells;
using Seyir.Features.Node;
using Temporalio.Client;
using Temporalio.Exceptions;

namespace Seyir.Sdk.Tests;

/// <summary>
/// İki düğüm aynı veritabanını paylaşır. İstemci yalnızca birine bağlanır; cell'i diğer düğümde olan workflow'un
/// başlatma, signal ve history istekleri sahibine iletilir; hatalar ayrıntılarıyla (AlreadyStarted) geri döner.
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
