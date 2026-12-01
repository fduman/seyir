extern alias protocol;
using Grpc.Core;
using protocol::Temporalio.Api.Enums.V1;
using protocol::Temporalio.Api.Worker.V1;
using protocol::Temporalio.Api.WorkflowService.V1;
using WorkflowServiceClient = protocol::Temporalio.Api.WorkflowService.V1.WorkflowService.WorkflowServiceClient;

namespace Seyir.Sdk.Tests;

/// <summary>RecordWorkerHeartbeat, ListWorkers, DescribeWorker ve CountWorkers.</summary>
public sealed class WorkerHeartbeatTests
{
    internal static WorkerHeartbeat Heartbeat(string key, string queue) => new()
    {
        WorkerInstanceKey = key,
        WorkerIdentity = $"identity-{key}",
        TaskQueue = queue,
        SdkName = "test-sdk",
        Status = WorkerStatus.Running,
        HostInfo = new WorkerHostInfo { HostName = "host-1" },
        WorkflowTaskSlotsInfo = new WorkerSlotsInfo { CurrentAvailableSlots = 5 },
        Plugins = { new PluginInfo { Name = "plugin", Version = "1.0" } },
    };

    [Fact]
    public async Task Heartbeats_are_listed_described_and_counted()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = server.OpenChannel();
        var workflows = new WorkflowServiceClient(channel);
        string queue = $"hb-{Guid.NewGuid():N}";
        await Within(async () =>
        {
            var ns = await workflows.DescribeNamespaceAsync(new DescribeNamespaceRequest { Namespace = "default" }, cancellationToken: Ct);
            Assert.True(ns.NamespaceInfo.Capabilities.WorkerHeartbeats);

            await workflows.RecordWorkerHeartbeatAsync(new RecordWorkerHeartbeatRequest
            {
                Namespace = "default", Identity = "w", WorkerHeartbeat = { Heartbeat("k1", queue), Heartbeat("k2", queue), Heartbeat("k3", "other-" + queue) },
            }, cancellationToken: Ct);

            var listed = await workflows.ListWorkersAsync(new ListWorkersRequest
            {
                Namespace = "default", Query = $"TaskQueue = \"{queue}\"", PageSize = 1,
            }, cancellationToken: Ct);
#pragma warning disable CS0612
            Assert.Equal("k1", Assert.Single(listed.WorkersInfo).WorkerHeartbeat.WorkerInstanceKey);
#pragma warning restore CS0612
            var info = Assert.Single(listed.Workers);
            Assert.Equal("host-1", info.HostName);
            Assert.Equal("plugin", Assert.Single(info.Plugins).Name);
            Assert.False(listed.NextPageToken.IsEmpty);
            var rest = await workflows.ListWorkersAsync(new ListWorkersRequest
            {
                Namespace = "default", Query = $"TaskQueue = \"{queue}\"", PageSize = 1, NextPageToken = listed.NextPageToken,
            }, cancellationToken: Ct);
            Assert.Equal("k2", Assert.Single(rest.Workers).WorkerInstanceKey);
            Assert.True(rest.NextPageToken.IsEmpty);

            var described = await workflows.DescribeWorkerAsync(new DescribeWorkerRequest { Namespace = "default", WorkerInstanceKey = "k3" }, cancellationToken: Ct);
            Assert.Equal(5, described.WorkerInfo.WorkerHeartbeat.WorkflowTaskSlotsInfo.CurrentAvailableSlots);

            var count = await workflows.CountWorkersAsync(new CountWorkersRequest { Namespace = "default", Query = $"TaskQueue = \"{queue}\"" }, cancellationToken: Ct);
            Assert.Equal(2, count.Count);

            // Kapanan worker'ın son heartbeat'i ShutdownWorker'la gelir.
            var last = Heartbeat("k1", queue);
            last.Status = WorkerStatus.Shutdown;
            await workflows.ShutdownWorkerAsync(new ShutdownWorkerRequest { Namespace = "default", WorkerHeartbeat = last, WorkerInstanceKey = "k1" },
                cancellationToken: Ct);
            var shutdown = await workflows.DescribeWorkerAsync(new DescribeWorkerRequest { Namespace = "default", WorkerInstanceKey = "k1" }, cancellationToken: Ct);
            Assert.Equal(WorkerStatus.Shutdown, shutdown.WorkerInfo.WorkerHeartbeat.Status);

            var missing = await Assert.ThrowsAsync<RpcException>(async () =>
                await workflows.DescribeWorkerAsync(new DescribeWorkerRequest { Namespace = "default", WorkerInstanceKey = "nope" }, cancellationToken: Ct));
            Assert.Equal(StatusCode.NotFound, missing.StatusCode);
            var invalid = await Assert.ThrowsAsync<RpcException>(async () =>
                await workflows.CountWorkersAsync(new CountWorkersRequest { Namespace = "default", Query = "Nope = 1" }, cancellationToken: Ct));
            Assert.Equal(StatusCode.InvalidArgument, invalid.StatusCode);
        });
    }
}
