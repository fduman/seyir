extern alias protocol;
using Grpc.Core;
using protocol::Temporalio.Api.Enums.V1;
using protocol::Temporalio.Api.WorkflowService.V1;
using Temporalio.Client;
using Temporalio.Worker;
using Temporalio.Workflows;
using ActivityOptions = protocol::Temporalio.Api.Activity.V1.ActivityOptions;
using Duration = Google.Protobuf.WellKnownTypes.Duration;
using FieldMask = Google.Protobuf.WellKnownTypes.FieldMask;
using PendingActivityInfo = protocol::Temporalio.Api.Workflow.V1.PendingActivityInfo;
using WorkflowExecution = protocol::Temporalio.Api.Common.V1.WorkflowExecution;
using WorkflowServiceClient = protocol::Temporalio.Api.WorkflowService.V1.WorkflowService.WorkflowServiceClient;

namespace Seyir.Sdk.Tests;

/// <summary>PauseActivity, UnpauseActivity, ResetActivity ve UpdateActivityOptions'ın tel davranışı.</summary>
public sealed class ActivityOperationsTests
{
    [Fact]
    public async Task Pause_unpause_reset_and_update_options_are_visible_in_describe()
    {
        await using var server = await TestServer.StartAsync();
        var client = await server.ConnectAsync();
        using var channel = server.OpenChannel();
        var workflows = new WorkflowServiceClient(channel);
        string queue = $"ops-{Guid.NewGuid():N}";
        using var worker = new TemporalWorker(client, new TemporalWorkerOptions(queue).AddWorkflow<UnservedActivityWorkflow>());

        await worker.ExecuteAsync(() => Within(async () =>
        {
            var handle = await client.StartWorkflowAsync((UnservedActivityWorkflow wf) => wf.RunAsync(), new WorkflowOptions($"{queue}-wf", queue));
            var execution = new WorkflowExecution { WorkflowId = handle.Id };
            await PendingAsync(workflows, execution, _ => true);

            await workflows.PauseActivityAsync(new PauseActivityRequest
            {
                Namespace = "default", Execution = execution, Id = "charge", Identity = "operator", Reason = "maintenance",
            }, cancellationToken: Ct);
            var paused = await PendingAsync(workflows, execution, p => p.Paused);
            Assert.Equal(PendingActivityState.Paused, paused.State);
            Assert.Equal("operator", paused.PauseInfo.Manual.Identity);
            Assert.Equal("maintenance", paused.PauseInfo.Manual.Reason);

            await workflows.UnpauseActivityAsync(new UnpauseActivityRequest { Namespace = "default", Execution = execution, UnpauseAll = true },
                cancellationToken: Ct);
            var unpaused = await PendingAsync(workflows, execution, p => !p.Paused);
            Assert.Equal(PendingActivityState.Scheduled, unpaused.State);

            var updated = await workflows.UpdateActivityOptionsAsync(new UpdateActivityOptionsRequest
            {
                Namespace = "default",
                Execution = execution,
                Type = "Charge",
                ActivityOptions = new ActivityOptions { HeartbeatTimeout = Duration.FromTimeSpan(TimeSpan.FromSeconds(7)) },
                UpdateMask = new FieldMask { Paths = { "heartbeat_timeout" } },
            }, cancellationToken: Ct);
            Assert.Equal(TimeSpan.FromSeconds(7), updated.ActivityOptions.HeartbeatTimeout.ToTimeSpan());
            Assert.Equal(TimeSpan.FromMinutes(1), updated.ActivityOptions.StartToCloseTimeout.ToTimeSpan());
            var described = await PendingAsync(workflows, execution, _ => true);
            Assert.Equal(TimeSpan.FromSeconds(7), described.ActivityOptions.HeartbeatTimeout.ToTimeSpan());

            await workflows.ResetActivityAsync(new ResetActivityRequest
            {
                Namespace = "default", Execution = execution, MatchAll = true, RestoreOriginalOptions = true,
            }, cancellationToken: Ct);
            var reset = await PendingAsync(workflows, execution, p => p.ActivityOptions.HeartbeatTimeout is null);
            Assert.Equal(1, reset.Attempt);

            await handle.TerminateAsync();
        }), Ct);
    }

    [Fact]
    public async Task Unknown_activity_is_not_found_and_missing_selector_is_invalid()
    {
        await using var server = await TestServer.StartAsync();
        var client = await server.ConnectAsync();
        using var channel = server.OpenChannel();
        var workflows = new WorkflowServiceClient(channel);
        string queue = $"ops-{Guid.NewGuid():N}";
        using var worker = new TemporalWorker(client, new TemporalWorkerOptions(queue).AddWorkflow<UnservedActivityWorkflow>());

        await worker.ExecuteAsync(() => Within(async () =>
        {
            var handle = await client.StartWorkflowAsync((UnservedActivityWorkflow wf) => wf.RunAsync(), new WorkflowOptions($"{queue}-wf", queue));
            var execution = new WorkflowExecution { WorkflowId = handle.Id };
            await PendingAsync(workflows, execution, _ => true);

            var missing = await Assert.ThrowsAsync<RpcException>(async () => await workflows.PauseActivityAsync(new PauseActivityRequest
            {
                Namespace = "default", Execution = execution, Id = "nope",
            }, cancellationToken: Ct));
            Assert.Equal(StatusCode.NotFound, missing.StatusCode);

            var invalid = await Assert.ThrowsAsync<RpcException>(async () => await workflows.ResetActivityAsync(new ResetActivityRequest
            {
                Namespace = "default", Execution = execution,
            }, cancellationToken: Ct));
            Assert.Equal(StatusCode.InvalidArgument, invalid.StatusCode);

            var badPath = await Assert.ThrowsAsync<RpcException>(async () => await workflows.UpdateActivityOptionsAsync(new UpdateActivityOptionsRequest
            {
                Namespace = "default", Execution = execution, Id = "charge", ActivityOptions = new ActivityOptions(),
                UpdateMask = new FieldMask { Paths = { "no_such_field" } },
            }, cancellationToken: Ct));
            Assert.Equal(StatusCode.InvalidArgument, badPath.StatusCode);

            await handle.TerminateAsync();
            var closed = await Assert.ThrowsAsync<RpcException>(async () => await workflows.PauseActivityAsync(new PauseActivityRequest
            {
                Namespace = "default", Execution = execution, Id = "charge",
            }, cancellationToken: Ct));
            Assert.Equal(StatusCode.NotFound, closed.StatusCode);
        }), Ct);
    }

    private static async Task<PendingActivityInfo> PendingAsync(WorkflowServiceClient workflows, WorkflowExecution execution,
        Func<PendingActivityInfo, bool> done) =>
        (await TaskQueueTests.WaitAsync<PendingActivityInfo?>(async () =>
        {
            var described = await workflows.DescribeWorkflowExecutionAsync(new DescribeWorkflowExecutionRequest
            {
                Namespace = "default", Execution = execution,
            }, cancellationToken: Ct);
            return described.PendingActivities.SingleOrDefault();
        }, p => p is not null && done(p)))!;
}

/// <summary>Hiçbir worker'ın dinlemediği kuyrukta bir activity bekler.</summary>
[Workflow]
public class UnservedActivityWorkflow
{
    [WorkflowRun]
    public Task RunAsync() => Workflow.ExecuteActivityAsync("Charge", [], new()
    {
        ActivityId = "charge",
        TaskQueue = $"unserved-{Workflow.Info.WorkflowId}",
        StartToCloseTimeout = TimeSpan.FromMinutes(1),
    });
}
