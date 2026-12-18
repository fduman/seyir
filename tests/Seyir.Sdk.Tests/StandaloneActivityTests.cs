extern alias protocol;
using Grpc.Core;
using protocol::Temporalio.Api.Enums.V1;
using protocol::Temporalio.Api.WorkflowService.V1;
using ActivityType = protocol::Temporalio.Api.Common.V1.ActivityType;
using Duration = Google.Protobuf.WellKnownTypes.Duration;
using Payload = protocol::Temporalio.Api.Common.V1.Payload;
using Payloads = protocol::Temporalio.Api.Common.V1.Payloads;
using TaskQueue = protocol::Temporalio.Api.TaskQueue.V1.TaskQueue;
using WorkflowServiceClient = protocol::Temporalio.Api.WorkflowService.V1.WorkflowService.WorkflowServiceClient;

namespace Seyir.Sdk.Tests;

/// <summary>Standalone activity'nin tel davranışı: başlatma, worker'ın alıp tamamlaması, sonuç, görünürlük.</summary>
public sealed class StandaloneActivityTests
{
    private static StartActivityExecutionRequest Start(string id, string queue) => new()
    {
        Namespace = "default",
        ActivityId = id,
        ActivityType = new ActivityType { Name = "Charge" },
        TaskQueue = new TaskQueue { Name = queue },
        StartToCloseTimeout = Duration.FromTimeSpan(TimeSpan.FromMinutes(1)),
        RequestId = Guid.NewGuid().ToString(),
        Input = new Payloads { Payloads_ = { new Payload { Data = Google.Protobuf.ByteString.CopyFromUtf8("1") } } },
    };

    [Fact]
    public async Task Activity_runs_completes_and_is_listed_apart_from_workflows()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = server.OpenChannel();
        var service = new WorkflowServiceClient(channel);
        string id = $"act-{Guid.NewGuid():N}";
        string queue = $"q-{Guid.NewGuid():N}";
        await Within(async () =>
        {
            var started = await service.StartActivityExecutionAsync(Start(id, queue), cancellationToken: Ct);
            Assert.True(started.Started);

            // Aynı kimlikle ikinci başlatma: varsayılan çakışma politikası Fail.
            var again = await Assert.ThrowsAsync<RpcException>(async () => await service.StartActivityExecutionAsync(Start(id, queue), cancellationToken: Ct));
            Assert.Equal(StatusCode.AlreadyExists, again.StatusCode);
            var existing = Start(id, queue);
            existing.IdConflictPolicy = ActivityIdConflictPolicy.UseExisting;
            var reused = await service.StartActivityExecutionAsync(existing, cancellationToken: Ct);
            Assert.False(reused.Started);
            Assert.Equal(started.RunId, reused.RunId);

            var task = await service.PollActivityTaskQueueAsync(new PollActivityTaskQueueRequest
            {
                Namespace = "default", TaskQueue = new TaskQueue { Name = queue }, Identity = "worker",
            }, cancellationToken: Ct);
            Assert.Equal(id, task.ActivityId);
            Assert.Equal(started.RunId, task.ActivityRunId);
            Assert.Null(task.WorkflowExecution);
            Assert.NotNull(task.ScheduleToCloseTimeout); // yalnızca StartToClose verildi; TypeScript SDK boşunu kabul etmez

            var described = await service.DescribeActivityExecutionAsync(new DescribeActivityExecutionRequest
            {
                Namespace = "default", ActivityId = id, IncludeInput = true,
            }, cancellationToken: Ct);
            Assert.Equal(PendingActivityState.Started, described.Info.RunState);
            Assert.Equal(ActivityExecutionStatus.Running, described.Info.Status);
            Assert.Equal("1", described.Input.Payloads_[0].Data.ToStringUtf8());

            // İptal istenmeden iptal bildirilemez (Temporal: ErrActivityTaskNotCancelRequested, InvalidArgument).
            var notRequested = await Assert.ThrowsAsync<RpcException>(async () => await service.RespondActivityTaskCanceledAsync(
                new RespondActivityTaskCanceledRequest { Namespace = "default", TaskToken = task.TaskToken, Identity = "worker" }, cancellationToken: Ct));
            Assert.Equal(StatusCode.InvalidArgument, notRequested.StatusCode);

            await service.RespondActivityTaskCompletedAsync(new RespondActivityTaskCompletedRequest
            {
                Namespace = "default", TaskToken = task.TaskToken, Identity = "worker",
                Result = new Payloads { Payloads_ = { new Payload { Data = Google.Protobuf.ByteString.CopyFromUtf8("2") } } },
            }, cancellationToken: Ct);
            var outcome = await service.PollActivityExecutionAsync(new PollActivityExecutionRequest { Namespace = "default", ActivityId = id },
                cancellationToken: Ct);
            Assert.Equal("2", outcome.Outcome.Result.Payloads_[0].Data.ToStringUtf8());

            var listed = await TaskQueueTests.WaitAsync(() => service.ListActivityExecutionsAsync(new ListActivityExecutionsRequest
            {
                Namespace = "default", Query = $"ActivityId = '{id}'",
            }, cancellationToken: Ct).ResponseAsync, r => r.Executions.Count == 1 && r.Executions[0].Status == ActivityExecutionStatus.Completed);
            Assert.Equal("Charge", listed.Executions[0].ActivityType.Name);
            Assert.Equal(queue, listed.Executions[0].TaskQueue);
            var count = await service.CountActivityExecutionsAsync(new CountActivityExecutionsRequest
            {
                Namespace = "default", Query = $"TaskQueue = '{queue}' GROUP BY ExecutionStatus",
            }, cancellationToken: Ct);
            Assert.Equal(1, count.Count);
            var workflows = await service.CountWorkflowExecutionsAsync(new CountWorkflowExecutionsRequest
            {
                Namespace = "default", Query = $"TaskQueue = '{queue}'",
            }, cancellationToken: Ct);
            Assert.Equal(0, workflows.Count);

            var missing = await Assert.ThrowsAsync<RpcException>(async () => await service.DescribeActivityExecutionAsync(new DescribeActivityExecutionRequest
            {
                Namespace = "default", ActivityId = "nope",
            }, cancellationToken: Ct));
            Assert.Equal(StatusCode.NotFound, missing.StatusCode);
        });
    }

    [Fact]
    public async Task Describe_gives_a_long_poll_token_only_while_the_activity_runs()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = server.OpenChannel();
        var service = new WorkflowServiceClient(channel);
        string id = $"act-{Guid.NewGuid():N}";
        string queue = $"q-{Guid.NewGuid():N}";
        await Within(async () =>
        {
            var started = await service.StartActivityExecutionAsync(Start(id, queue), cancellationToken: Ct);
            var task = await service.PollActivityTaskQueueAsync(new PollActivityTaskQueueRequest
            {
                Namespace = "default", TaskQueue = new TaskQueue { Name = queue }, Identity = "worker",
            }, cancellationToken: Ct);
            var describe = new DescribeActivityExecutionRequest { Namespace = "default", ActivityId = id, RunId = started.RunId };
            var running = await service.DescribeActivityExecutionAsync(describe, cancellationToken: Ct);
            Assert.False(running.LongPollToken.IsEmpty);

            // Çalışırken alınan jetonla bekleyen istemci kapanışı görür ve yeni jeton almaz (bekleyecek bir şey kalmadı).
            describe.LongPollToken = running.LongPollToken;
            var waiting = service.DescribeActivityExecutionAsync(describe, cancellationToken: Ct).ResponseAsync;
            await service.RespondActivityTaskCompletedAsync(new RespondActivityTaskCompletedRequest
            {
                Namespace = "default", TaskToken = task.TaskToken, Identity = "worker",
            }, cancellationToken: Ct);
            var closed = await waiting;
            Assert.Equal(ActivityExecutionStatus.Completed, closed.Info.Status);
            Assert.True(closed.LongPollToken.IsEmpty);

            // Kapanmış activity'de jetonlu çağrı beklemeden yanıtlanır.
            var again = await service.DescribeActivityExecutionAsync(describe, cancellationToken: Ct);
            Assert.Equal(ActivityExecutionStatus.Completed, again.Info.Status);
            Assert.True(again.LongPollToken.IsEmpty);
        });
    }

    [Fact]
    public async Task Describe_and_list_report_the_state_transition_count()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = server.OpenChannel();
        var service = new WorkflowServiceClient(channel);
        string id = $"act-{Guid.NewGuid():N}";
        string queue = $"q-{Guid.NewGuid():N}";
        await Within(async () =>
        {
            var started = await service.StartActivityExecutionAsync(Start(id, queue), cancellationToken: Ct);
            var task = await service.PollActivityTaskQueueAsync(new PollActivityTaskQueueRequest
            {
                Namespace = "default", TaskQueue = new TaskQueue { Name = queue }, Identity = "worker",
            }, cancellationToken: Ct);
            var describe = new DescribeActivityExecutionRequest { Namespace = "default", ActivityId = id, RunId = started.RunId };
            long running = (await service.DescribeActivityExecutionAsync(describe, cancellationToken: Ct)).Info.StateTransitionCount;
            Assert.True(running > 0);
            await service.RespondActivityTaskCompletedAsync(new RespondActivityTaskCompletedRequest
            {
                Namespace = "default", TaskToken = task.TaskToken, Identity = "worker",
            }, cancellationToken: Ct);
            long closed = (await service.DescribeActivityExecutionAsync(describe, cancellationToken: Ct)).Info.StateTransitionCount;
            Assert.True(closed > running);

            // Listede yalnızca kapanınca dolar (Temporal: "Updated on terminal status").
            var listed = await TaskQueueTests.WaitAsync(() => service.ListActivityExecutionsAsync(new ListActivityExecutionsRequest
            {
                Namespace = "default", Query = $"ActivityId = '{id}'",
            }, cancellationToken: Ct).ResponseAsync, r => r.Executions.Count == 1 && r.Executions[0].Status == ActivityExecutionStatus.Completed);
            Assert.Equal(closed, listed.Executions[0].StateTransitionCount);
        });
    }
}
