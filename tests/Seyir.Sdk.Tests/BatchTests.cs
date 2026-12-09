extern alias protocol;
using Grpc.Core;
using protocol::Temporalio.Api.Batch.V1;
using protocol::Temporalio.Api.Common.V1;
using protocol::Temporalio.Api.Enums.V1;
using protocol::Temporalio.Api.WorkflowService.V1;
using TaskQueue = protocol::Temporalio.Api.TaskQueue.V1.TaskQueue;
using WorkflowServiceClient = protocol::Temporalio.Api.WorkflowService.V1.WorkflowService.WorkflowServiceClient;

namespace Seyir.Sdk.Tests;

/// <summary>
/// Batch işleri (B1: API iskeleti): doğrulama, Describe/List/Stop, iş kimliğinin tekliği, namespace başına eşzamanlılık
/// sınırı ve küme biçim kapısı. Hedeflere işlem uygulayan yürütücü B2'de gelir; burada iş Running kalır.
/// </summary>
public sealed class BatchTests
{
    private const string Ns = "default";

    [Fact]
    public async Task Start_rejects_invalid_requests()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = server.OpenChannel();
        var service = new WorkflowServiceClient(channel);
        await Within(async () =>
        {
            async Task Expect(StatusCode code, StartBatchOperationRequest request)
            {
                var ex = await Assert.ThrowsAsync<RpcException>(async () => await service.StartBatchOperationAsync(request, cancellationToken: Ct));
                Assert.Equal(code, ex.StatusCode);
            }

            var valid = Terminate("job-" + Guid.NewGuid().ToString("N"), "wf-1");
            await Expect(StatusCode.InvalidArgument, Modify(valid, r => r.JobId = ""));
            await Expect(StatusCode.InvalidArgument, Modify(valid, r => r.Reason = ""));
            await Expect(StatusCode.InvalidArgument, Modify(valid, r => r.ClearOperation()));
            await Expect(StatusCode.InvalidArgument, Modify(valid, r => r.VisibilityQuery = "WorkflowType = 'x'")); // ikisi birden
            await Expect(StatusCode.InvalidArgument, Modify(valid, r => r.TargetExecutions.Clear())); // hiçbiri
            await Expect(StatusCode.InvalidArgument, Modify(valid, r => r.MaxOperationsPerSecond = -1));
            await Expect(StatusCode.InvalidArgument, Modify(valid, r => r.TargetExecutions[0].Type = ExecutionType.Activity));
            await Expect(StatusCode.InvalidArgument, Modify(valid, r =>
            {
                r.TargetExecutions.Clear();
                r.VisibilityQuery = "WorkflowType = 'x' GROUP BY ExecutionStatus";
            }));
            await Expect(StatusCode.InvalidArgument, Modify(valid, r =>
            {
                r.TargetExecutions.Clear();
                r.VisibilityQuery = "NoSuchAttribute = 1";
            }));
            await Expect(StatusCode.Unimplemented, Modify(valid, r => r.UpdateWorkflowOptionsOperation = new BatchOperationUpdateWorkflowExecutionOptions()));
        });
    }

    [Fact]
    public async Task Started_job_is_described_listed_unique_limited_per_namespace_and_stoppable()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = server.OpenChannel();
        var service = new WorkflowServiceClient(channel);
        string job = "job-" + Guid.NewGuid().ToString("N");
        await Within(async () =>
        {
            var start = Terminate(job, "wf-a", "wf-b");
#pragma warning disable CS0612 // eski alanla gelen hedefler target_executions'a çevrilir
            start.TargetExecutions.Clear();
            start.Executions.Add(new WorkflowExecution { WorkflowId = "wf-a" });
            start.Executions.Add(new WorkflowExecution { WorkflowId = "wf-b", RunId = Guid.NewGuid().ToString() });
#pragma warning restore CS0612
            await service.StartBatchOperationAsync(start, cancellationToken: Ct);

            var described = await service.DescribeBatchOperationAsync(new DescribeBatchOperationRequest { Namespace = Ns, JobId = job }, cancellationToken: Ct);
            Assert.Equal(job, described.JobId);
            Assert.Equal(BatchOperationState.Running, described.State);
            Assert.Equal(BatchOperationType.TerminateWorkflow, described.OperationType);
            Assert.Equal(2, described.TotalOperationCount);
            Assert.Equal("test reason", described.Reason);
            Assert.Equal("tester", described.Identity);
            Assert.Equal(["wf-a", "wf-b"], described.Executions.Select(e => e.BusinessId));
            Assert.All(described.Executions, e => Assert.Equal(ExecutionType.Workflow, e.Type));
            Assert.NotNull(described.StartTime);
            Assert.Null(described.CloseTime);

            // Aynı iş kimliği ikinci kez başlatılamaz.
            var duplicate = await Assert.ThrowsAsync<RpcException>(async () =>
                await service.StartBatchOperationAsync(Terminate(job, "wf-c"), cancellationToken: Ct));
            Assert.Equal(StatusCode.AlreadyExists, duplicate.StatusCode);

            // Liste (görünürlük kısa gecikmeyle günceller).
            var listed = await Eventually(async () =>
            {
                var page = await service.ListBatchOperationsAsync(new ListBatchOperationsRequest { Namespace = Ns }, cancellationToken: Ct);
                return page.OperationInfo.FirstOrDefault(i => i.JobId == job);
            }, i => i is not null);
            Assert.Equal(BatchOperationState.Running, listed!.State);
            Assert.Equal(BatchOperationType.TerminateWorkflow, listed.OperationType);

            // Namespace başına bir iş (Temporal varsayılanı): ikinci iş reddedilir.
            var limited = await Assert.ThrowsAsync<RpcException>(async () =>
                await service.StartBatchOperationAsync(Terminate("job-" + Guid.NewGuid().ToString("N"), "wf-d"), cancellationToken: Ct));
            Assert.Equal(StatusCode.ResourceExhausted, limited.StatusCode);

            // Batch flow'u workflow API'lerinden görünmez.
            var hidden = await Assert.ThrowsAsync<RpcException>(async () => await service.DescribeWorkflowExecutionAsync(new DescribeWorkflowExecutionRequest
            {
                Namespace = Ns,
                Execution = new WorkflowExecution { WorkflowId = "\u001Fbatch\u001F" + job },
            }, cancellationToken: Ct));
            Assert.Equal(StatusCode.NotFound, hidden.StatusCode);
            var workflows = await service.ListWorkflowExecutionsAsync(new ListWorkflowExecutionsRequest { Namespace = Ns }, cancellationToken: Ct);
            Assert.DoesNotContain(workflows.Executions, e => e.Execution.WorkflowId == job);

            // Durdurma: iş Failed (Temporal: sonlandırılan batch), ikinci durdurma NotFound.
            await Assert.ThrowsAsync<RpcException>(async () =>
                await service.StopBatchOperationAsync(new StopBatchOperationRequest { Namespace = Ns, JobId = job }, cancellationToken: Ct));
            await service.StopBatchOperationAsync(new StopBatchOperationRequest { Namespace = Ns, JobId = job, Reason = "stop", Identity = "tester" }, cancellationToken: Ct);
            described = await service.DescribeBatchOperationAsync(new DescribeBatchOperationRequest { Namespace = Ns, JobId = job }, cancellationToken: Ct);
            Assert.Equal(BatchOperationState.Failed, described.State);
            Assert.NotNull(described.CloseTime);
            var again = await Assert.ThrowsAsync<RpcException>(async () =>
                await service.StopBatchOperationAsync(new StopBatchOperationRequest { Namespace = Ns, JobId = job, Reason = "stop" }, cancellationToken: Ct));
            Assert.Equal(StatusCode.NotFound, again.StatusCode);

            // Kapanan iş sınırdan düşer (görünürlük gecikmesiyle): yeni iş başlar.
            string next = "job-" + Guid.NewGuid().ToString("N");
            await Eventually(async () =>
            {
                try
                {
                    await service.StartBatchOperationAsync(Terminate(next, "wf-e"), cancellationToken: Ct);
                    return true;
                }
                catch (RpcException ex) when (ex.StatusCode == StatusCode.ResourceExhausted)
                {
                    return false;
                }
            }, ok => ok);
        });
    }

    [Fact]
    public async Task Query_job_counts_matching_workflows_and_unknown_jobs_are_not_found()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = server.OpenChannel();
        var service = new WorkflowServiceClient(channel);
        string type = "BatchTarget" + Guid.NewGuid().ToString("N");
        await Within(async () =>
        {
            for (int i = 0; i < 3; i++)
            {
                await service.StartWorkflowExecutionAsync(new StartWorkflowExecutionRequest
                {
                    Namespace = Ns,
                    WorkflowId = $"{type}-{i}",
                    WorkflowType = new WorkflowType { Name = type },
                    TaskQueue = new TaskQueue { Name = "q-" + type },
                    RequestId = Guid.NewGuid().ToString(),
                }, cancellationToken: Ct);
            }
            string query = $"WorkflowType = '{type}'";
            await Eventually(async () => (await service.CountWorkflowExecutionsAsync(new CountWorkflowExecutionsRequest { Namespace = Ns, Query = query },
                cancellationToken: Ct)).Count, c => c == 3);

            string job = "job-" + Guid.NewGuid().ToString("N");
            var start = Terminate(job);
            start.VisibilityQuery = query;
            await service.StartBatchOperationAsync(start, cancellationToken: Ct);
            var described = await service.DescribeBatchOperationAsync(new DescribeBatchOperationRequest { Namespace = Ns, JobId = job }, cancellationToken: Ct);
            Assert.Equal(3, described.TotalOperationCount);
            Assert.Equal(query, described.Query);
            Assert.Empty(described.Executions);

            var missing = await Assert.ThrowsAsync<RpcException>(async () =>
                await service.DescribeBatchOperationAsync(new DescribeBatchOperationRequest { Namespace = Ns, JobId = "no-such-job" }, cancellationToken: Ct));
            Assert.Equal(StatusCode.NotFound, missing.StatusCode);
            // Workflow kimliği batch işi değildir (Temporal #12077: Stop/Describe yalnızca batch işleri).
            var notBatch = await Assert.ThrowsAsync<RpcException>(async () =>
                await service.StopBatchOperationAsync(new StopBatchOperationRequest { Namespace = Ns, JobId = $"{type}-0", Reason = "x" }, cancellationToken: Ct));
            Assert.Equal(StatusCode.NotFound, notBatch.StatusCode);
        });
    }

    [Fact]
    public async Task Start_waits_for_every_node_to_know_batch_jobs()
    {
        // Eski şema: batch biçim adımı (contract) yok, düzey 0.
        await using var server = await TestServer.StartAsync(TestServer.NewDatabasePath(), TestServer.FreePort(), deleteOnDispose: true,
            schemaSteps: [Seyir.Persistence.Sqlite.SqliteSchema.Steps[0]]);
        using var channel = server.OpenChannel();
        var service = new WorkflowServiceClient(channel);
        await Within(async () =>
        {
            var ex = await Assert.ThrowsAsync<RpcException>(async () =>
                await service.StartBatchOperationAsync(Terminate("job-" + Guid.NewGuid().ToString("N"), "wf-1"), cancellationToken: Ct));
            Assert.Equal(StatusCode.FailedPrecondition, ex.StatusCode);
        });
    }

    private static StartBatchOperationRequest Terminate(string job, params string[] workflowIds)
    {
        var request = new StartBatchOperationRequest
        {
            Namespace = Ns,
            JobId = job,
            Reason = "test reason",
            TerminationOperation = new BatchOperationTermination { Identity = "tester" },
        };
        request.TargetExecutions.Add(workflowIds.Select(id => new Execution { Type = ExecutionType.Workflow, BusinessId = id }));
        return request;
    }

    private static StartBatchOperationRequest Modify(StartBatchOperationRequest request, Action<StartBatchOperationRequest> change)
    {
        var copy = request.Clone();
        change(copy);
        return copy;
    }

    private static async Task<T> Eventually<T>(Func<Task<T>> read, Func<T, bool> done)
    {
        while (true)
        {
            var value = await read();
            if (done(value))
            {
                return value;
            }
            await Task.Delay(100, Ct);
        }
    }
}
