extern alias protocol;
using Grpc.Core;
using protocol::Temporalio.Api.Batch.V1;
using protocol::Temporalio.Api.Common.V1;
using protocol::Temporalio.Api.Enums.V1;
using protocol::Temporalio.Api.WorkflowService.V1;
using TaskQueue = protocol::Temporalio.Api.TaskQueue.V1.TaskQueue;
using WorkflowServiceClient = protocol::Temporalio.Api.WorkflowService.V1.WorkflowService.WorkflowServiceClient;

#pragma warning disable CS0612 // Temporal'ın döndürdüğü eski batch işlem türü değerleri

namespace Seyir.Sdk.Tests;

/// <summary>
/// Batch işleri: doğrulama, Describe/List/Stop, iş kimliğinin tekliği, namespace başına eşzamanlılık sınırı, küme biçim
/// kapısı ve yürütücü (sonlandırma, iptal, silme; durdurma; düğüm yeniden başlayınca devam ve tekrara dayanıklılık).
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
            start.TargetExecutions.Clear();
            start.Executions.Add(new WorkflowExecution { WorkflowId = "wf-a" });
            start.Executions.Add(new WorkflowExecution { WorkflowId = "wf-b", RunId = Guid.NewGuid().ToString() });
            start.MaxOperationsPerSecond = 0.01f; // ilk hedeften sonra 100 sn bekler: iş test boyunca çalışır
            await service.StartBatchOperationAsync(start, cancellationToken: Ct);

            var described = await service.DescribeBatchOperationAsync(new DescribeBatchOperationRequest { Namespace = Ns, JobId = job }, cancellationToken: Ct);
            Assert.Equal(job, described.JobId);
            Assert.Equal(BatchOperationState.Running, described.State);
            Assert.Equal(BatchOperationType.Terminate, described.OperationType);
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
            Assert.Equal(BatchOperationType.Terminate, listed.OperationType);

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
            schemaSteps: [Persistence.Sqlite.SqliteSchema.Steps[0]]);
        using var channel = server.OpenChannel();
        var service = new WorkflowServiceClient(channel);
        await Within(async () =>
        {
            var ex = await Assert.ThrowsAsync<RpcException>(async () =>
                await service.StartBatchOperationAsync(Terminate("job-" + Guid.NewGuid().ToString("N"), "wf-1"), cancellationToken: Ct));
            Assert.Equal(StatusCode.FailedPrecondition, ex.StatusCode);
        });
    }

    [Fact]
    public async Task Terminate_job_terminates_listed_workflows_and_counts_the_missing_one_as_a_failure()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = server.OpenChannel();
        var service = new WorkflowServiceClient(channel);
        string prefix = "bt-" + Guid.NewGuid().ToString("N");
        await Within(async () =>
        {
            await StartWorkflowsAsync(service, prefix, 3);
            string job = "job-" + Guid.NewGuid().ToString("N");
            var start = Terminate(job, $"{prefix}-0", $"{prefix}-1", $"{prefix}-2", $"{prefix}-missing");
            start.TerminationOperation.Details = new Payloads { Payloads_ = { new Payload { Data = Google.Protobuf.ByteString.CopyFromUtf8("\"d\"") } } };
            await service.StartBatchOperationAsync(start, cancellationToken: Ct);

            var done = await CompletedAsync(service, job);
            Assert.Equal(BatchOperationState.Completed, done.State);
            Assert.Equal(3, done.CompleteOperationCount);
            Assert.Equal(1, done.FailureOperationCount);
            for (int i = 0; i < 3; i++)
            {
                var history = await service.GetWorkflowExecutionHistoryAsync(new GetWorkflowExecutionHistoryRequest
                {
                    Namespace = Ns, Execution = new WorkflowExecution { WorkflowId = $"{prefix}-{i}" },
                }, cancellationToken: Ct);
                var close = history.History.Events.Last();
                Assert.Equal(EventType.WorkflowExecutionTerminated, close.EventType);
                Assert.Equal("test reason", close.WorkflowExecutionTerminatedEventAttributes.Reason);
                Assert.Equal("tester", close.WorkflowExecutionTerminatedEventAttributes.Identity);
                Assert.Equal("\"d\"", close.WorkflowExecutionTerminatedEventAttributes.Details.Payloads_[0].Data.ToStringUtf8());
            }
        });
    }

    [Fact]
    public async Task Query_terminate_job_rescans_for_running_workflows_it_missed()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = server.OpenChannel();
        var service = new WorkflowServiceClient(channel);
        string prefix = "br" + Guid.NewGuid().ToString("N");
        await Within(async () =>
        {
            string type = await StartWorkflowsAsync(service, prefix, 3);
            string query = $"WorkflowType = '{type}'";
            string running = query + " AND ExecutionStatus = 'Running'";
            await Eventually(async () => (await service.CountWorkflowExecutionsAsync(new CountWorkflowExecutionsRequest { Namespace = Ns, Query = query },
                cancellationToken: Ct)).Count, c => c == 3);

            // Yavaş iş: ilk sayfa okunduktan sonra başlayanlar ilk geçişte yoktur, yeniden taramada sonlandırılır.
            string job = "job-" + Guid.NewGuid().ToString("N");
            await service.StartBatchOperationAsync(new StartBatchOperationRequest
            {
                Namespace = Ns, JobId = job, Reason = "rescan", VisibilityQuery = query, MaxOperationsPerSecond = 1,
                TerminationOperation = new BatchOperationTermination { Identity = "tester" },
            }, cancellationToken: Ct);
            // İlerleme sayfa sonunda yazılır: ilk hedefin kapanması ilk sayfanın okunduğunu gösterir.
            await Eventually(async () => (await service.DescribeWorkflowExecutionAsync(new DescribeWorkflowExecutionRequest
            {
                Namespace = Ns, Execution = new WorkflowExecution { WorkflowId = $"{prefix}-0" },
            }, cancellationToken: Ct)).WorkflowExecutionInfo.Status, s => s != WorkflowExecutionStatus.Running);
            for (int i = 3; i < 5; i++)
            {
                await service.StartWorkflowExecutionAsync(new StartWorkflowExecutionRequest
                {
                    Namespace = Ns, WorkflowId = $"{prefix}-{i}", WorkflowType = new WorkflowType { Name = type },
                    TaskQueue = new TaskQueue { Name = "q-" + prefix }, RequestId = Guid.NewGuid().ToString(),
                }, cancellationToken: Ct);
            }

            var done = await CompletedAsync(service, job);
            Assert.Equal((BatchOperationState.Completed, 5L, 0L), (done.State, done.CompleteOperationCount, done.FailureOperationCount));
            await Eventually(async () => (await service.CountWorkflowExecutionsAsync(new CountWorkflowExecutionsRequest { Namespace = Ns, Query = running },
                cancellationToken: Ct)).Count, c => c == 0);
        });
        Assert.Equal("(A) AND ExecutionStatus IN ('Running', 'Paused')", Features.Batch.BatchRunner.RescanQueryOf("A", 1));
        Assert.Equal("A", Features.Batch.BatchRunner.RescanQueryOf("A", 0));
    }

    [Fact]
    public async Task Query_jobs_cancel_and_delete_matching_workflows()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = server.OpenChannel();
        var service = new WorkflowServiceClient(channel);
        string prefix = "bq" + Guid.NewGuid().ToString("N");
        await Within(async () =>
        {
            string type = await StartWorkflowsAsync(service, prefix, 5);
            string query = $"WorkflowType = '{type}'";
            await Eventually(async () => (await service.CountWorkflowExecutionsAsync(new CountWorkflowExecutionsRequest { Namespace = Ns, Query = query },
                cancellationToken: Ct)).Count, c => c == 5);

            string cancel = "job-" + Guid.NewGuid().ToString("N");
            await service.StartBatchOperationAsync(new StartBatchOperationRequest
            {
                Namespace = Ns, JobId = cancel, Reason = "cancel all", VisibilityQuery = query,
                CancellationOperation = new BatchOperationCancellation { Identity = "tester" },
            }, cancellationToken: Ct);
            var canceled = await CompletedAsync(service, cancel);
            Assert.Equal((5, 0L), (canceled.CompleteOperationCount, canceled.FailureOperationCount));
            var history = await service.GetWorkflowExecutionHistoryAsync(new GetWorkflowExecutionHistoryRequest
            {
                Namespace = Ns, Execution = new WorkflowExecution { WorkflowId = $"{prefix}-0" },
            }, cancellationToken: Ct);
            var requested = Assert.Single(history.History.Events, e => e.EventType == EventType.WorkflowExecutionCancelRequested);
            Assert.Equal("cancel all", requested.WorkflowExecutionCancelRequestedEventAttributes.Cause);

            // Namespace başına bir iş: önceki işin kapanışı görünürlüğe yansıyınca silme başlar.
            string delete = "job-" + Guid.NewGuid().ToString("N");
            await Eventually(async () =>
            {
                try
                {
                    await service.StartBatchOperationAsync(new StartBatchOperationRequest
                    {
                        Namespace = Ns, JobId = delete, Reason = "delete all", VisibilityQuery = query,
                        DeletionOperation = new BatchOperationDeletion { Identity = "tester" },
                    }, cancellationToken: Ct);
                    return true;
                }
                catch (RpcException ex) when (ex.StatusCode == StatusCode.ResourceExhausted)
                {
                    return false;
                }
            }, ok => ok);
            var deleted = await CompletedAsync(service, delete);
            Assert.Equal(5, deleted.CompleteOperationCount);
            await Eventually(async () => (await service.CountWorkflowExecutionsAsync(new CountWorkflowExecutionsRequest { Namespace = Ns, Query = query },
                cancellationToken: Ct)).Count, c => c == 0);
        });
    }

    [Fact]
    public async Task Stopped_job_stops_applying_the_operation()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = server.OpenChannel();
        var service = new WorkflowServiceClient(channel);
        string prefix = "bs-" + Guid.NewGuid().ToString("N");
        await Within(async () =>
        {
            await StartWorkflowsAsync(service, prefix, 10);
            string job = "job-" + Guid.NewGuid().ToString("N");
            var start = Terminate(job, [.. Enumerable.Range(0, 10).Select(i => $"{prefix}-{i}")]);
            start.MaxOperationsPerSecond = 2;
            await service.StartBatchOperationAsync(start, cancellationToken: Ct);
            await Task.Delay(1200, Ct);
            await service.StopBatchOperationAsync(new StopBatchOperationRequest { Namespace = Ns, JobId = job, Reason = "enough" }, cancellationToken: Ct);
            await Task.Delay(3000, Ct); // durdurmadan sonra en çok ~1 sn daha işlem yapılabilir

            int terminated = 0;
            for (int i = 0; i < 10; i++)
            {
                var described = await service.DescribeWorkflowExecutionAsync(new DescribeWorkflowExecutionRequest
                {
                    Namespace = Ns, Execution = new WorkflowExecution { WorkflowId = $"{prefix}-{i}" },
                }, cancellationToken: Ct);
                terminated += described.WorkflowExecutionInfo.Status == WorkflowExecutionStatus.Terminated ? 1 : 0;
            }
            Assert.InRange(terminated, 1, 6);
            var job2 = await service.DescribeBatchOperationAsync(new DescribeBatchOperationRequest { Namespace = Ns, JobId = job }, cancellationToken: Ct);
            Assert.Equal(BatchOperationState.Failed, job2.State);
        });
    }

    [Fact]
    public async Task Job_resumes_on_restart_and_repeated_cancels_are_deduplicated()
    {
        string db = TestServer.NewDatabasePath();
        int port = TestServer.FreePort();
        string prefix = "br-" + Guid.NewGuid().ToString("N");
        string job = "job-" + Guid.NewGuid().ToString("N");
        await using (var first = await TestServer.StartAsync(db, port, deleteOnDispose: false))
        {
            using var channel = first.OpenChannel();
            var service = new WorkflowServiceClient(channel);
            await Within(async () =>
            {
                await StartWorkflowsAsync(service, prefix, 6);
                var start = new StartBatchOperationRequest
                {
                    Namespace = Ns, JobId = job, Reason = "cancel", MaxOperationsPerSecond = 2,
                    CancellationOperation = new BatchOperationCancellation { Identity = "tester" },
                };
                start.TargetExecutions.Add(Enumerable.Range(0, 6).Select(i => new Execution { Type = ExecutionType.Workflow, BusinessId = $"{prefix}-{i}" }));
                await service.StartBatchOperationAsync(start, cancellationToken: Ct);
                await Task.Delay(1500, Ct); // birkaç hedef işlendi, checkpoint henüz yok (tek sayfa)
            });
        }
        await using (var second = await TestServer.StartAsync(db, port, deleteOnDispose: true))
        {
            using var channel = second.OpenChannel();
            var service = new WorkflowServiceClient(channel);
            await Within(async () =>
            {
                // Uyanma alarmı (kira süresi) yürütücüyü yeni süreçte başlatır; sayfa baştan işlenir.
                var done = await CompletedAsync(service, job);
                Assert.Equal((6L, 0L), (done.CompleteOperationCount, done.FailureOperationCount));
                for (int i = 0; i < 6; i++)
                {
                    var history = await service.GetWorkflowExecutionHistoryAsync(new GetWorkflowExecutionHistoryRequest
                    {
                        Namespace = Ns, Execution = new WorkflowExecution { WorkflowId = $"{prefix}-{i}" },
                    }, cancellationToken: Ct);
                    Assert.Single(history.History.Events, e => e.EventType == EventType.WorkflowExecutionCancelRequested);
                }
            });
        }
    }

    [Fact]
    public void Request_ids_are_deterministic_version_5_uuids()
    {
        var target = new Execution { Type = ExecutionType.Workflow, BusinessId = "wf", RunId = "r" };
        string a = Features.Batch.BatchRunner.RequestIdOf("job", target);
        Assert.Equal(a, Features.Batch.BatchRunner.RequestIdOf("job", target));
        Assert.NotEqual(a, Features.Batch.BatchRunner.RequestIdOf("job2", target));
        Assert.Equal('5', a[14]); // sürüm
        Assert.Contains(a[19], "89ab");
    }

    private static async Task<string> StartWorkflowsAsync(WorkflowServiceClient service, string prefix, int count)
    {
        string type = "BatchTarget" + prefix.Replace("-", "", StringComparison.Ordinal);
        for (int i = 0; i < count; i++)
        {
            await service.StartWorkflowExecutionAsync(new StartWorkflowExecutionRequest
            {
                Namespace = Ns,
                WorkflowId = $"{prefix}-{i}",
                WorkflowType = new WorkflowType { Name = type },
                TaskQueue = new TaskQueue { Name = "q-" + prefix },
                RequestId = Guid.NewGuid().ToString(),
            }, cancellationToken: Ct);
        }
        return type;
    }

    private static Task<DescribeBatchOperationResponse> CompletedAsync(WorkflowServiceClient service, string job) =>
        Eventually(async () => await service.DescribeBatchOperationAsync(new DescribeBatchOperationRequest { Namespace = Ns, JobId = job }, cancellationToken: Ct),
            d => d.State != BatchOperationState.Running);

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
