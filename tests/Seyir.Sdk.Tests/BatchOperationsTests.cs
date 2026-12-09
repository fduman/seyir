extern alias protocol;
using Grpc.Core;
using protocol::Temporalio.Api.Batch.V1;
using protocol::Temporalio.Api.Common.V1;
using protocol::Temporalio.Api.Enums.V1;
using protocol::Temporalio.Api.WorkflowService.V1;
using Temporalio.Client;
using Temporalio.Worker;
using ActivityOptions = protocol::Temporalio.Api.Activity.V1.ActivityOptions;
using Duration = Google.Protobuf.WellKnownTypes.Duration;
using Empty = Google.Protobuf.WellKnownTypes.Empty;
using FieldMask = Google.Protobuf.WellKnownTypes.FieldMask;
using TaskQueue = protocol::Temporalio.Api.TaskQueue.V1.TaskQueue;
using WorkflowExecution = protocol::Temporalio.Api.Common.V1.WorkflowExecution;
using WorkflowServiceClient = protocol::Temporalio.Api.WorkflowService.V1.WorkflowService.WorkflowServiceClient;

#pragma warning disable CS0612 // Temporal'ın döndürdüğü eski batch işlem türü değerleri

namespace Seyir.Sdk.Tests;

/// <summary>Batch B3 işlemleri: signal, reset, workflow activity işlemleri ve standalone activity işlemleri.</summary>
public sealed class BatchOperationsTests
{
    private const string Ns = "default";

    [Fact]
    public async Task Operation_specific_options_are_validated()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = server.OpenChannel();
        var service = new WorkflowServiceClient(channel);
        await Within(async () =>
        {
            async Task Expect(StatusCode code, Action<StartBatchOperationRequest> operation)
            {
                var request = new StartBatchOperationRequest { Namespace = Ns, JobId = "job-" + Guid.NewGuid().ToString("N"), Reason = "r" };
                request.TargetExecutions.Add(new Execution { BusinessId = "wf" });
                operation(request);
                var ex = await Assert.ThrowsAsync<RpcException>(async () => await service.StartBatchOperationAsync(request, cancellationToken: Ct));
                Assert.Equal(code, ex.StatusCode);
            }

            await Expect(StatusCode.InvalidArgument, r => r.SignalOperation = new BatchOperationSignal());
            await Expect(StatusCode.InvalidArgument, r => r.ResetOperation = new BatchOperationReset());
            await Expect(StatusCode.Unimplemented, r => r.ResetOperation = new BatchOperationReset { Options = new ResetOptions { BuildId = "b1" } });
            await Expect(StatusCode.Unimplemented, r =>
            {
                r.ResetOperation = new BatchOperationReset { Options = new ResetOptions { LastWorkflowTask = new Empty() } };
                r.ResetOperation.PostResetOperations.Add(new protocol::Temporalio.Api.Workflow.V1.PostResetOperation());
            });
            await Expect(StatusCode.InvalidArgument, r => r.UnpauseActivitiesOperation = new BatchOperationUnpauseActivities());
            await Expect(StatusCode.InvalidArgument, r => r.ResetActivitiesOperation = new BatchOperationResetActivities());
            await Expect(StatusCode.InvalidArgument, r => r.UpdateActivityOptionsOperation = new BatchOperationUpdateActivityOptions());
            // Standalone activity işlemi workflow hedefiyle.
            await Expect(StatusCode.InvalidArgument, r =>
            {
                r.TargetExecutions[0].Type = ExecutionType.Workflow;
                r.TerminateActivitiesOperation = new BatchOperationTerminateActivities();
            });
        });
    }

    [Fact]
    public async Task Signal_job_signals_each_matching_workflow_once()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = server.OpenChannel();
        var service = new WorkflowServiceClient(channel);
        string type = "BatchSignal" + Guid.NewGuid().ToString("N");
        await Within(async () =>
        {
            for (int i = 0; i < 3; i++)
            {
                await service.StartWorkflowExecutionAsync(new StartWorkflowExecutionRequest
                {
                    Namespace = Ns, WorkflowId = $"{type}-{i}", WorkflowType = new WorkflowType { Name = type },
                    TaskQueue = new TaskQueue { Name = "q-" + type }, RequestId = Guid.NewGuid().ToString(),
                }, cancellationToken: Ct);
            }
            string query = $"WorkflowType = '{type}'";
            await Eventually(async () => (await service.CountWorkflowExecutionsAsync(new CountWorkflowExecutionsRequest { Namespace = Ns, Query = query },
                cancellationToken: Ct)).Count, c => c == 3);

            string job = "job-" + Guid.NewGuid().ToString("N");
            await service.StartBatchOperationAsync(new StartBatchOperationRequest
            {
                Namespace = Ns, JobId = job, Reason = "wake up", VisibilityQuery = query,
                SignalOperation = new BatchOperationSignal
                {
                    Signal = "go", Identity = "tester",
                    Input = new Payloads { Payloads_ = { new Payload { Data = Google.Protobuf.ByteString.CopyFromUtf8("\"x\"") } } },
                },
            }, cancellationToken: Ct);
            var done = await CompletedAsync(service, job);
            Assert.Equal((BatchOperationType.Signal, 3L, 0L), (done.OperationType, done.CompleteOperationCount, done.FailureOperationCount));
            for (int i = 0; i < 3; i++)
            {
                var history = await service.GetWorkflowExecutionHistoryAsync(new GetWorkflowExecutionHistoryRequest
                {
                    Namespace = Ns, Execution = new WorkflowExecution { WorkflowId = $"{type}-{i}" },
                }, cancellationToken: Ct);
                var signaled = Assert.Single(history.History.Events, e => e.EventType == EventType.WorkflowExecutionSignaled).WorkflowExecutionSignaledEventAttributes;
                Assert.Equal(("go", "tester", "\"x\""), (signaled.SignalName, signaled.Identity, signaled.Input.Payloads_[0].Data.ToStringUtf8()));
            }
        });
    }

    [Fact]
    public async Task Activity_jobs_and_reset_job_act_on_running_workflows()
    {
        await using var server = await TestServer.StartAsync();
        var client = await server.ConnectAsync();
        using var channel = server.OpenChannel();
        var service = new WorkflowServiceClient(channel);
        string queue = $"bops-{Guid.NewGuid():N}";
        using var worker = new TemporalWorker(client, new TemporalWorkerOptions(queue).AddWorkflow<UnservedActivityWorkflow>());
        await worker.ExecuteAsync(() => Within(async () =>
        {
            var ids = new[] { $"{queue}-a", $"{queue}-b" };
            var originals = new List<string>();
            foreach (string id in ids)
            {
                var handle = await client.StartWorkflowAsync((UnservedActivityWorkflow wf) => wf.RunAsync(), new WorkflowOptions(id, queue));
                originals.Add(handle.ResultRunId!);
            }
            foreach (string id in ids)
            {
                await Eventually(async () => (await service.DescribeWorkflowExecutionAsync(new DescribeWorkflowExecutionRequest
                {
                    Namespace = Ns, Execution = new WorkflowExecution { WorkflowId = id },
                }, cancellationToken: Ct)).PendingActivities.Count, c => c == 1);
            }

            // Bekleyen activity'lerin hepsini sıfırla, sonra türe göre seçeneklerini güncelle.
            var reset = Job(ids);
            reset.ResetActivitiesOperation = new BatchOperationResetActivities { MatchAll = true, Identity = "tester" };
            await StartWhenFreeAsync(service, reset);
            var resetDone = await CompletedAsync(service, reset.JobId);
            Assert.Equal((2L, 0L), (resetDone.CompleteOperationCount, resetDone.FailureOperationCount));

            var update = Job(ids);
            update.UpdateActivityOptionsOperation = new BatchOperationUpdateActivityOptions
            {
                Type = "Charge", Identity = "tester",
                ActivityOptions = new ActivityOptions { HeartbeatTimeout = Duration.FromTimeSpan(TimeSpan.FromSeconds(9)) },
                UpdateMask = new FieldMask { Paths = { "heartbeat_timeout" } },
            };
            await StartWhenFreeAsync(service, update);
            var updateDone = await CompletedAsync(service, update.JobId);
            Assert.Equal((2L, 0L), (updateDone.CompleteOperationCount, updateDone.FailureOperationCount));
            var pending = (await service.DescribeWorkflowExecutionAsync(new DescribeWorkflowExecutionRequest
            {
                Namespace = Ns, Execution = new WorkflowExecution { WorkflowId = ids[0] },
            }, cancellationToken: Ct)).PendingActivities.Single();
            Assert.Equal(TimeSpan.FromSeconds(9), pending.ActivityOptions.HeartbeatTimeout.ToTimeSpan());

            // Paused activity yokken türe göre unpause: eşleşen bekleyen activity var, unpause etkisiz ve başarılı.
            var unpause = Job(ids);
            unpause.UnpauseActivitiesOperation = new BatchOperationUnpauseActivities { Type = "Charge" };
            await StartWhenFreeAsync(service, unpause);
            var unpauseDone = await CompletedAsync(service, unpause.JobId);
            Assert.Equal((2L, 0L), (unpauseDone.CompleteOperationCount, unpauseDone.FailureOperationCount));

            // Son workflow task'a reset: her workflow yeni bir run'la sürer, eski run reset nedeniyle sonlanır.
            var resetWorkflows = Job(ids);
            resetWorkflows.ResetOperation = new BatchOperationReset { Identity = "tester", Options = new ResetOptions { LastWorkflowTask = new Empty() } };
            await StartWhenFreeAsync(service, resetWorkflows);
            var resetWorkflowsDone = await CompletedAsync(service, resetWorkflows.JobId);
            Assert.Equal((BatchOperationType.Reset, 2L, 0L),
                (resetWorkflowsDone.OperationType, resetWorkflowsDone.CompleteOperationCount, resetWorkflowsDone.FailureOperationCount));
            for (int i = 0; i < ids.Length; i++)
            {
                var current = await service.DescribeWorkflowExecutionAsync(new DescribeWorkflowExecutionRequest
                {
                    Namespace = Ns, Execution = new WorkflowExecution { WorkflowId = ids[i] },
                }, cancellationToken: Ct);
                Assert.NotEqual(originals[i], current.WorkflowExecutionInfo.Execution.RunId);
                var old = await service.DescribeWorkflowExecutionAsync(new DescribeWorkflowExecutionRequest
                {
                    Namespace = Ns, Execution = new WorkflowExecution { WorkflowId = ids[i], RunId = originals[i] },
                }, cancellationToken: Ct);
                Assert.Equal(WorkflowExecutionStatus.Terminated, old.WorkflowExecutionInfo.Status);
            }
        }), Ct);
    }

    [Fact]
    public async Task Standalone_activity_jobs_cancel_terminate_and_delete()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = server.OpenChannel();
        var service = new WorkflowServiceClient(channel);
        string type = "BatchActivity" + Guid.NewGuid().ToString("N");
        await Within(async () =>
        {
            for (int i = 0; i < 3; i++)
            {
                await service.StartActivityExecutionAsync(new StartActivityExecutionRequest
                {
                    Namespace = Ns, ActivityId = $"{type}-{i}", ActivityType = new ActivityType { Name = type },
                    TaskQueue = new TaskQueue { Name = "q-" + type }, StartToCloseTimeout = Duration.FromTimeSpan(TimeSpan.FromMinutes(1)),
                    RequestId = Guid.NewGuid().ToString(),
                }, cancellationToken: Ct);
            }
            // Sorguyla iptal isteği (activity sorgusu: ActivityType), sonra listeyle sonlandırma ve silme.
            string query = $"ActivityType = '{type}'";
            await Eventually(async () => (await service.CountActivityExecutionsAsync(new CountActivityExecutionsRequest { Namespace = Ns, Query = query },
                cancellationToken: Ct)).Count, c => c == 3);
            var cancel = new StartBatchOperationRequest
            {
                Namespace = Ns, JobId = "job-" + Guid.NewGuid().ToString("N"), Reason = "cancel", VisibilityQuery = query,
                CancelActivitiesOperation = new BatchOperationCancelActivities { Identity = "tester" },
            };
            await StartWhenFreeAsync(service, cancel);
            var canceled = await CompletedAsync(service, cancel.JobId);
            Assert.Equal((3L, 0L), (canceled.CompleteOperationCount, canceled.FailureOperationCount));

            var terminate = new StartBatchOperationRequest { Namespace = Ns, JobId = "job-" + Guid.NewGuid().ToString("N"), Reason = "stop" };
            terminate.TargetExecutions.Add(Enumerable.Range(0, 3).Select(i => new Execution { Type = ExecutionType.Activity, BusinessId = $"{type}-{i}" }));
            terminate.TerminateActivitiesOperation = new BatchOperationTerminateActivities { Identity = "tester" };
            await StartWhenFreeAsync(service, terminate);
            // Başlamamış activity iptal isteğiyle hemen kapandı: sonlandırma her hedefte "already completed" (hatalı sayılır).
            var described = await service.DescribeActivityExecutionAsync(new DescribeActivityExecutionRequest { Namespace = Ns, ActivityId = $"{type}-0" },
                cancellationToken: Ct);
            Assert.Equal(ActivityExecutionStatus.Canceled, described.Info.Status);
            var terminated = await CompletedAsync(service, terminate.JobId);
            Assert.Equal((0L, 3L), (terminated.CompleteOperationCount, terminated.FailureOperationCount));

            var delete = terminate.Clone();
            delete.JobId = "job-" + Guid.NewGuid().ToString("N");
            delete.DeleteActivitiesOperation = new BatchOperationDeleteActivities();
            await StartWhenFreeAsync(service, delete);
            var deleted = await CompletedAsync(service, delete.JobId);
            Assert.Equal(3, deleted.CompleteOperationCount);
        });
    }

    private static StartBatchOperationRequest Job(IEnumerable<string> workflowIds)
    {
        var request = new StartBatchOperationRequest { Namespace = Ns, JobId = "job-" + Guid.NewGuid().ToString("N"), Reason = "batch" };
        request.TargetExecutions.Add(workflowIds.Select(id => new Execution { Type = ExecutionType.Workflow, BusinessId = id }));
        return request;
    }

    /// <summary>Namespace başına bir iş: önceki işin kapanışı görünürlüğe yansıyana kadar yeniden dener.</summary>
    private static Task<bool> StartWhenFreeAsync(WorkflowServiceClient service, StartBatchOperationRequest request) =>
        Eventually(async () =>
        {
            try
            {
                await service.StartBatchOperationAsync(request, cancellationToken: Ct);
                return true;
            }
            catch (RpcException ex) when (ex.StatusCode == StatusCode.ResourceExhausted)
            {
                return false;
            }
        }, ok => ok);

    private static Task<DescribeBatchOperationResponse> CompletedAsync(WorkflowServiceClient service, string job) =>
        Eventually(async () => await service.DescribeBatchOperationAsync(new DescribeBatchOperationRequest { Namespace = Ns, JobId = job }, cancellationToken: Ct),
            d => d.State != BatchOperationState.Running);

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
