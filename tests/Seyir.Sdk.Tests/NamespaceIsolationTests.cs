extern alias protocol;
using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using Google.Protobuf;
using Grpc.Core;
using Microsoft.Extensions.DependencyInjection;
using protocol::Temporalio.Api.Command.V1;
using protocol::Temporalio.Api.Common.V1;
using protocol::Temporalio.Api.Enums.V1;
using protocol::Temporalio.Api.ErrorDetails.V1;
using protocol::Temporalio.Api.WorkflowService.V1;
using Seyir.Observability;
using TaskQueue = protocol::Temporalio.Api.TaskQueue.V1.TaskQueue;
using WorkflowServiceClient = protocol::Temporalio.Api.WorkflowService.V1.WorkflowService.WorkflowServiceClient;

namespace Seyir.Sdk.Tests;

/// <summary>
/// İki namespace aynı task queue adını ve aynı workflow id'yi kullanır: işler, görünürlük ve görev jetonları
/// namespace'ler arasında karışmaz. Başka namespace'in jetonu, istekte başka bir namespace adıyla kullanılırsa sayılır;
/// Seyir:Namespaces:EnforceTokenNamespace açıksa reddedilir (Temporal: frontend.enableTokenNamespaceEnforcement).
/// </summary>
public sealed class NamespaceIsolationTests
{
    private const string Queue = "shared-queue";
    private const string WorkflowId = "same-id";
    private const string MismatchMessage = "Operation requested with a token from a different namespace.";

    [Fact]
    public async Task Two_namespaces_with_the_same_queue_and_id_stay_isolated_and_a_foreign_token_is_rejected()
    {
        await using var server = await TestServer.StartAsync(TestServer.NewDatabasePath(), TestServer.FreePort(), deleteOnDispose: true,
            "--Seyir:Namespaces:EnforceTokenNamespace=true");
        using var mismatches = new MismatchRecorder(server.Services.GetRequiredService<SeyirMetrics>().Meter);
        using var channel = server.OpenChannel();
        var api = new WorkflowServiceClient(channel);
        string a = $"iso-a-{Guid.NewGuid():N}", b = $"iso-b-{Guid.NewGuid():N}";
        await Within(async () =>
        {
            await RegisterAsync(api, a);
            await RegisterAsync(api, b);
            string runA = await StartAsync(api, a);
            string runB = await StartAsync(api, b);
            Assert.NotEqual(runA, runB);

            // Her namespace'in poller'ı yalnızca kendi run'ının işini alır.
            var taskA = await PollAsync(api, a);
            var taskB = await PollAsync(api, b);
            Assert.Equal(runA, taskA.WorkflowExecution.RunId);
            Assert.Equal(runB, taskB.WorkflowExecution.RunId);

            // B'nin jetonu A adıyla: reddedilir, sayılır, iki run da dokunulmadan kalır.
            var foreign = await Assert.ThrowsAsync<RpcException>(() => CompleteAsync(api, a, taskB.TaskToken));
            Assert.Equal((StatusCode.InvalidArgument, MismatchMessage), (foreign.StatusCode, foreign.Status.Detail));
            Assert.Contains(mismatches.Values, m => m is ("RespondWorkflowTaskCompleted", true));
            Assert.Equal((runA, WorkflowExecutionStatus.Running), await DescribeAsync(api, a));
            Assert.Equal((runB, WorkflowExecutionStatus.Running), await DescribeAsync(api, b));

            // Boş namespace: jetonunki kullanılır (Temporal gibi). Kendi adıyla da geçer.
            await CompleteAsync(api, "", taskB.TaskToken);
            await CompleteAsync(api, a, taskA.TaskToken);
            Assert.Equal((runA, WorkflowExecutionStatus.Completed), await DescribeAsync(api, a));
            Assert.Equal((runB, WorkflowExecutionStatus.Completed), await DescribeAsync(api, b));
            Assert.Single(mismatches.Values);

            // Listeleme yalnız kendi namespace'inin run'ını gösterir.
            Assert.Equal([runA], await ListAsync(api, a));
            Assert.Equal([runB], await ListAsync(api, b));
        });
    }

    [Fact]
    public async Task Without_enforcement_a_foreign_token_is_only_counted()
    {
        await using var server = await TestServer.StartAsync();
        using var mismatches = new MismatchRecorder(server.Services.GetRequiredService<SeyirMetrics>().Meter);
        using var channel = server.OpenChannel();
        var api = new WorkflowServiceClient(channel);
        string a = $"iso-a-{Guid.NewGuid():N}", b = $"iso-b-{Guid.NewGuid():N}";
        await Within(async () =>
        {
            await RegisterAsync(api, a);
            await RegisterAsync(api, b);
            string runB = await StartAsync(api, b);
            var taskB = await PollAsync(api, b);

            // Varsayılan (geçiş dönemi): istek geçer, jetonun namespace'indeki run tamamlanır, uyuşmazlık sayılır.
            await CompleteAsync(api, a, taskB.TaskToken);
            Assert.Equal((runB, WorkflowExecutionStatus.Completed), await DescribeAsync(api, b));
            Assert.Equal([("RespondWorkflowTaskCompleted", false)], mismatches.Values);
            // A'da aynı id'li run yok.
            var missing = await Assert.ThrowsAsync<RpcException>(() => DescribeAsync(api, a));
            Assert.Equal(StatusCode.NotFound, missing.StatusCode);
        });
    }

    [Fact]
    public async Task Update_with_start_operations_must_use_the_request_namespace()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = server.OpenChannel();
        var api = new WorkflowServiceClient(channel);
        await Within(async () =>
        {
            foreach (bool inStart in new[] { true, false })
            {
                var start = new StartWorkflowExecutionRequest
                {
                    Namespace = inStart ? "other" : "", WorkflowId = "multi-ns", WorkflowType = new WorkflowType { Name = "Iso" },
                    TaskQueue = new TaskQueue { Name = Queue }, Identity = "test",
                };
                var update = new UpdateWorkflowExecutionRequest
                {
                    Namespace = inStart ? "" : "other", WorkflowExecution = new WorkflowExecution { WorkflowId = "multi-ns" },
                    Request = new protocol::Temporalio.Api.Update.V1.Request
                    {
                        Meta = new protocol::Temporalio.Api.Update.V1.Meta { UpdateId = "u-1" },
                        Input = new protocol::Temporalio.Api.Update.V1.Input { Name = "up" },
                    },
                    WaitPolicy = new protocol::Temporalio.Api.Update.V1.WaitPolicy { LifecycleStage = UpdateWorkflowExecutionLifecycleStage.Accepted },
                };
                var error = await Assert.ThrowsAsync<RpcException>(() => api.ExecuteMultiOperationAsync(new ExecuteMultiOperationRequest
                {
                    Namespace = "default",
                    Operations = { new ExecuteMultiOperationRequest.Types.Operation { StartWorkflow = start },
                        new ExecuteMultiOperationRequest.Types.Operation { UpdateWorkflow = update } },
                }, cancellationToken: Ct).ResponseAsync);
                Assert.Equal(StatusCode.InvalidArgument, error.StatusCode);
                var details = protocol::Seyir.Protocol.Rpc.Status.Parser.ParseFrom(error.Trailers.GetValueBytes("grpc-status-details-bin"));
                var failure = details.Details[0].Unpack<MultiOperationExecutionFailure>();
                var status = failure.Statuses[inStart ? 0 : 1];
                Assert.Equal(((int)StatusCode.InvalidArgument, "Operation namespace did not match request's namespace."), (status.Code, status.Message));
            }
        });
    }

    private static Task<RegisterNamespaceResponse> RegisterAsync(WorkflowServiceClient api, string ns) => api.RegisterNamespaceAsync(new RegisterNamespaceRequest
    {
        Namespace = ns, WorkflowExecutionRetentionPeriod = Google.Protobuf.WellKnownTypes.Duration.FromTimeSpan(TimeSpan.FromDays(1)),
    }, cancellationToken: Ct).ResponseAsync;

    private static async Task<string> StartAsync(WorkflowServiceClient api, string ns) => (await api.StartWorkflowExecutionAsync(new StartWorkflowExecutionRequest
    {
        Namespace = ns, WorkflowId = WorkflowId, WorkflowType = new WorkflowType { Name = "Iso" }, TaskQueue = new TaskQueue { Name = Queue },
        RequestId = Guid.NewGuid().ToString(), Identity = "test",
    }, cancellationToken: Ct)).RunId;

    private static async Task<PollWorkflowTaskQueueResponse> PollAsync(WorkflowServiceClient api, string ns)
    {
        var task = await api.PollWorkflowTaskQueueAsync(new PollWorkflowTaskQueueRequest
        {
            Namespace = ns, TaskQueue = new TaskQueue { Name = Queue }, Identity = $"worker-{ns}",
        }, cancellationToken: Ct);
        Assert.False(task.TaskToken.IsEmpty);
        return task;
    }

    private static Task<RespondWorkflowTaskCompletedResponse> CompleteAsync(WorkflowServiceClient api, string ns, ByteString token) => api.RespondWorkflowTaskCompletedAsync(
        new RespondWorkflowTaskCompletedRequest
        {
            Namespace = ns, TaskToken = token, Identity = "test",
            Commands =
            {
                new Command
                {
                    CommandType = CommandType.CompleteWorkflowExecution,
                    CompleteWorkflowExecutionCommandAttributes = new CompleteWorkflowExecutionCommandAttributes(),
                },
            },
        }, cancellationToken: Ct).ResponseAsync;

    private static async Task<(string RunId, WorkflowExecutionStatus Status)> DescribeAsync(WorkflowServiceClient api, string ns)
    {
        var info = (await api.DescribeWorkflowExecutionAsync(new DescribeWorkflowExecutionRequest
        {
            Namespace = ns, Execution = new WorkflowExecution { WorkflowId = WorkflowId },
        }, cancellationToken: Ct)).WorkflowExecutionInfo;
        return (info.Execution.RunId, info.Status);
    }

    /// <summary>Görünürlük eşzamansız yazılır: kapanmış run listede görünene kadar bekler.</summary>
    private static async Task<string[]> ListAsync(WorkflowServiceClient api, string ns)
    {
        while (true)
        {
            var listed = await api.ListWorkflowExecutionsAsync(new ListWorkflowExecutionsRequest { Namespace = ns }, cancellationToken: Ct);
            if (listed.Executions.Count > 0 && listed.Executions.All(e => e.Status == WorkflowExecutionStatus.Completed))
            {
                return [.. listed.Executions.Select(e => e.Execution.RunId)];
            }
            await Task.Delay(50, Ct);
        }
    }

    /// <summary>seyir_token_namespace_mismatch ölçümleri (operation, enforced), yalnızca testin kendi meter'ından.</summary>
    private sealed class MismatchRecorder : IDisposable
    {
        private readonly MeterListener _listener = new();
        private readonly ConcurrentQueue<(string Operation, bool Enforced)> _values = new();

        public MismatchRecorder(Meter meter)
        {
            _listener.InstrumentPublished = (instrument, l) =>
            {
                if (ReferenceEquals(instrument.Meter, meter) && instrument.Name == "seyir_token_namespace_mismatch")
                {
                    l.EnableMeasurementEvents(instrument);
                }
            };
            _listener.SetMeasurementEventCallback<long>((_, _, tags, _) =>
            {
                string operation = "";
                bool enforced = false;
                foreach (var tag in tags)
                {
                    if (tag.Key == "operation")
                    {
                        operation = (string)tag.Value!;
                    }
                    else if (tag.Key == "enforced")
                    {
                        enforced = (bool)tag.Value!;
                    }
                }
                _values.Enqueue((operation, enforced));
            });
            _listener.Start();
        }

        public (string Operation, bool Enforced)[] Values => [.. _values];

        public void Dispose() => _listener.Dispose();
    }
}
