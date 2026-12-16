extern alias protocol;
using Google.Protobuf;
using protocol::Temporalio.Api.Common.V1;
using protocol::Temporalio.Api.Enums.V1;
using protocol::Temporalio.Api.ErrorDetails.V1;
using protocol::Temporalio.Api.WorkflowService.V1;
using Temporalio.Client;
using Temporalio.Worker;
using Temporalio.Workflows;
using TaskQueue = protocol::Temporalio.Api.TaskQueue.V1.TaskQueue;
using WorkflowServiceClient = protocol::Temporalio.Api.WorkflowService.V1.WorkflowService.WorkflowServiceClient;
using WorkflowType = protocol::Temporalio.Api.Common.V1.WorkflowType;
using WorkflowExecution = protocol::Temporalio.Api.Common.V1.WorkflowExecution;
using UserMetadata = protocol::Temporalio.Api.Sdk.V1.UserMetadata;

namespace Seyir.Sdk.Tests;

/// <summary>
/// Python SDK paketinin yakaladığı tel ayrıntıları: başlatma yanıtında ilk run kimliği, UUIDv7 run kimlikleri, başlatmadaki
/// özet/ayrıntı ve öncelik, child'ın kök çalıştırması, yeni olay bekleyerek history okuma.
/// </summary>
public sealed class StartMetadataTests
{
    private static Payload Json(string text) => new()
    {
        Metadata = { ["encoding"] = ByteString.CopyFromUtf8("json/plain") },
        Data = ByteString.CopyFromUtf8($"\"{text}\""),
    };

    private static StartWorkflowExecutionRequest Start(string id) => new()
    {
        Namespace = "default",
        WorkflowId = id,
        WorkflowType = new WorkflowType { Name = "NoWorker" },
        TaskQueue = new TaskQueue { Name = "start-metadata" },
        RequestId = Guid.NewGuid().ToString(),
    };

    [Fact]
    public async Task Start_reports_the_first_run_and_keeps_summary_details_and_priority()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = server.OpenChannel();
        var workflows = new WorkflowServiceClient(channel);
        await Within(async () =>
        {
            string id = $"metadata-{Guid.NewGuid():N}";
            var request = Start(id);
            request.UserMetadata = new UserMetadata { Summary = Json("özet"), Details = Json("ayrıntı") };
            request.Priority = new Priority { PriorityKey = 3, FairnessKey = "kiracı", FairnessWeight = 1.5f };
            var started = await workflows.StartWorkflowExecutionAsync(request, cancellationToken: Ct);
            Assert.Equal(started.RunId, started.FirstExecutionRunId);
            Assert.Equal(7, Guid.Parse(started.RunId).Version); // Temporal gibi zamana göre sıralı

            var history = await workflows.GetWorkflowExecutionHistoryAsync(new GetWorkflowExecutionHistoryRequest
            {
                Namespace = "default", Execution = new WorkflowExecution { WorkflowId = id },
            }, cancellationToken: Ct);
            var first = history.History.Events[0];
            Assert.Equal(request.UserMetadata, first.UserMetadata);
            Assert.Equal(request.Priority, first.WorkflowExecutionStartedEventAttributes.Priority);
            Assert.Null(first.WorkflowExecutionStartedEventAttributes.RootWorkflowExecution); // kökü kendisi

            var described = await workflows.DescribeWorkflowExecutionAsync(new DescribeWorkflowExecutionRequest
            {
                Namespace = "default", Execution = new WorkflowExecution { WorkflowId = id },
            }, cancellationToken: Ct);
            Assert.Equal(request.UserMetadata, described.ExecutionConfig.UserMetadata);
            Assert.Equal(request.Priority, described.WorkflowExecutionInfo.Priority);

            // Çakışma hatası da zincirin ilk run'ını taşır.
            var again = await Assert.ThrowsAsync<Grpc.Core.RpcException>(async () =>
                await workflows.StartWorkflowExecutionAsync(Start(id), cancellationToken: Ct));
            var status = Protocol.Rpc.Status.Parser.ParseFrom(again.Trailers.GetValueBytes("grpc-status-details-bin"));
            var failure = status.Details[0].Unpack<WorkflowExecutionAlreadyStartedFailure>();
            Assert.Equal(started.RunId, failure.FirstExecutionRunId);
            await workflows.TerminateWorkflowExecutionAsync(new TerminateWorkflowExecutionRequest
            {
                Namespace = "default", WorkflowExecution = new WorkflowExecution { WorkflowId = id },
            }, cancellationToken: Ct);
        });
    }

    [Fact]
    public async Task Invalid_priority_is_rejected_with_temporal_messages()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = server.OpenChannel();
        var workflows = new WorkflowServiceClient(channel);
        await Within(async () =>
        {
            var request = Start($"bad-priority-{Guid.NewGuid():N}");
            request.Priority = new Priority { PriorityKey = -1 };
            var error = await Assert.ThrowsAsync<Grpc.Core.RpcException>(async () =>
                await workflows.StartWorkflowExecutionAsync(request, cancellationToken: Ct));
            Assert.Equal((Grpc.Core.StatusCode.InvalidArgument, "priority key can't be negative"), (error.StatusCode, error.Status.Detail));
            request.Priority = new Priority { FairnessKey = new string('k', 65) };
            error = await Assert.ThrowsAsync<Grpc.Core.RpcException>(async () =>
                await workflows.StartWorkflowExecutionAsync(request, cancellationToken: Ct));
            Assert.Equal("fairness key length exceeds limit", error.Status.Detail);
        });
    }

    [Fact]
    public async Task On_conflict_options_attach_the_request_and_links_to_the_running_workflow()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = server.OpenChannel();
        var workflows = new WorkflowServiceClient(channel);
        await Within(async () =>
        {
            string id = $"on-conflict-{Guid.NewGuid():N}";
            static Link LinkTo(string workflowId) => new()
            {
                WorkflowEvent = new Link.Types.WorkflowEvent { Namespace = "default", WorkflowId = workflowId, RunId = Guid.NewGuid().ToString() },
            };
            var request = Start(id);
            request.Links.Add(LinkTo("caller-1"));
            var started = await workflows.StartWorkflowExecutionAsync(request, cancellationToken: Ct);
            Assert.Equal((1L, EventType.WorkflowExecutionStarted),
                (started.Link.WorkflowEvent.EventRef.EventId, started.Link.WorkflowEvent.EventRef.EventType));
            Assert.Equal(("default", id, started.RunId),
                (started.Link.WorkflowEvent.Namespace, started.Link.WorkflowEvent.WorkflowId, started.Link.WorkflowEvent.RunId));

            var second = Start(id);
            second.Links.Add(LinkTo("caller-2"));
            second.WorkflowIdConflictPolicy = WorkflowIdConflictPolicy.UseExisting;
            second.OnConflictOptions = new protocol::Temporalio.Api.Workflow.V1.OnConflictOptions { AttachRequestId = true, AttachLinks = true };
            for (int i = 0; i < 2; i++) // ikincisi aynı isteğin tekrarı
            {
                var attached = await workflows.StartWorkflowExecutionAsync(second, cancellationToken: Ct);
                Assert.Equal((started.RunId, false), (attached.RunId, attached.Started));
                Assert.Equal((second.RequestId, EventType.WorkflowExecutionOptionsUpdated),
                    (attached.Link.WorkflowEvent.RequestIdRef.RequestId, attached.Link.WorkflowEvent.RequestIdRef.EventType));
            }

            var execution = new WorkflowExecution { WorkflowId = id };
            var history = await workflows.GetWorkflowExecutionHistoryAsync(new GetWorkflowExecutionHistoryRequest
            {
                Namespace = "default", Execution = execution,
            }, cancellationToken: Ct);
            Assert.Equal(request.Links, history.History.Events[0].Links);
            var updated = Assert.Single(history.History.Events, e => e.EventType == EventType.WorkflowExecutionOptionsUpdated);
            Assert.Equal(second.Links, updated.Links);
            var described = await workflows.DescribeWorkflowExecutionAsync(new DescribeWorkflowExecutionRequest
            {
                Namespace = "default", Execution = execution,
            }, cancellationToken: Ct);
            var infos = described.WorkflowExtendedInfo.RequestIdInfos;
            Assert.Equal((1L, updated.EventId), (infos[request.RequestId].EventId, infos[second.RequestId].EventId));

            var invalid = Start(id);
            invalid.Links.Add(new Link());
            var error = await Assert.ThrowsAsync<Grpc.Core.RpcException>(async () =>
                await workflows.StartWorkflowExecutionAsync(invalid, cancellationToken: Ct));
            Assert.Equal((Grpc.Core.StatusCode.InvalidArgument, "unsupported link variant"), (error.StatusCode, error.Status.Detail));
            invalid = Start(id);
            invalid.OnConflictOptions = new protocol::Temporalio.Api.Workflow.V1.OnConflictOptions { AttachCompletionCallbacks = true };
            error = await Assert.ThrowsAsync<Grpc.Core.RpcException>(async () =>
                await workflows.StartWorkflowExecutionAsync(invalid, cancellationToken: Ct));
            Assert.Equal(Grpc.Core.StatusCode.InvalidArgument, error.StatusCode);
            await workflows.TerminateWorkflowExecutionAsync(new TerminateWorkflowExecutionRequest
            {
                Namespace = "default", WorkflowExecution = execution,
            }, cancellationToken: Ct);
        });
    }

    [Fact]
    public async Task Completion_callbacks_are_validated_normalized_and_written_to_the_start_event()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = server.OpenChannel();
        var workflows = new WorkflowServiceClient(channel);
        await Within(async () =>
        {
            static Callback To(string url, int headerBytes = 10) =>
                new() { Nexus = new Callback.Types.Nexus { Url = url, Header = { ["X-Test"] = new string('a', headerBytes) } } };
            async Task RefusedAsync(string message, params Callback[] callbacks)
            {
                var request = Start($"callback-{Guid.NewGuid():N}");
                request.CompletionCallbacks.Add(callbacks);
                var error = await Assert.ThrowsAsync<Grpc.Core.RpcException>(async () => await workflows.StartWorkflowExecutionAsync(request, cancellationToken: Ct));
                Assert.Equal(Grpc.Core.StatusCode.InvalidArgument, error.StatusCode);
                Assert.Contains(message, error.Status.Detail, StringComparison.Ordinal);
            }
            await RefusedAsync("more than 32 callbacks", [.. Enumerable.Repeat(To("temporal://system"), 33)]);
            await RefusedAsync("does not match any configured callback address", To("https://example.com/cb"));
            await RefusedAsync("header size longer", To("temporal://system", 9_000));

            // Update'in geri çağrısı desteklenmez: sessizce atılmaz, reddedilir.
            var update = new UpdateWorkflowExecutionRequest
            {
                Namespace = "default", WorkflowExecution = new WorkflowExecution { WorkflowId = "x" },
                Request = new() { Meta = new() { UpdateId = "u" }, Input = new() { Name = "set" }, CompletionCallbacks = { To("temporal://system") } },
            };
            var unsupported = await Assert.ThrowsAsync<Grpc.Core.RpcException>(async () => await workflows.UpdateWorkflowExecutionAsync(update, cancellationToken: Ct));
            Assert.Equal(Grpc.Core.StatusCode.Unimplemented, unsupported.StatusCode);

            string id = $"callback-{Guid.NewGuid():N}";
            var link = new Link { WorkflowEvent = new Link.Types.WorkflowEvent { Namespace = "default", WorkflowId = "caller", RunId = Guid.NewGuid().ToString() } };
            var start = Start(id);
            var callback = To("temporal://system");
            callback.Links.Add(link);
            start.CompletionCallbacks.Add(callback);
            start.Links.Add(link); // SDK'lar linki ikisine de koyar
            await workflows.StartWorkflowExecutionAsync(start, cancellationToken: Ct);
            var first = (await workflows.GetWorkflowExecutionHistoryAsync(new GetWorkflowExecutionHistoryRequest
            {
                Namespace = "default", Execution = new WorkflowExecution { WorkflowId = id },
            }, cancellationToken: Ct)).History.Events[0];
            Assert.Empty(first.Links);
            var written = Assert.Single(first.WorkflowExecutionStartedEventAttributes.CompletionCallbacks);
            Assert.Equal(("x-test", link), (written.Nexus.Header.Keys.Single(), written.Links.Single()));
        });
    }

    [Fact]
    public async Task Nexus_serialization_context_is_validated_and_returned_by_describe_and_history()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = server.OpenChannel();
        var workflows = new WorkflowServiceClient(channel);
        await Within(async () =>
        {
            string id = $"context-{Guid.NewGuid():N}";
            var start = Start(id);
            start.PropagatedNexusSerializationContext = new() { Endpoint = new string('e', 1_001), Service = "Orders", Operation = "process" };
            var error = await Assert.ThrowsAsync<Grpc.Core.RpcException>(async () => await workflows.StartWorkflowExecutionAsync(start, cancellationToken: Ct));
            Assert.Equal(Grpc.Core.StatusCode.InvalidArgument, error.StatusCode);

            start.PropagatedNexusSerializationContext.Endpoint = "orders";
            await workflows.StartWorkflowExecutionAsync(start, cancellationToken: Ct);
            var execution = new WorkflowExecution { WorkflowId = id };
            var described = await workflows.DescribeWorkflowExecutionAsync(new() { Namespace = "default", Execution = execution }, cancellationToken: Ct);
            Assert.Equal(start.PropagatedNexusSerializationContext, described.WorkflowExtendedInfo.PropagatedNexusSerializationContext);
            var history = await workflows.GetWorkflowExecutionHistoryAsync(new() { Namespace = "default", Execution = execution }, cancellationToken: Ct);
            Assert.Equal(start.PropagatedNexusSerializationContext, history.PropagatedNexusSerializationContext);
        });
    }

    [Fact]
    public async Task Signal_with_start_keeps_summary_details_and_priority_of_the_new_run()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = server.OpenChannel();
        var workflows = new WorkflowServiceClient(channel);
        await Within(async () =>
        {
            string id = $"sws-metadata-{Guid.NewGuid():N}";
            var metadata = new UserMetadata { Summary = Json("özet"), Details = Json("ayrıntı") };
            var priority = new Priority { PriorityKey = 2, FairnessKey = "kiracı" };
            await workflows.SignalWithStartWorkflowExecutionAsync(new SignalWithStartWorkflowExecutionRequest
            {
                Namespace = "default", WorkflowId = id, WorkflowType = new WorkflowType { Name = "NoWorker" },
                TaskQueue = new TaskQueue { Name = "start-metadata" }, RequestId = Guid.NewGuid().ToString(), SignalName = "dürt",
                UserMetadata = metadata, Priority = priority,
            }, cancellationToken: Ct);

            var history = await workflows.GetWorkflowExecutionHistoryAsync(new GetWorkflowExecutionHistoryRequest
            {
                Namespace = "default", Execution = new WorkflowExecution { WorkflowId = id },
            }, cancellationToken: Ct);
            var first = history.History.Events[0];
            Assert.Equal((metadata, priority), (first.UserMetadata, first.WorkflowExecutionStartedEventAttributes.Priority));
            Assert.Equal(EventType.WorkflowExecutionSignaled, history.History.Events[1].EventType);
            var described = await workflows.DescribeWorkflowExecutionAsync(new DescribeWorkflowExecutionRequest
            {
                Namespace = "default", Execution = new WorkflowExecution { WorkflowId = id },
            }, cancellationToken: Ct);
            Assert.Equal((metadata, priority), (described.ExecutionConfig.UserMetadata, described.WorkflowExecutionInfo.Priority));
            await workflows.TerminateWorkflowExecutionAsync(new TerminateWorkflowExecutionRequest
            {
                Namespace = "default", WorkflowExecution = new WorkflowExecution { WorkflowId = id }, Reason = "bitti",
            }, cancellationToken: Ct);
        });
    }

    [Fact]
    public async Task Eager_start_returns_the_first_workflow_task_in_the_response()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = server.OpenChannel();
        var workflows = new WorkflowServiceClient(channel);
        await Within(async () =>
        {
            string id = $"eager-{Guid.NewGuid():N}";
            var request = Start(id);
            request.RequestEagerExecution = true;
            request.Identity = "eager-worker";
            var started = await workflows.StartWorkflowExecutionAsync(request, cancellationToken: Ct);
            var task = started.EagerWorkflowTask;
            Assert.NotNull(task);
            Assert.False(task.TaskToken.IsEmpty);
            Assert.Equal(started.RunId, task.WorkflowExecution.RunId);
            Assert.Equal([EventType.WorkflowExecutionStarted, EventType.WorkflowTaskScheduled, EventType.WorkflowTaskStarted],
                task.History.Events.Select(e => e.EventType));
            Assert.Equal("eager-worker", task.History.Events[2].WorkflowTaskStartedEventAttributes.Identity);
            Assert.True(task.History.Events[0].WorkflowExecutionStartedEventAttributes.EagerExecutionAccepted);

            // Yanıtı kaybolan isteğin tekrarı aynı task'ı yeniden alır (Temporal gibi); kuyruğa da dağıtılmadı.
            var retried = await workflows.StartWorkflowExecutionAsync(request, cancellationToken: Ct);
            Assert.Equal(started.RunId, retried.RunId);
            Assert.Equal(task.TaskToken, retried.EagerWorkflowTask.TaskToken);
            var queue = await workflows.DescribeTaskQueueAsync(new DescribeTaskQueueRequest
            {
                Namespace = "default", TaskQueue = new TaskQueue { Name = "start-metadata" }, ReportStats = true,
            }, cancellationToken: Ct);
            Assert.Equal(0, queue.Stats.ApproximateBacklogCount);

            // Başlatma gecikmesiyle eager yok (Temporal gibi).
            var delayed = Start($"{id}-delayed");
            delayed.RequestEagerExecution = true;
            delayed.WorkflowStartDelay = Google.Protobuf.WellKnownTypes.Duration.FromTimeSpan(TimeSpan.FromMinutes(1));
            Assert.Null((await workflows.StartWorkflowExecutionAsync(delayed, cancellationToken: Ct)).EagerWorkflowTask);
        });
    }

    [Fact]
    public async Task Waiting_history_reads_return_new_events_as_they_are_written()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = server.OpenChannel();
        var workflows = new WorkflowServiceClient(channel);
        await Within(async () =>
        {
            string id = $"wait-history-{Guid.NewGuid():N}";
            await workflows.StartWorkflowExecutionAsync(Start(id), cancellationToken: Ct);
            GetWorkflowExecutionHistoryRequest Read(ByteString token) => new()
            {
                Namespace = "default", Execution = new WorkflowExecution { WorkflowId = id }, WaitNewEvent = true, NextPageToken = token,
            };

            var first = await workflows.GetWorkflowExecutionHistoryAsync(Read(ByteString.Empty), cancellationToken: Ct);
            Assert.Equal(2, first.History.Events.Count);
            Assert.False(first.NextPageToken.IsEmpty); // run sürüyor: istemci bekleyerek sorar

            // Bekleyen okuma signal yazılınca döner.
            var waiting = workflows.GetWorkflowExecutionHistoryAsync(Read(first.NextPageToken), cancellationToken: Ct).ResponseAsync;
            await Task.Delay(200, Ct);
            Assert.False(waiting.IsCompleted);
            await workflows.SignalWorkflowExecutionAsync(new SignalWorkflowExecutionRequest
            {
                Namespace = "default", WorkflowExecution = new WorkflowExecution { WorkflowId = id }, SignalName = "s",
                RequestId = Guid.NewGuid().ToString(),
            }, cancellationToken: Ct);
            var signaled = await waiting;
            Assert.Equal(EventType.WorkflowExecutionSignaled, signaled.History.Events[0].EventType);
            Assert.False(signaled.NextPageToken.IsEmpty);

            await workflows.TerminateWorkflowExecutionAsync(new TerminateWorkflowExecutionRequest
            {
                Namespace = "default", WorkflowExecution = new WorkflowExecution { WorkflowId = id },
            }, cancellationToken: Ct);
            var last = await workflows.GetWorkflowExecutionHistoryAsync(Read(signaled.NextPageToken), cancellationToken: Ct);
            Assert.Equal(EventType.WorkflowExecutionTerminated, last.History.Events[^1].EventType);
            Assert.True(last.NextPageToken.IsEmpty); // kapandı ve hepsi okundu
        });
    }

    [Fact]
    public async Task A_child_knows_its_root_execution_and_inherits_priority()
    {
        await using var server = await TestServer.StartAsync();
        var client = await server.ConnectAsync();
        using var channel = server.OpenChannel();
        var workflows = new WorkflowServiceClient(channel);
        using var worker = new TemporalWorker(client, new TemporalWorkerOptions("root-execution")
            .AddWorkflow<RootParentWorkflow>().AddWorkflow<RootChildWorkflow>());
        await worker.ExecuteAsync(() => Within(async () =>
        {
            string id = $"root-{Guid.NewGuid():N}";
            var parent = await client.StartWorkflowAsync((RootParentWorkflow wf) => wf.RunAsync(), new WorkflowOptions(id, "root-execution")
            {
                Priority = new Temporalio.Common.Priority(priorityKey: 2, fairnessKey: "ebeveyn", fairnessWeight: 2.5f),
            });
            await parent.GetResultAsync();
            var child = await workflows.GetWorkflowExecutionHistoryAsync(new GetWorkflowExecutionHistoryRequest
            {
                Namespace = "default", Execution = new WorkflowExecution { WorkflowId = $"{id}-child" },
            }, cancellationToken: Ct);
            var root = child.History.Events[0].WorkflowExecutionStartedEventAttributes.RootWorkflowExecution;
            Assert.Equal(id, root.WorkflowId);
            Assert.Equal(parent.ResultRunId, root.RunId);
            // Temporal: child'ı history servisi başlatır (consts.IdentityHistoryService).
            Assert.Equal("history-service", child.History.Events[0].WorkflowExecutionStartedEventAttributes.Identity);
            // Temporal: child Merge(ebeveyn, child) alır; başlatma olayında child'ın kendi önceliği kalır.
            var described = await workflows.DescribeWorkflowExecutionAsync(new DescribeWorkflowExecutionRequest
            {
                Namespace = "default", Execution = new WorkflowExecution { WorkflowId = $"{id}-child" },
            }, cancellationToken: Ct);
            Assert.Equal(new Priority { PriorityKey = 2, FairnessKey = "child", FairnessWeight = 2.5f }, described.WorkflowExecutionInfo.Priority);
        }), Ct);
    }
}

[Workflow]
public class RootParentWorkflow
{
    [WorkflowRun]
    public Task RunAsync() => Workflow.ExecuteChildWorkflowAsync((RootChildWorkflow wf) => wf.RunAsync(),
        new ChildWorkflowOptions { Id = $"{Workflow.Info.WorkflowId}-child", Priority = new Temporalio.Common.Priority(fairnessKey: "child") });
}

[Workflow]
public class RootChildWorkflow
{
    [WorkflowRun]
    public Task RunAsync() => Task.CompletedTask;
}
