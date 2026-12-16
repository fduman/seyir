extern alias protocol;
using Google.Protobuf.WellKnownTypes;
using Grpc.Core;
using Grpc.Net.Client;
using Seyir.Protocol.Admin;
using Temporalio.Activities;
using Temporalio.Client;
using Temporalio.Worker;
using Temporalio.Workflows;
using Api = protocol::Temporalio.Api.WorkflowService.V1;
using Enums = protocol::Temporalio.Api.Enums.V1;
using RulesV1 = protocol::Temporalio.Api.Rules.V1;
using WorkflowExecution = protocol::Temporalio.Api.Common.V1.WorkflowExecution;
using WorkflowServiceClient = protocol::Temporalio.Api.WorkflowService.V1.WorkflowService.WorkflowServiceClient;

namespace Seyir.Sdk.Tests;

/// <summary>
/// Temporal uyumu: workflow duraklatma (PauseWorkflowExecution, UnpauseWorkflowExecution) ve workflow rule RPC'leri
/// (CreateWorkflowRule …), SDK worker'ı ve ham gRPC istemcisiyle.
/// </summary>
public sealed class WorkflowPauseApiTests
{
    [Workflow("PausableWorkflow")]
    public sealed class PausableWorkflow
    {
        private int _signals;

        [WorkflowRun]
        public async Task<string> RunAsync()
        {
            await Workflow.WaitConditionAsync(() => _signals > 0);
            return await Workflow.ExecuteActivityAsync((PauseActivities a) => a.Charge(_signals),
                new ActivityOptions { StartToCloseTimeout = TimeSpan.FromSeconds(30), RetryPolicy = new() { InitialInterval = TimeSpan.FromMilliseconds(100) } });
        }

        [WorkflowSignal]
        public Task GoAsync()
        {
            _signals++;
            return Task.CompletedTask;
        }

        [WorkflowQuery]
        public int Signals => _signals;

        [WorkflowUpdate]
        public Task<int> BumpAsync() => Task.FromResult(++_signals);
    }

    public sealed class PauseActivities
    {
        private int _calls;

        public int Calls => Volatile.Read(ref _calls);

        [Activity]
        public string Charge(int signals)
        {
            Interlocked.Increment(ref _calls);
            return $"charged-{signals}";
        }
    }

    private static Api.PauseWorkflowExecutionRequest Pause(string id, string requestId = "") =>
        new() { Namespace = "default", WorkflowId = id, Identity = "ops", Reason = "bakım", RequestId = requestId };

    private static Api.UnpauseWorkflowExecutionRequest Unpause(string id) =>
        new() { Namespace = "default", WorkflowId = id, Identity = "ops", Reason = "bitti" };

    private static async Task<StatusCode> FailsAsync(Func<Task> call) => (await Assert.ThrowsAsync<RpcException>(call)).StatusCode;

    [Fact]
    public async Task A_paused_workflow_keeps_its_signals_rejects_updates_and_queries_and_finishes_after_unpause()
    {
        await using var server = await TestServer.StartAsync();
        using var raw = GrpcChannel.ForAddress($"http://localhost:{server.Port}");
        var service = new WorkflowServiceClient(raw);
        var client = await server.ConnectAsync();
        string queue = $"pause-{Guid.NewGuid():N}";
        string id = $"pause-{Guid.NewGuid():N}";
        var activities = new PauseActivities();

        await Within(async () =>
        {
            using var worker = new TemporalWorker(client, new TemporalWorkerOptions(queue).AddWorkflow<PausableWorkflow>().AddAllActivities(activities));
            await worker.ExecuteAsync(async () =>
            {
                var handle = await client.StartWorkflowAsync((PausableWorkflow wf) => wf.RunAsync(), new WorkflowOptions(id, queue));
                await Task.Delay(500, Ct); // ilk turn biter, workflow signal bekler

                await service.PauseWorkflowExecutionAsync(Pause(id, "p-1"), cancellationToken: Ct);
                await service.PauseWorkflowExecutionAsync(Pause(id, "p-1"), cancellationToken: Ct); // aynı istek: işlemsiz
                Assert.Equal(StatusCode.FailedPrecondition, await FailsAsync(async () => await service.PauseWorkflowExecutionAsync(Pause(id, "p-2"), cancellationToken: Ct)));

                await handle.SignalAsync(wf => wf.GoAsync()); // kabul edilir, geçmişe yazılır
                await Task.Delay(1000, Ct);
                Assert.Equal(0, activities.Calls); // turn açılmadı

                var described = await service.DescribeWorkflowExecutionAsync(new Api.DescribeWorkflowExecutionRequest
                {
                    Namespace = "default", Execution = new WorkflowExecution { WorkflowId = id },
                }, cancellationToken: Ct);
                Assert.Equal(Enums.WorkflowExecutionStatus.Paused, described.WorkflowExecutionInfo.Status);
                Assert.Equal(("ops", "bakım"), (described.WorkflowExtendedInfo.PauseInfo.Identity, described.WorkflowExtendedInfo.PauseInfo.Reason));

                var query = await service.QueryWorkflowAsync(new Api.QueryWorkflowRequest
                {
                    Namespace = "default", Execution = new WorkflowExecution { WorkflowId = id }, Query = new() { QueryType = "Signals" },
                }, cancellationToken: Ct);
                Assert.Equal(Enums.WorkflowExecutionStatus.Paused, query.QueryRejected.Status);
                Assert.Equal((id, "Query rejected"), (query.Link.Workflow.WorkflowId, query.Link.Workflow.Reason));
                var update = await Assert.ThrowsAsync<RpcException>(async () => await service.UpdateWorkflowExecutionAsync(new Api.UpdateWorkflowExecutionRequest
                {
                    Namespace = "default", WorkflowExecution = new WorkflowExecution { WorkflowId = id },
                    Request = new() { Meta = new() { UpdateId = "u1" }, Input = new() { Name = "Bump" } },
                }, cancellationToken: Ct));
                Assert.Equal(StatusCode.FailedPrecondition, update.StatusCode);
                Assert.Contains("paused", update.Status.Detail, StringComparison.Ordinal);

                // Görünürlükte de PAUSED (Temporal: ExecutionStatus = 'Paused').
                long paused;
                do
                {
                    await Task.Delay(100, Ct);
                    paused = (await service.CountWorkflowExecutionsAsync(new Api.CountWorkflowExecutionsRequest
                    {
                        Namespace = "default", Query = $"WorkflowId = '{id}' AND ExecutionStatus = 'Paused'",
                    }, cancellationToken: Ct)).Count;
                }
                while (paused == 0);

                await service.UnpauseWorkflowExecutionAsync(Unpause(id), cancellationToken: Ct);
                Assert.Equal("charged-1", await handle.GetResultAsync());
                Assert.Equal(StatusCode.NotFound, await FailsAsync(async () => await service.UnpauseWorkflowExecutionAsync(Unpause(id), cancellationToken: Ct)));
                Assert.Equal(StatusCode.NotFound, await FailsAsync(async () => await service.PauseWorkflowExecutionAsync(Pause(id), cancellationToken: Ct)));

                var events = await handle.FetchHistoryAsync();
                var types = events.Events.Select(e => (int)e.EventType).ToList();
                Assert.Contains((int)Enums.EventType.WorkflowExecutionPaused, types);
                Assert.Contains((int)Enums.EventType.WorkflowExecutionUnpaused, types);
            });
        });
    }

    [Fact]
    public async Task Unpausing_a_running_workflow_and_bad_requests_fail_like_Temporal()
    {
        await using var server = await TestServer.StartAsync();
        using var raw = GrpcChannel.ForAddress($"http://localhost:{server.Port}");
        var service = new WorkflowServiceClient(raw);
        var client = await server.ConnectAsync();
        string id = $"pause-{Guid.NewGuid():N}";
        await client.StartWorkflowAsync((PausableWorkflow wf) => wf.RunAsync(), new WorkflowOptions(id, $"nobody-{Guid.NewGuid():N}"));

        Assert.Equal(StatusCode.FailedPrecondition, await FailsAsync(async () => await service.UnpauseWorkflowExecutionAsync(Unpause(id), cancellationToken: Ct)));
        var tooLong = Pause(id);
        tooLong.Reason = new string('x', 1001);
        Assert.Equal(StatusCode.InvalidArgument, await FailsAsync(async () => await service.PauseWorkflowExecutionAsync(tooLong, cancellationToken: Ct)));
        Assert.Equal(StatusCode.NotFound, await FailsAsync(async () => await service.PauseWorkflowExecutionAsync(Pause("missing"), cancellationToken: Ct)));
    }

    private static async Task<long> CountUntilAsync(WorkflowServiceClient service, string query, long expected)
    {
        while (true)
        {
            long count = (await service.CountWorkflowExecutionsAsync(new Api.CountWorkflowExecutionsRequest { Namespace = "default", Query = query },
                cancellationToken: Ct)).Count;
            if (count == expected)
            {
                return count;
            }
            await Task.Delay(100, Ct);
        }
    }

    [Fact]
    public async Task Pausing_fails_the_unstarted_workflow_task_and_TemporalPauseInfo_is_searchable()
    {
        await using var server = await TestServer.StartAsync();
        using var raw = GrpcChannel.ForAddress($"http://localhost:{server.Port}");
        var service = new WorkflowServiceClient(raw);
        var client = await server.ConnectAsync();
        string queue = $"pause-{Guid.NewGuid():N}";
        string id = $"pause-{Guid.NewGuid():N}";

        await Within(async () =>
        {
            // Worker yok: ilk workflow task zamanlandı ama başlamadı.
            var handle = await client.StartWorkflowAsync((PausableWorkflow wf) => wf.RunAsync(), new WorkflowOptions(id, queue));
            await service.PauseWorkflowExecutionAsync(Pause(id), cancellationToken: Ct);

            var history = (await service.GetWorkflowExecutionHistoryAsync(new Api.GetWorkflowExecutionHistoryRequest
            {
                Namespace = "default", Execution = new WorkflowExecution { WorkflowId = id },
            }, cancellationToken: Ct)).History.Events;
            Assert.Equal([Enums.EventType.WorkflowExecutionStarted, Enums.EventType.WorkflowTaskScheduled, Enums.EventType.WorkflowTaskFailed,
                Enums.EventType.WorkflowExecutionPaused], history.Select(e => e.EventType));
            var failed = history[2].WorkflowTaskFailedEventAttributes;
            Assert.Equal((2L, 0L, Enums.WorkflowTaskFailedCause.WorkflowPauseRequestedBeforeTaskStarted, "history-service"),
                (failed.ScheduledEventId, failed.StartedEventId, failed.Cause, failed.Identity));

            // TemporalPauseInfo: describe'da, sorguda ve sistem öznitelikleri listesinde.
            var described = await service.DescribeWorkflowExecutionAsync(new Api.DescribeWorkflowExecutionRequest
            {
                Namespace = "default", Execution = new WorkflowExecution { WorkflowId = id },
            }, cancellationToken: Ct);
            var info = described.WorkflowExecutionInfo.SearchAttributes.IndexedFields["TemporalPauseInfo"];
            Assert.Equal($$"""["Workflow:{{id}}","Reason:bakım"]""", info.Data.ToStringUtf8());
            Assert.Equal("KeywordList", info.Metadata["type"].ToStringUtf8());
            Assert.Equal(1, await CountUntilAsync(service, $"TemporalPauseInfo = 'Workflow:{id}'", 1));
            Assert.Equal(1, await CountUntilAsync(service, $"TemporalPauseInfo IN ('Reason:bakım', 'x') AND WorkflowId = '{id}'", 1));
            var attributes = await service.GetSearchAttributesAsync(new Api.GetSearchAttributesRequest(), cancellationToken: Ct);
            Assert.Equal(Enums.IndexedValueType.KeywordList, attributes.Keys["TemporalPauseInfo"]);

            // Unpause: 1. denemeyle yeni workflow task; değer kalkar.
            await service.UnpauseWorkflowExecutionAsync(Unpause(id), cancellationToken: Ct);
            Assert.Equal(0, await CountUntilAsync(service, $"TemporalPauseInfo = 'Workflow:{id}'", 0));
            Assert.Equal(1, await CountUntilAsync(service, $"TemporalPauseInfo IS NULL AND WorkflowId = '{id}'", 1));

            var activities = new PauseActivities();
            using var worker = new TemporalWorker(client, new TemporalWorkerOptions(queue).AddWorkflow<PausableWorkflow>().AddAllActivities(activities));
            await worker.ExecuteAsync(async () =>
            {
                await handle.SignalAsync(wf => wf.GoAsync());
                Assert.Equal("charged-1", await handle.GetResultAsync());
            });
            var after = (await handle.FetchHistoryAsync()).Events.Select(e => (int)e.EventType).ToList();
            Assert.Equal([(int)Enums.EventType.WorkflowExecutionUnpaused, (int)Enums.EventType.WorkflowTaskScheduled], after[4..6]);
        });
    }

    [Workflow("SlowPausedActivityWorkflow")]
    public sealed class SlowPausedActivityWorkflow
    {
        [WorkflowRun]
        public async Task<string> RunAsync() =>
            await Workflow.ExecuteActivityAsync((FailingActivities a) => a.Flaky(), new ActivityOptions
            {
                StartToCloseTimeout = TimeSpan.FromSeconds(30),
                RetryPolicy = new() { InitialInterval = TimeSpan.FromMilliseconds(200), BackoffCoefficient = 1 },
            });
    }

    public sealed class FailingActivities
    {
        private volatile bool _succeed;

        public void Heal() => _succeed = true;

        [Activity]
        public string Flaky() => _succeed ? "ok" : throw new InvalidOperationException("henüz değil");
    }

    [Fact]
    public async Task Paused_activity_types_are_searchable_and_batch_unpause_by_type_targets_only_them()
    {
        await using var server = await TestServer.StartAsync();
        using var raw = GrpcChannel.ForAddress($"http://localhost:{server.Port}");
        var service = new WorkflowServiceClient(raw);
        var client = await server.ConnectAsync();
        string queue = $"pause-{Guid.NewGuid():N}";
        string id = $"pause-act-{Guid.NewGuid():N}";
        string other = $"pause-other-{Guid.NewGuid():N}";
        var activities = new FailingActivities();

        await Within(async () =>
        {
            using var worker = new TemporalWorker(client, new TemporalWorkerOptions(queue).AddWorkflow<SlowPausedActivityWorkflow>().AddAllActivities(activities));
            await worker.ExecuteAsync(async () =>
            {
                var handle = await client.StartWorkflowAsync((SlowPausedActivityWorkflow wf) => wf.RunAsync(), new WorkflowOptions(id, queue));
                await client.StartWorkflowAsync((PausableWorkflow wf) => wf.RunAsync(), new WorkflowOptions(other, $"nobody-{Guid.NewGuid():N}"));
                await Task.Delay(500, Ct);
                await service.PauseActivityAsync(new Api.PauseActivityRequest
                {
                    Namespace = "default", Execution = new WorkflowExecution { WorkflowId = id }, Type = "Flaky", Identity = "ops",
                }, cancellationToken: Ct);
                Assert.Equal(1, await CountUntilAsync(service, $"TemporalPauseInfo = 'property:activityType=Flaky' AND WorkflowId STARTS_WITH 'pause-'", 1));
                activities.Heal();

                // Türe göre toplu unpause yalnızca o türde duraklatılmış activity'si olan workflow'lara gider (Temporal gibi);
                // sorgunun yakaladığı diğer workflow'a istek gitmez, hata sayılmaz.
                string job = $"unpause-{Guid.NewGuid():N}";
                await service.StartBatchOperationAsync(new Api.StartBatchOperationRequest
                {
                    Namespace = "default", JobId = job, Reason = "devam",
                    VisibilityQuery = $"WorkflowId IN ('{id}', '{other}')",
                    UnpauseActivitiesOperation = new() { Identity = "ops", Type = "Flaky" },
                }, cancellationToken: Ct);
                Assert.Equal("ok", await handle.GetResultAsync());
                Assert.Equal(0, await CountUntilAsync(service, $"TemporalPauseInfo = 'property:activityType=Flaky'", 0));
                Api.DescribeBatchOperationResponse batch;
                do
                {
                    await Task.Delay(100, Ct);
                    batch = await service.DescribeBatchOperationAsync(new Api.DescribeBatchOperationRequest { Namespace = "default", JobId = job },
                        cancellationToken: Ct);
                }
                while (batch.State == Enums.BatchOperationState.Running);
                Assert.Equal((Enums.BatchOperationState.Completed, 1L, 1L, 0L, $"WorkflowId IN ('{id}', '{other}')"),
                    (batch.State, batch.TotalOperationCount, batch.CompleteOperationCount, batch.FailureOperationCount, batch.Query));
            });
        });
    }

    // ------------------------------------------------------------------ workflow rules

    private static Api.CreateWorkflowRuleRequest Rule(string id, string predicate, string query = "WorkflowType = 'RuledWorkflow'") => new()
    {
        Namespace = "default",
        Identity = "ops",
        Description = "ödeme sağlayıcısı arızalı",
        Spec = new RulesV1.WorkflowRuleSpec
        {
            Id = id,
            VisibilityQuery = query,
            ActivityStart = new RulesV1.WorkflowRuleSpec.Types.ActivityStartingTrigger { Predicate = predicate },
            Actions = { new RulesV1.WorkflowRuleAction { ActivityPause = new() } },
        },
    };

    [Workflow("RuledWorkflow")]
    public sealed class RuledWorkflow
    {
        [WorkflowRun]
        public async Task<string> RunAsync() =>
            await Workflow.ExecuteActivityAsync((PauseActivities a) => a.Charge(7), new ActivityOptions { StartToCloseTimeout = TimeSpan.FromSeconds(30) });
    }

    [Fact]
    public async Task Workflow_rules_are_created_listed_described_and_deleted_through_the_Temporal_API()
    {
        await using var server = await TestServer.StartAsync();
        using var raw = GrpcChannel.ForAddress($"http://localhost:{server.Port}");
        var service = new WorkflowServiceClient(raw);
        using var channel = server.OpenChannel();
        var admin = new AdminService.AdminServiceClient(channel);

        var created = (await service.CreateWorkflowRuleAsync(Rule("pause-charge", "ActivityType = 'Charge'"), cancellationToken: Ct)).Rule;
        Assert.Equal(("pause-charge", "ops", "ödeme sağlayıcısı arızalı"), (created.Spec.Id, created.CreatedByIdentity, created.Description));
        Assert.NotNull(created.CreateTime);
        Assert.Null(created.Spec.ExpirationTime); // süresiz
        Assert.Equal(created, (await service.DescribeWorkflowRuleAsync(new Api.DescribeWorkflowRuleRequest { Namespace = "default", RuleId = "pause-charge" },
            cancellationToken: Ct)).Rule);

        // Seyir'in kendi kuralı aynı listede eylemsiz görünür; açıklamada eylemleri yazar.
        await admin.CreateWorkflowRuleAsync(new CreateWorkflowRuleRequest
        {
            Namespace = "default", Id = "hold-orders", Query = "WorkflowType = 'Order'", Actions = { WorkflowRuleAction.Hold },
            Ttl = Duration.FromTimeSpan(TimeSpan.FromMinutes(10)), Reason = "toplu sonlandırma",
        }, cancellationToken: Ct);
        var list = (await service.ListWorkflowRulesAsync(new Api.ListWorkflowRulesRequest { Namespace = "default" }, cancellationToken: Ct)).Rules;
        Assert.Equal(2, list.Count);
        var hold = Assert.Single(list, r => r.Spec.Id == "hold-orders");
        Assert.Empty(hold.Spec.Actions);
        Assert.StartsWith("[Seyir workflow rule: HOLD]", hold.Description, StringComparison.Ordinal);
        Assert.NotNull(hold.Spec.ExpirationTime);

        // Yönetim API'si Temporal kuralını ACTIVITY_PAUSE olarak gösterir.
        var adminView = (await admin.ListWorkflowRulesAsync(new ListWorkflowRulesRequest { Namespace = "default" }, cancellationToken: Ct)).Rules
            .Single(r => r.Id == "pause-charge");
        Assert.Equal([WorkflowRuleAction.ActivityPause], adminView.Actions);
        Assert.Equal("ActivityType = 'Charge'", adminView.ActivityPredicate);

        // Hatalar Temporal'ınki gibi InvalidArgument.
        Assert.Equal(StatusCode.InvalidArgument, await FailsAsync(async () => await service.CreateWorkflowRuleAsync(Rule("pause-charge", ""), cancellationToken: Ct)));
        Assert.Equal(StatusCode.InvalidArgument, await FailsAsync(async () => await service.CreateWorkflowRuleAsync(Rule("", ""), cancellationToken: Ct)));
        Assert.Equal(StatusCode.InvalidArgument, await FailsAsync(async () => await service.CreateWorkflowRuleAsync(Rule("bad", "LastFailure = 'x'"), cancellationToken: Ct)));
        Assert.Equal(StatusCode.InvalidArgument, await FailsAsync(async () => await service.CreateWorkflowRuleAsync(Rule("bad", "", "RunId = 'x'"), cancellationToken: Ct)));
        var noAction = Rule("bad", "");
        noAction.Spec.Actions.Clear();
        Assert.Equal(StatusCode.InvalidArgument, await FailsAsync(async () => await service.CreateWorkflowRuleAsync(noAction, cancellationToken: Ct)));
        Assert.Equal(StatusCode.InvalidArgument, await FailsAsync(async () => await service.DescribeWorkflowRuleAsync(
            new Api.DescribeWorkflowRuleRequest { Namespace = "default", RuleId = "missing" }, cancellationToken: Ct)));
        Assert.Equal(StatusCode.InvalidArgument, await FailsAsync(async () => await service.DeleteWorkflowRuleAsync(
            new Api.DeleteWorkflowRuleRequest { Namespace = "default", RuleId = "missing" }, cancellationToken: Ct)));

        await service.DeleteWorkflowRuleAsync(new Api.DeleteWorkflowRuleRequest { Namespace = "default", RuleId = "hold-orders" }, cancellationToken: Ct);
        await service.DeleteWorkflowRuleAsync(new Api.DeleteWorkflowRuleRequest { Namespace = "default", RuleId = "pause-charge" }, cancellationToken: Ct);
        Assert.Empty((await service.ListWorkflowRulesAsync(new Api.ListWorkflowRulesRequest { Namespace = "default" }, cancellationToken: Ct)).Rules);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)] // kuyruktan: lane'in görevi düşer, duraklatma yine yazılmalı
    public async Task A_workflow_rule_pauses_matching_activities_until_they_are_unpaused(bool eager)
    {
        await using var server = eager ? await TestServer.StartAsync()
            : await TestServer.StartAsync(TestServer.NewDatabasePath(), TestServer.FreePort(), deleteOnDispose: true, "--Seyir:EagerActivityExecution=false");
        using var raw = GrpcChannel.ForAddress($"http://localhost:{server.Port}");
        var service = new WorkflowServiceClient(raw);
        var client = await server.ConnectAsync();
        string queue = $"ruled-{Guid.NewGuid():N}";
        string id = $"ruled-{Guid.NewGuid():N}";
        var activities = new PauseActivities();
        await service.CreateWorkflowRuleAsync(Rule("pause-charge", "ActivityType = 'Charge'"), cancellationToken: Ct);

        await Within(async () =>
        {
            using var worker = new TemporalWorker(client, new TemporalWorkerOptions(queue).AddWorkflow<RuledWorkflow>().AddAllActivities(activities));
            await worker.ExecuteAsync(async () =>
            {
                var handle = await client.StartWorkflowAsync((RuledWorkflow wf) => wf.RunAsync(), new WorkflowOptions(id, queue));
                Api.DescribeWorkflowExecutionResponse described;
                do
                {
                    await Task.Delay(100, Ct);
                    described = await service.DescribeWorkflowExecutionAsync(new Api.DescribeWorkflowExecutionRequest
                    {
                        Namespace = "default", Execution = new WorkflowExecution { WorkflowId = id },
                    }, cancellationToken: Ct);
                }
                while (described.PendingActivities.Count == 0 || !described.PendingActivities[0].Paused);
                var pending = described.PendingActivities[0];
                Assert.Equal(Enums.PendingActivityState.Paused, pending.State);
                Assert.Equal(("pause-charge", "ops", "ödeme sağlayıcısı arızalı"),
                    (pending.PauseInfo.Rule.RuleId, pending.PauseInfo.Rule.Identity, pending.PauseInfo.Rule.Reason));
                Assert.Equal(0, activities.Calls);

                await service.DeleteWorkflowRuleAsync(new Api.DeleteWorkflowRuleRequest { Namespace = "default", RuleId = "pause-charge" }, cancellationToken: Ct);
                await service.UnpauseActivityAsync(new Api.UnpauseActivityRequest
                {
                    Namespace = "default", Execution = new WorkflowExecution { WorkflowId = id }, Id = pending.ActivityId,
                }, cancellationToken: Ct);
                Assert.Equal("charged-7", await handle.GetResultAsync());
            });
        });
    }

    [Fact]
    public async Task Trigger_applies_a_rule_to_one_workflow_without_storing_it()
    {
        await using var server = await TestServer.StartAsync();
        using var raw = GrpcChannel.ForAddress($"http://localhost:{server.Port}");
        var service = new WorkflowServiceClient(raw);
        var client = await server.ConnectAsync();
        string id = $"trigger-{Guid.NewGuid():N}";
        await client.StartWorkflowAsync((RuledWorkflow wf) => wf.RunAsync(), new WorkflowOptions(id, $"busy-{Guid.NewGuid():N}"));
        // Worker yok: ilk turn bekler, bekleyen activity yok; tetikleme hiçbir şeye uygulanmaz.
        var spec = Rule("", "ActivityType = 'Charge'").Spec;
        var request = new Api.TriggerWorkflowRuleRequest
        {
            Namespace = "default", Execution = new WorkflowExecution { WorkflowId = id }, Spec = spec, Identity = "ops",
        };
        Assert.False((await service.TriggerWorkflowRuleAsync(request, cancellationToken: Ct)).Applied);
        Assert.Empty((await service.ListWorkflowRulesAsync(new Api.ListWorkflowRulesRequest { Namespace = "default" }, cancellationToken: Ct)).Rules);

        var byId = new Api.TriggerWorkflowRuleRequest { Namespace = "default", Execution = new WorkflowExecution { WorkflowId = id }, Id = "missing" };
        Assert.Equal(StatusCode.InvalidArgument, await FailsAsync(async () => await service.TriggerWorkflowRuleAsync(byId, cancellationToken: Ct)));
    }

    [Fact]
    public async Task Trigger_pauses_a_pending_activity_of_the_workflow()
    {
        await using var server = await TestServer.StartAsync();
        using var raw = GrpcChannel.ForAddress($"http://localhost:{server.Port}");
        var service = new WorkflowServiceClient(raw);
        var client = await server.ConnectAsync();
        string queue = $"trigger-{Guid.NewGuid():N}";
        string id = $"trigger-{Guid.NewGuid():N}";
        await service.CreateWorkflowRuleAsync(Rule("charge-once", "ActivityType = 'Charge'", "WorkflowType = 'Nothing'"), cancellationToken: Ct);

        await Within(async () =>
        {
            // Yalnızca workflow worker'ı: activity zamanlanır ama kimse almaz.
            using var worker = new TemporalWorker(client, new TemporalWorkerOptions(queue).AddWorkflow<RuledWorkflow>());
            await worker.ExecuteAsync(async () =>
            {
                await client.StartWorkflowAsync((RuledWorkflow wf) => wf.RunAsync(), new WorkflowOptions(id, queue));
                Api.DescribeWorkflowExecutionResponse described;
                do
                {
                    await Task.Delay(100, Ct);
                    described = await service.DescribeWorkflowExecutionAsync(new Api.DescribeWorkflowExecutionRequest
                    {
                        Namespace = "default", Execution = new WorkflowExecution { WorkflowId = id },
                    }, cancellationToken: Ct);
                }
                while (described.PendingActivities.Count == 0);
                Assert.False(described.PendingActivities[0].Paused); // kayıtlı kuralın sorgusu bu workflow'a uymuyor

                var spec = Rule("ignored", "ActivityType = 'Charge'").Spec;
                var applied = await service.TriggerWorkflowRuleAsync(new Api.TriggerWorkflowRuleRequest
                {
                    Namespace = "default", Execution = new WorkflowExecution { WorkflowId = id }, Spec = spec, Identity = "ops",
                }, cancellationToken: Ct);
                Assert.True(applied.Applied);
                described = await service.DescribeWorkflowExecutionAsync(new Api.DescribeWorkflowExecutionRequest
                {
                    Namespace = "default", Execution = new WorkflowExecution { WorkflowId = id },
                }, cancellationToken: Ct);
                Assert.True(described.PendingActivities[0].Paused);
                Assert.Equal("ignored", described.PendingActivities[0].PauseInfo.Rule.RuleId);
            });
        });
    }
}
