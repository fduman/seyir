extern alias protocol;
using Google.Protobuf.WellKnownTypes;
using Grpc.Core;
using Grpc.Net.Client;
using Microsoft.Extensions.DependencyInjection;
using Seyir.Protocol.Admin;
using Temporalio.Client;
using Temporalio.Worker;
using Temporalio.Workflows;
using QueryWorkflowRequest = protocol::Temporalio.Api.WorkflowService.V1.QueryWorkflowRequest;
using UpdateWorkflowExecutionRequest = protocol::Temporalio.Api.WorkflowService.V1.UpdateWorkflowExecutionRequest;
using WorkflowExecution = protocol::Temporalio.Api.Common.V1.WorkflowExecution;
using WorkflowServiceClient = protocol::Temporalio.Api.WorkflowService.V1.WorkflowService.WorkflowServiceClient;

namespace Seyir.Sdk.Tests;

/// <summary>Yönetim servisinin workflow kuralı RPC'leri.</summary>
public sealed class WorkflowRuleApiTests
{
    private static CreateWorkflowRuleRequest Request(string id = "", string query = "WorkflowType = 'Order'", double ttlSeconds = 600) => new()
    {
        Namespace = "default",
        Id = id,
        Query = query,
        Actions = { WorkflowRuleAction.Hold },
        Ttl = Duration.FromTimeSpan(TimeSpan.FromSeconds(ttlSeconds)),
        Reason = "toplu sonlandırma",
        Identity = "ops",
    };

    [Fact]
    public async Task Rules_are_created_listed_extended_and_deleted()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = server.OpenChannel();
        var admin = new AdminService.AdminServiceClient(channel);

        var created = (await admin.CreateWorkflowRuleAsync(Request(), cancellationToken: Ct)).Rule;
        Assert.NotEmpty(created.Id);
        Assert.Equal(("default", "ops", "toplu sonlandırma"), (created.Namespace, created.CreatedBy, created.Reason));
        Assert.Equal([WorkflowRuleAction.Hold], created.Actions);
        Assert.Equal(TimeSpan.FromMinutes(10), created.ExpiresAt.ToDateTimeOffset() - created.CreatedAt.ToDateTimeOffset());

        var list = await admin.ListWorkflowRulesAsync(new ListWorkflowRulesRequest { Namespace = "default" }, cancellationToken: Ct);
        Assert.Equal(created, Assert.Single(list.Rules));
        Assert.Equal(created.Version, list.Version);
        await Task.Delay(Features.WorkflowApi.ClusterDescriber.CacheFor, Ct);
        var cluster = await admin.DescribeClusterAsync(new DescribeClusterRequest(), cancellationToken: Ct);
        Assert.Equal(created.Version, Assert.Single(cluster.Members).RulesVersion); // bu düğüm kuralı uyguluyor

        var extended = (await admin.ExtendWorkflowRuleAsync(new ExtendWorkflowRuleRequest { Id = created.Id, Ttl = Duration.FromTimeSpan(TimeSpan.FromHours(2)) },
            cancellationToken: Ct)).Rule;
        Assert.True(extended.ExpiresAt.ToDateTimeOffset() > created.ExpiresAt.ToDateTimeOffset());
        Assert.Equal(extended, (await admin.DescribeWorkflowRuleAsync(new DescribeWorkflowRuleRequest { Id = created.Id }, cancellationToken: Ct)).Rule);

        var deleted = await admin.DeleteWorkflowRuleAsync(new DeleteWorkflowRuleRequest { Id = created.Id }, cancellationToken: Ct);
        Assert.Equal(extended.Version + 1, deleted.Version);
        Assert.Empty((await admin.ListWorkflowRulesAsync(new ListWorkflowRulesRequest(), cancellationToken: Ct)).Rules);
    }

    [Fact]
    public async Task Rule_calls_stay_inside_their_namespace_and_a_repeated_create_returns_the_same_rule()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = server.OpenChannel();
        var admin = new AdminService.AdminServiceClient(channel);
        string other = $"rules-{Guid.NewGuid():N}";
        var client = await TemporalClient.ConnectAsync(new TemporalClientConnectOptions($"localhost:{server.Port}") { Namespace = other });
        await Operator.RegisterNamespaceAsync(client, other);

        var request = Request();
        request.RequestId = "req-1";
        var created = (await admin.CreateWorkflowRuleAsync(request, cancellationToken: Ct)).Rule;
        Assert.Equal(created, (await admin.CreateWorkflowRuleAsync(request, cancellationToken: Ct)).Rule); // yinelenen istek
        Assert.Single((await admin.ListWorkflowRulesAsync(new ListWorkflowRulesRequest(), cancellationToken: Ct)).Rules);

        // Başka namespace'ten kural görünmez, uzatılamaz, silinemez.
        var describe = await Assert.ThrowsAsync<RpcException>(() =>
            admin.DescribeWorkflowRuleAsync(new DescribeWorkflowRuleRequest { Namespace = other, Id = created.Id }, cancellationToken: Ct).ResponseAsync);
        Assert.Equal(StatusCode.NotFound, describe.StatusCode);
        var extend = await Assert.ThrowsAsync<RpcException>(() => admin.ExtendWorkflowRuleAsync(
            new ExtendWorkflowRuleRequest { Namespace = other, Id = created.Id, Ttl = Duration.FromTimeSpan(TimeSpan.FromHours(1)) }, cancellationToken: Ct).ResponseAsync);
        Assert.Equal(StatusCode.NotFound, extend.StatusCode);
        var delete = await Assert.ThrowsAsync<RpcException>(() =>
            admin.DeleteWorkflowRuleAsync(new DeleteWorkflowRuleRequest { Namespace = other, Id = created.Id }, cancellationToken: Ct).ResponseAsync);
        Assert.Equal(StatusCode.NotFound, delete.StatusCode);
        Assert.Empty((await admin.ListWorkflowRulesAsync(new ListWorkflowRulesRequest { Namespace = other }, cancellationToken: Ct)).Rules);

        await admin.DeleteWorkflowRuleAsync(new DeleteWorkflowRuleRequest { Namespace = "default", Id = created.Id }, cancellationToken: Ct);
        Assert.Empty((await admin.ListWorkflowRulesAsync(new ListWorkflowRulesRequest(), cancellationToken: Ct)).Rules);
    }

    [Fact]
    public async Task An_undecodable_rule_is_listed_as_broken_and_can_be_deleted()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = server.OpenChannel();
        var admin = new AdminService.AdminServiceClient(channel);
        var created = (await admin.CreateWorkflowRuleAsync(Request("good"), cancellationToken: Ct)).Rule;

        // Kayda bu sürümün okuyamadığı bir kural girdisi eklenir (ör. bozulma ya da yeni sürümün yazdığı kural).
        var settings = server.Services.GetRequiredService<Core.Ports.IClusterSettingsStore>();
        string? stored = await settings.GetAsync(Core.Rules.WorkflowRuleStore.SettingName, Ct);
        var set = Core.Rules.WorkflowRuleStore.Decode(stored);
        set.Version++;
        set.BrokenRules.Add(new protocol::Seyir.Protocol.Persistence.BrokenWorkflowRule { Raw = Google.Protobuf.ByteString.CopyFrom(0xFF, 0xFF) });
        Assert.True(await settings.CompareAndSetAsync(Core.Rules.WorkflowRuleStore.SettingName, stored, Core.Rules.WorkflowRuleStore.Encode(set), Ct));

        var list = (await admin.ListWorkflowRulesAsync(new ListWorkflowRulesRequest { Namespace = "default" }, cancellationToken: Ct)).Rules;
        Assert.Equal(2, list.Count);
        var broken = Assert.Single(list, r => r.Broken);
        Assert.NotEmpty(broken.BrokenReason);
        Assert.Equal(broken, (await admin.DescribeWorkflowRuleAsync(new DescribeWorkflowRuleRequest { Id = broken.Id }, cancellationToken: Ct)).Rule);
        var extend = await Assert.ThrowsAsync<RpcException>(() => admin.ExtendWorkflowRuleAsync(
            new ExtendWorkflowRuleRequest { Id = broken.Id, Ttl = Duration.FromTimeSpan(TimeSpan.FromHours(1)) }, cancellationToken: Ct).ResponseAsync);
        Assert.Equal(StatusCode.InvalidArgument, extend.StatusCode);

        await admin.DeleteWorkflowRuleAsync(new DeleteWorkflowRuleRequest { Id = broken.Id }, cancellationToken: Ct);
        Assert.Equal(created.Id, Assert.Single((await admin.ListWorkflowRulesAsync(new ListWorkflowRulesRequest(), cancellationToken: Ct)).Rules).Id);
    }

    [Fact]
    public async Task Bad_requests_are_rejected_with_a_reason()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = server.OpenChannel();
        var admin = new AdminService.AdminServiceClient(channel);
        async Task Fails(StatusCode status, Func<Task> call) =>
            Assert.Equal(status, (await Assert.ThrowsAsync<RpcException>(call)).StatusCode);

        await Fails(StatusCode.InvalidArgument, () => admin.CreateWorkflowRuleAsync(Request(query: "RunId = 'x'"), cancellationToken: Ct).ResponseAsync);
        await Fails(StatusCode.InvalidArgument, () => admin.CreateWorkflowRuleAsync(Request(query: ""), cancellationToken: Ct).ResponseAsync);
        await Fails(StatusCode.InvalidArgument, () => admin.CreateWorkflowRuleAsync(Request(ttlSeconds: 0), cancellationToken: Ct).ResponseAsync);
        var noTtl = Request();
        noTtl.Ttl = null;
        await Fails(StatusCode.InvalidArgument, () => admin.CreateWorkflowRuleAsync(noTtl, cancellationToken: Ct).ResponseAsync);
        var noAction = Request();
        noAction.Actions.Clear();
        await Fails(StatusCode.InvalidArgument, () => admin.CreateWorkflowRuleAsync(noAction, cancellationToken: Ct).ResponseAsync);
        var otherNamespace = Request();
        otherNamespace.Namespace = "missing";
        await Fails(StatusCode.NotFound, () => admin.CreateWorkflowRuleAsync(otherNamespace, cancellationToken: Ct).ResponseAsync);
        await Fails(StatusCode.NotFound, () => admin.DeleteWorkflowRuleAsync(new DeleteWorkflowRuleRequest { Id = "x" }, cancellationToken: Ct).ResponseAsync);
        await admin.CreateWorkflowRuleAsync(Request("x"), cancellationToken: Ct);
        await Fails(StatusCode.AlreadyExists, () => admin.CreateWorkflowRuleAsync(Request("x"), cancellationToken: Ct).ResponseAsync);
    }

    [Workflow("HeldWorkflow")]
    public sealed class HeldWorkflow
    {
        private int _signals;

        [WorkflowRun]
        public async Task<int> RunAsync()
        {
            await Workflow.WaitConditionAsync(() => _signals > 0);
            return _signals;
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

    [Fact]
    public async Task A_held_workflow_waits_with_its_signals_rejects_updates_and_queries_and_resumes_when_the_rule_goes()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = server.OpenChannel();
        var admin = new AdminService.AdminServiceClient(channel);
        using var raw = GrpcChannel.ForAddress($"http://localhost:{server.Port}");
        var service = new WorkflowServiceClient(raw);
        var client = await server.ConnectAsync();
        string queue = $"held-{Guid.NewGuid():N}";
        string id = $"held-{Guid.NewGuid():N}";
        var rule = (await admin.CreateWorkflowRuleAsync(Request("stop-held", "WorkflowType = 'HeldWorkflow'"), cancellationToken: Ct)).Rule;

        await Within(async () =>
        {
            using var worker = new TemporalWorker(client, new TemporalWorkerOptions(queue).AddWorkflow<HeldWorkflow>());
            await worker.ExecuteAsync(async () =>
            {
                var handle = await client.StartWorkflowAsync((HeldWorkflow wf) => wf.RunAsync(), new WorkflowOptions(id, queue));
                await handle.SignalAsync(wf => wf.GoAsync()); // kabul edilir, geçmişe yazılır
                await Task.Delay(TimeSpan.FromSeconds(1), Ct);
                var described = await handle.DescribeAsync();
                Assert.Equal(protocol::Temporalio.Api.Enums.V1.WorkflowExecutionStatus.Running, (protocol::Temporalio.Api.Enums.V1.WorkflowExecutionStatus)(int)described.Status); // worker'a verilmedi

                var execution = new WorkflowExecution { WorkflowId = id };
                var query = await Assert.ThrowsAsync<RpcException>(async () => await service.QueryWorkflowAsync(new QueryWorkflowRequest
                {
                    Namespace = "default", Execution = execution, Query = new() { QueryType = "Signals" },
                }, cancellationToken: Ct));
                Assert.Equal(StatusCode.FailedPrecondition, query.StatusCode);
                var update = await Assert.ThrowsAsync<RpcException>(async () => await service.UpdateWorkflowExecutionAsync(new UpdateWorkflowExecutionRequest
                {
                    Namespace = "default", WorkflowExecution = execution,
                    Request = new() { Meta = new() { UpdateId = "u1" }, Input = new() { Name = "Bump" } },
                }, cancellationToken: Ct));
                Assert.Equal(StatusCode.FailedPrecondition, update.StatusCode);
                Assert.Contains("stop-held", update.Status.Detail, StringComparison.Ordinal);

                var count = await admin.DescribeWorkflowRuleAsync(new DescribeWorkflowRuleRequest { Id = rule.Id }, cancellationToken: Ct);
                Assert.True(count.HasRunningWorkflows);

                await admin.DeleteWorkflowRuleAsync(new DeleteWorkflowRuleRequest { Id = rule.Id }, cancellationToken: Ct);
                Assert.Equal(1, await handle.GetResultAsync()); // kural kalkınca signal'la birlikte işlendi
            });
        });
    }

    [Fact]
    public async Task A_blocking_rule_rejects_new_starts_of_matching_workflows()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = server.OpenChannel();
        var admin = new AdminService.AdminServiceClient(channel);
        var client = await server.ConnectAsync();
        string queue = $"blocked-{Guid.NewGuid():N}";
        var request = Request("stop-new", "WorkflowType = 'HeldWorkflow'");
        request.Actions.Clear();
        request.Actions.Add(WorkflowRuleAction.BlockStart);
        var rule = (await admin.CreateWorkflowRuleAsync(request, cancellationToken: Ct)).Rule;
        Assert.Equal([WorkflowRuleAction.BlockStart], rule.Actions);

        var start = await Assert.ThrowsAsync<Temporalio.Exceptions.RpcException>(() => client.StartWorkflowAsync((HeldWorkflow wf) => wf.RunAsync(),
            new WorkflowOptions($"blocked-{Guid.NewGuid():N}", queue)));
        Assert.Equal(Temporalio.Exceptions.RpcException.StatusCode.FailedPrecondition, start.Code);
        Assert.Contains("stop-new", start.Message, StringComparison.Ordinal);
        var signalWithStart = await Assert.ThrowsAsync<Temporalio.Exceptions.RpcException>(() => client.StartWorkflowAsync((HeldWorkflow wf) => wf.RunAsync(),
            new WorkflowOptions($"blocked-{Guid.NewGuid():N}", queue) { StartSignal = "Go" }));
        Assert.Equal(Temporalio.Exceptions.RpcException.StatusCode.FailedPrecondition, signalWithStart.Code);

        await admin.DeleteWorkflowRuleAsync(new DeleteWorkflowRuleRequest { Id = rule.Id }, cancellationToken: Ct);
        await client.StartWorkflowAsync((HeldWorkflow wf) => wf.RunAsync(), new WorkflowOptions($"blocked-{Guid.NewGuid():N}", queue));
    }

    [Workflow("RenewingWorkflow")]
    public sealed class RenewingWorkflow
    {
        private bool _renew;

        [WorkflowRun]
        public async Task RunAsync(int generation)
        {
            await Workflow.WaitConditionAsync(() => _renew);
            throw Workflow.CreateContinueAsNewException((RenewingWorkflow wf) => wf.RunAsync(generation + 1));
        }

        [WorkflowSignal]
        public Task RenewAsync()
        {
            _renew = true;
            return Task.CompletedTask;
        }
    }

    [Fact]
    public async Task Diagnosis_names_the_blocking_rule_a_continued_run_was_born_held_by()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = server.OpenChannel();
        var admin = new AdminService.AdminServiceClient(channel);
        var client = await server.ConnectAsync();
        string queue = $"renew-{Guid.NewGuid():N}";
        using var worker = new TemporalWorker(client, new TemporalWorkerOptions(queue).AddWorkflow<RenewingWorkflow>());
        await worker.ExecuteAsync(() => Within(async () =>
        {
            var handle = await client.StartWorkflowAsync((RenewingWorkflow wf) => wf.RunAsync(0), new WorkflowOptions($"renew-{Guid.NewGuid():N}", queue));
            var request = Request("stop-renewed", "WorkflowType = 'RenewingWorkflow'");
            request.Actions.Clear();
            request.Actions.Add(WorkflowRuleAction.BlockStart);
            var rule = (await admin.CreateWorkflowRuleAsync(request, cancellationToken: Ct)).Rule;
            await Task.Delay(10, Ct); // continue-as-new run'ı kuraldan sonra doğsun

            await handle.SignalAsync(wf => wf.RenewAsync());
            DiagnoseWorkflowResponse diagnosed;
            do
            {
                await Task.Delay(100, Ct);
                diagnosed = await admin.DiagnoseWorkflowAsync(new DiagnoseWorkflowRequest { Namespace = "default", WorkflowId = handle.Id }, cancellationToken: Ct);
            }
            while (diagnosed.RunId == handle.ResultRunId);
            var held = Assert.Single(diagnosed.Findings, f => f.Code == "workflow.held");
            Assert.Contains(held.Evidence, e => e.Value == rule.Id);
            await admin.DeleteWorkflowRuleAsync(new DeleteWorkflowRuleRequest { Id = rule.Id }, cancellationToken: Ct);
        }), Ct);
    }
}
