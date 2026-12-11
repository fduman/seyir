using Google.Protobuf.WellKnownTypes;
using Grpc.Core;
using Seyir.Protocol.Admin;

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
        var block = Request();
        block.Actions.Add(WorkflowRuleAction.BlockStart); // henüz uygulanmıyor: sessizce etkisiz kural oluşmasın
        await Fails(StatusCode.Unimplemented, () => admin.CreateWorkflowRuleAsync(block, cancellationToken: Ct).ResponseAsync);
        var otherNamespace = Request();
        otherNamespace.Namespace = "missing";
        await Fails(StatusCode.NotFound, () => admin.CreateWorkflowRuleAsync(otherNamespace, cancellationToken: Ct).ResponseAsync);
        await Fails(StatusCode.NotFound, () => admin.DeleteWorkflowRuleAsync(new DeleteWorkflowRuleRequest { Id = "x" }, cancellationToken: Ct).ResponseAsync);
        await admin.CreateWorkflowRuleAsync(Request("x"), cancellationToken: Ct);
        await Fails(StatusCode.AlreadyExists, () => admin.CreateWorkflowRuleAsync(Request("x"), cancellationToken: Ct).ResponseAsync);
    }
}
