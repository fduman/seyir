extern alias protocol;
using Grpc.Core;
using Temporalio.Client;
using protocol::Temporalio.Api.Common.V1;
using protocol::Temporalio.Api.Nexus.V1;
using protocol::Temporalio.Api.OperatorService.V1;
using Seyir.Ui.Services;
using OperatorServiceClient = protocol::Temporalio.Api.OperatorService.V1.OperatorService.OperatorServiceClient;
using WorkflowServiceClient = protocol::Temporalio.Api.WorkflowService.V1.WorkflowService.WorkflowServiceClient;

namespace Seyir.Sdk.Tests;

/// <summary>OperatorService'in Nexus endpoint RPC'leri: kayıt, doğrulama, sürüm, sayfalama (davranış Temporal'ınki).</summary>
public sealed class NexusEndpointApiTests
{
    internal static EndpointSpec Spec(string name, string ns = "default", string queue = "nexus-q") => new()
    {
        Name = name,
        Target = new EndpointTarget { Worker = new EndpointTarget.Types.Worker { Namespace = ns, TaskQueue = queue } },
    };

    private static async Task RejectedAsync(StatusCode code, string message, Func<Task> call)
    {
        var error = await Assert.ThrowsAsync<RpcException>(call);
        Assert.Equal((code, message), (error.StatusCode, error.Status.Detail));
    }

    [Fact]
    public async Task Endpoints_are_created_updated_listed_and_deleted()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = server.OpenChannel();
        var client = new OperatorServiceClient(channel);

        var spec = Spec("orders");
        spec.Description = new Payload { Data = Google.Protobuf.ByteString.CopyFromUtf8("\"siparişler\"") };
        var created = (await client.CreateNexusEndpointAsync(new() { Spec = spec }, cancellationToken: Ct)).Endpoint;
        Assert.Equal(1, created.Version);
        Assert.Equal(spec, created.Spec);
        Assert.Equal($"/nexus/endpoints/{created.Id}/services", created.UrlPrefix);
        Assert.NotNull(created.CreatedTime);
        Assert.Null(created.LastModifiedTime); // hiç değişmedi
        Assert.Equal(created, (await client.GetNexusEndpointAsync(new() { Id = created.Id }, cancellationToken: Ct)).Endpoint);

        await RejectedAsync(StatusCode.AlreadyExists, "error creating Nexus endpoint. Endpoint with name orders already registered",
            async () => await client.CreateNexusEndpointAsync(new() { Spec = Spec("orders") }, cancellationToken: Ct));

        var updated = (await client.UpdateNexusEndpointAsync(new() { Id = created.Id, Version = 1, Spec = Spec("orders-2", queue: "q2") }, cancellationToken: Ct)).Endpoint;
        Assert.Equal((2, "orders-2", "q2"), (updated.Version, updated.Spec.Name, updated.Spec.Target.Worker.TaskQueue));
        Assert.Equal(created.CreatedTime, updated.CreatedTime);
        Assert.NotNull(updated.LastModifiedTime);
        Assert.Null(updated.Spec.Description);
        await RejectedAsync(StatusCode.FailedPrecondition, "nexus endpoint version mismatch. received: 1 expected 2",
            async () => await client.UpdateNexusEndpointAsync(new() { Id = created.Id, Version = 1, Spec = Spec("orders-3") }, cancellationToken: Ct));
        string unknown = Guid.NewGuid().ToString();
        await RejectedAsync(StatusCode.NotFound, $"error updating Nexus endpoint. endpoint ID {unknown} not found",
            async () => await client.UpdateNexusEndpointAsync(new() { Id = unknown, Version = 1, Spec = Spec("x1") }, cancellationToken: Ct));

        var ui = new SeyirApi(new WorkflowServiceClient(channel), client);
        Assert.Equal(updated, Assert.Single(await ui.ListNexusEndpointsAsync(Ct)));

        await client.DeleteNexusEndpointAsync(new() { Id = created.Id, Version = 1 }, cancellationToken: Ct); // sürüm karşılaştırılmaz
        await RejectedAsync(StatusCode.NotFound, $"error deleting nexus endpoint with ID: {created.Id}",
            async () => await client.DeleteNexusEndpointAsync(new() { Id = created.Id, Version = 1 }, cancellationToken: Ct));
        await RejectedAsync(StatusCode.NotFound, $"Nexus endpoint with ID `{created.Id}` not found",
            async () => await client.GetNexusEndpointAsync(new() { Id = created.Id }, cancellationToken: Ct));
    }

    [Fact]
    public async Task Endpoints_are_created_edited_and_deleted_from_the_ui()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = server.OpenChannel();
        var operators = new OperatorServiceClient(channel);
        var api = new SeyirApi(new WorkflowServiceClient(channel), operators, options: new UiOptions(ReadOnly: false));

        var created = await api.CreateNexusEndpointAsync(new(" orders ", "default", " q1 ", "sipariş \"ana\""), Ct);
        Assert.Equal(("orders", "default", "q1"), (created.Spec.Name, created.Spec.Target.Worker.Namespace, created.Spec.Target.Worker.TaskQueue));
        Assert.Equal("\"sipariş \\\"ana\\\"\"", created.Spec.Description.Data.ToStringUtf8()); // CLI'ın yazdığı biçim
        var draft = NexusEndpointDraft.Of(created);
        Assert.Equal(new NexusEndpointDraft("orders", "default", "q1", "sipariş \"ana\""), draft);
        Assert.Equal("Bu ad kullanılıyor", NexusEndpointText.Explain(
            await Assert.ThrowsAsync<RpcException>(() => api.CreateNexusEndpointAsync(draft, Ct))).Title);

        var edited = await api.UpdateNexusEndpointAsync(created, draft with { TaskQueue = "q2" }, Ct);
        Assert.Equal((2, "q2", created.Spec.Description), (edited.Version, edited.Spec.Target.Worker.TaskQueue, edited.Spec.Description));
        Assert.Equal("Endpoint değişmiş", NexusEndpointText.Explain(
            await Assert.ThrowsAsync<RpcException>(() => api.UpdateNexusEndpointAsync(created, draft, Ct))).Title);
        Assert.Null((await api.UpdateNexusEndpointAsync(edited, draft with { Description = " " }, Ct)).Spec.Description);

        // Dış adresli hedef formdan yazılamaz: düzenlemede korunur.
        var external = (await operators.CreateNexusEndpointAsync(new()
        {
            Spec = new EndpointSpec { Name = "outside", Target = new EndpointTarget { External = new EndpointTarget.Types.External { Url = "https://example.test/nexus" } } },
        }, cancellationToken: Ct)).Endpoint;
        var renamed = await api.UpdateNexusEndpointAsync(external, NexusEndpointDraft.Of(external) with { Name = "outside-2" }, Ct);
        Assert.Equal(("outside-2", external.Spec.Target), (renamed.Spec.Name, renamed.Spec.Target));

        await api.DeleteNexusEndpointAsync(edited, Ct);
        Assert.Equal("Endpoint bulunamadı", NexusEndpointText.Explain(
            await Assert.ThrowsAsync<RpcException>(() => api.DeleteNexusEndpointAsync(edited, Ct))).Title);
        Assert.Equal("outside-2", Assert.Single(await api.ListNexusEndpointsAsync(Ct)).Spec.Name);

        var readOnly = new SeyirApi(new WorkflowServiceClient(channel), operators);
        await Assert.ThrowsAsync<InvalidOperationException>(() => readOnly.CreateNexusEndpointAsync(draft, Ct));
        await Assert.ThrowsAsync<InvalidOperationException>(() => readOnly.UpdateNexusEndpointAsync(renamed, draft, Ct));
        await Assert.ThrowsAsync<InvalidOperationException>(() => readOnly.DeleteNexusEndpointAsync(renamed, Ct));
    }

    [Fact]
    public async Task Invalid_requests_are_rejected_with_every_issue()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = server.OpenChannel();
        var client = new OperatorServiceClient(channel);
        Task Create(EndpointSpec? spec) => client.CreateNexusEndpointAsync(new CreateNexusEndpointRequest { Spec = spec }, cancellationToken: Ct).ResponseAsync;
        const string regex = "endpoint name must match the regex: \"^[a-zA-Z][a-zA-Z0-9\\\\-]*[a-zA-Z0-9]$\"";

        await RejectedAsync(StatusCode.InvalidArgument, "endpoint name not set, empty target variant", () => Create(null));
        await RejectedAsync(StatusCode.InvalidArgument, regex, () => Create(Spec("has space")));
        await RejectedAsync(StatusCode.InvalidArgument, regex, () => Create(Spec("orders\n")));
        await RejectedAsync(StatusCode.InvalidArgument, "endpoint name exceeds length limit of 200", () => Create(Spec(new string('a', 201))));
        await RejectedAsync(StatusCode.InvalidArgument, "target namespace not set, invalid target task queue: \"taskQueue is not set\"", () => Create(Spec("orders", "", "")));
        await RejectedAsync(StatusCode.FailedPrecondition, "could not verify namespace referenced by target exists: Namespace absent is not found.",
            () => Create(Spec("orders", "absent")));
        EndpointSpec External(string url) => new() { Name = "ext", Target = new EndpointTarget { External = new EndpointTarget.Types.External { Url = url } } };
        await RejectedAsync(StatusCode.InvalidArgument, "empty target URL", () => Create(External("")));
        await RejectedAsync(StatusCode.InvalidArgument, "invalid target URL scheme: \"ftp\", expected http or https", () => Create(External("ftp://host/x")));
        var large = Spec("orders");
        large.Description = new Payload { Data = Google.Protobuf.ByteString.CopyFrom(new byte[20_001]) };
        await RejectedAsync(StatusCode.InvalidArgument, "description size exceeds limit of 20000", () => Create(large));
        await Create(External("https://example.com/nexus"));

        await RejectedAsync(StatusCode.InvalidArgument, "endpoint ID not set, endpoint version is non-positive",
            async () => await client.DeleteNexusEndpointAsync(new(), cancellationToken: Ct));
        await RejectedAsync(StatusCode.InvalidArgument, "malformed endpoint ID: \"invalid UUID length: 3\"",
            async () => await client.GetNexusEndpointAsync(new() { Id = "abc" }, cancellationToken: Ct));
        await RejectedAsync(StatusCode.InvalidArgument, "page_size is negative",
            async () => await client.ListNexusEndpointsAsync(new() { PageSize = -1 }, cancellationToken: Ct));
        await RejectedAsync(StatusCode.InvalidArgument, "page_size exceeds limit of 1000",
            async () => await client.ListNexusEndpointsAsync(new() { PageSize = 1001 }, cancellationToken: Ct));
    }

    [Fact]
    public async Task Endpoints_are_paged_and_found_by_name()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = server.OpenChannel();
        var client = new OperatorServiceClient(channel);
        for (int i = 0; i < 5; i++)
        {
            await client.CreateNexusEndpointAsync(new() { Spec = Spec($"e{i}") }, cancellationToken: Ct);
        }
        var names = new List<string>();
        var sizes = new List<int>();
        var request = new ListNexusEndpointsRequest { PageSize = 2 };
        do
        {
            var page = await client.ListNexusEndpointsAsync(request, cancellationToken: Ct);
            names.AddRange(page.Endpoints.Select(e => e.Spec.Name));
            sizes.Add(page.Endpoints.Count);
            request.NextPageToken = page.NextPageToken;
        }
        while (!request.NextPageToken.IsEmpty);
        Assert.Equal([2, 2, 1], sizes);
        Assert.Equal(["e0", "e1", "e2", "e3", "e4"], names.Order());

        var found = await client.ListNexusEndpointsAsync(new() { Name = "e3", PageSize = 1 }, cancellationToken: Ct);
        Assert.Equal("e3", Assert.Single(found.Endpoints).Spec.Name);
        Assert.Empty((await client.ListNexusEndpointsAsync(new() { Name = "absent" }, cancellationToken: Ct)).Endpoints);
    }

    [Fact]
    public async Task A_namespace_targeted_by_an_endpoint_cannot_be_deleted()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = server.OpenChannel();
        var client = new OperatorServiceClient(channel);
        string ns = $"target-{Guid.NewGuid():N}";
        await Operator.RegisterNamespaceAsync(await TemporalClient.ConnectAsync(new TemporalClientConnectOptions($"localhost:{server.Port}") { Namespace = ns }), ns);
        var endpoint = (await client.CreateNexusEndpointAsync(new() { Spec = Spec("orders", ns) }, cancellationToken: Ct)).Endpoint;

        await RejectedAsync(StatusCode.FailedPrecondition, "cannot delete a namespace that is a target of a Nexus endpoint orders",
            async () => await client.DeleteNamespaceAsync(new() { Namespace = ns }, cancellationToken: Ct));
        await client.DeleteNexusEndpointAsync(new() { Id = endpoint.Id, Version = 1 }, cancellationToken: Ct);
        Assert.StartsWith(ns + "-deleted-", (await client.DeleteNamespaceAsync(new() { Namespace = ns }, cancellationToken: Ct)).DeletedNamespace, StringComparison.Ordinal);
    }
}
