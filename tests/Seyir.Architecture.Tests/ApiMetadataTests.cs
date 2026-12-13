using Google.Protobuf.Reflection;
using Seyir.Features.WorkflowApi;

namespace Seyir.Architecture.Tests;

/// <summary>
/// Yetkilendirme tablosu (<see cref="ApiMetadata"/>) sunulan servislerle eşit kalmalı: yeni bir RPC eklenip tabloya
/// girmezse yetkilendirme onu reddeder (fail closed), bu test de onu hemen yakalar.
/// </summary>
public sealed class ApiMetadataTests
{
    private static readonly ServiceDescriptor[] Services =
    [
        Temporalio.Api.WorkflowService.V1.WorkflowService.Descriptor,
        Temporalio.Api.OperatorService.V1.OperatorService.Descriptor,
        Protocol.Admin.AdminService.Descriptor,
        Protocol.Node.NodeService.Descriptor,
    ];

    private static IEnumerable<(string Name, MethodDescriptor Method)> Methods() =>
        Services.SelectMany(s => s.Methods.Select(m => ($"/{s.FullName}/{m.Name}", m)));

    [Fact]
    public void Every_served_rpc_has_an_entry_and_every_entry_is_served()
    {
        var served = Methods().Select(m => m.Name).ToHashSet(StringComparer.Ordinal);
        Assert.All(served, name => Assert.True(ApiMetadata.Get(name).IsKnown, $"{name} ApiMetadata tablosunda yok"));
        // Tablodaki fazlalık da yanlıştır (yeniden adlandırılmış ya da kaldırılmış RPC); sağlık denetimi ayrı servis.
        Assert.All(ApiMetadata.All.Keys.Where(k => k != ApiMetadata.HealthCheck),
            name => Assert.True(served.Contains(name), $"{name} hiçbir serviste yok"));
        Assert.All(ApiMetadata.All.Values, m => Assert.True(m.Access != ApiAccess.Unknown && m.Polling != ApiPolling.Unknown));
    }

    [Fact]
    public void Prefixes_match_the_generated_service_names()
    {
        Assert.Equal(ApiMetadata.WorkflowServicePrefix, $"/{Services[0].FullName}/");
        Assert.Equal(ApiMetadata.OperatorServicePrefix, $"/{Services[1].FullName}/");
        Assert.Equal(ApiMetadata.AdminServicePrefix, $"/{Services[2].FullName}/");
        Assert.Equal(ApiMetadata.NodeServicePrefix, $"/{Services[3].FullName}/");
    }

    [Fact]
    public void Unknown_methods_are_denied_and_only_health_and_system_info_are_always_allowed()
    {
        Assert.False(ApiMetadata.Get("/temporal.api.workflowservice.v1.WorkflowService/NoSuchMethod").IsKnown);
        Assert.False(ApiMetadata.Get("/grpc.health.v1.Health/Watch").IsKnown);
        Assert.False(ApiMetadata.Get("").IsKnown);
        Assert.False(ApiMetadata.Get(null!).IsKnown);
        Assert.Equal(
            [ApiMetadata.HealthCheck, ApiMetadata.WorkflowServicePrefix + "GetSystemInfo"],
            ApiMetadata.All.Where(e => e.Value.AlwaysAllowed).Select(e => e.Key).Order(StringComparer.Ordinal));
        // NodeService yalnız iç port.
        Assert.All(Methods().Where(m => m.Name.StartsWith(ApiMetadata.NodeServicePrefix, StringComparison.Ordinal)),
            m => Assert.Equal(ApiScope.Internal, ApiMetadata.Get(m.Name).Scope));
        Assert.DoesNotContain(ApiMetadata.All, e => e.Value.Scope == ApiScope.Internal && !e.Key.StartsWith(ApiMetadata.NodeServicePrefix, StringComparison.Ordinal));
    }

    [Fact]
    public void Namespace_scoped_requests_carry_a_namespace_or_declare_how_it_is_resolved()
    {
        foreach (var (name, method) in Methods().Where(m => ApiMetadata.Get(m.Name).Scope == ApiScope.Namespace))
        {
            bool hasNamespace = method.InputType.FindFieldByName("namespace") is { FieldType: FieldType.String, IsRepeated: false };
            bool custom = ApiMetadata.CustomNamespaceResolvers.ContainsKey(name) || ApiMetadata.TaskTokenMethods.Contains(name);
            Assert.True(hasNamespace || custom, $"{name}: istekte namespace alanı yok ve çözümleyici bildirilmemiş");
        }
        Assert.All(ApiMetadata.CustomNamespaceResolvers.Keys, name => Assert.Equal(ApiScope.Namespace, ApiMetadata.Get(name).Scope));
    }

    [Fact]
    public void Cluster_scoped_requests_have_no_namespace_field()
    {
        // Temporal kuralı: küme kapsamlı isteğin namespace alanı olmaz (olsaydı yetki namespace rolüyle verilebilirdi).
        Assert.All(Methods().Where(m => ApiMetadata.Get(m.Name).Scope == ApiScope.Cluster),
            m => Assert.Null(m.Method.InputType.FindFieldByName("namespace")));
    }

    [Fact]
    public void Task_token_methods_are_exactly_the_requests_with_a_task_token()
    {
        // Yeni bir jetonlu RPC eklenirse jetonun namespace denetimi ona da uygulanmalı (ReadLiveTokenAsync).
        var withToken = Methods().Where(m => m.Method.InputType.FindFieldByName("task_token") is not null).Select(m => m.Name)
            .Order(StringComparer.Ordinal);
        Assert.Equal(ApiMetadata.TaskTokenMethods.Order(StringComparer.Ordinal), withToken);
    }
}
