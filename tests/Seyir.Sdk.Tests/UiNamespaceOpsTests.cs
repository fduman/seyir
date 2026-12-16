extern alias protocol;
using Grpc.Core;
using protocol::Temporalio.Api.Enums.V1;
using Seyir.Ui.Services;
using OperatorServiceClient = protocol::Temporalio.Api.OperatorService.V1.OperatorService.OperatorServiceClient;
using WorkflowServiceClient = protocol::Temporalio.Api.WorkflowService.V1.WorkflowService.WorkflowServiceClient;

namespace Seyir.Sdk.Tests;

/// <summary>Arayüzden namespace ve search attribute yönetimi (gerçek sunucuya karşı).</summary>
public sealed class UiNamespaceOpsTests
{
    private static SeyirApi Api(Grpc.Net.Client.GrpcChannel channel, bool readOnly = false) =>
        new(new WorkflowServiceClient(channel), new OperatorServiceClient(channel), options: new UiOptions(ReadOnly: readOnly));

    [Fact]
    public async Task Namespaces_are_created_edited_and_deleted_from_the_ui()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = server.OpenChannel();
        var api = Api(channel);

        await api.RegisterNamespaceAsync(new(" siparis ", "36h", "Siparişler", "ekip@example.com"), Ct);
        var created = await api.DescribeNamespaceAsync("siparis", Ct);
        var draft = NamespaceDraft.Of(created);
        Assert.Equal(new NamespaceDraft("siparis", "36h", "Siparişler", "ekip@example.com"), draft);

        var duplicate = await Assert.ThrowsAsync<RpcException>(() => api.RegisterNamespaceAsync(new("siparis", "3d", "", ""), Ct));
        Assert.Equal("Bu ad kullanılıyor", NamespaceOpText.Explain(duplicate).Title);

        // Yalnızca değişen alan gider: aradaki başka değişiklik (açıklama) korunur.
        await api.UpdateNamespaceAsync(draft, draft with { Description = "Yeni açıklama" }, Ct);
        await api.UpdateNamespaceAsync(draft, draft with { Retention = "7d" }, Ct);
        Assert.Equal(draft with { Description = "Yeni açıklama", Retention = "7d" }, NamespaceDraft.Of(await api.DescribeNamespaceAsync("siparis", Ct)));

        await api.DeleteNamespaceAsync(created.NamespaceInfo.Id, Ct);
        Assert.DoesNotContain(await api.ListNamespacesAsync(Ct), n => n.Name == "siparis");
        var recent = await Assert.ThrowsAsync<RpcException>(() => api.RegisterNamespaceAsync(draft, Ct));
        Assert.Contains("deleted recently", NamespaceOpText.Explain(recent).Detail, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("")]
    [InlineData("59m")]
    [InlineData("üç gün")]
    public void Retention_is_checked_before_the_request(string retention) =>
        Assert.Throws<FormatException>(() => new NamespaceDraft("x", retention, "", "").ParseRetention());

    [Fact]
    public async Task Search_attributes_are_added_and_removed_from_the_ui()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = server.OpenChannel();
        var api = Api(channel);
        foreach (var (type, _) in SeyirApi.SearchAttributeTypes)
        {
            await api.AddSearchAttributeAsync("default", $" Alan{type} ", type, Ct);
        }
        var custom = (await api.SearchAttributesAsync("default", Ct)).CustomAttributes;
        Assert.All(SeyirApi.SearchAttributeTypes, t => Assert.Equal(t.Type, custom[$"Alan{t.Type}"]));

        var conflict = await Assert.ThrowsAsync<RpcException>(() => api.AddSearchAttributeAsync("default", "AlanKeyword", IndexedValueType.Int, Ct));
        Assert.Contains("already registered", NamespaceOpText.Explain(conflict).Detail, StringComparison.Ordinal);

        await api.RemoveSearchAttributeAsync("default", "AlanKeyword", Ct);
        custom = (await api.SearchAttributesAsync("default", Ct)).CustomAttributes;
        Assert.False(custom.ContainsKey("AlanKeyword"));
        Assert.True(custom.ContainsKey("AlanInt"));
    }

    [Fact]
    public async Task A_read_only_ui_changes_nothing()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = server.OpenChannel();
        var api = Api(channel, readOnly: true);
        await Assert.ThrowsAsync<InvalidOperationException>(() => api.RegisterNamespaceAsync(new("x", "3d", "", ""), Ct));
        await Assert.ThrowsAsync<InvalidOperationException>(() => api.UpdateNamespaceAsync(NamespaceDraft.New, NamespaceDraft.New, Ct));
        await Assert.ThrowsAsync<InvalidOperationException>(() => api.DeleteNamespaceAsync(Guid.NewGuid().ToString(), Ct));
        await Assert.ThrowsAsync<InvalidOperationException>(() => api.AddSearchAttributeAsync("default", "x", IndexedValueType.Int, Ct));
        await Assert.ThrowsAsync<InvalidOperationException>(() => api.RemoveSearchAttributeAsync("default", "x", Ct));
    }
}
