extern alias protocol;
using Google.Protobuf.WellKnownTypes;
using Grpc.Core;
using Grpc.Net.Client;
using Seyir.Protocol.Admin;
using Seyir.Ui.Services;
using OperatorServiceClient = protocol::Temporalio.Api.OperatorService.V1.OperatorService.OperatorServiceClient;
using StartWorkflowExecutionRequest = protocol::Temporalio.Api.WorkflowService.V1.StartWorkflowExecutionRequest;
using TaskQueue = protocol::Temporalio.Api.TaskQueue.V1.TaskQueue;
using WorkflowServiceClient = protocol::Temporalio.Api.WorkflowService.V1.WorkflowService.WorkflowServiceClient;
using WorkflowType = protocol::Temporalio.Api.Common.V1.WorkflowType;

namespace Seyir.Sdk.Tests;

/// <summary>
/// Arayüzün workflow kuralı akışı (toplu sonlandırma sihirbazı ve kurallar sayfası) gerçek sunucuya karşı: askıya al ve
/// başlatmayı engelle, düğümlere yayılma, sayım, toplu sonlandırma, uzatma ve kaldırma; salt-okunur ayar ve metinler.
/// </summary>
public sealed class UiRulesTests
{
    [Fact]
    public async Task A_filter_is_held_blocked_terminated_and_released_from_the_ui()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = GrpcChannel.ForAddress($"http://localhost:{server.Port}");
        var service = new WorkflowServiceClient(channel);
        var options = new UiOptions(ReadOnly: false);
        var api = new SeyirApi(service, new OperatorServiceClient(channel), options: options);
        var rules = new RulesApi(new AdminService.AdminServiceClient(channel), options);
        string type = "UiHold" + Guid.NewGuid().ToString("N");
        StartWorkflowExecutionRequest Start(string id) => new()
        {
            Namespace = "default", WorkflowId = id, WorkflowType = new WorkflowType { Name = type },
            TaskQueue = new TaskQueue { Name = "q-" + type }, RequestId = Guid.NewGuid().ToString(),
        };
        await Within(async () =>
        {
            for (int i = 0; i < 3; i++)
            {
                await service.StartWorkflowExecutionAsync(Start($"{type}-{i}"), cancellationToken: Ct);
            }
            string filter = new WorkflowFilter(Type: type).Build(DateTimeOffset.UtcNow);
            await Until(async () => await api.CountWorkflowsAsync("default", RuleText.RunningQuery(filter), Ct) == 3);

            var rule = await rules.CreateAsync("default", "ui-rule-1", new RuleDraft(filter, Hold: true, BlockStart: true, TimeSpan.FromHours(1), ""), Ct);
            Assert.Equal("Askıya al + Yeni başlatmayı engelle", RuleText.Actions(rule));
            Assert.Equal("Arayüzden toplu sonlandırma.", rule.Reason);
            var spread = await rules.SpreadAsync(rule.Version, Ct);
            Assert.True(spread.Complete, RuleText.Spread(spread));
            Assert.Equal(3, (await rules.DescribeAsync("default", rule.Id, Ct)).Running);
            Assert.Equal(rule.Id, Assert.Single((await rules.ListAsync("default", Ct)).Rules).Id);

            var blocked = await Assert.ThrowsAsync<RpcException>(async () => await service.StartWorkflowExecutionAsync(Start($"{type}-new"), cancellationToken: Ct));
            Assert.Equal(StatusCode.FailedPrecondition, blocked.StatusCode);
            Assert.Contains(rule.Id, UiErrors.Of(blocked), StringComparison.Ordinal);

            // "Hepsini sonlandır": kurala uyan çalışanlar batch ile; sonlandırma kuralı deler.
            await api.StartBatchAsync("default", new BatchDraft(BatchKind.Terminate, RuleText.RunningQuery(rule.Query), "kural"), Guid.NewGuid().ToString(), Ct);
            await Until(async () => await api.CountWorkflowsAsync("default", RuleText.RunningQuery(filter), Ct) == 0);

            var extended = await rules.ExtendAsync("default", rule.Id, TimeSpan.FromHours(2), Ct);
            Assert.True(extended.ExpiresAt.ToDateTimeOffset() > rule.ExpiresAt.ToDateTimeOffset());
            await rules.DeleteAsync("default", rule.Id, Ct);
            Assert.Empty((await rules.ListAsync("default", Ct)).Rules);
            await service.StartWorkflowExecutionAsync(Start($"{type}-after"), cancellationToken: Ct); // kural kalkınca başlatma geçer
        });
    }

    [Fact]
    public async Task A_read_only_ui_lists_rules_but_does_not_change_them()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = GrpcChannel.ForAddress($"http://localhost:{server.Port}");
        var rules = new RulesApi(new AdminService.AdminServiceClient(channel));
        Assert.True(rules.ReadOnly);
        Assert.Empty((await rules.ListAsync("default", Ct)).Rules);
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            rules.CreateAsync("default", "x", new RuleDraft("WorkflowType = 'A'", true, false, TimeSpan.FromHours(1), ""), Ct));
        await Assert.ThrowsAsync<InvalidOperationException>(() => rules.DeleteAsync("default", "x", Ct));
        await Assert.ThrowsAsync<InvalidOperationException>(() => rules.ExtendAsync("default", "x", TimeSpan.FromHours(1), Ct));
    }

    [Fact]
    public void Rule_texts_and_estimates()
    {
        Assert.Equal("ExecutionStatus IN ('Running', 'Paused') AND (WorkflowType = 'A')", RuleText.RunningQuery(" WorkflowType = 'A' "));
        Assert.Equal("hemen", RuleText.Estimate(0));
        Assert.Null(RuleText.Estimate(null));
        Assert.Equal(UiClock.Brief(TimeSpan.FromSeconds(273)), RuleText.Estimate(1_500_000)); // tavansız: 1,5 M / 5500 ≈ 273 sn
        Assert.Equal(UiClock.Brief(TimeSpan.FromSeconds(600)), RuleText.Estimate(1_500_000, RuleText.SuggestedBatchRate));
        Assert.Equal(UiClock.Brief(TimeSpan.FromSeconds(1)), RuleText.Estimate(1, 1000));

        var cluster = new DescribeClusterResponse
        {
            Members = { new MemberInfo { NodeId = "a", RulesVersion = 5 }, new MemberInfo { NodeId = "b", RulesVersion = 4 }, new MemberInfo { NodeId = "c" } },
        };
        var spread = RuleText.SpreadOf(cluster, 5);
        Assert.Equal(new RuleSpread(1, 3), spread);
        Assert.False(spread.Complete);
        Assert.True(RuleText.SpreadOf(cluster, 4) is { Applied: 2 });
        Assert.Equal("1/3 düğüm uyguladı", RuleText.Spread(spread));

        var now = new DateTimeOffset(2026, 12, 11, 12, 0, 0, TimeSpan.Zero);
        var rule = new WorkflowRuleInfo { ExpiresAt = Timestamp.FromDateTimeOffset(now.AddMinutes(90)), Actions = { WorkflowRuleAction.Hold } };
        Assert.Equal(UiClock.Brief(TimeSpan.FromMinutes(90)), RuleText.Remaining(rule, now));
        Assert.Equal("doldu", RuleText.Remaining(rule, now.AddHours(2)));
        Assert.True(RuleText.Holds(rule));
        Assert.False(RuleText.Blocks(rule));
    }

    private static async Task Until(Func<Task<bool>> condition)
    {
        while (!await condition())
        {
            await Task.Delay(100, Ct);
        }
    }
}
