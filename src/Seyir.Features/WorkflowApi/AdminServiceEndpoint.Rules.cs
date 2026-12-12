using Grpc.Core;
using Seyir.Core;
using Seyir.Core.Rules;
using Seyir.Core.Visibility;
using Seyir.Protocol.Admin;
using StoredRule = Seyir.Protocol.Persistence.WorkflowRule;
using StoredRules = Seyir.Protocol.Persistence.WorkflowRuleSet;
using BrokenWorkflowRule = Seyir.Protocol.Persistence.BrokenWorkflowRule;

namespace Seyir.Features.WorkflowApi;

// Workflow kuralları: istek doğrulanır, küme ayarlarına yazılır (WorkflowRuleStore), bu düğümde hemen yürürlüğe girer ve diğer
// düğümlere bildirilir. Her düğüm cevaplayabilir; istek iletilmez.
public sealed partial class AdminServiceEndpoint
{
    public override Task<CreateWorkflowRuleResponse> CreateWorkflowRule(CreateWorkflowRuleRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        return RunAsync(context, async ct =>
        {
            if (request.Actions.Any(a => a is not (WorkflowRuleAction.Hold or WorkflowRuleAction.BlockStart)))
            {
                throw new WorkflowRuleRequestException("Unknown workflow rule action.");
            }
            var realm = await RealmOfAsync(request.Namespace, ct);
            var (rule, set) = await node.RuleStore.CreateAsync(realm, request.Id, request.RequestId, request.Query, request.Actions.Contains(WorkflowRuleAction.Hold),
                request.Actions.Contains(WorkflowRuleAction.BlockStart), TtlOf(request.Ttl), request.Reason, request.Identity, ct);
            await node.RulesChangedAsync(set);
            return new CreateWorkflowRuleResponse { Rule = await ToWireAsync(rule, ct) };
        });
    }

    public override Task<ListWorkflowRulesResponse> ListWorkflowRules(ListWorkflowRulesRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        return RunAsync(context, async ct =>
        {
            string? realm = request.Namespace.Length > 0 ? (await RealmOfAsync(request.Namespace, ct)).ToString() : null;
            var set = await node.RuleStore.LoadAsync(ct);
            var response = new ListWorkflowRulesResponse { Version = set.Version };
            foreach (var rule in set.Rules.Where(r => realm is null || r.RealmId == realm))
            {
                response.Rules.Add(await ToWireAsync(rule, ct));
            }
            // Namespace'i okunamayan bozuk kural her namespace'in listesinde görünür: silinebilsin.
            foreach (var broken in set.BrokenRules.Where(r => realm is null || r.RealmId.Length == 0 || r.RealmId == realm))
            {
                response.Rules.Add(await ToWireAsync(broken, ct));
            }
            return response;
        });
    }

    public override Task<DescribeWorkflowRuleResponse> DescribeWorkflowRule(DescribeWorkflowRuleRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        return RunAsync(context, async ct =>
        {
            var realm = await RealmOfAsync(request.Namespace, ct);
            StoredRules set = await node.RuleStore.LoadAsync(ct);
            if (WorkflowRuleStore.FindBroken(set, realm, request.Id) is { } broken)
            {
                return new DescribeWorkflowRuleResponse { Rule = await ToWireAsync(broken, ct) };
            }
            var rule = WorkflowRuleStore.Find(set, realm, request.Id);
            var response = new DescribeWorkflowRuleResponse { Rule = await ToWireAsync(rule, ct) };
            if (!rule.ActivityPause && await node.CountRunningAsync(rule, ct) is { } running)
            {
                response.RunningWorkflows = running;
            }
            return response;
        });
    }

    public override Task<DeleteWorkflowRuleResponse> DeleteWorkflowRule(DeleteWorkflowRuleRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        return RunAsync(context, async ct =>
        {
            var set = await node.RuleStore.DeleteAsync(await RealmOfAsync(request.Namespace, ct), request.Id, ct);
            await node.RulesChangedAsync(set);
            return new DeleteWorkflowRuleResponse { Version = set.Version };
        });
    }

    public override Task<ExtendWorkflowRuleResponse> ExtendWorkflowRule(ExtendWorkflowRuleRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        return RunAsync(context, async ct =>
        {
            var realm = await RealmOfAsync(request.Namespace, ct);
            var (rule, set) = await node.RuleStore.ExtendAsync(realm, request.Id, TtlOf(request.Ttl), ct);
            await node.RulesChangedAsync(set);
            return new ExtendWorkflowRuleResponse { Rule = await ToWireAsync(rule, ct) };
        });
    }

    /// <summary>Kural hatalarını gRPC durumlarına çevirir.</summary>
    private static async Task<T> RunAsync<T>(ServerCallContext context, Func<CancellationToken, Task<T>> run)
    {
        try
        {
            return await run(context.CancellationToken);
        }
        catch (Exception ex) when (ex is WorkflowRuleRequestException or VisibilityQueryException)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, ex.Message));
        }
        catch (WorkflowRuleNotFoundException ex)
        {
            throw new RpcException(new Status(StatusCode.NotFound, ex.Message));
        }
        catch (WorkflowRuleExistsException ex)
        {
            throw new RpcException(new Status(StatusCode.AlreadyExists, ex.Message));
        }
        catch (TimeoutException ex)
        {
            throw new RpcException(new Status(StatusCode.Unavailable, ex.Message));
        }
        catch (Exception ex) when (ex is not RpcException && NamespaceErrors.ToRpc(ex) is { } rpc)
        {
            throw rpc;
        }
    }

    private async ValueTask<RealmId> RealmOfAsync(string ns, CancellationToken ct)
    {
        string name = ns.Length > 0 ? ns : "default";
        return (await node.Namespaces.FindAsync(name, ct)
            ?? throw new RpcException(new Status(StatusCode.NotFound, $"Namespace {name} is not found."))).Id;
    }

    private static TimeSpan TtlOf(Google.Protobuf.WellKnownTypes.Duration? ttl)
    {
        try
        {
            return ttl?.ToTimeSpan() ?? TimeSpan.Zero; // verilmemiş: süre zorunlu hatası
        }
        catch (InvalidOperationException)
        {
            throw new WorkflowRuleRequestException("TTL is not a valid duration.");
        }
    }

    private async ValueTask<WorkflowRuleInfo> ToWireAsync(BrokenWorkflowRule rule, CancellationToken ct) => new()
    {
        Id = rule.Id,
        Namespace = rule.RealmId.Length == 0 ? ""
            : (await node.Namespaces.FindAsync(new RealmId(Guid.ParseExact(rule.RealmId, "N")), ct))?.Name ?? rule.RealmId,
        Broken = true,
        BrokenReason = rule.Error,
    };

    private async ValueTask<WorkflowRuleInfo> ToWireAsync(StoredRule rule, CancellationToken ct)
    {
        var realm = new RealmId(Guid.ParseExact(rule.RealmId, "N"));
        var info = new WorkflowRuleInfo
        {
            Id = rule.Id,
            Namespace = (await node.Namespaces.FindAsync(realm, ct))?.Name ?? rule.RealmId, // namespace silinmişse kimliği
            Query = rule.Query,
            CreatedAt = rule.CreatedAt,
            CreatedBy = rule.CreatedBy,
            ExpiresAt = rule.ExpiresAt,
            Reason = rule.Reason,
            Version = rule.Version,
        };
        if (rule.Hold)
        {
            info.Actions.Add(WorkflowRuleAction.Hold);
        }
        if (rule.BlockStart)
        {
            info.Actions.Add(WorkflowRuleAction.BlockStart);
        }
        if (rule.ActivityPause)
        {
            info.Actions.Add(WorkflowRuleAction.ActivityPause);
            info.ActivityPredicate = rule.ActivityPredicate;
        }
        return info;
    }
}
