using Google.Protobuf.WellKnownTypes;
using Grpc.Core;
using Seyir.Core.Flows;
using Seyir.Core.Rules;
using Seyir.Core.Visibility;
using Temporalio.Api.Rules.V1;
using Temporalio.Api.WorkflowService.V1;
using StoredRule = Seyir.Protocol.Persistence.WorkflowRule;

namespace Seyir.Features.WorkflowApi;

/// <summary>
/// Temporal'ın workflow rule RPC'leri (deneysel): <c>CreateWorkflowRule</c>, <c>DescribeWorkflowRule</c>,
/// <c>DeleteWorkflowRule</c>, <c>ListWorkflowRules</c>, <c>TriggerWorkflowRule</c>. Kurallar Seyir'in kendi workflow
/// kurallarıyla (AdminService, <c>HOLD</c>/<c>BLOCK_START</c>) aynı küme kaydında tutulur. Temporal'ın desteklediği tek
/// kural türü uygulanır: <c>activity_start</c> tetikleyicisi + <c>activity_pause</c> eylemi. Seyir'e özgü kurallar bu
/// API'de eylemsiz ve tetikleyicisiz görünür (eylemleri açıklamada); buradan silinebilirler. Hata kodları Temporal'ınki gibi:
/// yinelenen ya da bulunamayan kimlik de InvalidArgument'tır.
/// </summary>
public sealed partial class WorkflowServiceEndpoint
{
    public override Task<CreateWorkflowRuleResponse> CreateWorkflowRule(CreateWorkflowRuleRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        return RuleCallAsync(context, async ct =>
        {
            var spec = request.Spec ?? throw new WorkflowRuleRequestException("Rule Specification is not set.");
            if (spec.Id.Length == 0)
            {
                throw new WorkflowRuleRequestException("Workflow Rule ID is not set.");
            }
            var (predicate, expiresAt) = CheckSpec(spec);
            var realm = await RealmAsync(request.Namespace, context);
            // Temporal force_scan'i saklar ama uygulamaz (toplu iş başlatmaz, job_id boş); Seyir de yok sayar.
            var (rule, set) = await node.RuleStore.CreateActivityPauseAsync(realm, spec.Id, request.RequestId, spec.VisibilityQuery, predicate,
                expiresAt, request.Description, request.Identity, ct);
            await node.RulesChangedAsync(set);
            return new CreateWorkflowRuleResponse { Rule = ToTemporal(rule) };
        });
    }

    public override Task<DescribeWorkflowRuleResponse> DescribeWorkflowRule(DescribeWorkflowRuleRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        return RuleCallAsync(context, async ct =>
        {
            RequireRuleId(request.RuleId);
            var realm = await RealmAsync(request.Namespace, context);
            var set = await node.RuleStore.LoadAsync(ct);
            if (WorkflowRuleStore.FindBroken(set, realm, request.RuleId) is { } broken)
            {
                return new DescribeWorkflowRuleResponse { Rule = Broken(broken) };
            }
            return new DescribeWorkflowRuleResponse { Rule = ToTemporal(WorkflowRuleStore.Find(set, realm, request.RuleId)) };
        });
    }

    public override Task<DeleteWorkflowRuleResponse> DeleteWorkflowRule(DeleteWorkflowRuleRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        return RuleCallAsync(context, async ct =>
        {
            RequireRuleId(request.RuleId);
            var realm = await RealmAsync(request.Namespace, context);
            var set = await node.RuleStore.DeleteAsync(realm, request.RuleId, ct);
            await node.RulesChangedAsync(set);
            return new DeleteWorkflowRuleResponse();
        });
    }

    /// <summary>Namespace'in bütün kuralları tek sayfada (Temporal da sayfalamaz; next_page_token yok sayılır).</summary>
    public override Task<ListWorkflowRulesResponse> ListWorkflowRules(ListWorkflowRulesRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        return RuleCallAsync(context, async ct =>
        {
            string realm = (await RealmAsync(request.Namespace, context)).ToString();
            var set = await node.RuleStore.LoadAsync(ct);
            var response = new ListWorkflowRulesResponse();
            response.Rules.AddRange(set.Rules.Where(r => r.RealmId == realm).Select(ToTemporal));
            response.Rules.AddRange(set.BrokenRules.Where(r => r.RealmId.Length == 0 || r.RealmId == realm).Select(Broken));
            return response;
        });
    }

    /// <summary>
    /// Kuralı tek bir workflow'un bekleyen activity'lerine hemen uygular (kayıtlı kural kimliği ya da kaydedilmeyen bir
    /// tanım). Temporal bu RPC'yi tanımlar ama uygulamaz (Unimplemented). <c>applied</c>: en az bir activity duraklatıldı.
    /// </summary>
    public override Task<TriggerWorkflowRuleResponse> TriggerWorkflowRule(TriggerWorkflowRuleRequest request, ServerCallContext context) =>
        RoutedAsync(context, () => TriggerWorkflowRuleLocalAsync(request, context), (client, options) => client.TriggerWorkflowRuleAsync(request, options));

    private Task<TriggerWorkflowRuleResponse> TriggerWorkflowRuleLocalAsync(TriggerWorkflowRuleRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        return RuleCallAsync(context, async ct =>
        {
            var realm = await RealmAsync(request.Namespace, context);
            StoredRule stored;
            switch (request.RuleCase)
            {
                case TriggerWorkflowRuleRequest.RuleOneofCase.Id:
                    RequireRuleId(request.Id);
                    stored = WorkflowRuleStore.Find(await node.RuleStore.LoadAsync(ct), realm, request.Id);
                    if (!stored.ActivityPause)
                    {
                        throw new WorkflowRuleRequestException(
                            $"Workflow rule {request.Id} has no activity_pause action; only activity rules can be triggered.");
                    }
                    break;
                case TriggerWorkflowRuleRequest.RuleOneofCase.Spec:
                    var (predicate, _) = CheckSpec(request.Spec, ignoreExpiration: true);
                    stored = new StoredRule
                    {
                        Id = request.Spec.Id, // Temporal: kimlik ve bitiş tetiklemede kullanılmaz; duraklatma bilgisinde görünür
                        RealmId = realm.ToString(),
                        Query = request.Spec.VisibilityQuery,
                        ActivityPause = true,
                        ActivityPredicate = predicate,
                        CreatedAt = Timestamp.FromDateTimeOffset(DateTimeOffset.UtcNow),
                        CreatedBy = request.Identity,
                    };
                    break;
                default:
                    throw new WorkflowRuleRequestException("Either rule ID or rule specification is required.");
            }
            var rule = WorkflowRuleBook.ToActivityRule(stored);
            bool applied = false;
            var result = await UpdateExecutionAsync(request.Namespace, request.Execution, "",
                (m, now) => m.TriggerActivityRule(rule, now, out applied), context);
            return result.Status switch
            {
                FlowCallStatus.Ok => new TriggerWorkflowRuleResponse { Applied = applied },
                FlowCallStatus.Invalid => throw new RpcException(new Status(StatusCode.NotFound, "workflow execution not found")),
                _ => throw ExecutionFailure(result.Status),
            };
        });
    }

    /// <summary>
    /// Tanımı denetler: <c>activity_start</c> tetikleyicisi ve en az bir <c>activity_pause</c> eylemi gerekir (Temporal bunları
    /// denetlemez, böyle kural hiçbir şeye uymaz). Koşul ve sorgu oluşturulurken derlenir.
    /// </summary>
    private static (string Predicate, DateTimeOffset? ExpiresAt) CheckSpec(WorkflowRuleSpec spec, bool ignoreExpiration = false)
    {
        if (spec is null)
        {
            throw new WorkflowRuleRequestException("Rule Specification is not set.");
        }
        if (spec.TriggerCase != WorkflowRuleSpec.TriggerOneofCase.ActivityStart)
        {
            throw new WorkflowRuleRequestException("Workflow rule trigger is not set; only activity_start is supported.");
        }
        if (spec.Actions.Count == 0 || spec.Actions.Any(a => a.VariantCase != WorkflowRuleAction.VariantOneofCase.ActivityPause))
        {
            throw new WorkflowRuleRequestException("Workflow rule actions must be activity_pause.");
        }
        DateTimeOffset? expiresAt = null;
        if (!ignoreExpiration && spec.ExpirationTime is { } expiration)
        {
            expiresAt = expiration.ToDateTimeOffset();
        }
        return (spec.ActivityStart.Predicate, expiresAt);
    }

    private static void RequireRuleId(string id)
    {
        if (string.IsNullOrEmpty(id))
        {
            throw new WorkflowRuleRequestException("Workflow Rule ID is not set.");
        }
    }

    /// <summary>Saklanan kuralın Temporal görünümü. Seyir'e özgü eylemler Temporal'da yoktur: açıklamada yazılır.</summary>
    internal static WorkflowRule ToTemporal(StoredRule rule)
    {
        ArgumentNullException.ThrowIfNull(rule);
        var spec = new WorkflowRuleSpec { Id = rule.Id, VisibilityQuery = rule.Query, ExpirationTime = rule.ExpiresAt };
        string description = rule.Reason;
        if (rule.ActivityPause)
        {
            spec.ActivityStart = new WorkflowRuleSpec.Types.ActivityStartingTrigger { Predicate = rule.ActivityPredicate };
            spec.Actions.Add(new WorkflowRuleAction { ActivityPause = new WorkflowRuleAction.Types.ActionActivityPause() });
        }
        else
        {
            string actions = string.Join(", ", new[] { rule.Hold ? "HOLD" : null, rule.BlockStart ? "BLOCK_START" : null }.OfType<string>());
            description = $"[Seyir workflow rule: {actions}]" + (rule.Reason.Length > 0 ? " " + rule.Reason : "");
        }
        return new WorkflowRule { Spec = spec, CreateTime = rule.CreatedAt, CreatedByIdentity = rule.CreatedBy, Description = description };
    }

    private static WorkflowRule Broken(Protocol.Persistence.BrokenWorkflowRule rule) => new()
    {
        Spec = new WorkflowRuleSpec { Id = rule.Id },
        Description = $"[Seyir: unreadable rule, it applies to nothing and can only be deleted] {rule.Error}",
    };

    /// <summary>Kural hatalarını Temporal'ın gRPC durumlarına çevirir (yinelenen ve bulunamayan kimlik InvalidArgument).</summary>
    private static async Task<T> RuleCallAsync<T>(ServerCallContext context, Func<CancellationToken, Task<T>> run)
    {
        try
        {
            return await run(context.CancellationToken);
        }
        catch (Exception ex) when (ex is WorkflowRuleRequestException or VisibilityQueryException)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, ex.Message));
        }
        catch (WorkflowRuleNotFoundException)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "Workflow Rule with this ID not Found."));
        }
        catch (WorkflowRuleExistsException)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "Workflow Rule with this ID already exists."));
        }
        catch (TimeoutException ex)
        {
            throw new RpcException(new Status(StatusCode.Unavailable, ex.Message));
        }
    }
}
