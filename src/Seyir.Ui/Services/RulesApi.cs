using System.Globalization;
using Google.Protobuf.WellKnownTypes;
using Seyir.Protocol.Admin;

namespace Seyir.Ui.Services;

/// <summary>Kuralın düğümlere yayılması: kuralı uygulayan ve ulaşılan düğümler.</summary>
/// <param name="Applied">Kuralın sürümüne ulaşmış düğümler.</param>
/// <param name="Total">Canlı üyeler (ulaşılamayanlar dahil: onları uygulamamış sayarız).</param>
public sealed record RuleSpread(int Applied, int Total)
{
    public bool Complete => Total > 0 && Applied >= Total;
}

/// <summary>Arayüzden konan bir kural.</summary>
/// <param name="Hold">Uyan çalışan workflow'ları durdur.</param>
/// <param name="BlockStart">Uyan yeni başlatmaları reddet.</param>
public sealed record RuleDraft(string Query, bool Hold, bool BlockStart, TimeSpan Ttl, string Reason);

/// <summary>
/// Workflow kuralları (<c>seyir.admin.v1</c>: durdurma ve yeni başlatmayı engelleme). Okuyan çağrılar her zaman, değiştirenler
/// yalnızca salt-okunur kapalıyken (<see cref="UiOptions.ReadOnly"/>) sunucuya gider.
/// </summary>
public sealed class RulesApi(AdminService.AdminServiceClient admin, UiOptions? options = null, TimeSpan? timeout = null)
{
    private readonly bool _readOnly = (options ?? new UiOptions()).ReadOnly;

    public bool ReadOnly => _readOnly;

    private DateTime Deadline => DateTime.UtcNow + (timeout ?? SeyirApi.DefaultTimeout);

    private void RequireWritable()
    {
        if (_readOnly)
        {
            throw new InvalidOperationException("Arayüz salt-okunur (Seyir:Ui:ReadOnly); işlemler kapalı.");
        }
    }

    /// <summary>Namespace'in kuralları (süresi dolanlar sunucuda düşer) ve küme sürümü.</summary>
    public async Task<ListWorkflowRulesResponse> ListAsync(string ns, CancellationToken ct) =>
        await admin.ListWorkflowRulesAsync(new ListWorkflowRulesRequest { Namespace = ns }, deadline: Deadline, cancellationToken: ct);

    /// <summary>Kural ve ona uyan çalışan workflow sayısı (görünürlükten; yoksa null).</summary>
    public async Task<(WorkflowRuleInfo Rule, long? Running)> DescribeAsync(string ns, string id, CancellationToken ct)
    {
        var response = await admin.DescribeWorkflowRuleAsync(new DescribeWorkflowRuleRequest { Namespace = ns, Id = id }, deadline: Deadline,
            cancellationToken: ct);
        return (response.Rule, response.HasRunningWorkflows ? response.RunningWorkflows : null);
    }

    /// <summary>
    /// Kural koyar. <paramref name="id"/> diyalog başına bir kez üretilir ve istek kimliği olarak da gider: yeniden deneme
    /// ikinci kural yaratmaz, aynı kural döner.
    /// </summary>
    public async Task<WorkflowRuleInfo> CreateAsync(string ns, string id, RuleDraft draft, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(draft);
        RequireWritable();
        var request = new CreateWorkflowRuleRequest
        {
            Namespace = ns,
            Id = id,
            RequestId = id,
            Query = draft.Query.Trim(),
            Ttl = Duration.FromTimeSpan(draft.Ttl),
            Reason = string.IsNullOrWhiteSpace(draft.Reason) ? "Arayüzden toplu sonlandırma." : draft.Reason.Trim(),
            Identity = SeyirApi.Identity,
        };
        if (draft.Hold)
        {
            request.Actions.Add(WorkflowRuleAction.Hold);
        }
        if (draft.BlockStart)
        {
            request.Actions.Add(WorkflowRuleAction.BlockStart);
        }
        return (await admin.CreateWorkflowRuleAsync(request, deadline: Deadline, cancellationToken: ct)).Rule;
    }

    /// <summary>Kuralı kaldırır: durdurulan workflow'lar sürer, yeni başlatmalar kabul edilir.</summary>
    public async Task DeleteAsync(string ns, string id, CancellationToken ct)
    {
        RequireWritable();
        await admin.DeleteWorkflowRuleAsync(new DeleteWorkflowRuleRequest { Namespace = ns, Id = id }, deadline: Deadline, cancellationToken: ct);
    }

    /// <summary>Kuralın bitişini şimdiden <paramref name="ttl"/> sonraya taşır.</summary>
    public async Task<WorkflowRuleInfo> ExtendAsync(string ns, string id, TimeSpan ttl, CancellationToken ct)
    {
        RequireWritable();
        return (await admin.ExtendWorkflowRuleAsync(new ExtendWorkflowRuleRequest { Namespace = ns, Id = id, Ttl = Duration.FromTimeSpan(ttl) },
            deadline: Deadline, cancellationToken: ct)).Rule;
    }

    /// <summary>Kaç düğüm <paramref name="version"/> sürümünü (ya da sonrasını) uyguluyor.</summary>
    public async Task<RuleSpread> SpreadAsync(long version, CancellationToken ct)
    {
        var cluster = await admin.DescribeClusterAsync(new DescribeClusterRequest(), deadline: Deadline, cancellationToken: ct);
        return RuleText.SpreadOf(cluster, version);
    }
}

/// <summary>Workflow kurallarının arayüz metinleri ve hesapları (saf).</summary>
public static class RuleText
{
    /// <summary>Arayüzde seçilebilen süreler (kural en çok 30 gün).</summary>
    public static readonly IReadOnlyList<(TimeSpan Ttl, string Label)> Ttls =
    [
        (TimeSpan.FromHours(1), "1 saat"), (TimeSpan.FromHours(6), "6 saat"), (TimeSpan.FromDays(1), "1 gün"), (TimeSpan.FromDays(3), "3 gün"),
        (TimeSpan.FromDays(7), "7 gün"),
    ];

    /// <summary>
    /// Tavansız toplu sonlandırmanın kabaca hızı: tek düğümlü PostgreSQL ölçümü (Aralık 2026, ≈5.500/sn); süre tahmini için.
    /// Sunucunun varsayılanında tavan yoktur (<c>Seyir:Batch:MaxOperationsPerSecond</c> = 0).
    /// </summary>
    public const double UncappedBatchRate = 5500;

    /// <summary>Canlı trafiği koruyan önerilen tavan (aynı ölçümde canlı p99 bozulmadı).</summary>
    public const double SuggestedBatchRate = 2500;

    /// <summary>Onay için yazılması gereken metin.</summary>
    public const string ConfirmWord = "onayla";

    /// <summary>
    /// Kurala uyan açık (çalışan ya da duraklatılmış) workflow'lar: sayma ve toplu sonlandırma bu sorguyla yapılır.
    /// </summary>
    public static string RunningQuery(string query) =>
        string.IsNullOrWhiteSpace(query) ? OpenStatus : $"{OpenStatus} AND ({query.Trim()})";

    private const string OpenStatus = "ExecutionStatus IN ('Running', 'Paused')";

    public static string Actions(WorkflowRuleInfo rule)
    {
        ArgumentNullException.ThrowIfNull(rule);
        return string.Join(" + ", rule.Actions.Select(Label));
    }

    public static string Label(WorkflowRuleAction action) => action switch
    {
        WorkflowRuleAction.Hold => "Askıya al",
        WorkflowRuleAction.BlockStart => "Yeni başlatmayı engelle",
        WorkflowRuleAction.ActivityPause => "Activity'leri duraklat",
        _ => action.ToString(),
    };

    public static bool Holds(WorkflowRuleInfo rule) => rule?.Actions.Contains(WorkflowRuleAction.Hold) == true;

    public static bool Blocks(WorkflowRuleInfo rule) => rule?.Actions.Contains(WorkflowRuleAction.BlockStart) == true;

    /// <summary>Temporal API'siyle konmuş activity kuralı (activity başlarken duraklatır; süresiz olabilir).</summary>
    public static bool PausesActivities(WorkflowRuleInfo rule) => rule?.Actions.Contains(WorkflowRuleAction.ActivityPause) == true;

    /// <summary>Kalan süre metni ("2 sa 5 dk kaldı", "doldu", süresiz kuralda "süresiz").</summary>
    public static string RemainingText(WorkflowRuleInfo rule, DateTimeOffset now)
    {
        ArgumentNullException.ThrowIfNull(rule);
        return rule.ExpiresAt is null ? "süresiz" : Remaining(rule, now) is var left && left == "doldu" ? left : left + " kaldı";
    }

    /// <summary>Kalan süre ("2 sa 5 dk"); dolmuşsa "doldu", süresizse "süresiz".</summary>
    public static string Remaining(WorkflowRuleInfo rule, DateTimeOffset now)
    {
        ArgumentNullException.ThrowIfNull(rule);
        if (rule.ExpiresAt is null)
        {
            return "süresiz";
        }
        var left = rule.ExpiresAt.ToDateTimeOffset() - now;
        return left <= TimeSpan.Zero ? "doldu" : UiClock.Brief(left);
    }

    /// <summary>
    /// <paramref name="count"/> workflow'u saniyede <paramref name="rate"/> işlemle sonlandırmanın kabaca süresi (ör. "8 sa 20 dk");
    /// sayı ya da hız yoksa null.
    /// </summary>
    public static string? Estimate(long? count, double rate = UncappedBatchRate)
    {
        if (count is not { } n || rate <= 0)
        {
            return null;
        }
        return n == 0 ? "hemen" : UiClock.Brief(TimeSpan.FromSeconds(Math.Max(1, Math.Ceiling(n / rate))));
    }

    /// <summary>Canlı üyelerden kaçı kuralın sürümüne ulaştı.</summary>
    public static RuleSpread SpreadOf(DescribeClusterResponse cluster, long version)
    {
        ArgumentNullException.ThrowIfNull(cluster);
        return new RuleSpread(cluster.Members.Count(m => m.HasRulesVersion && m.RulesVersion >= version), cluster.Members.Count);
    }

    public static string Spread(RuleSpread spread) =>
        spread is null ? "" : string.Create(CultureInfo.CurrentCulture, $"{spread.Applied}/{spread.Total} düğüm uyguladı");
}
