using System.Globalization;
using Google.Protobuf;
using Google.Protobuf.WellKnownTypes;
using Seyir.Core.Ports;
using Seyir.Protocol.Persistence;

namespace Seyir.Core.Rules;

/// <summary>Kural isteği geçersiz (çağıranın düzeltmesi gerekir).</summary>
public sealed class WorkflowRuleRequestException(string message) : Exception(message);

/// <summary>Kural yok (silinmiş ya da süresi dolmuş).</summary>
public sealed class WorkflowRuleNotFoundException(string id) : Exception($"Workflow rule {id} is not found.");

/// <summary>Bu kimlikte bir kural zaten var.</summary>
public sealed class WorkflowRuleExistsException(string id) : Exception($"Workflow rule {id} already exists.");

/// <summary>
/// Kümenin workflow kuralları, küme ayarlarında tek kayıt olarak (<see cref="SettingName"/>): sürüm ve kurallar birlikte,
/// karşılaştır-ve-yaz ile değişir. Süresi dolan kurallar okunurken görünmez, bir sonraki yazıda silinir.
/// </summary>
public sealed class WorkflowRuleStore(IClusterSettingsStore settings, TimeProvider? time = null)
{
    public const string SettingName = "workflow_rules";

    /// <summary>Kümedeki en çok kural: her görev hepsine karşı denenir.</summary>
    public const int MaxRules = 100;

    public const int MaxQueryLength = 4096;
    public const int MaxReasonLength = 1000;
    public const int MaxIdLength = 200;

    public static readonly TimeSpan MinTtl = TimeSpan.FromSeconds(1);
    public static readonly TimeSpan MaxTtl = TimeSpan.FromDays(30);

    /// <summary>Eşzamanlı yazanlarla yarışta yeniden deneme sayısı.</summary>
    private const int MaxAttempts = 20;

    private readonly TimeProvider _time = time ?? TimeProvider.System;

    /// <summary>Kayıtlı kurallar (süresi dolanlar hariç); hiç yazılmadıysa sürüm 0.</summary>
    public async ValueTask<WorkflowRuleSet> LoadAsync(CancellationToken ct) => Live(Decode(await settings.GetAsync(SettingName, ct)));

    /// <summary>Kural ekler. <paramref name="id"/> boşsa üretilir.</summary>
    public async ValueTask<(WorkflowRule Rule, WorkflowRuleSet Set)> CreateAsync(RealmId realm, string id, string query, bool hold, bool blockStart,
        TimeSpan ttl, string reason, string createdBy, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(id);
        ArgumentNullException.ThrowIfNull(query);
        ArgumentNullException.ThrowIfNull(reason);
        ArgumentNullException.ThrowIfNull(createdBy);
        var now = _time.GetUtcNow();
        Validate(id, query, reason, createdBy, hold || blockStart, ttl);
        RuleMatcher.Compile(query, now);
        var rule = new WorkflowRule
        {
            Id = id.Length > 0 ? id : Guid.CreateVersion7().ToString(),
            RealmId = realm.ToString(),
            Query = query,
            Hold = hold,
            BlockStart = blockStart,
            CreatedAt = Timestamp.FromDateTimeOffset(now),
            CreatedBy = createdBy,
            ExpiresAt = Timestamp.FromDateTimeOffset(now + ttl),
            Reason = reason,
        };
        var set = await ChangeAsync(s =>
        {
            if (s.Rules.Any(r => r.Id == rule.Id))
            {
                throw new WorkflowRuleExistsException(rule.Id);
            }
            if (s.Rules.Count >= MaxRules)
            {
                throw new WorkflowRuleRequestException($"The cluster already has {MaxRules} workflow rules; delete one first.");
            }
            rule.Version = s.Version;
            s.Rules.Add(rule);
        }, ct);
        return (rule, set);
    }

    public async ValueTask<WorkflowRuleSet> DeleteAsync(string id, CancellationToken ct) =>
        await ChangeAsync(s => s.Rules.Remove(Find(s, id)), ct);

    /// <summary>Kuralın bitişini şimdi + <paramref name="ttl"/> yapar.</summary>
    public async ValueTask<(WorkflowRule Rule, WorkflowRuleSet Set)> ExtendAsync(string id, TimeSpan ttl, CancellationToken ct)
    {
        ValidateTtl(ttl);
        var set = await ChangeAsync(s =>
        {
            var rule = Find(s, id);
            rule.ExpiresAt = Timestamp.FromDateTimeOffset(_time.GetUtcNow() + ttl);
            rule.Version = s.Version;
        }, ct);
        return (Find(set, id), set);
    }

    public static WorkflowRule Find(WorkflowRuleSet set, string id)
    {
        ArgumentNullException.ThrowIfNull(set);
        return set.Rules.FirstOrDefault(r => r.Id == id) ?? throw new WorkflowRuleNotFoundException(id);
    }

    private async ValueTask<WorkflowRuleSet> ChangeAsync(Action<WorkflowRuleSet> change, CancellationToken ct)
    {
        for (int attempt = 1; attempt <= MaxAttempts; attempt++)
        {
            string? stored = await settings.GetAsync(SettingName, ct);
            var set = Live(Decode(stored));
            set.Version++;
            change(set);
            if (await settings.CompareAndSetAsync(SettingName, stored, Convert.ToBase64String(set.ToByteArray()), ct))
            {
                return set;
            }
        }
        throw new TimeoutException("Workflow rules are being changed concurrently; retry.");
    }

    private WorkflowRuleSet Live(WorkflowRuleSet set)
    {
        var now = _time.GetUtcNow();
        for (int i = set.Rules.Count - 1; i >= 0; i--)
        {
            if (set.Rules[i].ExpiresAt.ToDateTimeOffset() <= now)
            {
                set.Rules.RemoveAt(i);
            }
        }
        return set;
    }

    private static WorkflowRuleSet Decode(string? stored) =>
        stored is null ? new WorkflowRuleSet() : WorkflowRuleSet.Parser.ParseFrom(Convert.FromBase64String(stored));

    private static void Validate(string id, string query, string reason, string createdBy, bool hasAction, TimeSpan ttl)
    {
        CheckLength("Rule ID", id, MaxIdLength);
        CheckLength("Query", query, MaxQueryLength);
        CheckLength("Reason", reason, MaxReasonLength);
        CheckLength("Identity", createdBy, MaxReasonLength);
        if (!hasAction)
        {
            throw new WorkflowRuleRequestException("At least one action is required.");
        }
        ValidateTtl(ttl);
    }

    private static void ValidateTtl(TimeSpan ttl)
    {
        if (ttl < MinTtl || ttl > MaxTtl)
        {
            throw new WorkflowRuleRequestException(string.Create(CultureInfo.InvariantCulture,
                $"TTL is required and must be between {MinTtl.TotalSeconds:0} second and {MaxTtl.TotalDays:0} days."));
        }
    }

    private static void CheckLength(string name, string value, int max)
    {
        if (value.Length > max)
        {
            throw new WorkflowRuleRequestException($"{name} is longer than {max} characters.");
        }
    }
}
