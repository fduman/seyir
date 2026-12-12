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

    /// <summary>
    /// Kayıtlı kurallar (süresi dolanlar hariç); hiç yazılmadıysa sürüm 0. Çözülemeyen kural girdileri atlanır ve
    /// <see cref="WorkflowRuleSet.BrokenRules"/>'a konur; kaydın kendisi okunamazsa hata fırlar.
    /// </summary>
    public async ValueTask<WorkflowRuleSet> LoadAsync(CancellationToken ct) => Live(Decode(await settings.GetAsync(SettingName, ct)));

    /// <summary>
    /// Kural ekler. <paramref name="id"/> boşsa üretilir. <paramref name="requestId"/> verilmişse ve aynı namespace'te bu
    /// istekle konmuş canlı bir kural varsa (kimlik verilmişse aynı kimlikte) yazmadan o döner.
    /// </summary>
    public async ValueTask<(WorkflowRule Rule, WorkflowRuleSet Set)> CreateAsync(RealmId realm, string id, string requestId, string query,
        bool hold, bool blockStart, TimeSpan ttl, string reason, string createdBy, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(id);
        ArgumentNullException.ThrowIfNull(requestId);
        ArgumentNullException.ThrowIfNull(query);
        ArgumentNullException.ThrowIfNull(reason);
        ArgumentNullException.ThrowIfNull(createdBy);
        var now = _time.GetUtcNow();
        Validate(id, query, reason, createdBy, hold || blockStart, ttl);
        CheckLength("Request ID", requestId, MaxIdLength);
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
            RequestId = requestId,
        };
        return await AddAsync(rule, id, requestId, ct);
    }

    /// <summary>
    /// Temporal workflow rule'u ekler (activity_start tetikleyicisi + activity_pause eylemi). <paramref name="query"/> boşsa
    /// namespace'in bütün workflow'ları, <paramref name="predicate"/> boşsa hiçbir activity (Temporal); <paramref name="expiresAt"/> null ise
    /// kural süresizdir. Kimlik zorunludur (Temporal).
    /// </summary>
    public async ValueTask<(WorkflowRule Rule, WorkflowRuleSet Set)> CreateActivityPauseAsync(RealmId realm, string id, string requestId,
        string query, string predicate, DateTimeOffset? expiresAt, string description, string createdBy, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(id);
        ArgumentNullException.ThrowIfNull(requestId);
        ArgumentNullException.ThrowIfNull(query);
        ArgumentNullException.ThrowIfNull(predicate);
        ArgumentNullException.ThrowIfNull(description);
        ArgumentNullException.ThrowIfNull(createdBy);
        var now = _time.GetUtcNow();
        if (id.Length == 0)
        {
            throw new WorkflowRuleRequestException("Workflow Rule ID is not set.");
        }
        CheckLength("Rule ID", id, MaxIdLength);
        CheckLength("Query", query, MaxQueryLength);
        CheckLength("Predicate", predicate, MaxQueryLength);
        CheckLength("Description", description, MaxReasonLength);
        CheckLength("Identity", createdBy, MaxReasonLength);
        CheckLength("Request ID", requestId, MaxIdLength);
        if (expiresAt is { } end && end <= now)
        {
            throw new WorkflowRuleRequestException("Expiration time must be in the future.");
        }
        RuleMatcher.CompileOptional(query, now);
        ActivityRuleMatcher.Compile(predicate);
        var rule = new WorkflowRule
        {
            Id = id,
            RealmId = realm.ToString(),
            Query = query,
            ActivityPause = true,
            ActivityPredicate = predicate,
            CreatedAt = Timestamp.FromDateTimeOffset(now),
            CreatedBy = createdBy,
            ExpiresAt = expiresAt is { } e ? Timestamp.FromDateTimeOffset(e) : null,
            Reason = description,
            RequestId = requestId,
        };
        return await AddAsync(rule, id, requestId, ct);
    }

    private async ValueTask<(WorkflowRule Rule, WorkflowRuleSet Set)> AddAsync(WorkflowRule rule, string id, string requestId, CancellationToken ct)
    {
        WorkflowRule? repeated = null;
        var set = await ChangeAsync((s, version) =>
        {
            repeated = requestId.Length == 0 ? null
                : s.Rules.FirstOrDefault(r => r.RequestId == requestId && r.RealmId == rule.RealmId && (id.Length == 0 || r.Id == id));
            if (repeated is not null)
            {
                return false; // aynı istek yinelendi
            }
            // Kimlik namespace içinde tekildir (Temporal: kural namespace kaydında tutulur); namespace'i okunamayan bozuk kural
            // her namespace'te sayılır.
            if (s.Rules.Any(r => r.Id == rule.Id && r.RealmId == rule.RealmId)
                || s.BrokenRules.Any(r => r.Id == rule.Id && (r.RealmId.Length == 0 || r.RealmId == rule.RealmId)))
            {
                throw new WorkflowRuleExistsException(rule.Id);
            }
            if (s.Rules.Count + s.BrokenRules.Count >= MaxRules)
            {
                throw new WorkflowRuleRequestException($"The cluster already has {MaxRules} workflow rules; delete one first.");
            }
            rule.Version = version;
            s.Rules.Add(rule);
            return true;
        }, ct);
        return (repeated ?? rule, set);
    }

    /// <summary>Kuralı siler; çözülemeyen kural da silinebilir (namespace'i okunamadıysa her namespace'ten).</summary>
    public async ValueTask<WorkflowRuleSet> DeleteAsync(RealmId realm, string id, CancellationToken ct) =>
        await ChangeAsync((s, _) =>
        {
            if (FindBroken(s, realm, id) is { } broken)
            {
                s.BrokenRules.Remove(broken);
            }
            else
            {
                s.Rules.Remove(Find(s, realm, id));
            }
            return true;
        }, ct);

    /// <summary>Kuralın bitişini şimdi + <paramref name="ttl"/> yapar.</summary>
    public async ValueTask<(WorkflowRule Rule, WorkflowRuleSet Set)> ExtendAsync(RealmId realm, string id, TimeSpan ttl, CancellationToken ct)
    {
        ValidateTtl(ttl);
        var set = await ChangeAsync((s, version) =>
        {
            if (FindBroken(s, realm, id) is not null)
            {
                throw new WorkflowRuleRequestException($"Workflow rule {id} cannot be read; it can only be deleted.");
            }
            var rule = Find(s, realm, id);
            if (rule.ExpiresAt is null)
            {
                // Süresiz kural yalnızca Temporal API'siyle (activity kuralı) konabilir; uzatmak ona bitiş koyardı.
                throw new WorkflowRuleRequestException($"Workflow rule {id} has no expiration; it cannot be extended.");
            }
            rule.ExpiresAt = Timestamp.FromDateTimeOffset(_time.GetUtcNow() + ttl);
            rule.Version = version;
            return true;
        }, ct);
        return (Find(set, realm, id), set);
    }

    /// <summary>Namespace'in kuralı; başka namespace'in kuralı yok sayılır.</summary>
    public static WorkflowRule Find(WorkflowRuleSet set, RealmId realm, string id)
    {
        ArgumentNullException.ThrowIfNull(set);
        string realmId = realm.ToString();
        return set.Rules.FirstOrDefault(r => r.Id == id && r.RealmId == realmId) ?? throw new WorkflowRuleNotFoundException(id);
    }

    /// <summary>Çözülemeyen kural: namespace'i okunabildiyse yalnızca o namespace'ten görünür.</summary>
    public static BrokenWorkflowRule? FindBroken(WorkflowRuleSet set, RealmId realm, string id)
    {
        ArgumentNullException.ThrowIfNull(set);
        string realmId = realm.ToString();
        return set.BrokenRules.FirstOrDefault(r => r.Id == id && (r.RealmId.Length == 0 || r.RealmId == realmId));
    }

    /// <param name="change">Kümeyi bir sonraki sürümle değiştirir; false dönerse hiçbir şey yazılmaz.</param>
    private async ValueTask<WorkflowRuleSet> ChangeAsync(Func<WorkflowRuleSet, long, bool> change, CancellationToken ct)
    {
        for (int attempt = 1; attempt <= MaxAttempts; attempt++)
        {
            string? stored = await settings.GetAsync(SettingName, ct);
            var set = Live(Decode(stored));
            if (!change(set, set.Version + 1))
            {
                return set;
            }
            set.Version++;
            if (await settings.CompareAndSetAsync(SettingName, stored, Encode(set), ct))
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
            if (set.Rules[i].ExpiresAt is { } expiresAt && expiresAt.ToDateTimeOffset() <= now)
            {
                set.Rules.RemoveAt(i);
            }
        }
        return set;
    }

    /// <summary>
    /// Kaydı protobuf alanlarını tek tek yürüyerek çözer: her kural girdisi ayrı çözülür ve denetlenir, çözülemeyen
    /// <see cref="WorkflowRuleSet.BrokenRules"/>'a gider (tek bozuk kural kümeyi durdurmasın). Kaydın çerçevesi bozuksa
    /// (base64 ya da üst düzey alanlar) hata fırlar.
    /// </summary>
    public static WorkflowRuleSet Decode(string? stored)
    {
        var set = new WorkflowRuleSet();
        if (stored is null)
        {
            return set;
        }
        var input = new CodedInputStream(Convert.FromBase64String(stored));
        uint tag;
        while ((tag = input.ReadTag()) != 0)
        {
            switch (WireFormat.GetTagFieldNumber(tag))
            {
                case WorkflowRuleSet.VersionFieldNumber when WireFormat.GetTagWireType(tag) == WireFormat.WireType.Varint:
                    set.Version = input.ReadInt64();
                    break;
                case WorkflowRuleSet.RulesFieldNumber when WireFormat.GetTagWireType(tag) == WireFormat.WireType.LengthDelimited:
                    var raw = input.ReadBytes();
                    if (DecodeRule(raw, out var error) is { } rule)
                    {
                        set.Rules.Add(rule);
                    }
                    else
                    {
                        set.BrokenRules.Add(Broken(raw, error));
                    }
                    break;
                default:
                    input.SkipLastField();
                    break;
            }
        }
        return set;
    }

    /// <summary>Kaydı yazar: çözülemeyen girdiler ham hâlleriyle kural girdisi olarak geri yazılır.</summary>
    public static string Encode(WorkflowRuleSet set)
    {
        var copy = set.Clone();
        copy.BrokenRules.Clear();
        using var buffer = new MemoryStream();
        var output = new CodedOutputStream(buffer);
        copy.WriteTo(output);
        foreach (var broken in set.BrokenRules)
        {
            output.WriteTag(WorkflowRuleSet.RulesFieldNumber, WireFormat.WireType.LengthDelimited);
            output.WriteBytes(broken.Raw);
        }
        output.Flush();
        return Convert.ToBase64String(buffer.ToArray());
    }

    private static WorkflowRule? DecodeRule(ByteString raw, out string error)
    {
        try
        {
            var rule = WorkflowRule.Parser.ParseFrom(raw);
            if (rule.Id.Length == 0)
            {
                error = "the rule has no ID";
                return null;
            }
            if (!Guid.TryParseExact(rule.RealmId, "N", out _))
            {
                error = "the namespace ID is not valid";
                return null;
            }
            if (rule.CreatedAt is null || (rule.ExpiresAt is null && !rule.ActivityPause))
            {
                error = "the creation or expiry time is missing";
                return null;
            }
            if (rule.ActivityPause == (rule.Hold || rule.BlockStart))
            {
                error = "the rule has no action or mixes activity and workflow actions";
                return null;
            }
            // bu sürüm değerlendirebiliyor mu
            if (rule.ActivityPause)
            {
                RuleMatcher.CompileOptional(rule.Query, rule.CreatedAt.ToDateTimeOffset());
                ActivityRuleMatcher.Compile(rule.ActivityPredicate);
            }
            else
            {
                RuleMatcher.Compile(rule.Query, rule.CreatedAt.ToDateTimeOffset());
            }
            error = "";
            return rule;
        }
        catch (Exception ex) when (ex is InvalidProtocolBufferException or InvalidOperationException or ArgumentException
            or Visibility.VisibilityQueryException)
        {
            error = ex.Message;
            return null;
        }
    }

    /// <summary>Çözülemeyen girdiden okunabilen kimlik ve namespace (alan alan, hataya kadar).</summary>
    private static BrokenWorkflowRule Broken(ByteString raw, string error)
    {
        var broken = new BrokenWorkflowRule { Error = error, Raw = raw };
        try
        {
            var input = raw.CreateCodedInput();
            uint tag;
            while ((tag = input.ReadTag()) != 0)
            {
                int field = WireFormat.GetTagFieldNumber(tag);
                if (field is WorkflowRule.IdFieldNumber or WorkflowRule.RealmIdFieldNumber
                    && WireFormat.GetTagWireType(tag) == WireFormat.WireType.LengthDelimited)
                {
                    string value = input.ReadString();
                    if (field == WorkflowRule.IdFieldNumber)
                    {
                        broken.Id = value.Length <= MaxIdLength ? value : "";
                    }
                    else if (Guid.TryParseExact(value, "N", out _))
                    {
                        broken.RealmId = value;
                    }
                }
                else
                {
                    input.SkipLastField();
                }
            }
        }
        catch (InvalidProtocolBufferException)
        {
            // okunabilen kadarı
        }
        if (broken.Id.Length == 0)
        {
            broken.Id = "broken-" + Convert.ToHexStringLower(System.Security.Cryptography.SHA256.HashData(raw.Span))[..16];
        }
        return broken;
    }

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
