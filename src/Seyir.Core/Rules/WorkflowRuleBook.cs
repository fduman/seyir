using System.Globalization;
using Seyir.Core.Visibility;
using Seyir.Protocol.Persistence;

namespace Seyir.Core.Rules;

/// <summary>
/// Düğümün uyguladığı workflow kuralları: bellekteki değişmez görüntü. Kuyruk ve lane işleyicileri her görevde sorar, bu yüzden
/// kilitsizdir ve kural yokken bedeli bir alan okumasıdır. Düğüm görüntüyü küme ayarlarından yeniler (<see cref="Apply"/>) ve
/// süresi dolanları düşürür (<see cref="Expire"/>).
/// </summary>
public sealed class WorkflowRuleBook(TimeProvider? time = null)
{
    /// <summary>Yürürlükteki bir kural.</summary>
    /// <param name="Hold">Uyan çalışan workflow'ları durdurur.</param>
    /// <param name="BlockStart">
    /// Uyan yeni başlatmaları reddeder; reddedilmeyen yeni run'ları (child, continue-as-new, cron, retry) durdurur: kural
    /// oluşturulduktan sonra (aynı anda değil) doğan uyan run durdurulur.
    /// </param>
    private sealed record Rule(string Id, RealmId Realm, string Query, DateTimeOffset CreatedAt, DateTimeOffset ExpiresAt, bool Hold,
        bool BlockStart, Func<RuleSubject, bool> Matches)
    {
        /// <summary>Kural workflow'u durduruyor mu (süre denetimi çağıranda).</summary>
        public bool Holds(in RuleSubject subject) =>
            Realm == subject.Realm && (Hold || subject.RunStart > CreatedAt) && Matches(subject);
    }

    /// <summary>Kalkmış bir kuralın yürürlükte kaldığı aralık (<see cref="HeldDuring"/> için).</summary>
    /// <param name="BornAfter">
    /// Yalnızca bu andan sonra doğan run'ları durdurmuştu (başlatmayı engelleyen kural); durdurma kuralında en küçük değer.
    /// </param>
    private sealed record EndedHold(RealmId Realm, DateTimeOffset From, DateTimeOffset To, DateTimeOffset BornAfter, Func<RuleSubject, bool> Matches);

    /// <summary>Hatırlanan en çok kalkmış kural ve en uzun süre (bellekte; yeniden başlatmada unutulur).</summary>
    private const int MaxEndedHolds = 256;

    private static readonly TimeSpan EndedHoldMemory = TimeSpan.FromDays(7);

    /// <summary>
    /// Yürürlükteki bir activity kuralı (Temporal workflow rule'u: activity başlarken koşula uyan activity duraklatılır).
    /// </summary>
    /// <param name="ExpiresAt">Süresiz kuralda null.</param>
    public sealed record ActivityRule(string Id, RealmId Realm, string CreatedBy, string Reason, DateTimeOffset? ExpiresAt,
        Func<RuleSubject, bool> MatchesWorkflow, Func<ActivitySubject, bool> MatchesActivity);

    private sealed record Snapshot(long Version, Rule[] Rules, ActivityRule[] Activities);

    private readonly TimeProvider _time = time ?? TimeProvider.System;
    private readonly Lock _lock = new(); // yalnızca yazanlar
    private volatile Snapshot? _snapshot;
    private int _releases;
    private EndedHold[] _ended = []; // yalnızca _lock altında değişir; okuyan görüntüyü alır

    /// <summary>Kurallar en az bir kez okundu. Okunmadan düğüm cell sahiplenmez (durdurulmuş iş kaçmasın).</summary>
    public bool IsLoaded => _snapshot is not null;

    /// <summary>Uygulanan sürüm; hiç kural yazılmamışsa 0, okunmadıysa null.</summary>
    public long? Version => _snapshot?.Version;

    /// <summary>
    /// Durdurabilen bir kural var mı (yoksa çağıran koşulu hazırlamadan geçer). Başlatmayı engelleyen kural da sonradan doğan
    /// run'ları durdurur.
    /// </summary>
    public bool HasHolds => _snapshot is { Rules.Length: > 0 };

    /// <summary>Activity'leri duraklatan (Temporal workflow rule'u) bir kural var mı.</summary>
    public bool HasActivityRules => _snapshot is { Activities.Length: > 0 };

    /// <summary>
    /// Workflow'un (<paramref name="workflow"/>) activity'sini (<paramref name="activity"/>) duraklatan ilk activity kuralı;
    /// yoksa null. Süresi dolan kural uymaz.
    /// </summary>
    public ActivityRule? ActivityPauseOf(in RuleSubject workflow, in ActivitySubject activity)
    {
        if (_snapshot is not { Activities: { Length: > 0 } rules })
        {
            return null;
        }
        var now = _time.GetUtcNow();
        foreach (var rule in rules)
        {
            if (rule.Realm == workflow.Realm && (rule.ExpiresAt is not { } end || now < end) && rule.MatchesWorkflow(workflow)
                && rule.MatchesActivity(activity))
            {
                return rule;
            }
        }
        return null;
    }

    /// <summary>Kimliğiyle activity kuralı (TriggerWorkflowRule); yoksa ya da süresi dolduysa null.</summary>
    public ActivityRule? FindActivityRule(RealmId realm, string id)
    {
        var now = _time.GetUtcNow();
        return _snapshot?.Activities.FirstOrDefault(r => r.Id == id && r.Realm == realm && (r.ExpiresAt is not { } end || now < end));
    }

    /// <summary>Başlatmayı engelleyen bir kural var mı.</summary>
    public bool HasBlocks => _snapshot is { Rules: { Length: > 0 } rules } && rules.Any(r => r.BlockStart);

    /// <summary>
    /// Durduran bir kural kalktıkça (silindi, süresi doldu, koşulu değişti) artar; yeni görüntü yürürlüğe girdikten sonra.
    /// Bekletilen işi yeniden taramak için son görülen değerle karşılaştırılır.
    /// </summary>
    public int Releases => Volatile.Read(ref _releases);

    /// <summary>Durduran bir kural kalktı: bekletilen işler yeniden dağıtılmalı. Görüntü değiştikten sonra çağrılır.</summary>
    public event Action? Released;

    /// <summary>
    /// Kural kalkınca ertelenmiş işlerin (ertelenen alarmlar) düğümde salınma hızı (saniyede); 0 ya da eksi: sınırsız. Kalkan
    /// kural yüz binlerce workflow'u durdurmuş olabilir; hepsi aynı anda salınırsa canlı trafik yavaşlar.
    /// </summary>
    public int ReleasesPerSecond { get; init; } = DefaultReleasesPerSecond;

    /// <summary>Varsayılan salıverme hızı (düğüm başına, saniyede).</summary>
    public const int DefaultReleasesPerSecond = 500;

    // Salıverme jeton kovası (_paceLock altında): en çok 100 ms'lik jeton birikir.
    private readonly Lock _paceLock = new();
    private double _tokens;
    private long _tokensAt;

    /// <summary>
    /// Ertelenmiş bir işin salınması için jeton alır; hız sınırı doluysa false ve <paramref name="retryIn"/> (bir sonraki
    /// jetona kalan süre). Sınırsızken her zaman true.
    /// </summary>
    public bool TryRelease(out TimeSpan retryIn) => Release(take: true, out retryIn);

    /// <summary>
    /// Jeton harcamadan: bir jeton için beklenecek süre (jeton varsa sıfır). Salıverme geçişi okumadan önce sorar; jeton
    /// yokken veritabanından sayfa okunmaz.
    /// </summary>
    public TimeSpan ReleaseWait()
    {
        Release(take: false, out var wait);
        return wait;
    }

    private bool Release(bool take, out TimeSpan retryIn)
    {
        retryIn = TimeSpan.Zero;
        int rate = ReleasesPerSecond;
        if (rate <= 0)
        {
            return true;
        }
        lock (_paceLock)
        {
            long now = _time.GetTimestamp();
            double burst = Math.Max(1, rate / 10.0);
            _tokens = _tokensAt == 0 ? burst : Math.Min(burst, _tokens + _time.GetElapsedTime(_tokensAt, now).TotalSeconds * rate);
            _tokensAt = now;
            if (_tokens >= 1)
            {
                if (take)
                {
                    _tokens -= 1;
                }
                return true;
            }
            retryIn = TimeSpan.FromSeconds((1 - _tokens) / rate);
            return false;
        }
    }

    /// <summary>Süresi dolacak ilk kuralın anı; yoksa null.</summary>
    public DateTimeOffset? NextExpiry =>
        _snapshot is { Rules: { Length: > 0 } rules } ? rules.Min(h => h.ExpiresAt) : null;

    /// <summary>Workflow'u durduran kuralın kimliği; yoksa null.</summary>
    public string? HoldOf(in RuleSubject subject)
    {
        if (_snapshot is not { Rules: { Length: > 0 } rules })
        {
            return null;
        }
        var now = _time.GetUtcNow();
        foreach (var rule in rules)
        {
            if (now < rule.ExpiresAt && rule.Holds(subject))
            {
                return rule.Id;
            }
        }
        return null;
    }

    /// <summary>
    /// Yeni başlatmayı engelleyen kuralın kimliği; yoksa null. <paramref name="subject"/>: başlayacak run (başlangıcı şimdi).
    /// </summary>
    public string? BlockOf(in RuleSubject subject)
    {
        if (_snapshot is not { Rules: { Length: > 0 } rules })
        {
            return null;
        }
        var now = _time.GetUtcNow();
        foreach (var rule in rules)
        {
            if (rule.BlockStart && rule.Realm == subject.Realm && now < rule.ExpiresAt && rule.Matches(subject))
            {
                return rule.Id;
            }
        }
        return null;
    }

    /// <summary>
    /// Workflow'un [<paramref name="from"/>, <paramref name="to"/>] içinde, artık kalkmış kurallarca durdurulduğu toplam süre
    /// (örtüşen kurallar bir kez sayılır). Kuyrukta bekleme süresi (ScheduleToStart) bu kadar uzatılır: durdurulan iş,
    /// kural kalkınca hemen zaman aşımına düşmesin. Bellekte tutulur: düğüm yeniden başlarsa unutulur.
    /// </summary>
    public TimeSpan HeldDuring(in RuleSubject subject, DateTimeOffset from, DateTimeOffset to)
    {
        var ended = Volatile.Read(ref _ended);
        if (ended.Length == 0 || to <= from)
        {
            return TimeSpan.Zero;
        }
        var spans = new List<(DateTimeOffset From, DateTimeOffset To)>();
        foreach (var e in ended)
        {
            var start = e.From > from ? e.From : from;
            var end = e.To < to ? e.To : to;
            if (end > start && e.Realm == subject.Realm && (e.BornAfter == DateTimeOffset.MinValue || subject.RunStart > e.BornAfter)
                && e.Matches(subject))
            {
                spans.Add((start, end));
            }
        }
        if (spans.Count == 0)
        {
            return TimeSpan.Zero;
        }
        spans.Sort((a, b) => a.From.CompareTo(b.From));
        var total = TimeSpan.Zero;
        var (cs, ce) = spans[0];
        foreach (var (s, e) in spans.Skip(1))
        {
            if (s > ce)
            {
                total += ce - cs;
                (cs, ce) = (s, e);
            }
            else if (e > ce)
            {
                ce = e;
            }
        }
        return total + (ce - cs);
    }

    /// <summary>Okunan kuralları yürürlüğe koyar; daha yeni bir sürüm uygulanmışsa (geç dönen okuma) yok sayar.</summary>
    /// <returns>Değerlendirilemeyen (bu sürümün tanımadığı) kurallar: hiçbir workflow'a uymazlar.</returns>
    public IReadOnlyList<string> Apply(WorkflowRuleSet set)
    {
        ArgumentNullException.ThrowIfNull(set);
        if (_snapshot is { } applied && applied.Version >= set.Version)
        {
            Expire();
            return [];
        }
        var now = _time.GetUtcNow();
        var rules = new List<Rule>();
        var activities = new List<ActivityRule>();
        List<string> invalid = [];
        foreach (var rule in set.Rules.Where(r => r.ActivityPause && (r.ExpiresAt is null || now < r.ExpiresAt.ToDateTimeOffset())))
        {
            try
            {
                activities.Add(ToActivityRule(rule));
            }
            catch (Exception ex) when (ex is VisibilityQueryException or FormatException)
            {
                invalid.Add(string.Create(CultureInfo.InvariantCulture, $"{rule.Id}: {ex.Message}"));
            }
        }
        foreach (var rule in set.Rules.Where(r => (r.Hold || r.BlockStart) && now < r.ExpiresAt.ToDateTimeOffset()))
        {
            try
            {
                rules.Add(new Rule(rule.Id, new RealmId(Guid.ParseExact(rule.RealmId, "N")), rule.Query, rule.CreatedAt.ToDateTimeOffset(),
                    rule.ExpiresAt.ToDateTimeOffset(), rule.Hold, rule.BlockStart, RuleMatcher.Compile(rule.Query, rule.CreatedAt.ToDateTimeOffset())));
            }
            catch (Exception ex) when (ex is VisibilityQueryException or FormatException)
            {
                invalid.Add(string.Create(CultureInfo.InvariantCulture, $"{rule.Id}: {ex.Message}"));
            }
        }
        Publish(current => current is not null && current.Version > set.Version ? null : new Snapshot(set.Version, [.. rules], [.. activities]));
        return invalid;
    }

    /// <summary>Saklanan activity kuralının bellekteki hâli (TriggerWorkflowRule'un verdiği kural da buradan geçer).</summary>
    public static ActivityRule ToActivityRule(WorkflowRule rule)
    {
        ArgumentNullException.ThrowIfNull(rule);
        var created = rule.CreatedAt?.ToDateTimeOffset() ?? DateTimeOffset.UtcNow;
        return new ActivityRule(rule.Id, new RealmId(Guid.ParseExact(rule.RealmId, "N")), rule.CreatedBy, rule.Reason,
            rule.ExpiresAt?.ToDateTimeOffset(), RuleMatcher.CompileOptional(rule.Query, created), ActivityRuleMatcher.Compile(rule.ActivityPredicate));
    }

    /// <summary>Süresi dolan kuralları düşürür (düğüm <see cref="NextExpiry"/>'de çağırır).</summary>
    public void Expire()
    {
        if (NextExpiry is { } next && next <= _time.GetUtcNow())
        {
            Publish(current => current is null ? null : current with { Rules = [.. current.Rules.Where(h => h.ExpiresAt > _time.GetUtcNow())] });
        }
    }

    private void Publish(Func<Snapshot?, Snapshot?> change)
    {
        bool released;
        lock (_lock)
        {
            var current = _snapshot;
            if (change(current) is not { } next)
            {
                return;
            }
            // Kalkan ya da durdurduğu küme daralan kural (eylemi değişen kural da kalkmış sayılır).
            var gone = current is null ? [] : current.Rules.Where(h => !next.Rules.Any(n => n.Id == h.Id && n.Realm == h.Realm && n.Query == h.Query
                && n.Hold == h.Hold && n.BlockStart == h.BlockStart)).ToList();
            released = gone.Count > 0;
            if (released)
            {
                // Görüntüden önce: kuralın kalktığını gören bir alarm, durdurulduğu süreyi de bulsun.
                var now = _time.GetUtcNow();
                Volatile.Write(ref _ended, [.. _ended.Where(e => e.To > now - EndedHoldMemory).TakeLast(MaxEndedHolds - Math.Min(gone.Count, MaxEndedHolds)),
                    .. gone.TakeLast(MaxEndedHolds).Select(h => new EndedHold(h.Realm, h.CreatedAt, h.ExpiresAt < now ? h.ExpiresAt : now,
                        h.Hold ? DateTimeOffset.MinValue : h.CreatedAt, h.Matches))]);
            }
            _snapshot = next;
            if (released)
            {
                Interlocked.Increment(ref _releases);
            }
        }
        if (released)
        {
            Released?.Invoke();
        }
    }
}
