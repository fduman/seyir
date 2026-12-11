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
    private sealed record HoldRule(string Id, RealmId Realm, string Query, DateTimeOffset CreatedAt, DateTimeOffset ExpiresAt,
        Func<RuleSubject, bool> Matches);

    /// <summary>Kalkmış bir kuralın yürürlükte kaldığı aralık (<see cref="HeldDuring"/> için).</summary>
    private sealed record EndedHold(RealmId Realm, DateTimeOffset From, DateTimeOffset To, Func<RuleSubject, bool> Matches);

    /// <summary>Hatırlanan en çok kalkmış kural ve en uzun süre (bellekte; yeniden başlatmada unutulur).</summary>
    private const int MaxEndedHolds = 256;

    private static readonly TimeSpan EndedHoldMemory = TimeSpan.FromDays(7);

    private sealed record Snapshot(long Version, HoldRule[] Holds);

    private readonly TimeProvider _time = time ?? TimeProvider.System;
    private readonly Lock _lock = new(); // yalnızca yazanlar
    private volatile Snapshot? _snapshot;
    private int _releases;
    private EndedHold[] _ended = []; // yalnızca _lock altında değişir; okuyan görüntüyü alır

    /// <summary>Kurallar en az bir kez okundu. Okunmadan düğüm cell sahiplenmez (durdurulmuş iş kaçmasın).</summary>
    public bool IsLoaded => _snapshot is not null;

    /// <summary>Uygulanan sürüm; hiç kural yazılmamışsa 0, okunmadıysa null.</summary>
    public long? Version => _snapshot?.Version;

    /// <summary>Durduran bir kural var mı (yoksa çağıran koşulu hazırlamadan geçer).</summary>
    public bool HasHolds => _snapshot is { Holds.Length: > 0 };

    /// <summary>
    /// Durduran bir kural kalktıkça (silindi, süresi doldu, koşulu değişti) artar; yeni görüntü yürürlüğe girdikten sonra.
    /// Bekletilen işi yeniden taramak için son görülen değerle karşılaştırılır.
    /// </summary>
    public int Releases => Volatile.Read(ref _releases);

    /// <summary>Durduran bir kural kalktı: bekletilen işler yeniden dağıtılmalı. Görüntü değiştikten sonra çağrılır.</summary>
    public event Action? Released;

    /// <summary>Süresi dolacak ilk kuralın anı; yoksa null.</summary>
    public DateTimeOffset? NextExpiry =>
        _snapshot is { Holds: { Length: > 0 } holds } ? holds.Min(h => h.ExpiresAt) : null;

    /// <summary>Workflow'u durduran kuralın kimliği; yoksa null.</summary>
    public string? HoldOf(in RuleSubject subject)
    {
        if (_snapshot is not { Holds: { Length: > 0 } holds })
        {
            return null;
        }
        var now = _time.GetUtcNow();
        foreach (var rule in holds)
        {
            if (rule.Realm == subject.Realm && now < rule.ExpiresAt && rule.Matches(subject))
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
            if (end > start && e.Realm == subject.Realm && e.Matches(subject))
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
        var holds = new List<HoldRule>();
        List<string> invalid = [];
        foreach (var rule in set.Rules.Where(r => r.Hold && now < r.ExpiresAt.ToDateTimeOffset()))
        {
            try
            {
                holds.Add(new HoldRule(rule.Id, new RealmId(Guid.ParseExact(rule.RealmId, "N")), rule.Query, rule.CreatedAt.ToDateTimeOffset(),
                    rule.ExpiresAt.ToDateTimeOffset(), RuleMatcher.Compile(rule.Query, rule.CreatedAt.ToDateTimeOffset())));
            }
            catch (Exception ex) when (ex is VisibilityQueryException or FormatException)
            {
                invalid.Add(string.Create(CultureInfo.InvariantCulture, $"{rule.Id}: {ex.Message}"));
            }
        }
        Publish(current => current is not null && current.Version > set.Version ? null : new Snapshot(set.Version, [.. holds]));
        return invalid;
    }

    /// <summary>Süresi dolan kuralları düşürür (düğüm <see cref="NextExpiry"/>'de çağırır).</summary>
    public void Expire()
    {
        if (NextExpiry is { } next && next <= _time.GetUtcNow())
        {
            Publish(current => current is null ? null : current with { Holds = [.. current.Holds.Where(h => h.ExpiresAt > _time.GetUtcNow())] });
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
            var gone = current is null ? [] : current.Holds.Where(h => !next.Holds.Any(n => n.Id == h.Id && n.Realm == h.Realm && n.Query == h.Query)).ToList();
            released = gone.Count > 0;
            if (released)
            {
                // Görüntüden önce: kuralın kalktığını gören bir alarm, durdurulduğu süreyi de bulsun.
                var now = _time.GetUtcNow();
                Volatile.Write(ref _ended, [.. _ended.Where(e => e.To > now - EndedHoldMemory).TakeLast(MaxEndedHolds - Math.Min(gone.Count, MaxEndedHolds)),
                    .. gone.TakeLast(MaxEndedHolds).Select(h => new EndedHold(h.Realm, h.CreatedAt, h.ExpiresAt < now ? h.ExpiresAt : now, h.Matches))]);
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
