using System.Buffers.Binary;
using System.Collections.Concurrent;
using Google.Protobuf.WellKnownTypes;
using Temporalio.Api.Schedule.V1;
using Range = Temporalio.Api.Schedule.V1.Range;

namespace Seyir.Core.Schedules;

/// <summary>Bir sonraki çalışma: takvimdeki an (nominal) ve jitter eklenmiş hâli.</summary>
public readonly record struct ScheduleTime(DateTimeOffset Nominal, DateTimeOffset Next);

/// <summary>
/// Derlenmiş schedule tanımı (Temporal: service/worker/scheduler/spec.go'nun portu, MIT). Metin takvimler ve cron
/// metinleri yapılandırılmış takvime çevrilir (<see cref="Canonical"/>: Describe bunu döner); sonraki an takvimlerin ve
/// aralıkların en yakını, hariç tutulan takvimler atlanır, başlangıç ve bitiş zamanına uyulur, jitter deterministiktir
/// (Temporal ile aynı hash: aynı tanım aynı anlarda çalışır).
/// </summary>
public sealed class CompiledScheduleSpec
{
    /// <summary>Hariç tutulanlar yüzünden sonraki anı ararken en çok deneme (aşarsa "çok fazla hariç tutma").</summary>
    public const int MaxIterations = 1_000_000;

    private static readonly ConcurrentDictionary<string, TimeZoneInfo?> ZoneCache = new(StringComparer.Ordinal);

    private readonly ScheduleCalendar[] _calendars;
    private readonly ScheduleCalendar[] _excludes;

    private CompiledScheduleSpec(ScheduleSpec canonical, TimeZoneInfo tz)
    {
        Canonical = canonical;
        TimeZone = tz;
        _calendars = [.. canonical.StructuredCalendar.Select(c => new ScheduleCalendar(c, tz))];
        _excludes = [.. canonical.ExcludeStructuredCalendar.Select(c => new ScheduleCalendar(c, tz))];
    }

    /// <summary>Yapılandırılmış biçim: metin takvimler ve cron metinleri çevrilmiş, saat dilimi cron'dan alınmış.</summary>
    public ScheduleSpec Canonical { get; }

    public TimeZoneInfo TimeZone { get; }

    /// <exception cref="ScheduleSpecException">Tanım geçersiz.</exception>
    public static CompiledScheduleSpec Compile(ScheduleSpec spec)
    {
        ArgumentNullException.ThrowIfNull(spec);
        var canonical = Canonicalize(spec);
        return new CompiledScheduleSpec(canonical, LoadZone(canonical));
    }

    /// <summary>Aralıkların varsayılanlarını doldurur (Temporal: CleanSpec): bitiş başlangıçtan küçükse başlangıç, adım 1.</summary>
    public static void Clean(ScheduleSpec spec)
    {
        ArgumentNullException.ThrowIfNull(spec);
        static void CleanRanges(IEnumerable<Range> ranges)
        {
            foreach (var r in ranges)
            {
                if (r.End < r.Start)
                {
                    r.End = r.Start;
                }
                if (r.Step == 0)
                {
                    r.Step = 1;
                }
            }
        }
        foreach (var c in spec.StructuredCalendar.Concat(spec.ExcludeStructuredCalendar))
        {
            CleanRanges(c.Second);
            CleanRanges(c.Minute);
            CleanRanges(c.Hour);
            CleanRanges(c.DayOfMonth);
            CleanRanges(c.Month);
            CleanRanges(c.Year);
            CleanRanges(c.DayOfWeek);
        }
    }

    private static ScheduleSpec Canonicalize(ScheduleSpec source)
    {
        var spec = source.Clone();
        foreach (var cal in spec.Calendar)
        {
            spec.StructuredCalendar.Add(ScheduleCalendar.Parse(cal));
        }
        spec.Calendar.Clear();
#pragma warning disable CS0612 // exclude_calendar kullanımdan kalktı; SDK'lar hâlâ gönderebilir
        foreach (var cal in spec.ExcludeCalendar)
        {
            spec.ExcludeStructuredCalendar.Add(ScheduleCalendar.Parse(cal));
        }
        spec.ExcludeCalendar.Clear();
#pragma warning restore CS0612

        const string unset = "\0";
        string cronZone = unset;
        foreach (string cron in spec.CronString)
        {
            var (calendar, interval, zone) = ScheduleCalendar.ParseCron(cron);
            if (cronZone != unset && zone != cronZone)
            {
                throw new ScheduleSpecException("conflicting timezone names"); // bütün cron metinleri aynı dilimde olmalı
            }
            cronZone = zone;
            if (calendar is not null)
            {
                spec.StructuredCalendar.Add(calendar);
            }
            if (interval is not null)
            {
                spec.Interval.Add(interval);
            }
        }
        spec.CronString.Clear();
        if (cronZone != unset && cronZone.Length > 0)
        {
            if ((spec.TimezoneName.Length > 0 && spec.TimezoneName != cronZone) || !spec.TimezoneData.IsEmpty)
            {
                throw new ScheduleSpecException("conflicting timezone names");
            }
            spec.TimezoneName = cronZone;
        }
        foreach (var cal in spec.StructuredCalendar)
        {
            Validate(cal);
        }
        foreach (var interval in spec.Interval)
        {
            Validate(interval);
        }
        return spec;
    }

    private static void Validate(StructuredCalendarSpec cal)
    {
        var errors = new List<string>();
        void Check(IEnumerable<Range> ranges, string field, int min, int max)
        {
            foreach (var r in ranges)
            {
                if (r.Start < min || r.Start > max)
                {
                    errors.Add($"{field} Start is not in range [{min}-{max}]");
                }
                if (r.End != 0 && (r.End < r.Start || r.End > max))
                {
                    errors.Add($"{field} End is before Start or not in range [{min}-{max}]");
                }
                if (r.Step < 0)
                {
                    errors.Add($"{field} has invalid Step");
                }
            }
        }
        Check(cal.Second, "Second", 0, 59);
        Check(cal.Minute, "Minute", 0, 59);
        Check(cal.Hour, "Hour", 0, 23);
        Check(cal.DayOfMonth, "DayOfMonth", 1, 31);
        Check(cal.Month, "Month", 1, 12);
        Check(cal.Year, "Year", ScheduleCalendar.MinYear, ScheduleCalendar.MaxYear);
        Check(cal.DayOfWeek, "DayOfWeek", 0, 6);
        if (cal.Comment.Length > ScheduleCalendar.MaxCommentLength)
        {
            errors.Add("comment is too long");
        }
        if (errors.Count > 0)
        {
            throw new ScheduleSpecException("invalid calendar spec: " + string.Join(", ", errors));
        }
    }

    private static void Validate(IntervalSpec interval)
    {
        var every = interval.Interval?.ToTimeSpan() ?? TimeSpan.Zero;
        var phase = interval.Phase?.ToTimeSpan() ?? TimeSpan.Zero;
        if (every < TimeSpan.FromSeconds(1))
        {
            throw new ScheduleSpecException("interval is too small");
        }
        if (phase < TimeSpan.Zero)
        {
            throw new ScheduleSpecException("phase is negative");
        }
        if (phase >= every)
        {
            throw new ScheduleSpecException("phase cannot be greater than Interval");
        }
    }

    /// <summary>Saat dilimi (boşsa UTC). Ham dilim verisi (timezone_data) desteklenmez.</summary>
    private static TimeZoneInfo LoadZone(ScheduleSpec spec)
    {
        if (!spec.TimezoneData.IsEmpty)
        {
            throw new ScheduleSpecException("TimezoneData is not supported; use TimezoneName");
        }
        string name = spec.TimezoneName;
        if (name.Length == 0 || name == "UTC")
        {
            return TimeZoneInfo.Utc;
        }
        var zone = ZoneCache.GetOrAdd(name, static n =>
        {
            if (n == "Local")
            {
                return TimeZoneInfo.Local;
            }
            return TimeZoneInfo.TryFindSystemTimeZoneById(n, out var found) ? found : null;
        });
        return zone ?? throw new ScheduleSpecException($"unknown time zone {name}");
    }

    /// <summary>
    /// Verilen andan sonraki ilk çalışma (Temporal: GetNextTime); yoksa null. <paramref name="jitterSeed"/>: jitter'ı
    /// schedule'a özgü yapan tohum (Temporal: schedule kimliği).
    /// </summary>
    /// <exception cref="ScheduleSpecException">Hariç tutmalar yüzünden arama sınırı aşıldı.</exception>
    public ScheduleTime? GetNextTime(string jitterSeed, DateTimeOffset after)
    {
        long afterUnix = after.ToUnixTimeSeconds();
        if (Canonical.StartTime is { } startTime)
        {
            // Başlangıçtan önceyse hemen öncesine atla (aralığın ilk saniyesi eşleşiyorsa o da dönebilsin).
            long startUnix = startTime.Seconds - 1;
            afterUnix = Math.Max(afterUnix, startUnix);
        }
        long? endUnix = Canonical.EndTime?.Seconds;
        long? nominal = null;
        for (int i = 0; nominal is null || Excluded(nominal.Value); i++)
        {
            if (i >= MaxIterations)
            {
                throw new ScheduleSpecException("the schedule calendar specification has too many exclusions. Please modify the specification.");
            }
            nominal = RawNextTime(afterUnix);
            if (nominal is not { } n || (endUnix is { } end && n > end) || DateTimeOffset.FromUnixTimeSeconds(n).Year > ScheduleCalendar.MaxYear)
            {
                return null;
            }
            afterUnix = n;
        }
        long nominalUnix = nominal.Value;
        var maxJitter = Canonical.Jitter?.ToTimeSpan() ?? TimeSpan.Zero;
        // Jitter bir sonraki nominal anı geçmesin.
        if (RawNextTime(nominalUnix) is { } following && TimeSpan.FromSeconds(following - nominalUnix) < maxJitter)
        {
            maxJitter = TimeSpan.FromSeconds(following - nominalUnix);
        }
        var nominalTime = DateTimeOffset.FromUnixTimeSeconds(nominalUnix);
        return new ScheduleTime(nominalTime, nominalTime + Jitter(jitterSeed, nominalUnix, maxJitter));
    }

    private long? RawNextTime(long after)
    {
        long min = long.MaxValue;
        foreach (var cal in _calendars)
        {
            if (cal.Next(after) is { } next && next < min)
            {
                min = next;
            }
        }
        foreach (var iv in Canonical.Interval)
        {
            long interval = Math.Max((long)(iv.Interval?.ToTimeSpan().TotalSeconds ?? 0), 1);
            long phase = Math.Max((long)(iv.Phase?.ToTimeSpan().TotalSeconds ?? 0), 0);
            long next = (FloorDiv(after - phase, interval) + 1) * interval + phase;
            if (next < min)
            {
                min = next;
            }
        }
        return min == long.MaxValue ? null : min;
    }

    /// <summary>Go'nun tamsayı bölmesi sıfıra doğru keser; Temporal'la aynı sonuç için o kullanılır.</summary>
    private static long FloorDiv(long a, long b) => a / b;

    private bool Excluded(long unix) => _excludes.Any(e => e.Matches(unix));

    /// <summary>
    /// Deterministik jitter (Temporal: addJitter): nominal anın Go ikili biçimi + tohumun FarmHash parmak izi, en çok
    /// jitter'ın milisaniyesine ölçeklenir.
    /// </summary>
    internal static TimeSpan Jitter(string seed, long nominalUnix, TimeSpan maxJitter)
    {
        if (maxJitter <= TimeSpan.Zero)
        {
            return TimeSpan.Zero;
        }
        // Go time.MarshalBinary (sürüm 1, UTC): sürüm, yıl 1'den bu yana saniye (BE), nanosaniye (BE), ofset dakika -1 (BE).
        int seedBytes = System.Text.Encoding.UTF8.GetByteCount(seed);
        Span<byte> buffer = seedBytes <= 256 ? stackalloc byte[15 + seedBytes] : new byte[15 + seedBytes];
        buffer[0] = 1;
        BinaryPrimitives.WriteInt64BigEndian(buffer[1..], nominalUnix + 62_135_596_800);
        BinaryPrimitives.WriteInt32BigEndian(buffer[9..], 0);
        BinaryPrimitives.WriteInt16BigEndian(buffer[13..], -1);
        System.Text.Encoding.UTF8.GetBytes(seed, buffer[15..]);
        ulong fp = FarmHash.Fingerprint32(buffer);
        ulong ms = (ulong)Math.Min((long)maxJitter.TotalMilliseconds, uint.MaxValue);
        return TimeSpan.FromMilliseconds((long)((fp * ms) >> 32));
    }
}
