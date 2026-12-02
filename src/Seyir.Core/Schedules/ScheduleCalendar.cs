using System.Globalization;
using Google.Protobuf.WellKnownTypes;
using Temporalio.Api.Schedule.V1;
using Range = Temporalio.Api.Schedule.V1.Range;

namespace Seyir.Core.Schedules;

/// <summary>Geçersiz schedule tanımı (Temporal: InvalidArgument).</summary>
public sealed class ScheduleSpecException : Exception
{
    public ScheduleSpecException(string message) : base(message)
    {
    }

    public ScheduleSpecException() : this("invalid schedule spec")
    {
    }

    public ScheduleSpecException(string message, Exception inner) : base(message, inner)
    {
    }
}

/// <summary>
/// Schedule takvimi (Temporal: service/worker/scheduler/calendar.go'nun portu, MIT). Metin takvim tanımlarını ve cron
/// metinlerini yapılandırılmış takvime çevirir; derlenmiş takvim bir anın eşleşip eşleşmediğini ve sonraki eşleşen anı
/// (saniye çözünürlükte, saat diliminde, yaz saati geçişleri Temporal gibi) verir.
/// </summary>
internal sealed class ScheduleCalendar
{
    public const int MinYear = 2000;
    public const int MaxYear = 2100;
    public const int MaxCommentLength = 200;

    private enum ParseMode
    {
        Int,
        Year,
        Month,
        DayOfWeek,
    }

    private static readonly string[] MonthNames =
        ["january", "february", "march", "april", "may", "june", "july", "august", "september", "october", "november", "december"];

    private static readonly string[] DayNames = ["sunday", "monday", "tuesday", "wednesday", "thursday", "friday", "saturday"];

    private readonly TimeZoneInfo _tz;
    private readonly Func<int, bool> _year;
    private readonly ulong _month, _dayOfMonth, _dayOfWeek, _hour, _minute, _second;

    public ScheduleCalendar(StructuredCalendarSpec cal, TimeZoneInfo tz)
    {
        _tz = tz;
        _year = YearMatcher(cal.Year);
        _month = Bits(cal.Month, 12);
        _dayOfMonth = Bits(cal.DayOfMonth, 31);
        _dayOfWeek = Bits(cal.DayOfWeek, 6);
        _hour = Bits(cal.Hour, 23);
        _minute = Bits(cal.Minute, 59);
        _second = Bits(cal.Second, 59);
    }

    private static bool Has(ulong bits, int v) => v is >= 0 and < 64 && ((1UL << v) & bits) != 0;

    /// <summary>Unix saniyesi bu takvime uyuyor mu.</summary>
    public bool Matches(long unix)
    {
        var t = Zones.Local(unix, _tz);
        return _year(t.Year) && Has(_month, t.Month) && Has(_dayOfMonth, t.Day) && Has(_dayOfWeek, (int)t.DayOfWeek)
            && Has(_hour, t.Hour) && Has(_minute, t.Minute) && Has(_second, t.Second);
    }

    /// <summary>Verilen andan sonraki ilk eşleşen an (unix saniyesi); yoksa null.</summary>
    public long? Next(long unix)
    {
        var t = Zones.Local(unix, _tz);
        int y = t.Year, mo = t.Month, d = t.Day, h = t.Hour, m = t.Minute, s = t.Second;
        long dstOffset = 0;
        if (Zones.Local(unix - 3600, _tz).Hour == h)
        {
            dstOffset = 3600; // yaz saati geçişinde tekrarlanan saatin ikinci kopyasındayız
        }
        s++;
        while (true)
        {
            if (s >= 60)
            {
                (m, s) = (m + 1, 0);
            }
            if (m >= 60)
            {
                long prev = Zones.Unix(y, mo, d, h, 0, 0, _tz);
                (h, m) = (h + 1, 0);
                long next = Zones.Unix(y, mo, d, h, 0, 0, _tz);
                // Bir sonraki saate geçtik ama iki saat ilerledik: tekrarlanan saati atladık, ofsetle yeniden dene.
                if (dstOffset == 0 && next - prev > 3600)
                {
                    h--;
                    dstOffset = 3600;
                }
                else
                {
                    dstOffset = 0;
                }
            }
            if (h >= 24)
            {
                (d, h) = (d + 1, 0);
            }
            if (d > DaysInMonth(mo, y))
            {
                (mo, d) = (mo + 1, 1);
            }
            if (mo > 12)
            {
                (y, mo) = (y + 1, 1);
            }
            if (y > MaxYear)
            {
                return null;
            }
            if (!_year(y))
            {
                (y, mo, d, h, m, s) = (y + 1, 1, 1, 0, 0, 0);
                dstOffset = 0;
                continue;
            }
            bool restart = false;
            while (!Has(_month, mo))
            {
                (mo, d, h, m, s) = (mo + 1, 1, 0, 0, 0);
                dstOffset = 0;
                if (mo > 12)
                {
                    restart = true;
                    break;
                }
            }
            if (restart)
            {
                continue;
            }
            while (!Has(_dayOfMonth, d) || !Has(_dayOfWeek, (int)new DateTime(y, mo, d).DayOfWeek))
            {
                (d, h, m, s) = (d + 1, 0, 0, 0);
                dstOffset = 0;
                if (d > DaysInMonth(mo, y))
                {
                    restart = true;
                    break;
                }
            }
            if (restart)
            {
                continue;
            }
            while (!Has(_hour, h))
            {
                (h, m, s) = (h + 1, 0, 0);
                dstOffset = 0;
                if (h >= 24)
                {
                    restart = true;
                    break;
                }
            }
            if (restart)
            {
                continue;
            }
            while (!Has(_minute, m))
            {
                (m, s) = (m + 1, 0);
                if (m >= 60)
                {
                    restart = true;
                    break;
                }
            }
            if (restart)
            {
                continue;
            }
            while (!Has(_second, s))
            {
                s++;
                if (s >= 60)
                {
                    restart = true;
                    break;
                }
            }
            if (restart)
            {
                continue;
            }
            long found = Zones.Unix(y, mo, d, h, m, s, _tz);
            // Yaz saati geçişinin atladığı (var olmayan) bir saate denk geldik: saat beklenenden farklı.
            if (Zones.Local(found, _tz).Hour != h)
            {
                (h, m, s) = (h + 1, 0, 0);
                continue;
            }
            return found + dstOffset;
        }
    }

    // ------------------------------------------------------------------ ayrıştırma

    /// <summary>Metin takvimi yapılandırılmışa çevirir (boş alanlar Temporal varsayılanlarıyla: her gün gece yarısı).</summary>
    public static StructuredCalendarSpec Parse(CalendarSpec cal)
    {
        var errors = new List<string>();
        RepeatedRanges(cal.Second, "Second", "0", 0, 59, ParseMode.Int, errors, out var second);
        RepeatedRanges(cal.Minute, "Minute", "0", 0, 59, ParseMode.Int, errors, out var minute);
        RepeatedRanges(cal.Hour, "Hour", "0", 0, 23, ParseMode.Int, errors, out var hour);
        RepeatedRanges(cal.DayOfWeek, "DayOfWeek", "*", 0, 7, ParseMode.DayOfWeek, errors, out var dow);
        RepeatedRanges(cal.DayOfMonth, "DayOfMonth", "*", 1, 31, ParseMode.Int, errors, out var dom);
        RepeatedRanges(cal.Month, "Month", "*", 1, 12, ParseMode.Month, errors, out var month);
        RepeatedRanges(cal.Year, "Year", "*", MinYear, MaxYear, ParseMode.Year, errors, out var year);
        if (errors.Count > 0)
        {
            throw new ScheduleSpecException(string.Join(", ", errors));
        }
        var spec = new StructuredCalendarSpec { Comment = cal.Comment };
        spec.Second.Add(second);
        spec.Minute.Add(minute);
        spec.Hour.Add(hour);
        spec.DayOfWeek.Add(dow);
        spec.DayOfMonth.Add(dom);
        spec.Month.Add(month);
        spec.Year.Add(year);
        return spec;
    }

    private static void RepeatedRanges(string s, string field, string def, int min, int max, ParseMode mode, List<string> errors, out List<Range> ranges)
    {
        try
        {
            ranges = MakeRange(s, field, def, min, max, mode);
        }
        catch (ScheduleSpecException ex)
        {
            errors.Add(ex.Message);
            ranges = [];
        }
    }

    /// <summary>
    /// Cron metni (Temporal: parseCronString): isteğe bağlı <c>CRON_TZ=</c>/<c>TZ=</c> öneki, <c>#</c> sonrası açıklama,
    /// <c>@every 5h/45m</c> aralığı, <c>@hourly</c> gibi kısaltmalar, 5–7 alan (saniye ve yıl isteğe bağlı).
    /// </summary>
    public static (StructuredCalendarSpec? Calendar, IntervalSpec? Interval, string TimeZone) ParseCron(string text)
    {
        string c = text.Trim();
        string tz = "";
        if (c.StartsWith("TZ=", StringComparison.Ordinal) || c.StartsWith("CRON_TZ=", StringComparison.Ordinal))
        {
            int space = c.IndexOf(' ', StringComparison.Ordinal);
            if (space < 0)
            {
                throw new ScheduleSpecException("CronString has time zone but missing fields");
            }
            tz = c[(c.IndexOf('=', StringComparison.Ordinal) + 1)..space];
            c = c[(space + 1)..];
        }
        string comment = "";
        int hash = c.IndexOf('#', StringComparison.Ordinal);
        if (hash >= 0)
        {
            comment = c[(hash + 1)..].Trim();
            c = c[..hash];
        }
        c = c.Trim();
        if (c.StartsWith("@every", StringComparison.Ordinal))
        {
            return (null, ParseEvery(c), "");
        }
        c = c switch
        {
            "@yearly" or "@annually" => "0 0 1 1 *",
            "@monthly" => "0 0 1 * *",
            "@weekly" => "0 0 * * 0",
            "@daily" or "@midnight" => "0 0 * * *",
            "@hourly" => "0 * * * *",
            _ => c,
        };
        var fields = c.Split((char[]?)null, StringSplitOptions.RemoveEmptyEntries);
        var cal = new CalendarSpec { Comment = comment };
        switch (fields.Length)
        {
            case 5:
                (cal.Minute, cal.Hour, cal.DayOfMonth, cal.Month, cal.DayOfWeek) = (fields[0], fields[1], fields[2], fields[3], fields[4]);
                break;
            case 6:
                (cal.Minute, cal.Hour, cal.DayOfMonth, cal.Month, cal.DayOfWeek, cal.Year) = (fields[0], fields[1], fields[2], fields[3], fields[4], fields[5]);
                break;
            case 7:
                (cal.Second, cal.Minute, cal.Hour, cal.DayOfMonth, cal.Month, cal.DayOfWeek, cal.Year) =
                    (fields[0], fields[1], fields[2], fields[3], fields[4], fields[5], fields[6]);
                break;
            default:
                throw new ScheduleSpecException("CronString does not have 5-7 fields");
        }
        return (Parse(cal), null, tz);
    }

    private static IntervalSpec ParseEvery(string c)
    {
        int space = c.IndexOf(' ', StringComparison.Ordinal);
        if (space < 0)
        {
            throw new ScheduleSpecException("CronString does not have interval after @every");
        }
        string rest = c[(space + 1)..];
        int slash = rest.IndexOf('/', StringComparison.Ordinal);
        var interval = new IntervalSpec { Interval = Duration.FromTimeSpan(ParseDuration(slash < 0 ? rest : rest[..slash])) };
        if (slash >= 0 && slash < rest.Length - 1) // Temporal: boş faz yok sayılır
        {
            interval.Phase = Duration.FromTimeSpan(ParseDuration(rest[(slash + 1)..]));
        }
        return interval;
    }

    /// <summary>Go süre biçimi, gün birimiyle (Temporal: timestamp.ParseDuration): "1h30m", "5d", "1.5h".</summary>
    /// <summary>Go süresinin üst sınırı (int64 nanosaniye, ~292 yıl).</summary>
    private const double MaxDurationTicks = long.MaxValue / 100.0;

    internal static TimeSpan ParseDuration(string text)
    {
        string s = text; // Go gibi boşluk kırpılmaz
        if (s.Length == 0)
        {
            throw new ScheduleSpecException($"invalid duration \"{text}\"");
        }
        bool negative = s[0] == '-';
        if (s[0] is '-' or '+')
        {
            s = s[1..];
        }
        if (s.Length == 0)
        {
            throw new ScheduleSpecException($"invalid duration \"{text}\"");
        }
        if (s == "0")
        {
            return TimeSpan.Zero;
        }
        double ticks = 0;
        int i = 0;
        while (i < s.Length)
        {
            int start = i;
            while (i < s.Length && (char.IsAsciiDigit(s[i]) || s[i] == '.'))
            {
                i++;
            }
            if (start == i || !double.TryParse(s[start..i], NumberStyles.AllowDecimalPoint, CultureInfo.InvariantCulture, out double value))
            {
                throw new ScheduleSpecException($"invalid duration \"{text}\"");
            }
            int unitStart = i;
            while (i < s.Length && !char.IsAsciiDigit(s[i]) && s[i] != '.')
            {
                i++;
            }
            double unit = s[unitStart..i] switch
            {
                "ns" => 0.01,
                "us" or "µs" or "μs" => 10,
                "ms" => TimeSpan.TicksPerMillisecond,
                "s" => TimeSpan.TicksPerSecond,
                "m" => TimeSpan.TicksPerMinute,
                "h" => TimeSpan.TicksPerHour,
                "d" => TimeSpan.TicksPerDay,
                _ => throw new ScheduleSpecException($"invalid duration \"{text}\""),
            };
            ticks += value * unit;
        }
        if (ticks > MaxDurationTicks)
        {
            throw new ScheduleSpecException($"invalid duration \"{text}\"");
        }
        var result = TimeSpan.FromTicks((long)ticks);
        return negative ? -result : result;
    }

    /// <summary>
    /// Alan metnini aralıklara çevirir: <c>*</c>, <c>x</c>, <c>x-z</c>, <c>x-z/y</c>, <c>x/y</c>, virgülle listeler; ay ve gün
    /// adları (en az üç / iki harf). Haftanın günü 7 Pazar'dır (0'a çevrilir).
    /// </summary>
    private static List<Range> MakeRange(string text, string field, string def, int min, int max, ParseMode mode)
    {
        string s = text.Trim();
        if (s.Length == 0)
        {
            s = def;
        }
        var ranges = new List<Range>();
        if (s == "*" && mode == ParseMode.Year)
        {
            return ranges; // yıl: hepsi boş listeyle gösterilir
        }
        foreach (string whole in s.Split(','))
        {
            string part = whole;
            int step = 1;
            bool hasStep = false;
            int slashes = part.Count(ch => ch == '/');
            if (slashes > 1)
            {
                throw new ScheduleSpecException($"{field} has too many slashes");
            }
            if (slashes == 1)
            {
                var pieces = part.Split('/', 2);
                if (pieces[1].Length == 0)
                {
                    throw new ScheduleSpecException($"{field} missing step value");
                }
                part = pieces[0];
                if (!int.TryParse(pieces[1], NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out step))
                {
                    throw new ScheduleSpecException($"{field} has invalid Step");
                }
                if (step < 1)
                {
                    throw new ScheduleSpecException($"{field} has invalid Step");
                }
                hasStep = true;
            }
            int start = min, end = max;
            if (part != "*")
            {
                if (part.Contains('-', StringComparison.Ordinal))
                {
                    if (part.Count(ch => ch == '-') > 1)
                    {
                        throw new ScheduleSpecException($"{field} has too many dashes");
                    }
                    var pieces = part.Split('-', 2);
                    if (!TryParseValue(pieces[0], min, max, mode, out start))
                    {
                        throw new ScheduleSpecException($"{field} Start is not in range [{min}-{max}]");
                    }
                    if (!TryParseValue(pieces[1], start, max, mode, out end))
                    {
                        throw new ScheduleSpecException($"{field} End is before Start or not in range [{min}-{max}]");
                    }
                }
                else
                {
                    if (!TryParseValue(part, min, max, mode, out start))
                    {
                        throw new ScheduleSpecException($"{field} is not in range [{min}-{max}]");
                    }
                    if (!hasStep)
                    {
                        end = start; // adımsız tek değer yalnızca kendisi; adımlı tek değer sona kadar
                    }
                }
            }
            if (mode == ParseMode.DayOfWeek && end == 7)
            {
                // 7 Pazar: 0'a çevrilir; gerekiyorsa ayrı bir 0 aralığı eklenir (Temporal ile aynı kural).
                if ((7 - start) % step == 0 && (step > 1 || (step == 1 && start > 1)))
                {
                    ranges.Add(new Range { Start = 0 });
                    if (start == 7)
                    {
                        continue;
                    }
                }
                end = 6;
            }
            if (start == end)
            {
                end = 0; // varsayılan değer: proto küçük kalsın
            }
            if (step == 1)
            {
                step = 0;
            }
            ranges.Add(new Range { Start = start, End = end, Step = step });
        }
        return ranges;
    }

    private static bool TryParseValue(string s, int min, int max, ParseMode mode, out int value)
    {
        if (mode == ParseMode.Month && s.Length >= 3)
        {
            string lower = s.ToLowerInvariant();
            for (int i = 0; i < MonthNames.Length; i++)
            {
                if (MonthNames[i].StartsWith(lower, StringComparison.Ordinal))
                {
                    value = i + 1;
                    return value >= min && value <= max;
                }
            }
        }
        else if (mode == ParseMode.DayOfWeek && s.Length >= 2)
        {
            string lower = s.ToLowerInvariant();
            for (int i = 0; i < DayNames.Length; i++)
            {
                if (DayNames[i].StartsWith(lower, StringComparison.Ordinal))
                {
                    value = i;
                    return value >= min && value <= max;
                }
            }
        }
        if (!int.TryParse(s, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out value))
        {
            return false;
        }
        return value >= min && value <= max;
    }

    private static ulong Bits(IEnumerable<Range> ranges, int max)
    {
        ulong bits = 0;
        foreach (int v in Values(ranges, max))
        {
            if (v is >= 0 and < 64)
            {
                bits |= 1UL << v;
            }
        }
        return bits;
    }

    private static Func<int, bool> YearMatcher(Google.Protobuf.Collections.RepeatedField<Range> ranges)
    {
        if (ranges.Count == 0)
        {
            return static _ => true; // yıl: boş liste hepsi demek
        }
        var years = Values(ranges, MaxYear).ToHashSet();
        return years.Contains;
    }

    /// <summary>Aralıkların değerleri, alanın üst sınırında kesilerek (doğrulanmamış hariç tutma takvimi bellek tüketmesin).</summary>
    private static IEnumerable<int> Values(IEnumerable<Range> ranges, int max)
    {
        foreach (var r in ranges)
        {
            int start = Math.Max(r.Start, 0), end = Math.Min(r.End, max), step = r.Step;
            if (step <= 0)
            {
                step = 1;
            }
            if (end < start)
            {
                end = start;
            }
            for (long v = start; v <= end; v += step)
            {
                yield return (int)v;
            }
        }
    }

    internal static int DaysInMonth(int month, int year) => month == 2
        ? (DateTime.IsLeapYear(year) ? 29 : 28)
        : 30 + ((0b1010110101010 >> month) & 1);
}

/// <summary>
/// Saat dilimi dönüşümleri, Go'nun time.Date davranışıyla: yaz saati geçişinin atladığı yerel saat ve iki kez yaşanan
/// yerel saat için büyük ofset seçilir (atlanan saat bir önceki saate, tekrarlanan saat ilk kopyasına düşer).
/// </summary>
internal static class Zones
{
    public static DateTime Local(long unix, TimeZoneInfo tz) =>
        TimeZoneInfo.ConvertTimeFromUtc(DateTime.UnixEpoch.AddSeconds(unix), tz);

    /// <summary>
    /// Yerel tarih-saatin unix saniyesi; saat 24 gibi taşan değerler sonraki güne normalleşir. Go'nun time.Date
    /// algoritması: duvar saati UTC sayılıp o andaki ofset alınır, sonuç o ofsetin dönemine düşmüyorsa sonucun ofseti
    /// kullanılır (ofset sıfırsa düzeltme yok). Böylece atlanan ve tekrarlanan saatler Go'daki gibi çözülür.
    /// </summary>
    public static long Unix(int y, int mo, int d, int h, int m, int s, TimeZoneInfo tz)
    {
        var wall = new DateTime(y, mo, d, 0, 0, 0, DateTimeKind.Utc).AddHours(h).AddMinutes(m).AddSeconds(s);
        var offset = tz.GetUtcOffset(wall);
        if (offset != TimeSpan.Zero)
        {
            var utc = wall - offset;
            var actual = tz.GetUtcOffset(utc);
            if (actual != offset)
            {
                offset = actual;
            }
        }
        return (long)(wall - offset - DateTime.UnixEpoch).TotalSeconds;
    }
}
