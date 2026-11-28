using System.Globalization;
using Cronos;

namespace Seyir.Core.Flows;

/// <summary>
/// Temporal'ın cron ifadesi (robfig/cron ParseStandard kuralları): beş alan ya da <c>@yearly</c>, <c>@monthly</c>,
/// <c>@weekly</c>, <c>@daily</c>, <c>@midnight</c>, <c>@hourly</c> kısaltmaları, <c>@every &lt;süre&gt;</c> ve
/// isteğe bağlı <c>CRON_TZ=</c> (ya da <c>TZ=</c>) saat dilimi öneki. Saat dilimi yoksa UTC.
/// </summary>
public sealed class WorkflowCron
{
    /// <summary>En uzun ifade (FlowInfo'ya ve her Started olayına yazılır).</summary>
    public const int MaxLength = 1_000;

    private static readonly TimeSpan MaxEvery = TimeSpan.FromDays(36_500);

    // robfig: gün-ay ve gün-hafta ikisi de kısıtlıysa VEYA (Cronos VE uygular): iki ifadeye bölünür, erken olanı alınır.
    private readonly CronExpression[] _expressions;
    private readonly TimeZoneInfo _zone;
    private readonly TimeSpan _every;

    private WorkflowCron(CronExpression[] expressions, TimeZoneInfo zone, TimeSpan every)
    {
        _expressions = expressions;
        _zone = zone;
        _every = every;
    }

    /// <summary>Geçersizse null ve nedeni.</summary>
    public static WorkflowCron? Parse(string schedule, out string? error)
    {
        ArgumentNullException.ThrowIfNull(schedule);
        error = null;
        if (schedule.Length > MaxLength)
        {
            error = $"Cron schedule is longer than {MaxLength} characters.";
            return null;
        }
        string text = schedule.Trim();
        var zone = TimeZoneInfo.Utc;
        if (text.StartsWith("CRON_TZ=", StringComparison.Ordinal) || text.StartsWith("TZ=", StringComparison.Ordinal))
        {
            int space = text.IndexOfAny([' ', '\t']);
            if (space < 0)
            {
                error = "Cron schedule has a time zone but no expression.";
                return null;
            }
            string id = text[(text.IndexOf('=', StringComparison.Ordinal) + 1)..space];
            if (!TimeZoneInfo.TryFindSystemTimeZoneById(id, out var found))
            {
                error = $"Unknown time zone '{id}' in cron schedule.";
                return null;
            }
            zone = found;
            text = text[(space + 1)..].Trim();
        }

        if (text.StartsWith("@every ", StringComparison.Ordinal))
        {
            if (!TryParseGoDuration(text["@every ".Length..].Trim(), out var every) || every <= TimeSpan.Zero || every > MaxEvery)
            {
                error = "Cron '@every' needs a positive duration of at most 100 years (for example '@every 1h30m').";
                return null;
            }
            // robfig Every(): bir saniyenin altı bir saniyeye çıkar, kesirli saniye atılır.
            every = every < TimeSpan.FromSeconds(1) ? TimeSpan.FromSeconds(1) : TimeSpan.FromSeconds(Math.Floor(every.TotalSeconds));
            return new WorkflowCron([], zone, every);
        }

        if (text.StartsWith('@'))
        {
            if (text is not ("@yearly" or "@annually" or "@monthly" or "@weekly" or "@daily" or "@midnight" or "@hourly"))
            {
                error = $"Unknown cron descriptor '{text}'.";
                return null;
            }
            return Build([text], zone, out error);
        }

        // Cronos: robfig'in standart beş alanı (alan ayırıcı boşluk ya da sekme); saniye alanı kabul edilmez.
        string[] fields = text.Split([' ', '\t'], StringSplitOptions.RemoveEmptyEntries);
        if (fields.Length != 5)
        {
            error = "Cron schedule must have five fields or be a descriptor such as '@hourly'.";
            return null;
        }
        if (IsRestricted(fields[2]) && IsRestricted(fields[4]))
        {
            return Build([$"{fields[0]} {fields[1]} {fields[2]} {fields[3]} *", $"{fields[0]} {fields[1]} * {fields[3]} {fields[4]}"], zone, out error);
        }
        return Build([string.Join(' ', fields)], zone, out error);
    }

    /// <summary>robfig: alan "*" ya da "?" ile (adım 1) başlamıyorsa kısıtlıdır; "*/2" kısıtlıdır.</summary>
    private static bool IsRestricted(string field) => field is not ("*" or "?" or "*/1" or "?/1");

    private static WorkflowCron? Build(string[] expressions, TimeZoneInfo zone, out string? error)
    {
        error = null;
        try
        {
            return new WorkflowCron([.. expressions.Select(e => CronExpression.Parse(e, CronFormat.Standard))], zone, TimeSpan.Zero);
        }
        catch (CronFormatException ex)
        {
            error = $"Invalid cron schedule: {ex.Message}";
            return null;
        }
    }

    /// <summary>
    /// <paramref name="after"/>'dan sonraki ilk zamanlama (yoksa null). <c>@every</c>: robfig gibi saniyeye yuvarlanmış
    /// an + süre.
    /// </summary>
    public DateTimeOffset? Next(DateTimeOffset after)
    {
        if (_expressions.Length == 0)
        {
            var truncated = new DateTimeOffset(after.UtcTicks - after.UtcTicks % TimeSpan.TicksPerSecond, TimeSpan.Zero);
            return truncated > DateTimeOffset.MaxValue - _every ? null : truncated + _every;
        }
        DateTimeOffset? earliest = null;
        foreach (var expression in _expressions)
        {
            if (expression.GetNextOccurrence(after, _zone) is { } next && (earliest is null || next < earliest))
            {
                earliest = next;
            }
        }
        return earliest;
    }

    /// <summary>Go süre biçimi (ör. "1h30m", "90s", "1.5h", "500ms"); birim zorunlu.</summary>
    private static bool TryParseGoDuration(string text, out TimeSpan duration)
    {
        duration = TimeSpan.Zero;
        if (text.Length == 0)
        {
            return false;
        }
        double ticks = 0;
        int i = 0;
        while (i < text.Length)
        {
            int start = i;
            while (i < text.Length && (char.IsAsciiDigit(text[i]) || text[i] == '.'))
            {
                i++;
            }
            if (start == i || !double.TryParse(text.AsSpan(start, i - start), NumberStyles.AllowDecimalPoint, CultureInfo.InvariantCulture, out double value))
            {
                return false;
            }
            int unitStart = i;
            while (i < text.Length && char.IsAsciiLetter(text[i]) || i < text.Length && text[i] == 'µ')
            {
                i++;
            }
            double unit = text[unitStart..i] switch
            {
                "ns" => TimeSpan.TicksPerMillisecond / 1_000_000.0,
                "us" or "µs" => TimeSpan.TicksPerMillisecond / 1_000.0,
                "ms" => TimeSpan.TicksPerMillisecond,
                "s" => TimeSpan.TicksPerSecond,
                "m" => TimeSpan.TicksPerMinute,
                "h" => TimeSpan.TicksPerHour,
                _ => double.NaN,
            };
            if (double.IsNaN(unit))
            {
                return false;
            }
            ticks += value * unit;
        }
        if (!double.IsFinite(ticks) || ticks > TimeSpan.MaxValue.Ticks)
        {
            return false;
        }
        duration = TimeSpan.FromTicks((long)ticks);
        return true;
    }
}
