using System.Globalization;

namespace Seyir.Ui.Services;

/// <summary>Sürelerin arayüzdeki kısa biçimi (ör. "30 gün", "12 sa", "45 sn").</summary>
public static class Durations
{
    public static string Format(TimeSpan? duration) => duration switch
    {
        null => "",
        { } d when d <= TimeSpan.Zero => "—",
        { } d when d.TotalDays >= 1 && d.Ticks % TimeSpan.TicksPerDay == 0 => Invariant($"{d.TotalDays:0} gün"),
        { } d when d.TotalHours >= 1 && d.Ticks % TimeSpan.TicksPerHour == 0 => Invariant($"{d.TotalHours:0} sa"),
        { } d when d.TotalMinutes >= 1 && d.Ticks % TimeSpan.TicksPerMinute == 0 => Invariant($"{d.TotalMinutes:0} dk"),
        { } d => Invariant($"{d.TotalSeconds:0.###} sn"),
    };

    private static string Invariant(FormattableString text) => text.ToString(CultureInfo.InvariantCulture);
}
