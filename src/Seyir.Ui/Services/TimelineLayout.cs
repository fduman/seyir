using System.Globalization;

namespace Seyir.Ui.Services;

/// <summary>Zaman çizelgesinde bir satır: geçmiş satırı ve çubuğun yeri (yüzde olarak).</summary>
public sealed record TimelineRow(HistoryItem Item, double Left, double Width, bool Point);

/// <summary>Ölçeğin bir çentiği: yeri (yüzde) ve başlangıca göre zaman.</summary>
public sealed record TimelineTick(double Left, string Label);

/// <summary>
/// Zaman çizelgesinin yerleşimi (saf): her geçmiş satırı (activity, timer, child, workflow task, signal…) run'ın başlangıcından
/// bitişine (sürüyorsa şimdiye) uzanan ölçekte bir çubuk ya da tek olaylık işler için bir nokta olur. Bitmemiş iş şimdiye uzanır.
/// Çok kısa işler görünsün diye çubuk en az <see cref="MinWidth"/> genişliktedir.
/// </summary>
public static class TimelineLayout
{
    public const double MinWidth = 0.4;

    /// <summary>Çizilecek en çok satır (fazlası için arayüz geçmiş sekmesine yönlendirir).</summary>
    public const int MaxRows = 400;

    public static (IReadOnlyList<TimelineRow> Rows, IReadOnlyList<TimelineTick> Ticks, bool Truncated) Build(
        IReadOnlyList<HistoryItem> items, DateTimeOffset start, DateTimeOffset end, DateTimeOffset now, int ticks = 5)
    {
        ArgumentNullException.ThrowIfNull(items);
        var timed = items.Where(i => i.Start is not null && i.Kind != HistoryKind.Workflow).ToList();
        if (end <= start)
        {
            end = start + TimeSpan.FromSeconds(1);
        }
        double span = (end - start).TotalMilliseconds;
        double Pos(DateTimeOffset t) => Math.Clamp((t - start).TotalMilliseconds / span * 100, 0, 100);
        var rows = new List<TimelineRow>();
        foreach (var item in timed.Take(MaxRows))
        {
            double left = Pos(item.Start!.Value);
            bool point = (item.End is null && !item.Open) || (item.End == item.Start && item.Kind is HistoryKind.Signal or HistoryKind.Marker or HistoryKind.Other);
            if (point)
            {
                rows.Add(new TimelineRow(item, left, 0, Point: true));
                continue;
            }
            double right = Pos(item.End ?? (item.Open ? (now < end ? now : end) : item.Start!.Value));
            double width = Math.Max(MinWidth, right - left);
            if (left + width > 100)
            {
                left = Math.Max(0, 100 - width);
            }
            rows.Add(new TimelineRow(item, left, width, Point: false));
        }
        var scale = new List<TimelineTick>();
        for (int i = 0; i <= ticks; i++)
        {
            double fraction = (double)i / ticks;
            scale.Add(new TimelineTick(fraction * 100, Span(TimeSpan.FromMilliseconds(span * fraction))));
        }
        return (rows, scale, timed.Count > MaxRows);
    }

    /// <summary>Kısa süre metni: "0", "850 ms", "12 sn", "3 dk 5 sn", "2 sa 10 dk", "3 g 4 sa".</summary>
    public static string Span(TimeSpan d)
    {
        if (d <= TimeSpan.Zero)
        {
            return "0";
        }
        if (d < TimeSpan.FromSeconds(1))
        {
            return string.Create(CultureInfo.InvariantCulture, $"{d.TotalMilliseconds:0} ms");
        }
        if (d < TimeSpan.FromMinutes(1))
        {
            return string.Create(CultureInfo.InvariantCulture, $"{d.TotalSeconds:0.#} sn");
        }
        if (d < TimeSpan.FromHours(1))
        {
            return d.Seconds == 0 ? $"{d.Minutes} dk" : $"{d.Minutes} dk {d.Seconds} sn";
        }
        if (d < TimeSpan.FromDays(1))
        {
            return d.Minutes == 0 ? $"{d.Hours} sa" : $"{d.Hours} sa {d.Minutes} dk";
        }
        return d.Hours == 0 ? $"{(int)d.TotalDays} g" : $"{(int)d.TotalDays} g {d.Hours} sa";
    }
}
