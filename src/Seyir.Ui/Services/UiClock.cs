using System.Globalization;

namespace Seyir.Ui.Services;

/// <summary>
/// Bir arayüz oturumunun (Blazor devresi) saat gösterimi: tarayıcının saat dilimi ve kullanıcının UTC/yerel seçimi. Saat dilimi
/// tarayıcıdan gelene kadar (ilk çizimden hemen sonra) UTC kullanılır; değişince <see cref="Changed"/> ile bileşenler yeniden çizilir.
/// </summary>
public sealed class UiClock(TimeProvider? time = null)
{
    private readonly TimeProvider _time = time ?? TimeProvider.System;

    /// <summary>Tarayıcının saat dilimi (bilinmiyorsa UTC).</summary>
    public TimeZoneInfo Zone { get; private set; } = TimeZoneInfo.Utc;

    /// <summary>Zamanlar yerel saatle mi gösterilir (false: UTC).</summary>
    public bool Local { get; private set; }

    /// <summary>Gösterimdeki saat diliminin kısa adı ("UTC" ya da "UTC+03:00").</summary>
    public string ZoneLabel
    {
        get
        {
            if (!Local)
            {
                return "UTC";
            }
            var offset = Zone.GetUtcOffset(_time.GetUtcNow());
            return offset == TimeSpan.Zero ? "UTC" : string.Create(CultureInfo.InvariantCulture, $"UTC{(offset < TimeSpan.Zero ? '-' : '+')}{offset:hh\\:mm}");
        }
    }

    public DateTimeOffset Now => _time.GetUtcNow();

    public event Action? Changed;

    /// <summary>Tarayıcıdan gelen ayarlar; tanınmayan IANA adı UTC sayılır.</summary>
    public void Configure(string? timeZoneId, bool local)
    {
        Zone = Find(timeZoneId);
        Local = local;
        Changed?.Invoke();
    }

    public void SetLocal(bool local)
    {
        Local = local;
        Changed?.Invoke();
    }

    /// <summary>Mutlak zaman, seçili saatle (ör. "2026-12-03 14:05:09").</summary>
    public string Format(DateTimeOffset? time) => time is { } t
        ? (Local ? TimeZoneInfo.ConvertTime(t, Zone) : t.ToUniversalTime()).ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture)
        : "";

    /// <summary>Formdaki saat (seçili saat dilimi, ör. <c>datetime-local</c> alanı) → mutlak zaman.</summary>
    public DateTimeOffset FromWall(DateTime wall)
    {
        var unspecified = DateTime.SpecifyKind(wall, DateTimeKind.Unspecified);
        var zone = Local ? Zone : TimeZoneInfo.Utc;
        return new DateTimeOffset(unspecified, zone.GetUtcOffset(unspecified));
    }

    /// <summary>Mutlak zaman → formdaki saat (seçili saat dilimi).</summary>
    public DateTime ToWall(DateTimeOffset time) => (Local ? TimeZoneInfo.ConvertTime(time, Zone) : time.ToUniversalTime()).DateTime;

    /// <summary>Şimdiye göre kısa göreli zaman ("şimdi", "3 dk önce", "2 sa sonra").</summary>
    public string Relative(DateTimeOffset? time) => time is { } t ? RelativeText(t - Now) : "";

    /// <summary>Göreli zaman metni: <paramref name="delta"/> negatifse geçmiş.</summary>
    public static string RelativeText(TimeSpan delta)
    {
        bool future = delta > TimeSpan.Zero;
        var d = delta.Duration();
        if (d < TimeSpan.FromSeconds(5))
        {
            return "şimdi";
        }
        string amount = Brief(d);
        return future ? $"{amount} sonra" : $"{amount} önce";
    }

    /// <summary>Süre, en büyük bir ya da iki birimle ("45 sn", "3 dk 20 sn", "2 sa 5 dk", "4 gün 3 sa").</summary>
    public static string Brief(TimeSpan d)
    {
        d = d.Duration();
        if (d < TimeSpan.FromSeconds(1))
        {
            return string.Create(CultureInfo.InvariantCulture, $"{d.TotalMilliseconds:0} ms");
        }
        if (d < TimeSpan.FromMinutes(1))
        {
            return string.Create(CultureInfo.InvariantCulture, $"{(int)d.TotalSeconds} sn");
        }
        if (d < TimeSpan.FromHours(1))
        {
            return d.Seconds == 0 ? I($"{(int)d.TotalMinutes} dk") : I($"{(int)d.TotalMinutes} dk {d.Seconds} sn");
        }
        if (d < TimeSpan.FromDays(1))
        {
            return d.Minutes == 0 ? I($"{(int)d.TotalHours} sa") : I($"{(int)d.TotalHours} sa {d.Minutes} dk");
        }
        return d.Hours == 0 ? I($"{(int)d.TotalDays} gün") : I($"{(int)d.TotalDays} gün {d.Hours} sa");
    }

    private static string I(FormattableString text) => text.ToString(CultureInfo.InvariantCulture);

    private static TimeZoneInfo Find(string? id)
    {
        if (string.IsNullOrWhiteSpace(id))
        {
            return TimeZoneInfo.Utc;
        }
        try
        {
            return TimeZoneInfo.FindSystemTimeZoneById(id);
        }
        catch (Exception e) when (e is TimeZoneNotFoundException or InvalidTimeZoneException)
        {
            return TimeZoneInfo.Utc;
        }
    }
}
