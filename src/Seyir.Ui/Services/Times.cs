using System.Globalization;

namespace Seyir.Ui.Services;

/// <summary>Zamanların arayüzdeki biçimi (UTC; sunucu tarayıcının saat dilimini bilmez).</summary>
public static class Times
{
    public static string Format(DateTimeOffset? time) =>
        time is { } t ? t.UtcDateTime.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture) : "";
}
