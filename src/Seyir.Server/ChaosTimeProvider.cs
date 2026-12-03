namespace Seyir.Server;

/// <summary>
/// Kaos testleri için kaydırılabilir duvar saati (<c>Seyir:Chaos:Enabled=true</c> ile açılır, üretimde kullanılmaz).
/// Yalnızca <see cref="GetUtcNow"/> kayar: zamanlayıcılar ve süre ölçümü (<see cref="GetTimestamp"/>) gerçek monoton
/// saatte kalır. Gerçek bir saat sıçraması (NTP düzeltmesi, VM'nin askıdan dönmesi) da böyle davranır. Düğümün bütün
/// bileşenleri bu sağlayıcıyı kullanır (<see cref="SeyirHost"/>); gRPC deadline hesapları taşımanın kendi saatinde
/// (<see cref="DateTime.UtcNow"/>) kalır, çünkü deadline'ı gRPC de o saatle ölçer.
/// </summary>
public sealed class ChaosTimeProvider(TimeProvider inner) : TimeProvider
{
    /// <summary>Kaymanın mutlak üst sınırı: yanlış birimle verilen değer düğümü yıllar öteye atmasın.</summary>
    public static readonly TimeSpan MaxOffset = TimeSpan.FromDays(1);

    private long _offsetTicks;

    public ChaosTimeProvider() : this(System)
    {
    }

    /// <summary>Duvar saatinin gerçek saatten farkı (ileri pozitif, geri negatif).</summary>
    public TimeSpan Offset
    {
        get => TimeSpan.FromTicks(Volatile.Read(ref _offsetTicks));
        set
        {
            if (value.Duration() > MaxOffset)
            {
                throw new ArgumentOutOfRangeException(nameof(value), value, $"Clock offset must be within ±{MaxOffset}.");
            }
            Volatile.Write(ref _offsetTicks, value.Ticks);
        }
    }

    public override DateTimeOffset GetUtcNow() => inner.GetUtcNow() + Offset;

    public override long GetTimestamp() => inner.GetTimestamp();

    public override long TimestampFrequency => inner.TimestampFrequency;

    public override TimeZoneInfo LocalTimeZone => inner.LocalTimeZone;

    public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period) =>
        inner.CreateTimer(callback, state, dueTime, period);
}
