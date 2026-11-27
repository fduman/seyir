namespace Seyir.Core.Ports;

/// <summary>
/// Zaman portu. Üretimde <see cref="TimeProvider.System"/>, testlerde sahte saat
/// (Microsoft.Extensions.TimeProvider.Testing) kullanılır. Domain ve use case kodu
/// DateTime.UtcNow'u doğrudan çağırmaz.
/// </summary>
public interface IClock
{
    TimeProvider Time { get; }
}

public sealed class SystemClock : IClock
{
    public TimeProvider Time => TimeProvider.System;
}
