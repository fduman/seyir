namespace Seyir.Core.Queues;

/// <summary>Giden çağrının hedefi (Temporal: outbound kuyruğunda namespace + destination): kota ve devre kesici bunun başınadır.</summary>
public readonly record struct OutboundDestination(string RealmId, string EndpointId);

/// <summary>Kesicinin bir çağrı için kararı.</summary>
public enum BreakerDecision : byte
{
    /// <summary>Çağrı yapılabilir.</summary>
    Allow,
    /// <summary>Deneme çağrısı sürüyor: sonucu beklenir.</summary>
    Wait,
    /// <summary>Kesici açık: hedefe gidilmez.</summary>
    Reject,
}

/// <summary>Yapılan çağrının kesiciye etkisi.</summary>
public enum BreakerReport : byte
{
    Success,
    /// <summary>Hedefin hatası: zaman aşımı ya da yeniden denenebilir handler hatası.</summary>
    Failure,
    /// <summary>Hedef hakkında bilgi vermez: çağrı hedefe ulaşmadı, vazgeçildi ya da Seyir'in kendi hatası.</summary>
    Neutral,
}

/// <summary>
/// Düğümdeki giden çağrı hedeflerinin devre kesicileri (Temporal: outbound kuyruğunun gobreaker'ı). Hedef art arda
/// <see cref="FailureThreshold"/>'dan çok hata verirse kesici <see cref="OpenDuration"/> boyunca açılır; sonra tek deneme
/// çağrısı geçer: başarılıysa kapanır, hedef hatasıysa yeniden açılır. Düğümün bütün cell'leri paylaşır: her cell'in hedefi
/// ayrı ayrı öğrenmesi gerekmesin. Yalnızca bellektedir. Thread-safe.
/// </summary>
public sealed class OutboundBreakers(TimeProvider time)
{
    public int FailureThreshold { get; init; } = 5;

    public TimeSpan OpenDuration { get; init; } = TimeSpan.FromSeconds(60);

    /// <summary>Hata veren hedef sayısı bunu aşınca uzun süredir çağrılmayanlar unutulur.</summary>
    private const int PurgeAt = 4096;

    private static readonly TimeSpan ForgetAfter = TimeSpan.FromMinutes(10);

    private readonly Lock _lock = new();
    // Yalnızca son çağrısı başarısız olan hedefler; kaydı olmayan hedefin kesicisi kapalıdır.
    private readonly Dictionary<OutboundDestination, State> _states = [];
    private long _generation;

    private sealed class State
    {
        public int Failures;
        public bool Tripped; // açık ya da deneme aşamasında
        public bool Probing;
        public long Generation; // 0: kapalı; açılınca ve deneme başlayınca artar, eski çağrıların sonucu sayılmaz
        public long Changed;
    }

    /// <param name="permit">İzin verilen çağrının nesli; <see cref="Report"/>'a geri verilir (Allow ise mutlaka).</param>
    public BreakerDecision TryAcquire(OutboundDestination destination, out long permit)
    {
        lock (_lock)
        {
            permit = 0;
            if (!_states.TryGetValue(destination, out var state) || !state.Tripped)
            {
                return BreakerDecision.Allow;
            }
            if (state.Probing)
            {
                return BreakerDecision.Wait;
            }
            if (time.GetElapsedTime(state.Changed) < OpenDuration)
            {
                return BreakerDecision.Reject;
            }
            state.Probing = true;
            permit = state.Generation = ++_generation;
            return BreakerDecision.Allow;
        }
    }

    /// <summary>İzin alınmış çağrının sonucu. Kesici durumu değiştikten sonra gelen eski çağrı sonucu yok sayılır.</summary>
    public void Report(OutboundDestination destination, long permit, BreakerReport report)
    {
        lock (_lock)
        {
            if (!_states.TryGetValue(destination, out var state))
            {
                if (report != BreakerReport.Failure || permit != 0)
                {
                    return;
                }
                if (_states.Count >= PurgeAt)
                {
                    Purge();
                }
                _states[destination] = state = new State();
            }
            if (state.Generation != permit)
            {
                return;
            }
            switch (report)
            {
                case BreakerReport.Success:
                    _states.Remove(destination);
                    break;
                case BreakerReport.Neutral:
                    state.Probing = false; // deneme hedefe ulaşmadı: sıradaki çağrı dener
                    break;
                default:
                    state.Failures++;
                    state.Changed = time.GetTimestamp();
                    if (state.Tripped || state.Failures > FailureThreshold)
                    {
                        state.Tripped = true;
                        state.Probing = false;
                        state.Generation = ++_generation;
                    }
                    break;
            }
        }
    }

    /// <summary>Kesici açık mı: yeni çağrı şu an hedefe gitmez.</summary>
    public bool IsOpen(OutboundDestination destination)
    {
        lock (_lock)
        {
            return _states.TryGetValue(destination, out var state) && state.Tripped && !state.Probing
                && time.GetElapsedTime(state.Changed) < OpenDuration;
        }
    }

    /// <summary>Kesici kapalı değil: açık ya da deneme çağrısını bekliyor (Temporal: Describe'daki <c>BLOCKED</c>).</summary>
    public bool IsTripped(OutboundDestination destination)
    {
        lock (_lock)
        {
            return _states.TryGetValue(destination, out var state) && state.Tripped;
        }
    }

    private void Purge()
    {
        foreach (var (key, state) in _states)
        {
            if (!state.Probing && time.GetElapsedTime(state.Changed) > ForgetAfter)
            {
                _states.Remove(key);
            }
        }
    }
}
