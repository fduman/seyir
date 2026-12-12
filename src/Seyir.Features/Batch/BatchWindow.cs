namespace Seyir.Features.Batch;

/// <summary>
/// Bir batch işinin aynı anda süren işlem sayısı (pencere), gecikmeye göre AIMD ile uyarlanır (TCP'nin tıkanıklık
/// penceresi gibi). Her işlem bittiğinde süresi bildirilir. Süre en iyi gözlenenin (taban) iki katını ve
/// <see cref="Slack"/>'i aşarsa ya da işlem geçici hatayla yeniden denendiyse sistem yükleniyor sayılır: pencere dörtte
/// üçüne iner (en çok <see cref="DecreaseEvery"/>'de bir). Aksi hâlde pencere kadar işlem yavaşlamadan bitince bir artar.
/// Böylece toplu işlem boş kümede hızlanır, canlı trafik ağırlaşınca geri çekilir. Taban <see cref="FloorAge"/>'de bir
/// gevşetilir (eski bir anlık en iyi değer pencereyi kalıcı olarak küçük tutmasın).
/// </summary>
public sealed class BatchWindow
{
    /// <summary>İlk pencere (en çoktan büyükse en çok).</summary>
    public const int Initial = 4;

    /// <summary>
    /// Tabana eklenen pay: çok hızlı işlemlerde küçük dalgalanma yavaşlama sayılmasın. Tek düğümlü ölçümde (taban ≈0,4 ms)
    /// pencere ≈20'de dengelendi; hız 32'dekiyle aynıydı, işlem süresi 4,7 ms'den 3 ms'ye indi.
    /// </summary>
    public static readonly TimeSpan Slack = TimeSpan.FromMilliseconds(2);

    /// <summary>İki azaltma arasındaki en kısa süre (aynı yavaşlamanın işlemleri pencereyi art arda küçültmesin).</summary>
    public static readonly TimeSpan DecreaseEvery = TimeSpan.FromMilliseconds(250);

    /// <summary>Tabanın gevşetilme aralığı.</summary>
    public static readonly TimeSpan FloorAge = TimeSpan.FromSeconds(30);

    private readonly Lock _gate = new();
    private readonly int _max;
    private readonly TimeProvider _time;
    private int _limit;
    private int _successes;
    private TimeSpan _floor = TimeSpan.MaxValue;
    private long _floorAt;
    private long _decreasedAt;

    public BatchWindow(int max, TimeProvider? time = null)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(max, 1);
        _max = max;
        _time = time ?? TimeProvider.System;
        _limit = Math.Min(Initial, max);
        _floorAt = _decreasedAt = _time.GetTimestamp();
    }

    /// <summary>Şu anki pencere: aynı anda en çok bu kadar işlem sürebilir.</summary>
    public int Limit
    {
        get
        {
            lock (_gate)
            {
                return _limit;
            }
        }
    }

    /// <summary>
    /// Biten bir işlemin süresi; <paramref name="retried"/>: işlem geçici hatayla yeniden denendi; <paramref name="failed"/>:
    /// kalıcı hatayla bitti (ör. NotFound). Kalıcı hata pencereyi etkilemez: hızlı dönen hata tabanı düşürürse gerçek
    /// işlemlerin hepsi yavaş sayılır ve pencere bire iner.
    /// </summary>
    public void Record(TimeSpan latency, bool retried, bool failed = false)
    {
        if (failed && !retried)
        {
            return;
        }
        lock (_gate)
        {
            long now = _time.GetTimestamp();
            if (latency < _floor)
            {
                (_floor, _floorAt) = (latency, now);
            }
            else if (_time.GetElapsedTime(_floorAt, now) >= FloorAge)
            {
                (_floor, _floorAt) = (latency < _floor * 2 ? latency : _floor * 2, now);
            }
            if (retried || latency > _floor * 2 + Slack)
            {
                _successes = 0;
                if (_time.GetElapsedTime(_decreasedAt, now) >= DecreaseEvery)
                {
                    _limit = Math.Max(1, _limit * 3 / 4);
                    _decreasedAt = now;
                }
            }
            else if (++_successes >= _limit)
            {
                _successes = 0;
                _limit = Math.Min(_max, _limit + 1);
            }
        }
    }
}
