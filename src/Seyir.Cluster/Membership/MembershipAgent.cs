using Seyir.Core.Ports;

namespace Seyir.Cluster.Membership;

public sealed record MembershipOptions
{
    /// <summary>Düğümün kümedeki kalıcı adı (yeniden başlatmada aynı kalır).</summary>
    public required string NodeId { get; init; }

    /// <summary>Diğer düğümlerin bu düğüme ulaştığı iç gRPC adresi (host:port).</summary>
    public required string Address { get; init; }

    /// <summary>Bu düğümün bildiği en yüksek şema sürümü (küme çapında migration kapısı için yayımlanır).</summary>
    public int SchemaVersion { get; init; }

    /// <summary>Heartbeat aralığı. Tek bir turun süre sınırı <see cref="Ttl"/>'nin üçte biridir.</summary>
    public TimeSpan HeartbeatInterval { get; init; } = TimeSpan.FromSeconds(1);

    /// <summary>
    /// Heartbeat gelmeyen kaydın canlı sayıldığı süre; en az üç heartbeat aralığı (tek kaçan heartbeat üyeliği
    /// oynatmasın). Temporal ~20 sn kullanır; biz daha çabuk tepki veririz (çöken düğümün cell'leri ~5-6 sn'de devralınır).
    /// Kısa TTL'nin bedeli: veritabanı TTL'den uzun duraklarsa düğüm üyeliğini taze saymaz ve cell'lerini bırakır.
    /// </summary>
    public TimeSpan Ttl { get; init; } = TimeSpan.FromSeconds(5);

    /// <summary>Süresi bu kadar önce dolmuş kayıtlar silinir (tablo büyümesin).</summary>
    public TimeSpan PruneAfter { get; init; } = TimeSpan.FromHours(1);

    public INodeEvents Events { get; init; } = NullNodeEvents.Instance;

    public TimeProvider Time { get; init; } = TimeProvider.System;
}

/// <summary>
/// Üyeliğin bir anlık görüntüsü. <see cref="Version"/> her değişiklikte artar. <see cref="SelfLive"/>: bu düğüm son
/// başarılı okumada canlı üyeler arasındaydı. <see cref="LastSuccessTimestamp"/> monoton zaman damgasıdır
/// (<see cref="TimeProvider.GetTimestamp"/>); 0 = henüz başarılı tur yok.
/// </summary>
public sealed record MembershipView(CellRing Ring, long Version, bool SelfLive, long LastSuccessTimestamp)
{
    public static MembershipView Empty { get; } = new(new CellRing([]), 0, SelfLive: false, LastSuccessTimestamp: 0);
}

/// <summary>
/// Bu düğümün üyelik ajanı (Temporal: ringpop'un veritabanı tabanlı karşılığı). Düzenli heartbeat yazar, canlı
/// üyeleri okur ve üyelik değişince yeni bir <see cref="MembershipView"/> yayımlar. Veritabanına ulaşamazsa son
/// görüntüyü korur ama <see cref="IsFresh"/> false olur: tüketiciler (cell denetleyici, yönlendirme) bayat
/// görüntüyle yeni sahiplik kararı vermez. Halka yalnızca tavsiyedir; doğruluk cell epoch fence'tedir.
/// </summary>
public sealed class MembershipAgent
{
    private readonly IMembershipStore _store;
    private readonly MembershipOptions _options;
    private readonly Guid _sessionId = Guid.CreateVersion7();
    private readonly long _sessionStart;
    private readonly int _pruneOffset = Random.Shared.Next(PruneEvery);
    private volatile State _state = new(MembershipView.Empty);
    private long _lastSuccess;
    private int _beats;

    private const int PruneEvery = 30;

    public MembershipAgent(IMembershipStore store, MembershipOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentException.ThrowIfNullOrEmpty(options.NodeId);
        ArgumentException.ThrowIfNullOrEmpty(options.Address);
        if (options.HeartbeatInterval <= TimeSpan.Zero || options.Ttl < options.HeartbeatInterval * 3)
        {
            throw new ArgumentException("Ttl must be at least three heartbeat intervals.", nameof(options));
        }
        _store = store;
        _options = options;
        _sessionStart = options.Time.GetUtcNow().UtcTicks;
    }

    public string NodeId => _options.NodeId;

    public Guid SessionId => _sessionId;

    /// <summary>Son yayımlanan görüntü (ilk başarılı turdan önce boştur).</summary>
    public MembershipView View => _state.View;

    /// <summary>Son başarılı tur üyelik süresinden (Ttl) yeni mi: değilse kendi kaydımız diğerlerince düşmüş olabilir.</summary>
    public bool IsFresh
    {
        get
        {
            long last = Interlocked.Read(ref _lastSuccess);
            return last != 0 && _options.Time.GetElapsedTime(last) < _options.Ttl;
        }
    }

    /// <summary>Görüntünün sürümü <paramref name="version"/>'dan büyük olunca döner (zaten büyükse hemen).</summary>
    public async ValueTask<MembershipView> WaitForChangeAsync(long version, CancellationToken ct)
    {
        var state = _state;
        return state.View.Version > version ? state.View : await state.Next.Task.WaitAsync(ct);
    }

    /// <summary>
    /// Heartbeat döngüsü; iptal edilince döner. Kaydı silmez: düğüm önce cell'lerini bırakmalı, sonra
    /// <see cref="LeaveAsync"/> çağırmalıdır (yoksa diğerleri boşaltma bitmeden cell'leri devralır).
    /// Aynı adla daha yeni bir süreç başlamışsa döngü durur.
    /// </summary>
    public async Task RunAsync(CancellationToken ct)
    {
        try
        {
            while (!ct.IsCancellationRequested)
            {
                // Dürtü turdan önce yenilenir: tur sürerken gelen dürtü (okuma çoktan yapılmış olabilir) hemen yeni bir tur açar.
                var wake = Interlocked.Exchange(ref _wake, new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously));
                wake.TrySetResult(); // önceki turun bekleyeni kalmasın
                if (!await BeatAsync(ct))
                {
                    break;
                }
                using var delay = CancellationTokenSource.CreateLinkedTokenSource(ct);
                var woken = await Task.WhenAny(Task.Delay(_options.HeartbeatInterval, _options.Time, delay.Token), _wake.Task);
                await delay.CancelAsync(); // dürtüyle uyanıldıysa zamanlayıcı bırakılır
                ct.ThrowIfCancellationRequested();
                if (woken == _wake.Task)
                {
                    // Dürtü fırtınasında veritabanını sıcak döngüye sokma: iki tur arası en az MinNudgeGap.
                    await Task.Delay(MinNudgeGap, _options.Time, ct);
                }
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
        }
    }

    /// <summary>
    /// Bir sonraki heartbeat turunu beklemeden hemen yapar (kapanan bir düğüm ayrıldığını bildirince). Yalnızca okumayı
    /// öne alır; sahiplik kararları yine okunan üyelikten çıkar.
    /// </summary>
    public void Nudge() => Volatile.Read(ref _wake).TrySetResult();

    private TaskCompletionSource _wake = new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>Dürtüyle açılan turlar arasındaki en kısa süre.</summary>
    private static readonly TimeSpan MinNudgeGap = TimeSpan.FromMilliseconds(100);

    /// <summary>
    /// Tek heartbeat turu (yalnızca <see cref="RunAsync"/> ve testler çağırır; eşzamanlı çağrılmamalı): kaydı
    /// tazeler, canlı üyeleri okur, gerekirse görüntüyü yeniler. Hatalar bildirilir, son görüntü korunur.
    /// Yerine geçildiyse false.
    /// </summary>
    internal async ValueTask<bool> BeatAsync(CancellationToken ct)
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(ct);
        timeout.CancelAfter(_options.Ttl / 3); // asılı bir çağrı kaydın süresini doldurmadan bildirilsin
        try
        {
            long started = _options.Time.GetTimestamp();
            var heartbeat = new MemberHeartbeat(_options.NodeId, _options.Address, _sessionId, _sessionStart, _options.SchemaVersion, _options.Ttl);
            if (!await _store.HeartbeatAsync(heartbeat, timeout.Token))
            {
                // Aynı adla daha yeni bir oturum var (ör. yeniden başlatılmış düğüm; bu süreç asılı kalmış eski kopya).
                _options.Events.MembershipFailed(_options.NodeId, new MembershipSupersededException(_options.NodeId));
                Publish(View.Ring, selfLive: false);
                return false;
            }
            var live = await _store.ListLiveAsync(timeout.Token);
            Interlocked.Exchange(ref _lastSuccess, started);
            // Halka (düğüm başına 128 sanal nokta) yalnızca üyelik değişince kurulur, her heartbeat'te değil.
            var members = live.Select(m => new ClusterMember(m.NodeId, m.Address, m.SessionId)).DistinctBy(m => m.NodeId).ToList();
            var ring = View.Ring;
            Publish(ring.Members.SetEquals(members) ? ring : new CellRing(members),
                selfLive: live.Any(m => m.NodeId == _options.NodeId && m.SessionId == _sessionId));
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !ct.IsCancellationRequested)
        {
            _options.Events.MembershipFailed(_options.NodeId, ex);
            return true;
        }

        if (_beats++ % PruneEvery == _pruneOffset)
        {
            try
            {
                await _store.PruneAsync(_options.PruneAfter, timeout.Token);
            }
            catch (Exception ex) when (ex is not OperationCanceledException || !ct.IsCancellationRequested)
            {
                _options.Events.MembershipFailed(_options.NodeId, ex); // temizlik sonra yine denenir
            }
        }
        return true;
    }

    /// <summary>
    /// Kaydı siler (diğer düğümler süre dolumunu beklemeden halkayı günceller) ve kendini içermeyen son bir
    /// görüntü yayımlar. Hata bildirilir; kayıt zaten süre dolunca düşer.
    /// </summary>
    public async ValueTask LeaveAsync()
    {
        try
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            await _store.LeaveAsync(_options.NodeId, _sessionId, timeout.Token);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            _options.Events.MembershipFailed(_options.NodeId, ex);
        }
        Publish(new CellRing(View.Ring.Members.Where(m => m.NodeId != _options.NodeId)), selfLive: false);
    }

    private void Publish(CellRing ring, bool selfLive)
    {
        var current = _state;
        if (ring.Members.SetEquals(current.View.Ring.Members) && selfLive == current.View.SelfLive)
        {
            return;
        }
        var view = new MembershipView(ring, current.View.Version + 1, selfLive, Interlocked.Read(ref _lastSuccess));
        _state = new State(view);
        current.Next.TrySetResult(view);
        _options.Events.MembershipChanged(_options.NodeId, [.. ring.Members.Select(m => m.NodeId).Order(StringComparer.Ordinal)]);
    }

    /// <summary>Tek yazarla yayımlanan değişmez durum: görüntü ve bir sonrakini bekleyenler.</summary>
    private sealed class State(MembershipView view)
    {
        public MembershipView View { get; } = view;

        public TaskCompletionSource<MembershipView> Next { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }
}

/// <summary>Aynı düğüm adıyla daha yeni başlamış bir süreç var; bu süreç üyelikten çekildi.</summary>
public sealed class MembershipSupersededException(string nodeId)
    : Exception($"Node '{nodeId}' was superseded by a newer process with the same node id.");
