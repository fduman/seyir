namespace Seyir.Core.Ports;

/// <summary>
/// Bir düğümün heartbeat'i. <see cref="SessionId"/> düğümün her başlatılışında yenidir; <see cref="SessionStartTicks"/>
/// (düğüm saatiyle, UTC tick) aynı adla çalışan iki süreçten yenisini seçmek için kullanılır.
/// <see cref="SchemaVersion"/> düğümün bildiği en yüksek şema sürümüdür (küme çapında migration kapısı için).
/// </summary>
public readonly record struct MemberHeartbeat(string NodeId, string Address, Guid SessionId, long SessionStartTicks, int SchemaVersion, TimeSpan Ttl);

/// <summary>Kümedeki bir düğümün üyelik kaydı (Temporal: cluster_membership). Zamanlar veritabanı saatindendir.</summary>
public sealed record MemberRecord(
    string NodeId,
    string Address,
    Guid SessionId,
    long SessionStartTicks,
    int SchemaVersion,
    DateTimeOffset HeartbeatAt,
    DateTimeOffset ExpiresAt);

/// <summary>
/// Veritabanı tabanlı küme üyeliği. Canlılık yalnızca veritabanının saatiyle hesaplanır (düğüm saatleri arasındaki
/// kayma halkaları ayırmasın): heartbeat <c>şimdi + ttl</c> yazar, okuma <c>şimdi</c>'den sonra dolanları döner.
/// Üyelik tavsiyedir: iki düğüm bir an aynı cell'i sahiplense bile yazılarını cell epoch fence'i ayırır.
/// </summary>
public interface IMembershipStore
{
    /// <summary>
    /// Kaydı ekler ya da tazeler. Aynı adla daha yeni başlamış bir oturum kayıtlıysa hiçbir şey yazmaz ve false
    /// döner: bu süreç yerine geçilmiştir ve üyelikten çekilmelidir.
    /// </summary>
    ValueTask<bool> HeartbeatAsync(MemberHeartbeat heartbeat, CancellationToken ct);

    /// <summary>Süresi dolmamış kayıtlar, düğüm adının ordinal sırasıyla.</summary>
    ValueTask<IReadOnlyList<MemberRecord>> ListLiveAsync(CancellationToken ct);

    /// <summary>Düğümün kaydını siler; yalnızca oturum hâlâ <paramref name="sessionId"/> ise (yeniden başlamış bir düğümü silmez).</summary>
    ValueTask LeaveAsync(string nodeId, Guid sessionId, CancellationToken ct);

    /// <summary>Süresi en az <paramref name="expiredFor"/> önce dolmuş kayıtları siler; silinen kayıt sayısını döner.</summary>
    ValueTask<int> PruneAsync(TimeSpan expiredFor, CancellationToken ct);
}

/// <summary>
/// Küme ayarları (Temporal: cluster_metadata). Çoğu küme kurulurken bir kez yazılır, sonra değişmez (ör. cell sayısı:
/// değişirse flow'lar başka cell'lere yönlenir ve mevcut kayıtlar bulunamaz). Çalışırken değişenler (workflow kuralları)
/// yalnızca <see cref="CompareAndSetAsync"/> ile yazılır.
/// </summary>
public interface IClusterSettingsStore
{
    /// <summary>Ayar kayıtlıysa kayıtlı değeri, değilse <paramref name="proposed"/>'ı yazıp onu döner (yarışta ilk yazan kazanır).</summary>
    ValueTask<string> GetOrInitAsync(string name, string proposed, CancellationToken ct);

    /// <summary>Kayıtlı değer; ayar yoksa null.</summary>
    ValueTask<string?> GetAsync(string name, CancellationToken ct);

    /// <summary>
    /// Kayıtlı değer <paramref name="expected"/> ise (null: ayar yok) <paramref name="value"/>'yu yazar ve true döner; değilse
    /// hiçbir şey yazmaz.
    /// </summary>
    ValueTask<bool> CompareAndSetAsync(string name, string? expected, string value, CancellationToken ct);
}
