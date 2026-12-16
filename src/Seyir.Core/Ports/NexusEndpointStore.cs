namespace Seyir.Core.Ports;

/// <summary>Kayıtlı bir Nexus endpoint'i. <see cref="Version"/> satırın sürümüdür: ilk kayıtta 1, her güncellemede bir artar.</summary>
/// <param name="Data">Gövde (<c>NexusEndpointData</c>): açıklama, hedef, zamanlar.</param>
public sealed record NexusEndpointRow(Guid Id, string Name, long Version, Blob Data);

/// <summary>
/// Bütün endpoint'ler (kimlik sırasıyla) ve tablo sürümü. <see cref="Version"/> satırlardan önce okunur: satırlar ondan yeni
/// olabilir, eski olamaz (okuyan en kötü ihtimalle bir kez fazladan okur).
/// </summary>
public sealed record NexusEndpointTable(long Version, IReadOnlyList<NexusEndpointRow> Rows);

public enum NexusEndpointWriteOutcome
{
    Saved,

    /// <summary>Ad başka bir endpoint'te kayıtlı.</summary>
    NameTaken,

    /// <summary>Güncellenecek endpoint yok.</summary>
    NotFound,

    /// <summary>Satırın sürümü beklenenden farklı (<see cref="NexusEndpointWrite.CurrentVersion"/>).</summary>
    VersionMismatch,
}

/// <param name="CurrentVersion">Satırın yazıdan sonraki (reddedildiyse o anki) sürümü; satır yoksa 0.</param>
public readonly record struct NexusEndpointWrite(NexusEndpointWriteOutcome Outcome, long CurrentVersion);

/// <summary>
/// Küme genelindeki Nexus endpoint kayıtları (Temporal: nexus_endpoints). Her endpoint bir satırdır. Tablonun ayrıca tek bir
/// sürümü vardır (Temporal: nexus_endpoints_partition_status): değişiklik yazan her çağrı onu satırla aynı transaction'da
/// artırır, böylece düğümler bellekteki listenin güncel olup olmadığını tek küçük okumayla anlar. Sürüm yazının başında
/// kilitlendiği için yazılar sıralıdır. Reddedilen yazı hiçbir şeyi değiştirmez. Yazılar dayanıklı commit edilir.
/// </summary>
public interface INexusEndpointStore
{
    ValueTask<long> GetVersionAsync(CancellationToken ct);

    ValueTask<NexusEndpointTable> ListAsync(CancellationToken ct);

    /// <summary>Yeni satır (sürümü 1). <see cref="NexusEndpointWriteOutcome.Saved"/> ya da <see cref="NexusEndpointWriteOutcome.NameTaken"/>.</summary>
    ValueTask<NexusEndpointWrite> CreateAsync(Guid id, string name, Blob data, CancellationToken ct);

    /// <summary>Satırın sürümü <paramref name="expectedVersion"/> ise adını ve gövdesini değiştirir, sürümünü bir artırır.</summary>
    ValueTask<NexusEndpointWrite> UpdateAsync(Guid id, long expectedVersion, string name, Blob data, CancellationToken ct);

    /// <summary>Satırı siler; yoksa false.</summary>
    ValueTask<bool> DeleteAsync(Guid id, CancellationToken ct);
}
