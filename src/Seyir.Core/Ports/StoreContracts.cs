using Seyir.Core;
using Seyir.Core.Queues;

namespace Seyir.Core.Ports;

// Store portları kaba tanelidir: bir use case = bir transaction = bir port çağrısı.
// Blob'lar ReadOnlyMemory<byte> olarak geçer; adapter kopyalamadan sürücüye verir.
// Beklenen sonuçlar (kira kaybı, koşul hatası) sonuç tipiyle döner; istisna yalnızca beklenmeyen durumlar içindir.
// Her store aynı sözleşme test paketini (tests/Seyir.Persistence.Conformance) geçmek zorundadır.

/// <summary>Formatı ve sürümü belli, serileştirilmiş bir değer.</summary>
public readonly record struct Blob(ReadOnlyMemory<byte> Data, BlobFormat Format);

/// <summary>Blob format sürümü: okuyucu desteklenen en eski kaynak sürümden bu yana bütün formatları okur, yazar yalnızca en yenisini yazar.</summary>
public readonly record struct BlobFormat(byte Codec, ushort Version)
{
    public const byte Protobuf = 1;
}

/// <summary>
/// Kayıttaki kira. <see cref="Owner"/>: kirayı en son alan/yenileyen sahibin her seferinde yeni üretilen jetonu.
/// Belirsiz bir commit'ten sonra "yazım işledi mi" sorusu yalnızca epoch'la değil, epoch + jetonla cevaplanır;
/// aksi halde araya giren başka bir düğümün aynı epoch'a geçişi bizimki sanılırdı.
/// </summary>
public readonly record struct CellLease(CellId Cell, Epoch Epoch, Guid Owner, Blob State);

public enum LeaseOutcome : byte
{
    Held = 1,
    Lost = 2,
}

/// <summary>Kira işleminin sonucu. <see cref="Actual"/> kayıttaki epoch'tur (kayıt yoksa -1).</summary>
public readonly record struct LeaseResult(LeaseOutcome Outcome, Epoch Actual)
{
    public bool IsHeld => Outcome == LeaseOutcome.Held;
    public static LeaseResult Held(Epoch epoch) => new(LeaseOutcome.Held, epoch);
    public static LeaseResult Lost(Epoch actual) => new(LeaseOutcome.Lost, actual);
}

/// <summary>Temporal: ShardStore.</summary>
public interface ICellLeaseStore
{
    /// <summary>Cell kaydını yoksa oluşturur, varsa okur.</summary>
    ValueTask<CellLease> GetOrCreateAsync(CellId cell, Func<Blob> initialState, CancellationToken ct);

    /// <summary>
    /// Kirayı <paramref name="expected"/>'dan <paramref name="next"/>'e taşır. Kira kaybı beklenen bir sonuçtur,
    /// istisna değil: kayıttaki epoch <paramref name="expected"/> değilse <see cref="LeaseOutcome.Lost"/> döner.
    /// </summary>
    /// <remarks>
    /// Koşul yalnızca epoch'tur; yazı başarılıysa kayıttaki jeton <paramref name="owner"/> olur.
    /// Commit'in sonucu bilinmiyorsa (gönderildikten sonra zaman aşımı, bağlantı kopması, iptal)
    /// <see cref="CommitOutcomeUnknownException"/> atılır; asla <see cref="LeaseOutcome.Lost"/> dönülmez.
    /// Sunucunun reddettiği (kesin olarak işlenmemiş) yazılar kendi istisnalarıyla yayılır.
    /// </remarks>
    ValueTask<LeaseResult> UpdateAsync(CellId cell, Epoch expected, Epoch nextEpoch, Guid owner, Blob state, CancellationToken ct);

    /// <summary>Kayıttaki epoch ve jeton ikisi de beklenen değerse kira bizdedir.</summary>
    ValueTask<LeaseResult> AssertLeaseAsync(CellId cell, Epoch expected, Guid owner, CancellationToken ct);
}
