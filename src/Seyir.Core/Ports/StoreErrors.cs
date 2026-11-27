namespace Seyir.Core.Ports;

// Hata sözleşmesi: her adapter aynı durumda aynı tipi atar. Conformance paketi bunu zorlar.

/// <summary>Flow koşullu yazısının sonucu. Koşul hatası beklenen bir durumdur; çağıran durumu yeniden yükler.</summary>
public enum FlowWriteOutcome : byte
{
    Committed = 1,
    ConditionFailed = 2,
    LeaseLost = 3,
}

/// <summary>
/// Commit sonucu bilinmiyor (timeout, bağlantı kopması). Asla koşul hatası olarak raporlanmaz;
/// çağıran durumu veritabanından yeniden okuyarak karar verir.
/// </summary>
public sealed class CommitOutcomeUnknownException(string message, Exception inner) : Exception(message, inner);

/// <summary>Durum ya da transaction veritabanı sınırını aşıyor. Kısmi yazı bırakılmaz, tekrar denenmez.</summary>
public sealed class StateTooLargeException(string message) : Exception(message);
