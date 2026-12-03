namespace Seyir.Core.Ports;

/// <summary>
/// Temporal: ExecutionStore'un history kısmı. Motorun yazdığı düğümler flow yazısıyla aynı transaction'da gider
/// (<see cref="CreateFlowRequest.Journal"/>, <see cref="UpdateFlowRequest.Journal"/>; doğruluk kuralı 4): yazı commit
/// edilmezse düğüm de kalmaz. <see cref="AppendAsync"/> tek başına (kendi transaction'ında) yazar; eski sürümlerin
/// ayrı journal yazısından ya da bu yoldan kalmış sahipsiz düğümler okumada <see cref="JournalChain"/> ile elenir ve
/// yetim ağaçları scavenger temizler.
/// Blob'lar Temporal HistoryEvent protobuf baytlarıdır; okuma yolunda parse edilmeden aktarılır.
/// Reset yeni dalı base'in düğümlerinden çatallar (olaylar kopyalanmaz); dal silme arşiv/GC işiyle gelecek.
/// </summary>
public interface IJournalStore
{
    /// <summary>
    /// Aynı (düğüm, txn) aynı içerikle ikinci kez yazılırsa sessizce kabul edilir (belirsiz commit sonrası tekrar);
    /// farklı içerikle yazılırsa <see cref="JournalConflictException"/> atılır.
    /// </summary>
    ValueTask AppendAsync(JournalAppend append, CancellationToken ct);

    /// <summary>
    /// [<see cref="JournalRead.MinNodeId"/>, <see cref="JournalRead.ExclusiveMaxNodeId"/>) aralığındaki geçerli zinciri
    /// en fazla <see cref="JournalRead.PageSize"/> düğüm olarak okur. Sonraki sayfa için <see cref="JournalPage.Next"/>.
    /// </summary>
    ValueTask<JournalPage> ReadAsync(JournalRead read, CancellationToken ct);
}

/// <summary>Aynı (düğüm, txn) için farklı içerikli ikinci yazı: çağıranda mantık hatası (Temporal: ConditionFailedError).</summary>
public sealed class JournalConflictException(string message) : Exception(message);

/// <summary>
/// Bir journal düğümü (bir toplu yazıdaki olaylar). <see cref="PrevTxnId"/>: bu düğümden önceki geçerli düğümün txn'i
/// (zincir doğrulaması), <see cref="EventVersion"/>: çok kümeli replikasyon için failover sürümü (Faz 8, ilk günden şemada).
/// </summary>
public sealed record JournalAppend(CellId Cell, Guid TreeId, Guid BranchId, long NodeId, long TxnId, long PrevTxnId, long EventVersion, Blob Events)
{
    /// <summary>Flow yazısıyla giden düğümler yazının cell'inde olmalı (cell epoch'u onları da korur).</summary>
    public static void ValidateCell(IReadOnlyList<JournalAppend> appends, CellId cell)
    {
        ArgumentNullException.ThrowIfNull(appends);
        foreach (var append in appends)
        {
            if (append.Cell != cell)
            {
                throw new ArgumentException($"Journal node {append.NodeId}/{append.TxnId} belongs to cell {append.Cell}, not {cell}.", nameof(appends));
            }
        }
    }
}

/// <summary>
/// <see cref="AnchorTxnId"/>: <see cref="MinNodeId"/>'den önceki geçerli düğümün txn'i. Bilinmiyorsa (geçmişin başından
/// ya da ortasından ilk okuma) null: ilk düğümde en yüksek txn kabul edilir, sonrası zincirle sürer (Temporal ile aynı).
/// </summary>
public sealed record JournalRead(CellId Cell, Guid TreeId, Guid BranchId, long MinNodeId, long ExclusiveMaxNodeId, int PageSize, long? AnchorTxnId = null);

public readonly record struct JournalRow(long NodeId, long TxnId, long PrevTxnId, Blob Events);

public enum JournalPageStatus : byte
{
    /// <summary>Aralığın sonuna kadar okundu.</summary>
    Complete = 1,

    /// <summary>Devamı var: <see cref="JournalPage.Next"/> ile oku.</summary>
    More = 2,

    /// <summary>Bir düğümde zincire bağlanan yazı yok: sonrası sahipsiz yazılardır.</summary>
    Broken = 3,
}

/// <summary>Sonraki sayfanın başlangıcı: okumaya bu düğümden, bu çapa txn'iyle devam edilir.</summary>
public readonly record struct JournalCursor(long NextNodeId, long AnchorTxnId);

public sealed record JournalPage(IReadOnlyList<JournalRow> Nodes, JournalPageStatus Status, JournalCursor? Next);

/// <summary>
/// Sahipsiz düğümleri eleyen zincir seçimi. Satırlar node_id artan, aynı node_id içinde txn_id azalan sırada gelir.
/// Çapa yoksa ilk düğümde en yüksek txn seçilir; sonraki her düğümde prev_txn'i önceki seçilen txn'e eşit olan en yüksek
/// txn seçilir. Bir düğümde eşleşen yazı yoksa o düğüm tümüyle sahipsizdir ve atlanır (Temporal ile aynı): çok düğümlü
/// başarısız bir yazının düğüm sınırları sonraki geçerli yazınınkiyle örtüşmeyebilir. Olay ID sürekliliği okuyucu
/// tarafında doğrulanır (<c>JournalReader</c>). Zincir artık kırılmaz: <c>Broken</c> her zaman false döner
/// (<see cref="JournalPageStatus.Broken"/> geriye uyum için kalır).
/// </summary>
public static class JournalChain
{
    public static (List<JournalRow> Selected, bool Broken) Select(IEnumerable<JournalRow> rowsNodeAscTxnDesc, long? anchorTxnId)
    {
        ArgumentNullException.ThrowIfNull(rowsNodeAscTxnDesc);
        var selected = new List<JournalRow>();
        long? lastTxn = anchorTxnId;
        long currentNode = long.MinValue;
        bool chosenForNode = false;

        foreach (var row in rowsNodeAscTxnDesc)
        {
            if (row.NodeId != currentNode)
            {
                currentNode = row.NodeId;
                chosenForNode = false;
            }
            if (!chosenForNode && (lastTxn is null || row.PrevTxnId == lastTxn))
            {
                selected.Add(row);
                lastTxn = row.TxnId;
                chosenForNode = true;
            }
        }
        return (selected, false);
    }
}

/// <summary>
/// Adapter'ların ortak sayfalama mantığı. Adapter [MinNodeId, ExclusiveMaxNodeId) aralığından en fazla <see cref="RawLimit"/>
/// ham satır okur. Ham sayfa doluysa son düğümün satırları eksik olabilir: o düğüm bu sayfadan çıkarılır ve sonraki sayfa
/// ondan başlar. Ham sayfa tek bir düğümün satırlarıyla dolmuşsa adapter o düğümün tamamını ayrıca okur
/// (<see cref="NeedsWholeNode"/>); böylece çok sayıda sahipsiz yazı yanlış "zincir bitti" sonucuna yol açmaz.
/// </summary>
public static class JournalPaging
{
    public static int RawLimit(JournalRead read)
    {
        ArgumentNullException.ThrowIfNull(read);
        return read.PageSize * 4;
    }

    public static bool NeedsWholeNode(IReadOnlyList<JournalRow> rawRows, JournalRead read)
    {
        ArgumentNullException.ThrowIfNull(rawRows);
        return rawRows.Count >= RawLimit(read) && rawRows[0].NodeId == rawRows[^1].NodeId;
    }

    /// <param name="rawRows">Ham satırlar (node asc, txn desc).</param>
    /// <param name="rawPageFull">Ham okuma limitine ulaştı mı (tek düğüm tamamen okunduysa false).</param>
    /// <param name="read">Bu sayfanın okuma isteği (sayfa boyu ve bağlantı noktası).</param>
    public static JournalPage Page(IReadOnlyList<JournalRow> rawRows, bool rawPageFull, JournalRead read)
    {
        ArgumentNullException.ThrowIfNull(rawRows);
        ArgumentNullException.ThrowIfNull(read);

        long? resumeNode = null;
        IEnumerable<JournalRow> rows = rawRows;
        if (rawPageFull && rawRows.Count > 0)
        {
            long lastNode = rawRows[^1].NodeId;
            rows = rawRows.Where(r => r.NodeId != lastNode);
            resumeNode = lastNode;
        }

        var (selected, broken) = JournalChain.Select(rows, read.AnchorTxnId);
        if (broken)
        {
            return new JournalPage(selected.Take(read.PageSize).ToList(), JournalPageStatus.Broken, null);
        }
        if (selected.Count > read.PageSize)
        {
            var returned = selected.GetRange(0, read.PageSize);
            return new JournalPage(returned, JournalPageStatus.More, new JournalCursor(selected[read.PageSize].NodeId, returned[^1].TxnId));
        }
        if (resumeNode is { } next)
        {
            long anchor = selected.Count > 0 ? selected[^1].TxnId : read.AnchorTxnId ?? 0;
            // Çapa yokken hiç düğüm seçilmediyse devam eden okuma da çapasız başlamalı.
            return new JournalPage(selected, JournalPageStatus.More,
                selected.Count == 0 && read.AnchorTxnId is null ? new JournalCursor(next, long.MinValue) : new JournalCursor(next, anchor));
        }
        return new JournalPage(selected, JournalPageStatus.Complete, null);
    }

    /// <summary>Bir sonraki sayfanın okuma isteği. <see cref="long.MinValue"/> çapası "çapasız" demektir.</summary>
    public static JournalRead NextRead(JournalRead read, JournalCursor cursor)
    {
        ArgumentNullException.ThrowIfNull(read);
        return read with { MinNodeId = cursor.NextNodeId, AnchorTxnId = cursor.AnchorTxnId == long.MinValue ? null : cursor.AnchorTxnId };
    }
}
