namespace Seyir.Core.Ports;

/// <summary>
/// Temporal: ExecutionStore'un history kısmı. Düğümler flow transaction'ından ÖNCE yazılır (doğruluk kuralı 4);
/// flow transaction'ı başarısız olursa sahipsiz düğümler okumada <see cref="JournalChain"/> ile elenir.
/// Blob'lar Temporal HistoryEvent protobuf baytlarıdır; okuma yolunda parse edilmeden aktarılır.
/// Dal (branch) oluşturma ve silme reset ile birlikte Faz 3'te gelir.
/// </summary>
public interface IJournalStore
{
    /// <summary>Aynı (düğüm, txn) ikinci kez yazılırsa ilk yazı korunur, istisna atılmaz (idempotent).</summary>
    ValueTask AppendAsync(JournalAppend append, CancellationToken ct);

    /// <summary>
    /// [<see cref="JournalRead.MinNodeId"/>, <see cref="JournalRead.ExclusiveMaxNodeId"/>) aralığındaki ham satırları
    /// (node_id artan, txn_id azalan) okur ve <see cref="JournalChain"/> ile geçerli zinciri seçer.
    /// </summary>
    ValueTask<JournalPage> ReadAsync(JournalRead read, CancellationToken ct);
}

/// <summary>
/// Bir journal düğümü (bir toplu yazıdaki olaylar). <see cref="PrevTxnId"/>: bu düğümden önceki geçerli düğümün txn'i
/// (zincir doğrulaması), <see cref="EventVersion"/>: çok kümeli replikasyon için failover sürümü (Faz 8, ilk günden şemada).
/// </summary>
public sealed record JournalAppend(CellId Cell, Guid TreeId, Guid BranchId, long NodeId, long TxnId, long PrevTxnId, long EventVersion, Blob Events);

/// <summary><see cref="AfterNodeId"/>: önceki sayfanın son geçerli düğümü (ilk sayfa için 0), <see cref="AfterTxnId"/> onun txn'i.</summary>
public sealed record JournalRead(CellId Cell, Guid TreeId, Guid BranchId, long MinNodeId, long ExclusiveMaxNodeId, int PageSize, long AfterNodeId = 0, long AfterTxnId = 0);

public readonly record struct JournalRow(long NodeId, long TxnId, long PrevTxnId, Blob Events);

/// <summary>Geçerli düğümler ve sonraki sayfa için devam noktası (yoksa null).</summary>
public sealed record JournalPage(IReadOnlyList<JournalRow> Nodes, (long NodeId, long TxnId)? Continuation);

/// <summary>
/// Sahipsiz düğümleri eleyen zincir seçimi (Temporal'ın SQL history okumasıyla aynı kural). Satırlar node_id artan,
/// aynı node_id içinde txn_id azalan sırada gelir. Zincirin ilk düğümünün prev_txn'i 0'dır. Her node_id için,
/// prev_txn'i önceki seçilen düğümün txn'ine eşit olan EN YÜKSEK txn seçilir (en son başarılı deneme);
/// hiçbiri eşleşmiyorsa zincir orada biter: o düğüm ve sonrası sahipsiz yazılardır.
/// </summary>
public static class JournalChain
{
    public static List<JournalRow> Select(IEnumerable<JournalRow> rowsNodeAscTxnDesc, long previousTxnId)
    {
        ArgumentNullException.ThrowIfNull(rowsNodeAscTxnDesc);
        var selected = new List<JournalRow>();
        long lastTxn = previousTxnId;
        long currentNode = long.MinValue;
        bool chosenForNode = false;

        foreach (var row in rowsNodeAscTxnDesc)
        {
            if (row.NodeId != currentNode)
            {
                if (currentNode != long.MinValue && !chosenForNode)
                {
                    break; // önceki düğüm için geçerli yazı yok: zincir burada biter
                }
                currentNode = row.NodeId;
                chosenForNode = false;
            }
            if (!chosenForNode && row.PrevTxnId == lastTxn)
            {
                selected.Add(row);
                lastTxn = row.TxnId;
                chosenForNode = true;
            }
        }
        return selected;
    }
}

/// <summary>Adapter'ların ortak sayfalama mantığı: ham satırlardan geçerli zinciri seçer, sayfayı keser.</summary>
public static class JournalPaging
{
    public static JournalPage Page(IReadOnlyList<JournalRow> rawRows, JournalRead read)
    {
        ArgumentNullException.ThrowIfNull(rawRows);
        ArgumentNullException.ThrowIfNull(read);
        var chain = JournalChain.Select(rawRows, read.AfterTxnId);
        if (chain.Count > read.PageSize)
        {
            chain.RemoveRange(read.PageSize, chain.Count - read.PageSize);
        }
        // Sayfa doluysa ya da ham okuma sınırına takıldıysa devam noktası verilir; okuyucu bir sonraki sayfada
        // zinciri buradan sürdürür. Zincir erken bittiyse (sahipsiz yazılar) devam yoktur.
        bool more = chain.Count == read.PageSize || (rawRows.Count >= read.PageSize * 4 && chain.Count > 0);
        (long, long)? continuation = more && chain.Count > 0 ? (chain[^1].NodeId, chain[^1].TxnId) : null;
        return new JournalPage(chain, continuation);
    }
}
