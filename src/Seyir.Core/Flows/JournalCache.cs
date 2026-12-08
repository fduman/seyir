using Seyir.Core.Ports;
using Temporalio.Api.History.V1;

namespace Seyir.Core.Flows;

/// <summary>
/// Bir run'ın commit edilmiş journal düğümleri, 1. olaydan başlayan kesintisiz bir zincir olarak (Temporal: history
/// cache'inin event'leri). Poll yolu workflow task'ın history'sini bundan verir: her poll'da journal okuması yoktur.
/// Değişmezdir: her commit yeni bir örnek kurar, okuyucu kilit altında aldığı örneği kilitten sonra rahatça okur.
/// Olaylar kodlanmış tutulur ve her okumada yeniden çözülür: çağıranlar olayları değiştirebilir, paylaşılmamalılar.
/// </summary>
internal sealed class JournalCache
{
    /// <summary>Düğüm başına sayılan sabit ek (kayıt, dizi yuvası) bayt.</summary>
    internal const int NodeOverheadBytes = 64;

    private readonly CachedNode[] _nodes;

    private JournalCache(Guid tree, Guid branch, CachedNode[] nodes, long next, long bytes)
    {
        Tree = tree;
        Branch = branch;
        _nodes = nodes;
        Next = next;
        Bytes = bytes;
    }

    public Guid Tree { get; }
    public Guid Branch { get; }

    /// <summary>Önbellekteki son olaydan sonraki olay (run'ın <c>NextEventId</c>'si ile eşit olmalı).</summary>
    public long Next { get; }

    /// <summary>Zincirin ucu: son düğümün txn'i (run'ın <c>LastJournalTxnId</c>'si ile eşit olmalı).</summary>
    public long LastTxn => _nodes[^1].TxnId;

    public long Bytes { get; }

    public int NodeCount => _nodes.Length;

    /// <summary>
    /// Run'ın ilk yazısının düğümleriyle başlar. Düğümler 1. olaydan başlamıyor, zincire bağlı değil ya da
    /// <paramref name="maxBytes"/>'ı aşıyorsa null.
    /// </summary>
    public static JournalCache? Start(IReadOnlyList<JournalAppend> appends, long next, long maxBytes)
    {
        if (appends.Count == 0 || appends[0].NodeId != 1 || appends[0].PrevTxnId != 0)
        {
            return null;
        }
        return Build(appends[0].TreeId, appends[0].BranchId, [], 0, prevTxn: 0, expectedNode: 1, appends, next, maxBytes);
    }

    /// <summary>
    /// Journal'dan 1. olaydan itibaren okunmuş, zincire bağlı bütün düğümlerden kurar (önbelleği düşmüş ya da kayıttan
    /// yüklenmiş run için). Düğümler yeniden kodlanır. Zincir 0'dan başlamıyor, kopuk ya da <paramref name="next"/>'e
    /// varmıyorsa null.
    /// </summary>
    public static JournalCache? FromNodes(Guid tree, Guid branch, IReadOnlyList<WholeJournalNode> nodes, long next, long maxBytes)
    {
        if (nodes.Count == 0 || nodes[^1].Node.Events.Count == 0 || nodes[^1].Node.Events[^1].EventId + 1 != next)
        {
            return null;
        }
        var appends = new JournalAppend[nodes.Count];
        for (int i = 0; i < nodes.Count; i++)
        {
            var n = nodes[i];
            appends[i] = new JournalAppend(default, tree, branch, n.Node.NodeId, n.TxnId, n.PrevTxnId, 0, FlowCodec.EncodeEvents(n.Node.Events));
        }
        return Start(appends, next, maxBytes);
    }

    /// <summary>
    /// Bu zincirin ucuna bağlanan düğümleri ekler. Düğüm yoksa (olaysız yazı) uç değişmemeli. Bağlanmıyorsa (başka dal,
    /// kopuk txn, olay boşluğu) ya da <paramref name="maxBytes"/> aşılıyorsa null: önbellek atılmalı.
    /// </summary>
    public JournalCache? Extend(IReadOnlyList<JournalAppend> appends, long next, long maxBytes)
    {
        if (appends.Count == 0)
        {
            return next == Next ? this : null;
        }
        return Build(Tree, Branch, _nodes, Bytes, LastTxn, Next, appends, next, maxBytes);
    }

    private static JournalCache? Build(Guid tree, Guid branch, CachedNode[] existing, long bytes, long prevTxn, long expectedNode,
        IReadOnlyList<JournalAppend> appends, long next, long maxBytes)
    {
        var nodes = new CachedNode[existing.Length + appends.Count];
        existing.CopyTo(nodes, 0);
        for (int i = 0; i < appends.Count; i++)
        {
            var a = appends[i];
            if (a.TreeId != tree || a.BranchId != branch || a.NodeId != expectedNode || a.PrevTxnId != prevTxn)
            {
                return null;
            }
            // Bir sonraki düğümün başı (ya da son düğümde next): bu düğüm [NodeId, end) olaylarını taşır.
            long end = i + 1 < appends.Count ? appends[i + 1].NodeId : next;
            if (end <= a.NodeId)
            {
                return null;
            }
            bytes += a.Events.Data.Length + NodeOverheadBytes;
            if (bytes > maxBytes)
            {
                return null;
            }
            nodes[existing.Length + i] = new CachedNode(a.NodeId, end, a.TxnId, a.PrevTxnId, a.Events);
            prevTxn = a.TxnId;
            expectedNode = end;
        }
        return new JournalCache(tree, branch, nodes, next, bytes);
    }

    /// <summary>Run'ın şu anki durumunu tam karşılıyor mu (dal, zincir ucu ve olay sınırı).</summary>
    public bool Matches(JournalLocation location, long lastTxn, long next) =>
        location.Ancestors.Count == 0 && location.Tree == Tree && location.Branch == Branch && lastTxn == LastTxn && next == Next;

    /// <summary>
    /// [<paramref name="fromEventId"/>, <paramref name="exclusiveMaxEventId"/>) olayları (<see cref="JournalReader.ReadAsync(IJournalStore, CellId, JournalLocation, long, long, CancellationToken, int)"/>
    /// gibi). Journal okuması bir düğüm başından başlamalıdır; başlangıç düğüm başı değilse null: çağıran journal'a gider
    /// (hatayı o verir, iki yol aynı davranır).
    /// </summary>
    public List<HistoryEvent>? Read(long fromEventId, long exclusiveMaxEventId)
    {
        var events = new List<HistoryEvent>();
        long end = Math.Min(exclusiveMaxEventId, Next);
        if (end <= fromEventId)
        {
            return events;
        }
        if (IndexOf(fromEventId) < 0)
        {
            return null;
        }
        foreach (var node in _nodes)
        {
            if (node.End <= fromEventId)
            {
                continue;
            }
            if (node.NodeId >= end)
            {
                break;
            }
            foreach (var e in FlowCodec.DecodeEvents(node.Events))
            {
                if (e.EventId >= fromEventId && e.EventId < end)
                {
                    events.Add(e);
                }
            }
        }
        return events;
    }

    /// <summary>
    /// <see cref="FlowEngine.ReadHistoryPageAsync"/>'in bütün düğümlerden oluşan ileri sayfası; pencere kuralı aynıdır
    /// (en çok <paramref name="maxEvents"/> olay, ilk düğüm sığmazsa pencere ikiye katlanır). Başlangıç bir düğüm başı
    /// değilse ya da <paramref name="anchorTxnId"/>'e bağlı değilse null: çağıran journal'a gider (hatayı o verir).
    /// </summary>
    public List<WholeJournalNode>? ReadPage(long fromEventId, long anchorTxnId, int maxEvents, long end)
    {
        int first = IndexOf(fromEventId);
        if (first < 0 || _nodes[first].PrevTxnId != anchorTxnId || fromEventId >= end || end > Next)
        {
            return null;
        }
        for (long window = maxEvents; ; window *= 2)
        {
            long to = end - fromEventId <= window ? end : fromEventId + window;
            bool bounded = to == end && end < Next; // üst sınırı aşan düğüm kırpılarak alınır (journal okumasıyla aynı)
            var page = new List<WholeJournalNode>();
            for (int i = first; i < _nodes.Length; i++)
            {
                var node = _nodes[i];
                if (node.End > to && !(bounded && node.NodeId < to))
                {
                    break;
                }
                var kept = new List<HistoryEvent>();
                foreach (var e in FlowCodec.DecodeEvents(node.Events))
                {
                    if (e.EventId < to)
                    {
                        kept.Add(e);
                    }
                }
                page.Add(new WholeJournalNode(new JournalNode(node.NodeId, kept), node.TxnId, node.PrevTxnId));
                if (node.End > to)
                {
                    break;
                }
            }
            if (page.Count > 0)
            {
                return page;
            }
            if (to == end)
            {
                return null;
            }
        }
    }

    /// <summary>Bu olayla başlayan düğümün yeri (düğümler başlangıca göre sıralı), yoksa -1.</summary>
    private int IndexOf(long nodeId)
    {
        int lo = 0, hi = _nodes.Length - 1;
        while (lo <= hi)
        {
            int mid = (lo + hi) >>> 1;
            long id = _nodes[mid].NodeId;
            if (id == nodeId)
            {
                return mid;
            }
            if (id < nodeId)
            {
                lo = mid + 1;
            }
            else
            {
                hi = mid - 1;
            }
        }
        return -1;
    }

    private readonly record struct CachedNode(long NodeId, long End, long TxnId, long PrevTxnId, Blob Events);
}
