using Seyir.Core.Ports;
using Temporalio.Api.History.V1;

namespace Seyir.Core.Flows;

/// <summary>Bir çalıştırmanın journal'ını olay listesi olarak okur (geçerli zincir, sahipsiz düğümler elenir).</summary>
public static class JournalReader
{
    /// <summary>
    /// [<paramref name="fromEventId"/>, <paramref name="exclusiveMaxEventId"/>) aralığındaki olaylar. Üst sınır
    /// flow'un <c>NextEventId</c>'sidir: commit edilmemiş (sahipsiz) bir sonraki düğüm okunmaz.
    /// </summary>
    public static async ValueTask<List<HistoryEvent>> ReadAsync(IJournalStore journal, CellId cell, Guid tree, Guid branch,
        long fromEventId, long exclusiveMaxEventId, CancellationToken ct, int pageSize = 100)
    {
        ArgumentNullException.ThrowIfNull(journal);
        var events = new List<HistoryEvent>();
        if (exclusiveMaxEventId <= fromEventId)
        {
            return events;
        }
        var read = new JournalRead(cell, tree, branch, fromEventId, exclusiveMaxEventId, pageSize);
        while (true)
        {
            var page = await journal.ReadAsync(read, ct);
            if (page.Status == JournalPageStatus.Broken)
            {
                throw new InvalidOperationException($"Journal {tree}/{branch} is broken before event {exclusiveMaxEventId}.");
            }
            foreach (var node in page.Nodes)
            {
                foreach (var e in FlowCodec.DecodeEvents(node.Events))
                {
                    if (e.EventId >= fromEventId && e.EventId < exclusiveMaxEventId)
                    {
                        events.Add(e);
                    }
                }
            }
            if (page.Next is not { } next)
            {
                return events;
            }
            read = JournalPaging.NextRead(read, next);
        }
    }
}
