namespace Seyir.Core.Ports;

/// <summary>Lane türü (Temporal: task queue type).</summary>
public enum LaneKind : byte
{
    /// <summary>Workflow task'ları.</summary>
    Turn = 1,

    /// <summary>Activity task'ları.</summary>
    Step = 2,

    /// <summary>Bir worker'ın sticky kuyruğundaki workflow task'ları (bellekte; Temporal: TASK_QUEUE_KIND_STICKY).</summary>
    StickyTurn = 3,
}

/// <summary>Bir lane (Temporal: task queue partition). Faz 1'de her task queue tek bölümdür.</summary>
public readonly record struct LaneKey(RealmId Realm, string Name, LaneKind Kind);

/// <summary>Lane backlog'undaki bir iş. <see cref="TaskNo"/> lane içinde artandır: (epoch &lt;&lt; 32) + sıra.</summary>
public readonly record struct LaneTask(long TaskNo, Blob Payload);

/// <summary>
/// Temporal: matching'in task store'u. Senkron eşleşmeyen işler (bekleyen poller yoksa) burada kalıcı olarak bekler;
/// dispatch kuyruğundaki kayıt ancak lane'e yazıldıktan sonra silinir (iş kaybolmaz).
/// Lane'in sahibi epoch ile fence'lenir: kirayı kaybeden düğümün yazısı ve silmesi reddedilir.
/// </summary>
public interface ILaneStore
{
    /// <summary>Lane'i devralır: kayıttaki epoch bir artırılır (kayıt yoksa 1 ile oluşturulur) ve yeni epoch döner.</summary>
    ValueTask<Epoch> AcquireAsync(LaneKey lane, CancellationToken ct);

    /// <summary>İşleri ekler. Lane'in epoch'u <paramref name="epoch"/> değilse hiçbir şey yazmaz ve false döner.</summary>
    /// <remarks>
    /// Dayanıklı commit edilmeli: dönüşten sonra dispatch kaydı silinir, ekleme kaybolursa iş kaybolur (eşzamansız commit
    /// yasak).
    /// </remarks>
    ValueTask<bool> AppendAsync(LaneKey lane, Epoch epoch, IReadOnlyList<LaneTask> tasks, CancellationToken ct);

    /// <summary><paramref name="afterTaskNo"/>'dan büyük en fazla <paramref name="limit"/> iş, task_no sırasıyla.</summary>
    ValueTask<IReadOnlyList<LaneTask>> ReadAsync(LaneKey lane, long afterTaskNo, int limit, CancellationToken ct);

    /// <summary>
    /// Lane'deki iş sayısı, en çok <paramref name="limit"/> (Temporal: approximate backlog count; gözlem içindir, teslim
    /// edilmiş ama henüz silinmemiş işleri de sayabilir). Varsayılan uygulama sayfa sayfa okur; store'lar sayarak yapmalı.
    /// </summary>
    async ValueTask<long> CountAsync(LaneKey lane, long limit, CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        long count = 0;
        long after = long.MinValue;
        while (count < limit)
        {
            var page = await ReadAsync(lane, after, (int)Math.Min(1_000, limit - count), ct);
            if (page.Count == 0)
            {
                break;
            }
            count += page.Count;
            after = page[^1].TaskNo;
        }
        return count;
    }

    /// <summary>Teslim edilen (ya da bayat) işleri tek yazıda siler. Epoch tutmazsa false; tekrar silmek zararsızdır.</summary>
    /// <remarks>
    /// Eşzamansız commit edilebilir (PostgreSQL: <c>synchronous_commit = off</c>): veritabanı çökerse silme kaybolabilir,
    /// işler backlog'da yeniden görünür ve lane yeniden yüklenince okunur; flow'daki başlatma kaydı (istek kimliği) ikinci
    /// teslimi bayat bulur.
    /// </remarks>
    ValueTask<bool> CompleteAsync(LaneKey lane, Epoch epoch, IReadOnlyCollection<long> taskNos, CancellationToken ct);

    /// <summary>
    /// Realm'in lane'lerini ve en çok <paramref name="limit"/> işini siler (namespace silme); silinen iş sayısını döner,
    /// <paramref name="limit"/>'ten azsa realm'in işi kalmamıştır. Lane kayıtları ilk çağrıda silinir: sahiplerin sonraki
    /// yazıları epoch'u bulamayıp reddedilir. Realm kimliği bir daha verilmediği için lane yeniden açılmaz. Büyük bir
    /// backlog tek transaction'da silinmez (Postgres'te uzun transaction, SQLite'ta tek yazar kilidi).
    /// </summary>
    ValueTask<int> DeleteRealmAsync(RealmId realm, int limit, CancellationToken ct);
}
