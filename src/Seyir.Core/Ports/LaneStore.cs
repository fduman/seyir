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

    /// <summary>Nexus görevleri: cevap beklenen, kalıcı olmayan istekler (bellekte, backlog'suz).</summary>
    Nexus = 4,
}

/// <summary>Bir lane (Temporal: task queue partition). Faz 1'de her task queue tek bölümdür.</summary>
public readonly record struct LaneKey(RealmId Realm, string Name, LaneKind Kind)
{
    /// <summary>Lane yalnızca bellekte yaşar: veritabanında satırı yoktur.</summary>
    public bool IsInMemory => Kind is LaneKind.StickyTurn or LaneKind.Nexus;
}

/// <summary>
/// Lane backlog'undaki bir iş. <see cref="TaskNo"/> lane içinde artandır ve tekildir: (epoch &lt;&lt; 32) + sıra.
/// Backlog önce <see cref="Subqueue"/>'ya (öncelik seviyesi; küçük olan önce), sonra subqueue içinde
/// (<see cref="Pass"/>, <see cref="TaskNo"/>) sırasıyla okunur (Temporal: subqueue ve fair level).
/// </summary>
/// <param name="Subqueue">Öncelik seviyesi (1 en yüksek; <see cref="LaneSubqueues"/>).</param>
/// <param name="Pass">Fairness sırası; fairness kapalıyken 0 (subqueue içinde <see cref="TaskNo"/> sırası).</param>
public readonly record struct LaneTask(long TaskNo, Blob Payload, short Subqueue, long Pass)
{
    /// <summary>İşin store'daki kimliği (silme bununla yapılır).</summary>
    public LaneTaskId Id => new(Subqueue, Pass, TaskNo);

    /// <summary>Subqueue içinde bu işin konumu.</summary>
    public LaneCursor Cursor => new(Pass, TaskNo);
}

/// <summary>Bir backlog işinin store'daki tam anahtarı.</summary>
public readonly record struct LaneTaskId(short Subqueue, long Pass, long TaskNo);

/// <summary>Subqueue içinde okuma konumu: (<see cref="Pass"/>, <see cref="TaskNo"/>) sözlük sırasıyla.</summary>
public readonly record struct LaneCursor(long Pass, long TaskNo) : IComparable<LaneCursor>
{
    /// <summary>Her işten önce gelen konum.</summary>
    public static readonly LaneCursor Start = new(long.MinValue, long.MinValue);

    public int CompareTo(LaneCursor other)
    {
        int c = Pass.CompareTo(other.Pass);
        return c != 0 ? c : TaskNo.CompareTo(other.TaskNo);
    }

    public static bool operator <(LaneCursor a, LaneCursor b) => a.CompareTo(b) < 0;
    public static bool operator >(LaneCursor a, LaneCursor b) => a.CompareTo(b) > 0;
    public static bool operator <=(LaneCursor a, LaneCursor b) => a.CompareTo(b) <= 0;
    public static bool operator >=(LaneCursor a, LaneCursor b) => a.CompareTo(b) >= 0;
}

/// <summary>Lane subqueue'ları: öncelik seviyeleri (Temporal: <c>matching.priorityLevels</c> = 5).</summary>
public static class LaneSubqueues
{
    /// <summary>Seviye sayısı. 1 en yüksek öncelik.</summary>
    public const short Levels = 5;

    /// <summary>Önceliği verilmemiş işin seviyesi (Temporal: <c>(levels + 1) / 2</c>).</summary>
    public const short Default = (Levels + 1) / 2;
}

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

    /// <summary>
    /// Backlog'u (subqueue, pass, task_no) sırasıyla, (<paramref name="subqueue"/>, <paramref name="after"/>)'dan sonrasını
    /// en fazla <paramref name="limit"/> iş okur: önce <paramref name="subqueue"/>'da <paramref name="after"/>'dan büyük
    /// işler, sonra sonraki subqueue'ların hepsi baştan. Tek okuma, boş seviyeleri ayrı ayrı yoklamadan geçer.
    /// </summary>
    ValueTask<IReadOnlyList<LaneTask>> ReadAsync(LaneKey lane, short subqueue, LaneCursor after, int limit, CancellationToken ct);

    /// <summary>
    /// Lane'deki iş sayısı, en çok <paramref name="limit"/> (Temporal: approximate backlog count; gözlem içindir, teslim
    /// edilmiş ama henüz silinmemiş işleri de sayabilir). Varsayılan uygulama sayfa sayfa okur; store'lar sayarak yapmalı.
    /// </summary>
    async ValueTask<long> CountAsync(LaneKey lane, long limit, CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        long count = 0;
        short subqueue = 1;
        var after = LaneCursor.Start;
        while (count < limit)
        {
            var page = await ReadAsync(lane, subqueue, after, (int)Math.Min(1_000, limit - count), ct);
            if (page.Count == 0)
            {
                break;
            }
            count += page.Count;
            (subqueue, after) = (page[^1].Subqueue, page[^1].Cursor);
        }
        return count;
    }

    /// <summary>
    /// Lane'deki iş sayısı seviye başına (yalnızca işi olan seviyeler), toplam en çok <paramref name="limit"/> (Temporal:
    /// DescribeTaskQueue'nun <c>stats_by_priority_key</c>'i). Varsayılan uygulama sayfa sayfa okur; store'lar sayarak yapmalı.
    /// </summary>
    async ValueTask<IReadOnlyDictionary<short, long>> CountBySubqueueAsync(LaneKey lane, long limit, CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        var counts = new Dictionary<short, long>();
        long count = 0;
        short subqueue = 1;
        var after = LaneCursor.Start;
        while (count < limit)
        {
            var page = await ReadAsync(lane, subqueue, after, (int)Math.Min(1_000, limit - count), ct);
            if (page.Count == 0)
            {
                break;
            }
            foreach (var task in page)
            {
                counts[task.Subqueue] = counts.GetValueOrDefault(task.Subqueue) + 1;
            }
            count += page.Count;
            (subqueue, after) = (page[^1].Subqueue, page[^1].Cursor);
        }
        return counts;
    }

    /// <summary>
    /// Seviyedeki en büyük pass (iş yoksa 0). Fairness açıkken yeni sahip bunu bilinmeyen anahtarların başlangıcı yapar:
    /// sayaçları kaybolan anahtarların yeni işleri eski işlerinin önüne geçmesin. Varsayılan uygulama seviyeyi baştan okur;
    /// store'lar sondan tek satır okumalı.
    /// </summary>
    async ValueTask<long> MaxPassAsync(LaneKey lane, short subqueue, CancellationToken ct)
    {
        long max = 0;
        var after = LaneCursor.Start;
        while (true)
        {
            var page = await ReadAsync(lane, subqueue, after, 1_000, ct);
            foreach (var task in page)
            {
                if (task.Subqueue != subqueue)
                {
                    return max;
                }
                max = Math.Max(max, task.Pass);
            }
            if (page.Count == 0)
            {
                return max;
            }
            after = page[^1].Cursor;
        }
    }

    /// <summary>Teslim edilen (ya da bayat) işleri tek yazıda siler. Epoch tutmazsa false; tekrar silmek zararsızdır.</summary>
    /// <remarks>
    /// Eşzamansız commit edilebilir (PostgreSQL: <c>synchronous_commit = off</c>): veritabanı çökerse silme kaybolabilir,
    /// işler backlog'da yeniden görünür ve lane yeniden yüklenince okunur; flow'daki başlatma kaydı (istek kimliği) ikinci
    /// teslimi bayat bulur.
    /// </remarks>
    ValueTask<bool> CompleteAsync(LaneKey lane, Epoch epoch, IReadOnlyCollection<LaneTaskId> tasks, CancellationToken ct);

    /// <summary>
    /// Realm'in lane'lerini ve en çok <paramref name="limit"/> işini siler (namespace silme); silinen iş sayısını döner,
    /// <paramref name="limit"/>'ten azsa realm'in işi kalmamıştır. Lane kayıtları ilk çağrıda silinir: sahiplerin sonraki
    /// yazıları epoch'u bulamayıp reddedilir. Realm kimliği bir daha verilmediği için lane yeniden açılmaz. Büyük bir
    /// backlog tek transaction'da silinmez (Postgres'te uzun transaction, SQLite'ta tek yazar kilidi).
    /// </summary>
    ValueTask<int> DeleteRealmAsync(RealmId realm, int limit, CancellationToken ct);
}
