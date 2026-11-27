using Seyir.Core;
using Seyir.Core.Queues;

namespace Seyir.Core.Ports;

// Store portları kaba tanelidir: bir use case = bir transaction = bir port çağrısı.
// Blob'lar ReadOnlyMemory<byte> olarak geçer; adapter kopyalamadan sürücüye verir.
// Beklenen sonuçlar (kira kaybı, koşul hatası) sonuç tipiyle döner; istisna yalnızca beklenmeyen durumlar içindir.
// Her store aynı sözleşme test paketini (tests/Seyir.Persistence.Conformance) geçmek zorundadır.

/// <summary>Formatı ve sürümü belli, serileştirilmiş bir değer.</summary>
public readonly record struct Blob(ReadOnlyMemory<byte> Data, BlobFormat Format);

/// <summary>Blob format sürümü: okuyucu son birkaç sürümü okur, yazar yalnızca en yenisini yazar.</summary>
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
    ValueTask<LeaseResult> UpdateAsync(CellId cell, Epoch expected, Epoch next, Guid owner, Blob state, CancellationToken ct);

    /// <summary>Kayıttaki epoch ve jeton ikisi de beklenen değerse kira bizdedir.</summary>
    ValueTask<LeaseResult> AssertLeaseAsync(CellId cell, Epoch expected, Guid owner, CancellationToken ct);
}

/// <summary>Temporal: ExecutionStore'un execution kısmı.</summary>
public interface IFlowStore
{
    ValueTask<FlowWriteOutcome> CreateAsync(CreateFlowRequest request, CancellationToken ct);
    ValueTask<FlowWriteOutcome> UpdateAsync(UpdateFlowRequest request, CancellationToken ct);
    ValueTask<FlowRecord?> GetAsync(CellId cell, FlowRef flow, CancellationToken ct);
    ValueTask<CurrentRun?> GetCurrentAsync(CellId cell, RealmId realm, string flowId, CancellationToken ct);
}

/// <summary>
/// Temporal: ExecutionStore'un history kısmı. Dallı journal ağacı. Düğümler flow transaction'ından ÖNCE yazılır;
/// flow transaction'ı başarısız olursa sahipsiz kalan düğümleri okuyucu txn_id ile eler (Temporal'ın SQL modeli).
/// Blob'lar Temporal HistoryEvent protobuf baytlarıdır; okuma yolunda parse edilmeden aktarılır.
/// </summary>
public interface IJournalStore
{
    ValueTask AppendAsync(JournalAppend append, CancellationToken ct);

    /// <summary>
    /// (node_id, txn_id) sırasıyla okur; aynı node_id için en yüksek txn_id kazanır.
    /// Sonuçlar çağıranın verdiği buffer'a yazılır; sayfa sonu token'ı döner.
    /// </summary>
    ValueTask<JournalPage> ReadAsync(JournalRead read, CancellationToken ct);
}

/// <summary>Temporal: history task tabloları (transfer, timer, visibility).</summary>
public interface ICellQueueStore
{
    ValueTask<QueuePage> ReadAsync(CellId cell, CellQueueKind kind, QueueKey inclusiveMin, QueueKey exclusiveMax, int batchSize, CancellationToken ct);

    /// <summary>Aralık <see cref="QueueRange.Validate"/> ile doğrulanır; sınırsız ya da boş aralık reddedilir, hiçbir şey silinmez.</summary>
    ValueTask RangeCompleteAsync(CellId cell, CellQueueKind kind, QueueKey inclusiveMin, QueueKey exclusiveMax, CancellationToken ct);
}

public sealed record CreateFlowRequest(CellId Cell, Epoch Epoch, FlowCreateMode Mode, FlowSnapshot Snapshot, Guid? PreviousRunId);

public sealed record UpdateFlowRequest(CellId Cell, Epoch Epoch, FlowMutation Mutation, FlowSnapshot? NewRun);

public enum FlowCreateMode : byte
{
    BrandNew = 1,
    ContinuePrevious = 2,
    ReplaceCompleted = 3,
}

/// <summary>Bir flow'un tam durumu (Temporal: WorkflowSnapshot).</summary>
public sealed record FlowSnapshot(
    FlowRef Flow,
    long NextJournalId,
    long StateVersion,
    Blob Info,
    IReadOnlyDictionary<long, Blob> Steps,
    IReadOnlyDictionary<string, Blob> Alarms,
    IReadOnlyDictionary<long, Blob> Subflows,
    IReadOnlyList<QueuedTask> Tasks);

/// <summary>
/// Delta güncelleme (Temporal: WorkflowMutation). Haritalar upsert + delete kümeleri olarak yazılır.
/// <see cref="AppendPendingInbox"/> bir EKLEMEDİR, değiştirme değil (Mongo plugin'indeki buffered events dersi).
/// </summary>
public sealed record FlowMutation(
    FlowRef Flow,
    long ExpectedStateVersion,
    long NextJournalId,
    Blob Info,
    IReadOnlyDictionary<long, Blob> UpsertSteps,
    IReadOnlyCollection<long> DeleteSteps,
    IReadOnlyDictionary<string, Blob> UpsertAlarms,
    IReadOnlyCollection<string> DeleteAlarms,
    IReadOnlyDictionary<long, Blob> UpsertSubflows,
    IReadOnlyCollection<long> DeleteSubflows,
    Blob? AppendPendingInbox,
    bool ClearPendingInbox,
    IReadOnlyList<QueuedTask> Tasks);

public readonly record struct QueuedTask(CellQueueKind Kind, QueueKey Key, Blob Payload);

public sealed record FlowRecord(FlowSnapshot Snapshot, IReadOnlyList<Blob> PendingInbox);

/// <summary>CreateRequestId: aynı start isteğinin tekrarını tanımak için (idempotency).</summary>
public sealed record CurrentRun(Guid RunId, string CreateRequestId, long StateVersion, byte Status);

/// <summary>
/// Bir journal düğümü. <see cref="PrevTxnId"/>: aynı düğümün önceki yazısı (sahipsiz düğüm eleme için),
/// <see cref="EventVersion"/>: çok kümeli replikasyon için olayların failover sürümü (Faz 8, ilk günden şemada).
/// </summary>
public sealed record JournalAppend(CellId Cell, Guid TreeId, Guid BranchId, long NodeId, long TxnId, long PrevTxnId, long EventVersion, Blob Entries);

public sealed record JournalRead(CellId Cell, Guid TreeId, Guid BranchId, long MinNodeId, long MaxNodeId, int PageSize, ReadOnlyMemory<byte> PageToken);

public sealed record JournalPage(IReadOnlyList<Blob> Batches, ReadOnlyMemory<byte> NextPageToken);

public sealed record QueuePage(IReadOnlyList<QueuedTask> Tasks, QueueKey? NextKey);
