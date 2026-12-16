using Seyir.Protocol.Node;
using Seyir.Protocol.Persistence;

namespace Seyir.Core.Queues;

/// <summary>
/// Kalıcı ya da düğümler arası kayıt türlerinin gerektirdiği küme biçim düzeyi (Temporal'da yeni bir özelliği "bütün
/// hostlar yükseltilince" açan dinamik ayarların karşılığı). Karışık sürümlü kümede (kademeli yükseltme) eski sürüm bir
/// düğüm, daha yeni bir düğümün yazdığı türü tanımaz: tanınmayan kayıt bütün kuyruk yollarında ertelenir (kaybolmaz,
/// tıkamaz, park edilmez), ama işlenmesi cell yeni sürümlü düğüme geçene kadar gecikir. Zamanlaması ya da anlamı önemli
/// bir tür bu yüzden bütün düğümler onu tanıyana kadar hiç yazılmamalıdır.
/// <para>
/// Düzey, şemanın en yüksek uygulanmış <b>contract</b> adımının sürümüdür (<c>ClusterFormat.Level</c>): contract adımı ancak
/// bütün canlı düğümler onu bildiğinde uygulanır ve uygulandıktan sonra eski sürüm düğümler açılamaz; düzey yalnızca yükselir.
/// Yeni bir tür kapılanacaksa her store'a (Postgres ve SQLite, aynı sürüm numarasıyla) yalnızca yorum ya da <c>SELECT 1;</c>
/// içeren bir <c>NNNN_contract_format_&lt;ad&gt;.sql</c> adımı eklenir ve türün düzeyi o adımın sürümü (<c>NNNN</c>) yapılır.
/// Bekleyen contract adımı sonraki expand adımlarını da bekletir. Türü üreten komut ya da RPC, düzey desteklenmiyorsa isteği
/// reddeder (API'de <c>RequireFormat</c>, motorda düzey bilgisi <c>FlowEngineOptions</c> üzerinden). İlk kapılı tür batch
/// flow'udur (<see cref="BatchFlow"/>): <c>StartBatchOperation</c> onu kapıyla açar.
/// </para>
/// <para>
/// Yeni bir oneof dalı ya da <see cref="LinkKind"/> değeri eklenince buraya da eklenmelidir: mimari test
/// (<c>RecordFormatTests</c>) tablonun her türü listelediğini zorlar. Mevcut bir türe eklenen alan ya da anlam değişikliği
/// testle yakalanmaz; o da aynı kurala tabidir (eski düğüm yeni alanı bilmeden kaydı işler ve yeniden yazar). Yeni bir kayıt
/// mesajı, mevcut mesaja ikinci bir oneof, yeni kuyruk türü (<c>CellQueueKind</c>) ya da flow parça türü (<c>FlowPartKind</c>)
/// de tabloda yoktur; eklenirse aynı kural uygulanır (gerekirse buraya yeni bir sözlük ve teste satır).
/// 
/// </para>
/// </summary>
public static class RecordFormats
{
    /// <summary>Kapı yok: her sürüm düğüm tanır.</summary>
    public const int Ungated = 0;

    /// <summary>Batch flow'u (kind 3) ve onun kayıtları: <c>0002_contract_format_batch.sql</c>.</summary>
    public const int BatchFlow = 2;

    /// <summary>
    /// Lane işlerinin öncelik seviyesi ve pass'i (<c>0005_contract_format_lane_priority.sql</c>): eski düğüm varsayılan
    /// seviye dışındaki (ya da pass'i olan) işleri sırasız okur, MongoDB'de hiç göremez. Düzey gelene kadar lane her işi
    /// varsayılan seviyeye pass 0 ile yazar (öncelik ve fairness sıralaması kapalı).
    /// </summary>
    public const int LanePriority = 5;

    /// <summary>
    /// Nexus işlemleri (<c>0007_contract_format_nexus_operation.sql</c>): giden çağrı kuyruğu
    /// (<c>CellQueueKind.Outbound</c>), işlem kaydı (<c>FlowPartKind.NexusOperation</c>; eski düğüm onu taşıyan run'ı
    /// yükleyemez) ve alarmları. Düzey gelene kadar <c>ScheduleNexusOperation</c> komutu reddedilir.
    /// </summary>
    public const int NexusOperation = 7;

    /// <summary>
    /// Tamamlanma geri çağrıları (<c>0008_contract_format_nexus_callback.sql</c>): kaydı (<c>FlowPartKind.Callback</c>; eski
    /// düğüm onu taşıyan run'ı yükleyemez), relay kaydının <c>callback_index</c> alanı ve sonucun teslimi. Düzey gelene kadar
    /// <c>completion_callbacks</c>'li başlatma reddedilir.
    /// </summary>
    public const int NexusCallback = 8;

    /// <summary>Flow türleri (<see cref="FlowInfo.Kind"/>): eski düğüm bilmediği türü workflow sanıp işlerdi.</summary>
    public static IReadOnlyDictionary<int, int> FlowKinds { get; } = new Dictionary<int, int>
    {
        [0] = Ungated, // workflow
        [Flows.FlowMachine.StandaloneActivityKind] = Ungated,
        [Flows.FlowMachine.ScheduleKind] = Ungated,
        [Flows.FlowMachine.BatchKind] = BatchFlow,
    };

    /// <summary>Alarm kuyruğu kayıt türleri (<see cref="AlarmRecord"/> work oneof'u).</summary>
    public static IReadOnlyDictionary<AlarmRecord.WorkOneofCase, int> Alarms { get; } = new Dictionary<AlarmRecord.WorkOneofCase, int>
    {
        [AlarmRecord.WorkOneofCase.Timer] = Ungated,
        [AlarmRecord.WorkOneofCase.TurnTimeout] = Ungated,
        [AlarmRecord.WorkOneofCase.StepTimeout] = Ungated,
        [AlarmRecord.WorkOneofCase.RunTimeout] = Ungated,
        [AlarmRecord.WorkOneofCase.TurnRetry] = Ungated,
        [AlarmRecord.WorkOneofCase.StepRetry] = Ungated,
        [AlarmRecord.WorkOneofCase.FirstTurn] = Ungated,
        [AlarmRecord.WorkOneofCase.RelayRetry] = Ungated,
        [AlarmRecord.WorkOneofCase.Retention] = Ungated,
        [AlarmRecord.WorkOneofCase.JournalCleanup] = Ungated,
        [AlarmRecord.WorkOneofCase.ScheduleWake] = Ungated,
        [AlarmRecord.WorkOneofCase.DispatchRetry] = Ungated,
        [AlarmRecord.WorkOneofCase.BatchWake] = BatchFlow,
        [AlarmRecord.WorkOneofCase.NexusTimeout] = NexusOperation,
        [AlarmRecord.WorkOneofCase.NexusRetry] = NexusOperation,
    };

    /// <summary>Giden çağrı kuyruğu kayıt türleri (<see cref="OutboundRecord"/> work oneof'u).</summary>
    public static IReadOnlyDictionary<OutboundRecord.WorkOneofCase, int> Outbounds { get; } = new Dictionary<OutboundRecord.WorkOneofCase, int>
    {
        [OutboundRecord.WorkOneofCase.Start] = NexusOperation,
        [OutboundRecord.WorkOneofCase.Cancel] = NexusOperation,
    };

    /// <summary>Dispatch kuyruğu ve lane backlog'u kayıt türleri (<see cref="DispatchRecord"/> work oneof'u).</summary>
    public static IReadOnlyDictionary<DispatchRecord.WorkOneofCase, int> Dispatches { get; } = new Dictionary<DispatchRecord.WorkOneofCase, int>
    {
        [DispatchRecord.WorkOneofCase.Turn] = Ungated,
        [DispatchRecord.WorkOneofCase.Step] = Ungated,
    };

    /// <summary>Relay kuyruğundaki bağlantı türleri (<see cref="LinkInfo.Kind"/>).</summary>
    public static IReadOnlyDictionary<LinkKind, int> Links { get; } = new Dictionary<LinkKind, int>
    {
        [LinkKind.Signal] = Ungated,
        [LinkKind.Cancel] = Ungated,
        [LinkKind.Child] = Ungated,
        [LinkKind.Close] = Ungated,
        [LinkKind.ScheduledStart] = Ungated,
    };

    /// <summary>Düğümler arası teslim türleri (<see cref="Delivery"/> work oneof'u; iç <c>Deliver</c> RPC'si).</summary>
    public static IReadOnlyDictionary<Delivery.WorkOneofCase, int> Deliveries { get; } = new Dictionary<Delivery.WorkOneofCase, int>
    {
        [Delivery.WorkOneofCase.Signal] = Ungated,
        [Delivery.WorkOneofCase.Cancel] = Ungated,
        [Delivery.WorkOneofCase.Start] = Ungated,
        [Delivery.WorkOneofCase.ChildClosed] = Ungated,
        [Delivery.WorkOneofCase.Terminate] = Ungated,
        [Delivery.WorkOneofCase.ScheduledStart] = Ungated,
        [Delivery.WorkOneofCase.WatchedClosed] = Ungated,
        [Delivery.WorkOneofCase.VerifyChild] = Ungated,
        [Delivery.WorkOneofCase.ForgetSignal] = Ungated,
        [Delivery.WorkOneofCase.NexusCompletion] = NexusCallback,
    };

    /// <summary>Bu sürüm bağlantı türünü tanıyor mu.</summary>
    public static bool IsKnown(LinkKind kind) => Links.ContainsKey(kind);
}
