# 05 — Flow çekirdeği: `FlowEngine`, `FlowMachine`, codec ve journal

> Kapsam: `src/Seyir.Core/Flows/FlowEngine.cs`, `FlowMachine.cs` (ana dosya), `FlowCodec.cs`, `FlowExecutionInfo.cs`,
> `JournalReader.cs`, `FlowQueries.cs`, `FlowObservation.cs`, `WaitReason.cs` ve kullandıkları portlar
> (`Ports/FlowStore.cs`, `JournalStore.cs`, `FlowParts.cs`, `FlowObserver.cs`, `StoreContracts.cs`).
> `FlowMachine.*.cs` partial dosyaları (Updates, Speculative, Sticky, Reset, Rebuild, Standalone, StepOperations,
> DispatchRetry, Schedule), `FlowUpdates`, `FlowRelay`, `WorkflowCron` ve `FlowEngine.Reset.cs` burada yalnızca sınır
> olarak geçer; ayrıntıları [Flow özellikleri](06-flow-ozellikler.md) sayfasında.

---

## Önce bilinmesi gerekenler (Temporal'ı SDK/worker gözünden)

Bu sayfa Temporal'ın temel kavramlarını varsayar; aşağıdaki kutu sayfayı tek başına okunur kılmak için var. Genel
anlatım ve sözlük: [Genel bakış](01-genel-bakis.md).

| Kavram | SDK / worker tarafından bakınca | Seyir'deki adı |
| --- | --- | --- |
| **Workflow** (workflow execution / run) | Uzun yaşayan, dayanıklı bir fonksiyon. İstemci `StartWorkflowExecution` ile başlatır; her başlatma bir **run** (UUID run ID) doğurur. Aynı workflow ID'nin art arda run'ları bir **zincir** oluşturur (continue-as-new, retry, cron). | **Flow** (bir run = bir `FlowMachine`) |
| **Namespace** | Workflow'ların yalıtıldığı ad alanı. | **Realm** (`RealmId`) |
| **History / history event** | Sunucunun bir run için tuttuğu, yalnızca eklenen olay listesi (`WorkflowExecutionStarted`, `ActivityTaskScheduled`, `TimerFired`…). Her olayın artan bir `event_id`'si vardır. Workflow kodu bu listeden yeniden kurulur. | **Journal** (journal düğümleri) |
| **Workflow task** | "Workflow kodunu bir adım ilerlet" işi. Sunucu bunu bir **task queue**'ya koyar; worker `PollWorkflowTaskQueue` ile alır, history'yi okuyup kodu replay eder, kod bir sonraki beklemeye takılınca ürettiği **command**'ları `RespondWorkflowTaskCompleted` ile geri yollar. Yaşam döngüsü history'de üç olayla görünür: `WorkflowTaskScheduled` → `WorkflowTaskStarted` → `WorkflowTaskCompleted` / `Failed` / `TimedOut`. | **Turn** (`TurnInfo`) |
| **Command** | Worker'ın workflow task sonunda sunucuya "şunu yap" demesi: `ScheduleActivityTask`, `StartTimer`, `CompleteWorkflowExecution`… Sunucu her komutu bir (ya da birkaç) history olayına çevirir. | aynı (`Command`) |
| **Activity** | Workflow'un dış dünyaya yan etkili iş yaptırdığı birim (HTTP çağrısı, DB yazısı). Workflow `ScheduleActivityTask` komutu verir; sunucu activity task'ı bir task queue'ya koyar; activity worker `PollActivityTaskQueue` ile alır, çalıştırır, `RespondActivityTaskCompleted/Failed` ile bitirir. **Retry policy** (geri çekilmeli yeniden deneme) ve dört **timeout** türü (ScheduleToStart, StartToClose, ScheduleToClose, Heartbeat) vardır; uzun activity'ler **heartbeat** göndererek canlı olduğunu bildirir. | **Step** (`StepInfo`) |
| **Task queue** / **poll** | Sunucu tarafında iş kuyruğu; worker'lar uzun yoklama (long poll) ile iş çeker. **Sticky queue**: workflow'u son çalıştıran worker'ın kendi özel kuyruğu; sonraki workflow task oraya gider ve yalnızca yeni olayları taşır (worker run'ı önbelleğinde tutar). | **Lane** ([Lane'ler](07-lanes-workers.md)) |
| **Timer** | `Workflow.Sleep`/`StartTimer`: sunucu süre dolunca `TimerFired` yazar ve yeni workflow task açar. | timer (kalıcı **alarm** kuyruğu) |
| **Signal** | Dışarıdan çalışan bir workflow'a asenkron mesaj (`SignalWorkflowExecution`); history'ye `WorkflowExecutionSignaled` yazılır, workflow bir sonraki workflow task'ta görür. | signal |
| **Query / Update** | Query: history'ye yazmadan workflow durumunu okumak (worker replay edip cevaplar). Update: yazan, sonucu beklenen istek. | ayrıntı [06](06-flow-ozellikler.md) |
| **Cancel / terminate** | Cancel: workflow'a kibarca "iptal et" isteği (olay yazılır, workflow kendisi `CancelWorkflowExecution` ile kapanır). Terminate: sunucu run'ı zorla kapatır, workflow kodu çalışmaz. | aynı |
| **Continue-as-new** | Workflow'un kendini kapatıp aynı ID ile taze history'li yeni run başlatması (history'nin sınırsız büyümesini önler). | aynı |
| **Child workflow** | Bir workflow'un başka bir workflow başlatıp sonucunu beklemesi. | child (relay'le, [06](06-flow-ozellikler.md)) |
| **Deterministik replay** | Worker workflow kodunu her seferinde history'nin başından (ya da sticky'de önbellekten) yeniden çalıştırır; kodun ürettiği komutlar history'deki olaylarla birebir eşleşmelidir. Bu yüzden **sunucunun yazdığı olayların sırası, kimlikleri ve alanları Temporal'ınkiyle aynı olmak zorundadır** — Seyir'in olay üretimi bu kısıtla şekillenir. | — |
| **Shard** | Temporal'da run'ların dağıtıldığı birim; bir shard'ın tek sahibi vardır (range ID ile fence'lenir). | **Cell** (sahiplik **epoch** ile fence'lenir; [Cell'ler](04-cell-kuyruklar.md)) |
| **Transfer / timer queue** | Sunucunun iç, kalıcı iş kuyrukları (task'ı matching'e iletmek, zamanı gelen timer'ı ateşlemek). | **Dispatch**, **Alarm**, **Relay**, **Catalog** cell kuyrukları |

---

## 1. Özet

`FlowEngine` bir cell'in (Temporal: history shard) **flow yazma yoludur** (Temporal: history engine + workflow cache):
her flow için tek yazar garantisini flow başına bir kilitle sağlar, run durumunu bellekte önbellekler, her işlemi
"journal'a yaz → flow kaydı + kuyruk task'larını tek transaction'da yaz" sırasıyla kalıcılaştırır ve hata/belirsizlikte
önbelleği atar. `FlowMachine` bir run'ın **saf durum makinesidir** (Temporal: mutable state + task generator + command
handler): I/O yapmaz, saati dışarıdan alır, işlemleri uygulayıp Temporal ile birebir aynı history olaylarını, kalıcı
parça değişikliklerini ve kuyruk task'larını biriktirir. `FlowCodec` makine ile store kayıtları (`FlowSnapshot`,
`FlowMutation`, journal düğümleri) arasında çeviri yapar; `JournalReader` journal'ı geçerli zinciri izleyerek okur.
Bu katmanın üstünde gRPC uç noktaları (`Seyir.Features/WorkflowApi`), lane eşleştirmesi (`FlowTaskStarter`) ve cell
kuyruk işleyicileri (`QueueProcessors`) durur; altında `IFlowStore` / `IJournalStore` portları ve onların SQLite /
PostgreSQL adapter'ları vardır.

---

## 2. Dosya haritası

| Dosya | Satır | Sorumluluk |
| --- | --- | --- |
| [`Flows/FlowEngine.cs`](../../src/Seyir.Core/Flows/FlowEngine.cs) | 2148 | Cell başına motor: önbellek + flow kilidi, başlatma kararı (ID reuse/conflict), `UpdateAsync` yazma döngüsü, history okuma/sayfalama, long-poll izleyicileri, query tamponu, update kabulü, run silme, journal temizliği, realm kapatma/temizleme. |
| [`Flows/ClosedRunSet.cs`](../../src/Seyir.Core/Flows/ClosedRunSet.cs) | 32 | Önbellekten atılan kapanmış run'ların RunId halkası (bayat alarmlar yüklenmeden düşsün; 5.2). |
| [`Flows/FlowMachine.cs`](../../src/Seyir.Core/Flows/FlowMachine.cs) | 3886 | Run'ın saf durum makinesi: başlatma, turn yaşam döngüsü, komut doğrulama/uygulama, step (activity) yaşam döngüsü ve retry, timer, signal, cancel/terminate, continue-as-new, child/dış iş kayıtları, sınırlar, değişikliklerin toplanması (`TakeChanges`). Ayrıca `FlowStartRequest`, `TurnCompletion`, `FlowMachineLimits`, `FlowChanges` gibi tipler. |
| [`Flows/FlowMachine.Hold.cs`](../../src/Seyir.Core/Flows/FlowMachine.Hold.cs) | 125 | Workflow kurallarının makinedeki payı: `HeldBy`, zincir başlangıcı, kuyruk kayıtlarına `HoldFacts`, signal'da ertelenen turn, iptalin delmesi, kuyruk süresinin uzaması ([18](18-workflow-kurallari.md)). |
| [`Flows/FlowCodec.cs`](../../src/Seyir.Core/Flows/FlowCodec.cs) | 306 | Makine ↔ `FlowSnapshot`/`FlowMutation` çevirisi, blob formatı, olayların journal düğümlerine bölünmesi, task anahtarlarının biletten atanması. |
| [`Flows/JournalReader.cs`](../../src/Seyir.Core/Flows/JournalReader.cs) | 228 | Journal'ı (atalı dallar dahil) olay listesi / düğüm listesi olarak okur, olay ID sürekliliğini doğrular. `JournalLocation` (Temporal: branch token). |
| [`Flows/FlowQueries.cs`](../../src/Seyir.Core/Flows/FlowQueries.cs) | 221 | Query planı tipleri ve turn'ü bekleyen query tamponu (`FlowQueryBuffer`, bellekte). |
| [`Flows/FlowExecutionInfo.cs`](../../src/Seyir.Core/Flows/FlowExecutionInfo.cs) | 58 | `FlowInfo` → Temporal `WorkflowExecutionInfo` (Describe ve görünürlük). |
| [`Flows/Priorities.cs`](../../src/Seyir.Core/Flows/Priorities.cs) | 74 | Öncelik birleştirme (`Merge`, Temporal `priorities.Merge`) ve doğrulama (`Validate`, Temporal'ın mesajları). Dispatch kaydının önceliği: turn'de run'ınki, step'te `Merge(run, activity)` (dağıtım anında); child `Merge(ebeveyn, child)`; continue-as-new, retry ve cron run'ın önceliğini aynen devralır. Geçersiz öncelik başlatmada ve `UpdateActivityOptions`'ta `InvalidArgument`, activity/child komutunda `BadScheduleActivityAttributes`/`BadStartChildExecutionAttributes`. `Level`: işin lane'deki öncelik seviyesi ([07](07-lanes-workers.md)). |
| [`Flows/FlowObservation.cs`](../../src/Seyir.Core/Flows/FlowObservation.cs) | 50 | Makinenin ürettiği, commit sonrası metriğe dönüşen gözlemler. |
| [`Flows/FlowMachine.Size.cs`](../../src/Seyir.Core/Flows/FlowMachine.Size.cs) | 57 | Makinenin bellekte tuttuğunun tahmini (önbelleğin bayt sınırı, §5.2) |
| [`Flows/FlowMachine.Pause.cs`](../../src/Seyir.Core/Flows/FlowMachine.Pause.cs) | 359 | Workflow duraklatma (`PauseWorkflow`/`UnpauseWorkflow`, [06 §10](06-flow-ozellikler.md)) ve Temporal workflow rule'unun activity duraklatması ([18](18-workflow-kurallari.md)). |
| [`Flows/FlowMachine.Attach.cs`](../../src/Seyir.Core/Flows/FlowMachine.Attach.cs) | 103 | Başlatma isteğinin çalışan run'a eklenmesi (`AttachToRun`, §4.2). |
| [`Flows/FlowMachine.Callbacks.cs`](../../src/Seyir.Core/Flows/FlowMachine.Callbacks.cs) | 136 | Tamamlanma geri çağrıları: zincir bitince sonucun bildirileceği yerler ([19](19-nexus.md) §5). |
| [`Flows/FlowMachine.Nexus.cs`](../../src/Seyir.Core/Flows/FlowMachine.Nexus.cs) | 574 | Workflow'un başlattığı Nexus işlemleri ([19](19-nexus.md) §4). |
| [`Flows/WaitReason.cs`](../../src/Seyir.Core/Flows/WaitReason.cs) | 34 | Flow'un neyi beklediği (bayrak kümesi; UI ve catalog). `Held` kalıcı yazılmaz, `CurrentWaitReasons` okurken ekler. `Paused` duraklatılmış workflow'da yazılır. |
| [`Ports/FlowStore.cs`](../../src/Seyir.Core/Ports/FlowStore.cs) | 254 | `IFlowStore` portu ve kayıt tipleri (`FlowSnapshot`, `FlowMutation`, `CurrentRun`, `FlowWriteOutcome`…). |
| [`Ports/JournalStore.cs`](../../src/Seyir.Core/Ports/JournalStore.cs) | 174 | `IJournalStore` portu, zincir seçimi (`JournalChain`) ve adapter'ların ortak sayfalama mantığı (`JournalPaging`). |
| [`Ports/FlowParts.cs`](../../src/Seyir.Core/Ports/FlowParts.cs) | 66 | Snapshot/mutation haritalarını `flow_part` satırlarına çeviren yardımcı (`FlowPartKind`). |
| [`Ports/FlowObserver.cs`](../../src/Seyir.Core/Ports/FlowObserver.cs) | 35 | Gözlem portu (`IFlowObserver`) ve boş uygulaması. |
| [`Ports/StoreContracts.cs`](../../src/Seyir.Core/Ports/StoreContracts.cs) | 58 | `Blob`, `BlobFormat`, cell kirası (`ICellLeaseStore`) sözleşmeleri. |

---

## 3. Temel tipler ve sorumlulukları

### 3.1 İş bölümü: `FlowEngine` ↔ `FlowMachine`

```mermaid
classDiagram
    class FlowEngine {
        -CellContext _cell
        -IFlowStore _flows
        -IJournalStore _journal
        -_entries : Dictionary FlowRef-Entry
        -FlowQueryBuffer _queries
        -FlowUpdates _updates
        +StartAsync()
        +UpdateAsync(flow, op)
        +CompleteTurnAsync()
        +ReadAsync(flow, read)
        +ReadHistoryPageAsync()
        +WatchChange() / WatchClose()
        +DeleteRunAsync()
        -WriteAsync()
    }
    class Entry {
        SemaphoreSlim Lock
        FlowMachine? Machine
        long StateVersion
        int Users
        long LastUsed
    }
    class FlowMachine {
        +FlowInfo Info
        +long NextEventId
        -Dictionary steps / alarms / links
        -List inbox
        +Start() / Load()
        +RecordTurnStarted() CompleteTurn()
        +RecordStepStarted() CompleteStep() FailStep()
        +Signal() RequestCancel() Terminate()
        +FireAlarm()
        +TakeChanges() TakeSuccessor() TakeObservations()
    }
    class FlowCodec {
        +ToSnapshot() ToMutation() Load()
        +SplitEvents() AssignKeys()
    }
    class IFlowStore
    class IJournalStore
    class CellContext
    FlowEngine "1" --> "*" Entry
    Entry --> FlowMachine
    FlowEngine ..> FlowCodec
    FlowEngine --> IFlowStore
    FlowEngine --> IJournalStore
    FlowEngine --> CellContext : bilet, epoch, sahiplik
    FlowCodec ..> FlowMachine
    FlowEngine ..> JournalReader
```

| | `FlowMachine` | `FlowEngine` |
| --- | --- | --- |
| I/O | Yok. Saat parametre (`now`). "Aynı girdiler aynı olayları üretir" ([FlowMachine.cs:416-435](../../src/Seyir.Core/Flows/FlowMachine.cs#L426)). | Store, journal, cell bileti, zamanlayıcılar. |
| Eşzamanlılık | Tek yazarlı; hiç kilit yok. | Flow başına `SemaphoreSlim(1,1)`; sözlük için `Lock`. |
| Hata | Beklenen durumlar `FlowOpResult` (Ok/Stale/Closed/Invalid/Rejected/LimitExceeded). | `FlowCallStatus`'a eşler; istisna/belirsizlikte makineyi atar. |
| Durum | Run'ın tamamı (`FlowInfo`, step/alarm/link haritaları, gelen kutusu) + "son yazıdan beri değişenler". | Hangi run'ların bellekte olduğu, kalıcı `StateVersion`, bellekteki query ve update kayıtları, izleyiciler. |
| Kalıcılık | Bilmez; değişiklikleri `TakeChanges()` ile verir. | `FlowCodec` ile çevirip yazar. |

Motorun her yazan işlemi tek bir kalıba girer: `UpdateAsync(flow, (machine, now) => machine.X(...))`
([FlowEngine.cs:861](../../src/Seyir.Core/Flows/FlowEngine.cs#L935)). Lambda **saf olmalıdır**: koşul hatasında
durum yeniden yüklenip lambda tekrar çağrılır.

### 3.2 `FlowMachine`'in ana durum alanları

Kalıcı durum `FlowInfo` protobuf mesajında ve üç haritada durur (şema: `protos/seyir/persistence/v1/flow.proto`):

| Alan | Anlamı |
| --- | --- |
| `Info` (`FlowInfo`) | Run'ın özeti: kimlik, tip, task queue, süreler, `Status` (Temporal `WorkflowExecutionStatus`), `Turn` (bekleyen/çalışan turn, yoksa null), `LastCompletedTurnStartedId`, sticky kuyruğu, `SignalCount` + `SignalRequestIds` (signal tekilleştirme), `CancelRequested`, zincir bilgisi (`FirstRunId`, `Attempt`, `ExecutionExpirationTime`, `RetryPolicy`, `CronSchedule`), ebeveyn/kök, journal yeri (`JournalTreeId`, `JournalBranchId`, `JournalAncestors`, `LastJournalNodeId`, `LastJournalTxnId`), `HistorySizeBytes`, `StateTransitionCount`, `WaitReasons`, `Updates` (update kayıtları), `FirstTurnTime` (ilk turn gecikmesi), `DeletionRequested`, `Kind` (0 = workflow; standalone activity / schedule), `Pause` (`FlowPause`; workflow duraklatıldıysa dolu, `Status` `Running` kalır, dışarıda `Paused` görünür, [06 §10](06-flow-ozellikler.md)). |
| `NextEventId` | Bir sonraki olayın ID'si; history uzunluğu = `NextEventId - 1`. Kayıtta `next_entry_id`. Journal okumalarının **üst sınırı** budur: commit edilmemiş düğüm okunmaz. |
| `_steps` (`StepInfo`, anahtar `ScheduledEventId`) | Bekleyen activity'ler: deneme, başlama zamanı, iptal isteği, son hata, heartbeat, `RetryAt` (geri çekilmede), pause/reset bayrakları, `held_attempts` (workflow kuralıyla durdurulmuşken biten, en çok deneme sınırına sayılmayan denemeler, [18](18-workflow-kurallari.md)), `last_attempt_complete_time` (son başarısız denemenin bittiği an; Temporal workflow rule'unun `BackoffInterval`'ı, [18](18-workflow-kurallari.md)). `Scheduled` (input dahil zamanlama öznitelikleri) ayrı parçada saklanır. |
| `_alarms` (`AlarmInfo`, anahtar `TimerId`) | Bekleyen kullanıcı timer'ları (`StartedEventId`, `FireTime`). |
| `_links` (`LinkInfo`, anahtar başlatan olay ID'si) | Başka flow'a yönelik, sonucu beklenen işler: `Signal`, `Cancel` (dış), `Child`, `Close` (kapanış işleri: ebeveyne bildirim, child'lara kapanış politikası). |
| `_inbox` | **Gelen kutusu** (Temporal: buffered events): turn çalışırken gelen olaylar; ID'siz, kalıcı. |

Bellekteki geçici ("son `TakeChanges`'ten beri") alanlar
([FlowMachine.cs:459-470](../../src/Seyir.Core/Flows/FlowMachine.cs#L466)): `_catalogChanged`, `_clearInbox`,
`_successor` (aynı yazıda doğacak ardıl run), `_closedNow`, `_batchFirstEventId`, `_changedInputs`. Yazıya girecek
değişiklik koleksiyonları ayrı bir nesnede, `PendingChanges`'te durur
([FlowMachine.Pending.cs](../../src/Seyir.Core/Flows/FlowMachine.Pending.cs#L15)): `NewEvents` (ID'si verilmiş,
journal'a gidecek olaylar), `NewInbox`, `Upsert*/Delete*` kümeleri, `Tasks` (kuyruk task'ları) ve metrik
`Observations`. Bu nesne süreç genelindeki bir havuzdan ilk yazışta alınır (`Pending`) ve `TakeChanges` ile
`TakeObservations` onu boşaltınca havuza döner (`ReleasePendingIfEmpty`). Böylece önbellekte boşta bekleyen makineler
bu koleksiyonları tutmaz (flow başına ≈ 800 bayt). Okuma `PendingView` ile yapılır: nesne yoksa paylaşılan boş örneği
döndürür, havuzdan almaz. **Kural:** `PendingView` üzerinden asla değiştirme (paylaşılan örnek bozulur); yazan her yol
`Pending`'i kullanır. Nadiren dolan `_updateOutcomes` ve `_speculativeTimeouts` listeleri de gerekince kurulur.
İki sayaç (`_unstartedSteps`, `_backoffSteps`) yükleme sırasında haritadan yeniden hesaplanır
([FlowMachine.cs:482-493](../../src/Seyir.Core/Flows/FlowMachine.cs#L491)).

### 3.3 Run ve turn durum diyagramı

```mermaid
stateDiagram-v2
    [*] --> FirstTurnBackoff: Start (gecikme / cron / zincir backoff)
    [*] --> TurnScheduled: Start (gecikmesiz)
    [*] --> TurnStarted: Start (eager)
    FirstTurnBackoff --> TurnScheduled: FirstTurn alarmı / SignalWithStart
    Idle --> TurnScheduled: dış olay (signal, timer, step sonucu, link sonucu)
    Idle --> Speculative: update (bkz. 06)
    Speculative --> TurnScheduled: başka yazı gerekti (Materialize)
    Speculative --> Idle: yalnızca ret (atılır)
    TurnScheduled --> TurnBackoff: attempt >= 3 (RetryAt)
    TurnBackoff --> TurnScheduled: TurnRetry alarmı (dispatch)
    TurnScheduled --> TurnStarted: RecordTurnStarted (poll)
    TurnScheduled --> TurnScheduled: sticky ScheduleToStart (normal kuyruğa, deneme sayılmaz)
    TurnStarted --> Idle: CompleteTurn (yeni olay yok)
    TurnStarted --> TurnScheduled: CompleteTurn (gelen kutusu dolu / iptal / ForceNewTurn) ya da Failed / TimedOut / Rejected
    TurnStarted --> Closed: Complete / Fail / Cancel / ContinueAsNew komutu
    Idle --> Closed: Terminate / RunTimeout
    TurnScheduled --> Closed: Terminate / RunTimeout
    TurnStarted --> Closed: Terminate / geçmiş sınırı / Terminates=true ret
    Closed --> [*]
    note right of Closed
      Completed, Failed, Canceled, Terminated,
      TimedOut, ContinuedAsNew.
      Close link'i bitene kadar kayıt silinmez.
    end note
```

Turn alt durumları `Info.Turn` ile belirlenir: `null` → Idle (ya da `FirstTurnTime` doluysa ilk turn gecikmesi);
`StartedEventId == 0` → Scheduled (`RetryAt` doluysa geri çekilmede); `StartedEventId > 0` → Started;
`Speculative == true` → yalnızca bellekte ([06](06-flow-ozellikler.md)).

### 3.4 Step (activity) durum diyagramı

```mermaid
stateDiagram-v2
    [*] --> Unstarted: ScheduleActivityTask (dispatch + ScheduleToStart/ScheduleToClose alarmı)
    Unstarted --> Started: RecordStepStarted (poll ya da eager) - olay yazılmaz
    Unstarted --> Canceled: RequestCancelActivityTask
    Unstarted --> TimedOut: ScheduleToStart / ScheduleToClose
    Started --> Completed: CompleteStep
    Started --> Backoff: FailStep / StartToClose / Heartbeat (retry var)
    Started --> Failed: FailStep (retry yok)
    Started --> TimedOut: zaman aşımı (retry yok)
    Started --> Canceled: CancelStep (iptal istenmişse)
    Backoff --> Unstarted: StepRetry alarmı (yeni deneme dağıtılır)
    Backoff --> Canceled: RequestCancelActivityTask
    Backoff --> TimedOut: ScheduleToClose
    Completed --> [*]
    Failed --> [*]
    TimedOut --> [*]
    Canceled --> [*]
```

Bitişte `ActivityTaskStarted` **sonuç olayıyla birlikte** yazılır (Temporal'ın retry'lı activity davranışı); ara
denemeler history'de görünmez, yalnızca son denemenin `Attempt` ve `LastFailure`'ı `ActivityTaskStarted`'a geçer
([FlowMachine.cs:2474-2511](../../src/Seyir.Core/Flows/FlowMachine.cs#L2531)). Pause/reset/seçenek güncellemesi
(`FlowMachine.StepOperations.cs`) için [06](06-flow-ozellikler.md).

### 3.5 Kalıcı temsil

Bir run'ın kalıcı durumu iki ayrı depodadır:

**(a) Flow kaydı (`IFlowStore`)** — tek transaction'da yazılır, cell epoch'u ve kayıt sürümü koşuluyla:

| Parça | `FlowSnapshot` / `FlowMutation` alanı | SQLite tablosu | İçerik |
| --- | --- | --- | --- |
| Run satırı | `Status`, `ExecutionStatus`, `StateVersion`, `NextEntryId`, `LastWriteVersion`, `Info`, `JournalTreeId` | `flow_run` | `Info` = `FlowInfo` protobuf blob'u. `state_version` her yazıda +1 (optimistic concurrency). |
| Current işaretçisi | `CreateRequestId`, `StartTime`, status | `flow_current` | Flow ID'nin güncel run'ı (Temporal: current_executions); ID reuse/conflict ve `CreateRequestId` ile tekrar tanıma. |
| Parçalar | `Steps`, `StepInputs`, `Alarms`, `Links` (upsert/delete kümeleri) | `flow_part` (`FlowPartKind` 1–4) | Her biri ayrı protobuf blob ([FlowParts.cs:3-17](../../src/Seyir.Core/Ports/FlowParts.cs#L3)). `StepInput` step kaydından ayrıdır: heartbeat/deneme değişiklikleri input'u yeniden yazmaz. Step silinince input'u da silinir ([FlowParts.cs:43-54](../../src/Seyir.Core/Ports/FlowParts.cs#L43)). |
| Gelen kutusu | `AppendInbox` (bir **ekleme**), `ClearInbox` | `flow_inbox` | `InboxEntry` (olay listesi) blob'ları; `ClearInbox` eklemeden önce uygulanır ([FlowStore.cs:199-225](../../src/Seyir.Core/Ports/FlowStore.cs#L235)). |
| Kuyruk task'ları | `Tasks` (`QueuedTask`) | `cell_queue` | Dispatch, Alarm, Relay, Catalog kayıtları; flow yazısıyla **aynı transaction'da** (outbox kalıbı). |

**(b) Journal (`IJournalStore`)** — history. Her yazının olayları bir ya da birkaç **journal düğümüne** konur:

| Alan | Anlamı |
| --- | --- |
| `(Cell, TreeId, BranchId)` | Run'ın ağacı ve dalı. Yeni run'da ikisi aynı GUID ([FlowMachine.cs:564-565](../../src/Seyir.Core/Flows/FlowMachine.cs#L574)); reset yeni dal açar ve atalarını `JournalAncestors`'ta tutar. |
| `NodeId` | Düğümün **ilk olayının ID'si**. |
| `TxnId` | Bu yazının txn'i: cell bileti başından (`ticket.Start + düğüm sırası`, [FlowCodec.cs:175](../../src/Seyir.Core/Flows/FlowCodec.cs#L175)); task ID'leriyle aynı epoch bloğundan geldiği için cell içinde artar. |
| `PrevTxnId` | Zincirde önceki geçerli düğümün txn'i (`Info.LastJournalTxnId`). |
| `EventVersion` | Çok kümeli replikasyon için ayrılmış (`Info.LastWriteVersion`); kodda hiçbir yerde atanmıyor, hep 0. |
| `Events` | Temporal `History` protobuf baytları — olaylar **Temporal'ın kendi proto'su** olarak saklanır, okuma yolunda parse edilmeden de aktarılabilir. |

Düğüm bölme kuralı ([FlowCodec.cs:238-273](../../src/Seyir.Core/Flows/FlowCodec.cs#L238)): bir düğüm en çok
`MaxEventBatchBytes` (8 MB) olur; **turn'ü kapatan olay** (`WorkflowTaskCompleted/Failed/TimedOut`) her zaman yeni
düğüm başlatır, çünkü reset bu olaylarda dalı çatallar ve çatal düğüm sınırına düşmelidir. Tek bir olay sınırı
aşıyorsa `null` → `LimitExceeded`.

**Sahipsiz düğümler ve zincir.** Journal düğümleri flow yazısıyla **aynı transaction'da** yazılır ("kural 4";
`CreateFlowRequest.Journal`, `UpdateFlowRequest.Journal`): flow yazısı başarısız olursa düğüm de yazılmaz. Eskiden
journal ayrı ve önce yazılıyordu (Temporal'ın SQL deposu gibi); o dönemden ya da tek başına `IJournalStore.AppendAsync`
yazısından kalmış sahipsiz düğümler olabilir: sonraki geçerli yazı aynı `NodeId`'ye daha yüksek bir txn ile yazar. Okuyucu
`JournalChain.Select` ile her düğümde `PrevTxnId`'si bir öncekinin seçilen txn'ine eşit olan en yüksek txn'i seçer;
eşleşen yazı yoksa düğüm tümüyle atlanır ([JournalStore.cs:58-92](../../src/Seyir.Core/Ports/JournalStore.cs#L75)).
Olay ID sürekliliği `JournalReader`'da doğrulanır. Yetim ağaçlar (ardıl run'ın yazısı düşmüş) düzenli bir
temizleyiciyle silinir (`ScavengeJournalAsync`, bkz. §6).

**Codec.** `FlowCodec` blob formatını `BlobFormat(Protobuf=1, Version=1)` olarak yazar; okuyucu desteklenmeyen
formatta `UnsupportedBlobFormatException` atar ([FlowCodec.cs:24-159](../../src/Seyir.Core/Flows/FlowCodec.cs#L24)).
`ToSnapshot` yeni run'ı (sürüm 1), `ToMutation` delta yazıyı üretir; spekülatif turn'lü bir makine yazılmaya
çalışılırsa `InvalidOperationException` (önce normal turn'e çevrilmiş olmalı,
[FlowCodec.cs:285-291](../../src/Seyir.Core/Flows/FlowCodec.cs#L285)). `EncodeStep` step'i input'suz kodlamak için
`step.Scheduled`'ı geçici olarak null'a çeker — makine tek yazarlı olduğu için kopyasız
([FlowCodec.cs:405-421](../../src/Seyir.Core/Flows/FlowCodec.cs#L424)). `EncodeInfo` run bilgisini (`flow_run.info`) önce değişen, sonra nadiren değişen alanlar ([`StableInfoFieldNumbers`](../../src/Seyir.Core/Flows/FlowCodec.cs#L48): kimlikler, tür, kuyruk, süreler, zincir, ebeveyn, retry, memo, arama öznitelikleri …) sırasıyla yazar ([FlowCodec.cs:73](../../src/Seyir.Core/Flows/FlowCodec.cs#L73)): mesaj olağan biçimde yazılır, üst düzey alanların baytları tel düzeyinde yeniden sıralanır; mesaja dokunulmaz. Protobuf alan sırasından bağımsız okunduğu için okuyan (eski sürümler dahil) aynı mesajı görür; format sürümü değişmez. Amaç PostgreSQL WAL'ı: aynı sayfadaki (HOT) güncellemede satırın eski sürümle aynı baş ve son baytları WAL'a yazılmaz, `info`'dan sonraki sütunlar da değişmediği için kaydın sabit sonu WAL'a girmez (plan, teşhis 6 ve P11; `wal_level=logical`'da, TOAST'a taşan büyük kayıtlarda ve checkpoint sonrası ilk dokunuşta bu kazanç yoktur). `Load` eski biçimli (input step kaydının
içinde) step'leri ilk yazıda ayrı parçaya taşınmak üzere işaretler (`storedInput`,
[FlowMachine.cs:482-503](../../src/Seyir.Core/Flows/FlowMachine.cs#L502)).

### 3.6 `FlowChanges`: bir işlemin çıktısı

`TakeChanges()` ([FlowMachine.cs:1360-1422](../../src/Seyir.Core/Flows/FlowMachine.cs#L1399)) işlemden sonra
birikmiş her şeyi tek `FlowChanges`'e toplar ve sıfırlar. Toplamadan önce sırayla:
1. bekleyen değişiklik varsa spekülatif turn'ü kalıcı turn'e çevirir (`Materialize`),
2. geçmiş sınırını denetler (`EnforceHistoryLimit` — aşılırsa run'ı burada sonlandırır),
3. run bu işlemde kapandıysa kapanış link'ini (`AddCloseLink`) ve saklama alarmını (`AddRetentionAlarm`) ekler. Saklama
   alarmı kapanış + saklama süresi + pay (`RetentionJitterOf`: run kimliğinden, en çok 30 dk ve sürenin onda biri;
   Temporal: `history.retentionTimerJitterDuration`) anına kurulur: toplu sonlandırılan run'ların silmeleri yayılır,
4. görünürlüğü etkileyen değişiklik varsa bir `Catalog` task'ı ekler,
5. boş değilse `StateTransitionCount`'u bir artırır.

Bu işlemde gelen kutusuna eklenenler `_inbox`'a katılır: yazı düşerse makine zaten atılacaktır.

---

## 4. Akışlar

### 4.1 Genel yazma yolu: `FlowEngine.UpdateAsync`

[FlowEngine.cs:868-978](../../src/Seyir.Core/Flows/FlowEngine.cs#L942)

```mermaid
sequenceDiagram
    participant C as Çağıran, RPC ya da kuyruk işleyici
    participant E as FlowEngine
    participant M as FlowMachine
    participant X as CellContext
    participant J as IJournalStore
    participant S as IFlowStore
    C->>E: UpdateAsync(flow, op)
    E->>E: Acquire(flow) + entry.Lock.WaitAsync
    alt önbellekte yok
        E->>S: GetAsync -> FlowCodec.Load
    end
    E->>M: op(machine, now)
    E->>M: TakeChanges / TakeObservations / TakeSuccessor / TakeResetSuccessor
    opt ardıl run (CAN, retry, cron, TerminateExisting)
        E->>J: CompleteSuccessorAsync (gerekirse 1. olayı oku)
        E->>M: FlowMachine.Start(ardıl)
    end
    E->>E: FlowCodec.SplitEvents (eski + ardıl)
    E->>X: BeginWriteAsync(id sayısı, en erken alarm)
    X-->>E: WriteTicket (epoch, ID bloğu)
    E->>E: AddJournalAppends (her düğüm, txn = ticket.Start + i)
    opt ardıl
        E->>E: AddJournalAppends (ardılın ağacına)
    end
    E->>S: UpdateAsync(mutation [+ NewRun snapshot] + Journal, epoch koşulu, tek transaction)
    E->>X: CompleteWriteAsync(ticket, outcomeKnown) + NoteQueued + AfterWrite
    alt Committed
        E->>E: StateVersion++, query/update kayıtları, spekülatif teslim, NotifyClosed/NotifyChanged, Observe
        E-->>C: FlowCallResult(Ok)
    else ConditionFailed / kendi kira yenilememiz
        E->>E: entry.Forget(), döngü (en çok MaxConditionRetries+1)
    else LeaseLost
        E->>X: MarkLostAsync -> CellLost
    else istisna / iptal
        E->>E: entry.Forget(), query+update Clear, throw
    end
```

Önemli ayrıntılar:

- **Yazısız işlemler.** İşlem `Ok/Rejected` değilse ya da değişiklik yoksa hiçbir şey yazılmaz. Yazılmayan bir sonuç
  makineyi değiştirdiyse makine atılır ([FlowEngine.cs:913-892](../../src/Seyir.Core/Flows/FlowEngine.cs#L991)).
  Önbellekteki durumla `Stale`/`Closed` cevabı verilecekse önce `AssertOwnedAsync` ile sahiplik doğrulanır: cell
  fark edilmeden devredilmişse `CellLostException` (Temporal: AssertOwnership) — test:
  `A_stale_answer_from_a_silently_replaced_owner_becomes_cell_lost`. İstisna: alarmlar (`FireAlarmAsync`) bu
  yoklamayı yapmaz. Olumsuz cevabın tek sonucu alarmın silinmesidir, silme de (`RangeCompleteAsync`) epoch'la korunur:
  cell fark edilmeden devredildiyse silme reddedilir, yeni sahip alarmı yeniden işler. Yoklama, bayat alarm başına bir
  veritabanı gidiş-dönüşüydü ve child yükünde alarm kuyruğunu geride bırakıyordu (2026-12-09 ölçümü).
- **Kapanmış run'a yazı** (kapanış işleri, relay sonucu): run artık current değilse `BypassCurrent` modu kullanılır;
  kapanmış run'dan reset'le current taşınamaz → `Stale` ([FlowEngine.cs:944-911](../../src/Seyir.Core/Flows/FlowEngine.cs#L1022)).
- **Ardıl run** (continue-as-new, retry, cron, `TerminateExisting`) eski run'ın kapanışıyla **aynı flow
  transaction'ında** doğar (`UpdateFlowRequest.NewRun`); journal'ı kendi ağacına aynı transaction'da yazılır. Retry/cron
  ardılının input/header/search attribute'ları eski run'ın `WorkflowExecutionStarted` olayından okunur
  (`CompleteSuccessorAsync`, [FlowEngine.cs:1148-1151](../../src/Seyir.Core/Flows/FlowEngine.cs#L1226)); Started
  olayı tek düğüme sığmazsa önce devreden hata, sonra son tamamlanma sonucu kırpılır.
- **Kilit dışı işler.** Spekülatif turn teslimi ve zaman aşımı zamanlayıcıları kilit bırakıldıktan sonra kurulur
  (`ScheduleSpeculative`, [FlowEngine.cs:1048-1036](../../src/Seyir.Core/Flows/FlowEngine.cs#L1126)); teslim `Task.Run`
  ile ayrı görevde, çünkü eşleşen poller turn'ü başlatmak için aynı flow kilidini ister.

### 4.2 Başlatma: `StartAsync`

[FlowEngine.cs:538-806](../../src/Seyir.Core/Flows/FlowEngine.cs#L585). Karar **yazmadan önce** verilir: tekrar ya da
çakışma journal'da sahipsiz ağaç bırakmaz.

```mermaid
sequenceDiagram
    participant API as WorkflowServiceEndpoint
    participant E as FlowEngine
    participant S as IFlowStore
    participant M as FlowMachine
    API->>E: StartAsync(FlowStartRequest)
    E->>S: GetCurrentAsync(realm, flowId) (StartAbsentAsync'te yapılmaz)
    Note over E: yeni run doğacaksa ve bir BLOCK_START kuralı uyuyorsa Blocked döner, yazı yok (18)
    alt current yok
        E->>M: FlowMachine.Start (Started [+Signaled] + WorkflowTaskScheduled + dispatch)
        E->>S: journal Append, sonra CreateAsync(BrandNew)
    else aynı RequestId
        E-->>API: Ok (mevcut run, idempotent)
    else current çalışıyor
        alt ConflictPolicy = UseExisting (+signal)
            E->>E: UpdateAsync(SignalFromStart)
        else ConflictPolicy = UseExisting (+OnConflict)
            E->>E: UpdateAsync(AttachToRun) - istek kimliği ve linkler, yeni turn yok
        else TerminateExisting
            E->>E: UpdateAsync(TerminateForStart) - eski run kapanır, yeni run aynı yazıda
        else Fail
            E-->>API: AlreadyRunning
        end
    else current kapalı
        alt ReuseAllowed(policy)
            E->>S: CreateAsync(ReplaceClosed, previous)
        else
            E-->>API: ReuseRejected
        end
    end
    Note over E,S: ConditionFailed: araya başka başlatma girdi -> created.Existing ile karar yeniden
```

`FlowMachine.Start` ([FlowMachine.cs:530-688](../../src/Seyir.Core/Flows/FlowMachine.cs#L540)) süreleri `MaxDuration`
ile kırpar, run zaman aşımını zincir süresiyle sınırlar, `WorkflowExecutionStarted` (+ signal-with-start'ta
`WorkflowExecutionSignaled`) yazar, run bitişi için `RunTimeout` alarmı kurar ve ilk turn'ü ya hemen zamanlar ya da
`FirstTurn` alarmıyla erteler (başlatma gecikmesi, cron'un ilk tetiklenişi, zincir geri çekilmesi). Eager başlatmada
turn aynı yazıda başlatılmış yazılır. Sistemin ürettiği bütün kimlikler (run, journal ağacı ve dalı, realm, istek, update, kira sahibi jetonu) UUIDv7 (`Guid.CreateVersion7()`); `src` altında `Guid.NewGuid` yasak (`SourceRulesTests`). `journal_node` anahtarı `(cell, tree_id, …)` olduğundan zamana göre sıralı ağaç kimliğiyle yeni düğümler indeksin sağ ucuna eklenir; rastgele kimlik eklemeleri indekse dağıtıp checkpoint sonrası tam sayfa yazımlarını ve bölünmeleri artırıyordu (plan, teşhis 6, P10). Kimliğin bir parçası kısa ek olarak kullanılacaksa sondaki (rastgele) haneler alınır; baştaki haneler zaman damgasıdır.

**Çalışan run'a ekleme** (Temporal: `OnConflictOptions`; `FlowStartRequest.OnConflict`). Temporal'da bir başlatma isteği
`UseExisting` ile çalışan run'ı bulunca kendi istek kimliğini, linklerini ve tamamlanma geri çağrılarını ([19](19-nexus.md) §5) o run'a bırakabilir. Nexus handler'ları buna
dayanır: aynı işlemin yeniden denemesi, run kapanmış olsa da aynı run'ı bulmalıdır. Motor
[`FlowMachine.AttachToRun`](../../src/Seyir.Core/Flows/FlowMachine.Attach.cs#L43)'ı çağırır:

- Kimlik `FlowInfo.attached_requests`'e, `WorkflowExecutionOptionsUpdated` olayı (link ve geri çağrılarla, `worker_may_ignore`) geçmişe
  yazılır. Olay turn zamanlamaz. Turn sürüyorsa gelen kutusunda bekler; kayıttaki `event_id` o sırada 0'dır, olay
  journal'a eklenirken (`Append` → `RecordAttachedRequest`) dolar.
- **Tekrar:** `DecideStartAsync`, kimlik ekleyen ya da geri çağrı taşıyan isteklerde yeniden kullanım politikasından **önce** güncel run'ın eklenmiş
  kimliklerine bakar (kapanmış run'da da); bulursa yazmadan `Started=false, Attached=true` ve run'ın durumunu döner.
  Bu okuma yalnızca o isteklerde yapılır, olağan başlatmaya maliyeti yoktur. Reset'in run'ı, workflow'u başlatan asıl
  isteği de listesinde tutar (`event_id` 1): `CreateRequestId`'si reset'inkidir, başlatmanın tekrarı onu yine bulmalıdır.
- Yazı sırasında run kapandıysa (`Closed`) karar güncel run'la yeniden verilir.
- Sınırlar: run başına `MaxAttachedRequests` (2 000; Seyir sınırı, kimlikler her yazıda kodlanan `info`'dadır) ve signal'ınki
  gibi geçmiş payı; aşılırsa `Invalid` (API'de `FailedPrecondition`). Kimlik de link de geri çağrı da yoksa hiçbir şey yazılmaz (Temporal boş olay yazar). Geri çağrı kimliksiz eklenemez, run başına en çok
  `MaxCallbacks` (32) olabilir.
- Kimlik ve linkin biçim kapısı yoktur: eski düğüm bilinmeyen alanı koruyarak geri yazar ve seçeneği yok sayar. Geri çağrılar
  düzey 8 ister (`RecordFormats.NexusCallback`).

Update-with-start (`StartWithUpdateAsync`; `OnConflict`'i uygulamaz, Temporal gibi) ve `PreRegister`/`Forget` mantığı için [06](06-flow-ozellikler.md).

### 4.3 Workflow task (turn) yaşam döngüsü

| Aşama | Tetikleyen | Makine metodu | Yazılan olay(lar) / task'lar |
| --- | --- | --- | --- |
| Schedule | Başlatma, dış olay (signal, timer, step/link sonucu), başarısız turn, `ForceNewTurn` | `ScheduleTurn` [2602](../../src/Seyir.Core/Flows/FlowMachine.cs#L2760) | `WorkflowTaskScheduled`; `Dispatch` task'ı (attempt ≥ 3 ise yerine `TurnRetry` alarmı, 1 sn'den 10 dk'ya `TurnBackoff`); sticky ise `TurnTimeout(ScheduleToStart)` alarmı |
| Started | Lane eşleşmesi: `FlowTaskStarter.StartTurnAsync` → `UpdateAsync(RecordTurnStarted)` | `RecordTurnStarted` [666](../../src/Seyir.Core/Flows/FlowMachine.cs#L749) | `WorkflowTaskStarted` (geçmiş 4096 olay / 4 MB üstündeyse `SuggestContinueAsNew`); `TurnTimeout(StartToClose)` alarmı. Aynı `requestId` ile tekrar idempotent. |
| Completed | `RespondWorkflowTaskCompleted` → `CompleteTurnAsync` | `CompleteTurn` [741](../../src/Seyir.Core/Flows/FlowMachine.cs#L824) | `WorkflowTaskCompleted`, komut olayları, sonra gelen kutusu flush'ı; gerekiyorsa yeni `WorkflowTaskScheduled` |
| Failed (runner) | `RespondWorkflowTaskFailed` | `FailTurnByRunner` [861](../../src/Seyir.Core/Flows/FlowMachine.cs#L948) → `FailTurn` [2713](../../src/Seyir.Core/Flows/FlowMachine.cs#L2871) | `WorkflowTaskFailed`, flush, yeni deneme |
| Failed (sunucu reddi) | Geçersiz komut/mesaj | `Reject` [2702](../../src/Seyir.Core/Flows/FlowMachine.cs#L2860) | `WorkflowTaskFailed` (neden: `Bad*Attributes`, `FeatureDisabled`, `UnhandledCommand`…); sonuç `Rejected` → runner'a `InvalidArgument` |
| TimedOut | `TurnTimeout` alarmı | `TimeOutTurn` [1368](../../src/Seyir.Core/Flows/FlowMachine.cs#L1490), sticky: `TimeOutStickyTurn` (Sticky.cs) | `WorkflowTaskTimedOut`; yeni deneme |

`CompleteTurn`'ün sırası ([FlowMachine.cs:807-925](../../src/Seyir.Core/Flows/FlowMachine.cs#L824)):

1. Run kapalıysa `Closed`; `startedEventId` ya da jetondaki `StartedTime` turn'le uyuşmuyorsa `Stale` (aynı kimlikle
   yeniden açılmış spekülatif turn'e eski worker'ın geç cevabı uygulanmasın).
2. **Komutların hepsi önce doğrulanır** (`ValidateCommands` + `ValidateMessages`); biri geçersizse hiçbiri
   uygulanmaz. `Terminates=true` olan hatalar (sınırı aşan payload — her denemede aynı sonucu verir) run'ı
   sonlandırır; diğerleri turn'ü başarısız yazar.
3. Spekülatif turn yalnızca ret mesajları taşıyorsa atılır (hiçbir şey yazılmaz).
4. Kapatma komutu varken gelen kutusunda işlenmemiş olay varsa `UnhandledCommand` reddi (aynı turn'ün iptal ettiği
   ateşlenmiş timer'lar sayılmaz).
5. Yalnızca turn uzatma (komutsuz `ForceNewTurn`, local activity heartbeat'i) `MaxTurnHeartbeat` (30 dk) aşılırsa
   `TimeOutHeartbeat`.
6. `WorkflowTaskCompleted` yazılır, `Turn = null`, sticky kuyruğu ayarlanır.
7. Komutlar sırayla uygulanır (`ApplyCommand`; protokol mesajları `ApplyMessage` ile, komutta geçtikleri yerde).
8. **Eager activity** (`StartEagerSteps`): sunucuda `TurnCompletion.EagerActivities` açıksa ve worker
   `ScheduleActivityTask`'ta `request_eager_execution` istediyse, run'ın kendi lane'ine (task queue) zamanlanan
   step'ler `Dispatch` task'ı ve ScheduleToStart alarmı **kurulmadan** aynı yazıda başlatılır (`RecordStepStarted`,
   istek kimliği `eager-from-RespondWorkflowTaskCompleted`). Başlatılanlar `LastEagerSteps`'te raporlanır ve
   `RespondWorkflowTaskCompleted` cevabının `activity_tasks` alanında worker'a döner. Run aynı turn'de kapandıysa
   hiçbiri başlatılmaz. Böylece activity başına bir poll eşleşmesi yazısı (lane_task + `RecordStepStarted` yazısı)
   kalkar. Temporal karşılığı: `system.enableActivityEagerExecution` (orada da varsayılan açık).
9. Gelen kutusu journal'a boşaltılır (`FlushInbox`).
10. Run sürüyorsa ve (flush edilen olay ya da `ForceNewTurn`) varsa yeni turn (iptal edilen başlamamış step'in sonucu da gelen kutusundan gelir); worker
   `ReturnNewTurn` istediyse turn aynı yazıda başlatılır (`StartTurnInline`, istek kimliği
   `request-from-RespondWorkflowTaskCompleted`) ve cevapta döner (`InlineTurn`). Yalnızca gönderilmemiş update varsa
   yazıdan sonra spekülatif turn açılır.

**Başarısızlık sonrası yeniden zamanlama** (`RescheduleAfterFailure`,
[FlowMachine.cs:2823-2831](../../src/Seyir.Core/Flows/FlowMachine.cs#L2891)): sticky açıksa kapanır ve deneme 1'den
başlar (Temporal: sticky worker'ın hatası sayılmaz); değilse `attempt + 1`. Gelen kutusu boşaltılır. Üçüncü
denemeden itibaren dağıtım geri çekilmeyle yapılır (`TurnBackoffFromAttempt = 3`): bozuk bir worker sıcak döngüye ve
sınırsız journal büyümesine yol açmaz. Temporal sunucusu art arda başarısız workflow task'larını (transient task)
history'ye yazmayı bırakır; **Seyir her denemeyi yazar** ve geri çekilmeyle sınırlar — bu bir farktır (kodda
transient task kavramı görülmedi).

### 4.4 Komut işleme tablosu

Doğrulama `ValidateCommand` ([FlowMachine.cs:2943-3132](../../src/Seyir.Core/Flows/FlowMachine.cs#L3012)), uygulama
`ApplyCommandCore` ([FlowMachine.cs:3303-3406](../../src/Seyir.Core/Flows/FlowMachine.cs#L3376)). Komutun
`UserMetadata`'sı ve `EventGroupMarkers`'ı yazdığı ilk komut olayına geçer (`_commandDecoration`,
[3180-3200](../../src/Seyir.Core/Flows/FlowMachine.cs#L3354)). Her komut olayı `WorkflowTaskCompletedEventId`'yi taşır.

| Komut | Doğrulama | Uygulayan | Olay(lar) ve yan etkiler |
| --- | --- | --- | --- |
| `ScheduleActivityTask` | [2858](../../src/Seyir.Core/Flows/FlowMachine.cs#L3017): ID+tip zorunlu, süreler aralıkta, StartToClose ya da ScheduleToClose şart, retry politikası, payload (aşarsa run sonlanır), aynı turn'de/bekleyenlerde yinelenen activity ID | `ScheduleStep` [3411](../../src/Seyir.Core/Flows/FlowMachine.cs#L3592) | `ActivityTaskScheduled` (süreler ve retry politikası **normalize hâliyle**); `StepInfo`; `Dispatch` task'ı; `StepTimeout` alarmları (ScheduleToStart, ScheduleToClose). Eager istenen ve kendi lane'ine giden step'te yalnızca ScheduleToClose alarmı; step turn sonunda başlatılır (bkz. `CompleteTurn` adım 8) |
| `RequestCancelActivityTask` | [3129](../../src/Seyir.Core/Flows/FlowMachine.cs#L3129): step bekliyor olmalı (sonucu gelen kutusundaysa geçerli ama etkisiz) ya da aynı turn'de daha önceki bir komutla zamanlanmış olmalı ([`ScheduledEarlierInTurn`](../../src/Seyir.Core/Flows/FlowMachine.cs#L3054)) | `RequestCancelStep` [3900](../../src/Seyir.Core/Flows/FlowMachine.cs#L3900) | `ActivityTaskCancelRequested` her durumda; başlamamışsa `ActivityTaskCanceled` gelen kutusuna konur, turn'ün bütün komut olaylarından sonra yazılır ve yeni turn açar; başlamışsa yalnızca `CancelRequestedEventId` (runner heartbeat'te öğrenir) |
| `StartTimer` | [2901](../../src/Seyir.Core/Flows/FlowMachine.cs#L3065): sıfır süre geçerli, negatif değil, yinelenen ID yok | `StartTimer` [3689](../../src/Seyir.Core/Flows/FlowMachine.cs#L3873) | `TimerStarted`; `AlarmInfo`; `Timer` alarmı |
| `CancelTimer` | [2913](../../src/Seyir.Core/Flows/FlowMachine.cs#L3077): bekleyen ya da turn sırasında ateşlenmiş (gelen kutusunda) timer | `CancelTimer` [3721](../../src/Seyir.Core/Flows/FlowMachine.cs#L3909) | `TimerCanceled`; ateşlenmişse gelen kutusundaki `TimerFired` atılır |
| `RecordMarker` | [2919](../../src/Seyir.Core/Flows/FlowMachine.cs#L3083): ad zorunlu, yalnızca ayrıntılar ölçülür | `ApplyCommandCore` [3218](../../src/Seyir.Core/Flows/FlowMachine.cs#L3392) | `MarkerRecorded` (local activity, `Workflow.Patched` vb.) |
| `UpsertWorkflowSearchAttributes` | [3004](../../src/Seyir.Core/Flows/FlowMachine.cs#L3172): şemaya göre (turn'de `TurnCompletion.SearchAttributeSchema`), birleşik boyut | inline [3231](../../src/Seyir.Core/Flows/FlowMachine.cs#L3405) + `MergeSearchAttributes` | `UpsertWorkflowSearchAttributes`; `Info.SearchAttributes`; `Catalog` task'ı |
| `ModifyWorkflowProperties` | [3022](../../src/Seyir.Core/Flows/FlowMachine.cs#L3190): memo boş değil, birleşik boyut | inline [3242](../../src/Seyir.Core/Flows/FlowMachine.cs#L3416) + `MergeMemo` | `WorkflowPropertiesModified`; `Info.Memo`; `Catalog` task'ı |
| `CompleteWorkflowExecution` | [2934](../../src/Seyir.Core/Flows/FlowMachine.cs#L3102): son komut, sonuç boyutu | inline [3253](../../src/Seyir.Core/Flows/FlowMachine.cs#L3428) | `WorkflowExecutionCompleted` (cron varsa `NewExecutionRunId`); `Close(Completed)`; cron ardılı |
| `FailWorkflowExecution` | [2939](../../src/Seyir.Core/Flows/FlowMachine.cs#L3107) | inline [3267](../../src/Seyir.Core/Flows/FlowMachine.cs#L3448) + `SuccessorAfterFailure` | `WorkflowExecutionFailed` (`RetryState`, varsa `NewExecutionRunId`); `Close(Failed)`; retry ya da cron ardılı |
| `CancelWorkflowExecution` | [2947](../../src/Seyir.Core/Flows/FlowMachine.cs#L3115) | inline [3294](../../src/Seyir.Core/Flows/FlowMachine.cs#L3475) | `WorkflowExecutionCanceled`; `Close(Canceled)` (ardıl yok: iptal cron'u durdurur) |
| `ContinueAsNewWorkflowExecution` | `ValidateContinueAsNew` [3311](../../src/Seyir.Core/Flows/FlowMachine.cs#L3492): süreler, rezerve kuyruk, retry, cron, search attribute, payload toplamı ≤ 2 × `MaxPayloadBytes` | `ContinueAsNew` [3354](../../src/Seyir.Core/Flows/FlowMachine.cs#L3535) | `WorkflowExecutionContinuedAsNew`; `Close(ContinuedAsNew)`; aynı yazıda ardıl run |
| `SignalExternalWorkflowExecution` | [2953](../../src/Seyir.Core/Flows/FlowMachine.cs#L3121): hedef, cross-realm yasağı, sinyal adı, payload | `SignalExternal` [1815](../../src/Seyir.Core/Flows/FlowMachine.cs#L1950) | `SignalExternalWorkflowExecutionInitiated`; `LinkInfo(Signal)`; `Relay` task'ı |
| `RequestCancelExternalWorkflowExecution` | [2976](../../src/Seyir.Core/Flows/FlowMachine.cs#L3144): hedef, aynı turn'de başlatılan child'ı iptal yasağı, reason boyutu | `CancelExternal` [1835](../../src/Seyir.Core/Flows/FlowMachine.cs#L1972) | `RequestCancelExternalWorkflowExecutionInitiated`; `LinkInfo(Cancel)`; `Relay` task'ı |
| `StartChildWorkflowExecution` | `ValidateStartChild` [2002](../../src/Seyir.Core/Flows/FlowMachine.cs#L2144) | `StartChild` [2068](../../src/Seyir.Core/Flows/FlowMachine.cs#L2210) | `StartChildWorkflowExecutionInitiated` (task queue/süre/kapanış politikası varsayılanlarıyla); `LinkInfo(Child)`; `Relay` task'ı |
| `ProtocolMessage` (update) | [2999](../../src/Seyir.Core/Flows/FlowMachine.cs#L3167) + `ValidateMessages` (Updates.cs) | `ApplyMessage` (Updates.cs), `CompleteTurn` döngüsünden [820](../../src/Seyir.Core/Flows/FlowMachine.cs#L907) | `WorkflowExecutionUpdateAccepted` / `Completed`; ret olay yazmaz ([06](06-flow-ozellikler.md)) |
| `ScheduleNexusOperation` | `ValidateNexusOperation` ([Nexus.cs](../../src/Seyir.Core/Flows/FlowMachine.Nexus.cs)) | `ScheduleNexusOperation` (Nexus.cs) | `NexusOperationScheduled`; `NexusOperationInfo`; `Outbound` task'ı; `NexusTimeout` alarmları ([19](19-nexus.md) §4) |
| `RequestCancelNexusOperation` | `ValidateNexusCancellation` ([Nexus.cs](../../src/Seyir.Core/Flows/FlowMachine.Nexus.cs)): işlem bekliyor, sonucu gelen kutusunda ya da aynı turn'de daha önce zamanlanmış olmalı | `RequestNexusCancellation` (Nexus.cs) | `NexusOperationCancelRequested`; başlamış işlemde `Outbound` task'ı ([19](19-nexus.md) §4.6) |
| Diğerleri (bilinmeyen komut türü) | `default` [3032-3035](../../src/Seyir.Core/Flows/FlowMachine.cs#L3200) | — | Turn `FeatureDisabled` nedeniyle, komut adını içeren mesajla reddedilir |

Toplu sınırlar komutlar bittikten sonra denetlenir: bekleyen activity, timer, dış signal, dış iptal, child ve Nexus işlemi sayıları
([FlowMachine.cs:2906-2926](../../src/Seyir.Core/Flows/FlowMachine.cs#L2975)). Kapatma komutu son komut olmalıdır.

### 4.5 Olay üretimi ve gelen kutusu

- Bütün olaylar `NewEvent` + `Append` ([FlowMachine.cs:2590-2617](../../src/Seyir.Core/Flows/FlowMachine.cs#L2658))
  ile üretilir: `Append` önce spekülatif turn'ü kalıcı turn'e çevirir, sonra `EventId = NextEventId++` verir,
  `HistorySizeBytes`'ı artırır, ID bağlarını kurar (activity sonuç olayının `StartedEventId`'si hemen önündeki
  `ActivityTaskStarted`'ın ID'si; child kapanış olaylarının `StartedEventId`'si aynı yazıdaki
  `ChildWorkflowExecutionStarted`'ın ID'si — `LinkChildStarted`).
- **Dış kaynaklı olaylar** (`AddExternal`, [2429-2450](../../src/Seyir.Core/Flows/FlowMachine.cs#L2575)): signal,
  cancel isteği, `TimerFired`, step sonuçları, link sonuçları. Turn **çalışıyorsa** gelen kutusuna (ID'siz), değilse
  journal'a yazılır ve turn yoksa (ve ilk turn gecikmesinde değilse) yeni turn zamanlanır. Gelen kutusu turn bitince
  (tamamlanma, başarısızlık, zaman aşımı, sonlandırma) komut olaylarından **sonra** sırayla journal'a boşaltılır —
  Temporal'ın "buffered events" davranışı; bu sayede ID'ler flush anında tutarlı verilir. Run kapanırken gelen kutusu
  **atılır** (`Close`, [3839-3859](../../src/Seyir.Core/Flows/FlowMachine.cs#L4027)); terminate'te ise önce boşaltılır
  (`TerminateRun`).
- Sunucunun kendi yazdığı olaylarda kimlik `history-service` (`ServerIdentity`).

### 4.6 Activity (step) yaşam döngüsü, retry ve timeout

| Olay | Metot | Davranış |
| --- | --- | --- |
| Başlama | `RecordStepStarted` [881](../../src/Seyir.Core/Flows/FlowMachine.cs#L968) | Olay yazılmaz; `StartedTime`, `RequestId`, `Identity` kaydedilir; StartToClose ve Heartbeat alarmları kurulur. Geri çekilmedeki, duraklatılmış ya da yanlış denemeli dağıtım `Stale`. |
| Başarı | `CompleteStep` [920](../../src/Seyir.Core/Flows/FlowMachine.cs#L1007) | Sonuç > 2 MB ise yeniden denenmeyen sunucu hatasıyla `FailStep`. `forceStart`: kimlikle tamamlamada başlamamış step sunucu adına başlatılır. |
| Hata | `FailStep` [963](../../src/Seyir.Core/Flows/FlowMachine.cs#L1050) | `RetryStateFor` `InProgress` derse **journal'a yazılmaz**: `RetryStepLater` denemeyi kapatır, `Attempt` bir artar (sıfırlanan standalone activity'de 1'e döner: `RetryStateAfterAttempt`), `StepRetry` alarmı. Değilse `ActivityTaskFailed` (`RetryState` ile). |
| Heartbeat | `RecordStepHeartbeat` [1004](../../src/Seyir.Core/Flows/FlowMachine.cs#L1095) | Son heartbeat zamanı ve ayrıntısı (boş ayrıntı öncekini siler); dönen `StepHeartbeatSignal` iptal/pause/reset bildirir. Heartbeat alarmı her heartbeat'te yeniden kurulmaz: ateşlenince son heartbeat'e bakılır, süre dolmadıysa o ana ertelenir ([1456-1467](../../src/Seyir.Core/Flows/FlowMachine.cs#L1585)). |
| İptal | `CancelStep` [1024](../../src/Seyir.Core/Flows/FlowMachine.cs#L1116) | İptal istenmemişse `Rejected` (Temporal: InvalidArgument). |
| Zaman aşımı | `TimeOutStep` [1424-1511](../../src/Seyir.Core/Flows/FlowMachine.cs#L1549) | Yalnızca StartToClose ve Heartbeat yeniden denenir. ScheduleToClose bütün denemeleri kapsar (alarmda `attempt = 0`). Başlamamış denemenin ScheduleToStart son tarihi ScheduleToClose'unkinden geç değilse sonuç ScheduleToStart yazılır (Temporal'ın sıralaması). Sonraki deneme ScheduleToClose'u aşacaksa sonuç ScheduleToClose olarak yazılır. `failure.Cause` yalnızca son denemenin hatası (iç içe büyümez). |

Retry kararı (`RetryStateFor`, [1550-1585](../../src/Seyir.Core/Flows/FlowMachine.cs#L1683)): iptal istenmişse
`CancelRequested`; politika yoksa `RetryPolicyNotSet` (ama `ScheduleStep` her activity'ye Temporal'ın varsayılan
politikasını yazar: 1 sn, ×2, en çok 100 × ilk aralık, sınırsız deneme — [3562-3575](../../src/Seyir.Core/Flows/FlowMachine.cs#L3740));
non-retryable hata ya da tip; `MaximumAttempts`; gecikme = `NextRetryDelay` ya da `initial × coef^(attempt-1)` (en
çok `MaximumInterval`); sonraki deneme ScheduleToClose'dan sonra başlayacaksa `Timeout`. Workflow retry'ı aynı
kuralları run zinciri üstünde uygular (`WorkflowRetryState`, [1725](../../src/Seyir.Core/Flows/FlowMachine.cs#L1860)).

Zaman aşımları, Temporal'daki gibi zamanlamada normalize edilir: StartToClose ve ScheduleToStart yoksa
ScheduleToClose'a eşitlenir ve onu aşamaz; Heartbeat StartToClose'u aşamaz
([3411-3425](../../src/Seyir.Core/Flows/FlowMachine.cs#L3592)).

### 4.7 Timer'lar

`StartTimer` → `AlarmInfo` + `Timer` alarmı (ateşleme zamanı = başlama + süre). Ateşleme `FireAlarm` →
`FireUserTimer` ([1354](../../src/Seyir.Core/Flows/FlowMachine.cs#L1464)): kayıt yoksa ya da aynı ID başka bir
`StartedEventId` ile yeniden kurulmuşsa `Stale`; değilse `TimerFired` dış olay olarak yazılır. İptal kuyruktaki
alarmı silmez; ateşlenince `StartedEventId` tutmadığı için yok sayılır. Alarm kuyruğunun okuma sınırı ve
`AlarmFloorTicks` kuralı (geçmişe yazılan alarm kaybolmasın, [FlowCodec.cs:215-230](../../src/Seyir.Core/Flows/FlowCodec.cs#L215))
için [04](04-cell-kuyruklar.md).

`FireAlarm` bütün alarm türlerinin tek giriş noktasıdır ([1239-1267](../../src/Seyir.Core/Flows/FlowMachine.cs#L1343)):
`Timer`, `TurnTimeout`, `StepTimeout`, `RunTimeout`, `TurnRetry`, `StepRetry`, `FirstTurn`, `ScheduleWake`, `BatchWake` ([16](16-batch.md)),
`DispatchRetry`, `NexusTimeout`, `NexusRetry` ([19](19-nexus.md)), `RelayRetry` (sonuncusu kapanmış run'da da çalışır; bir bağlantının ya da tamamlanma geri çağrısının teslimini yineler). `Retention` ve `JournalCleanup` alarmları
makineye gelmez; `QueueProcessors` doğrudan `DeleteRunAsync` / `PurgeJournalTreeStepAsync` çağırır
(`src/Seyir.Core/Queues/QueueProcessors.cs:878-837`).

### 4.8 Signal

`Signal` ([1053-1095](../../src/Seyir.Core/Flows/FlowMachine.cs#L1145)) sırası:
1. Aynı `requestId` daha önce kabul edildiyse **kapanış denetiminden önce** `Ok` (tekrar eden dış signal'ın hedef
   kapandıktan sonra "bulunamadı"ya dönmemesi için).
2. Turn'süz flow (standalone activity, schedule) → `Stale`; kapalı → `Closed`; payload > 2 MB → `Invalid`.
3. Kalıcı ret (`Invalid`): run başına 10 000 signal ya da history sınırına 4 olaylık pay kalmadı.
4. Geçici ret (`LimitExceeded` → istemciye `ResourceExhausted`): turn sürerken gelen kutusunda ≥ 1000 olay.
5. `SignalCount++`, istek kimliği `SignalRequestIds`'e (run boyunca tutulur), `WorkflowExecutionSignaled` dış olay.

`SignalFromStart` signal-with-start'ın çalışan run'a düşen kısmıdır: run **başlatma gecikmesindeyse** gecikme kalkar,
ilk turn hemen açılır (zincir geri çekilmeleri kalkmaz). Run bir workflow kuralıyla durduruluyorsa gecikme kalkmaz.

Durdurulan run'a gelen dış olay turn açmaz: `AddExternal`, `ScheduleTurn` yerine `DeferTurnWhileHeld`'i çağırır (hemen
ateşlenen, kural kalkana kadar ertelenen bir `FirstTurn` alarmı; [18](18-workflow-kurallari.md)). Duraklatılmış
(`PauseWorkflowExecution`) run'da olay yazılır ama turn hiç açılmaz; duraklatma kalkınca `UnpauseWorkflow` açar
([06 §10](06-flow-ozellikler.md)).

### 4.9 Cancel ve terminate

- **Cancel isteği** (`RequestCancel`, [1187](../../src/Seyir.Core/Flows/FlowMachine.cs#L1286)): ilk istek
  `WorkflowExecutionCancelRequested`'ı dış olay olarak yazar ve turn açar; sonrakiler olay yazmadan `Ok`. Run'ı
  workflow kodu `CancelWorkflowExecution` komutuyla kapatır. Run bir workflow kuralıyla durduruluyorduysa
  `ResumeTurnAfterCancel` ertelenen işleri iptal bilgisiyle yeniden kurar: iptal kuralı deler ([18](18-workflow-kurallari.md)).
- **Terminate** (`Terminate` → `TerminateRun`, [3776-3809](../../src/Seyir.Core/Flows/FlowMachine.cs#L3964)):
  başlamış turn varsa `WorkflowTaskFailed(ForceCloseCommand)`, gelen kutusu boşaltılır, `WorkflowExecutionTerminated`,
  `Close(Terminated)`. Aynı yol sunucu kaynaklı sonlandırmalarda da kullanılır: geçmiş sınırı (`EnforceHistoryLimit`),
  `Terminates=true` komut reddi, `TerminateForStart` (conflict policy), `RequestDeletion` ("Delete workflow execution").
- **Kapanış**: `Close` ([3839](../../src/Seyir.Core/Flows/FlowMachine.cs#L4027)) durumu ve `CloseTime`'ı yazar,
  turn'ü ve spekülatif turn'ü atar, gelen kutusunu temizler. **Bekleyen step ve timer kayıtları silinmez**; alarmları
  ateşlenince `Closed` alır. Ardından `TakeChanges` kapanış link'ini (ebeveyne bildirim, child'lara
  `ParentClosePolicy`, schedule izleyicisine bildirim) ve saklama alarmını ekler.

### 4.10 Continue-as-new, retry ve cron ardılları

Üçü de aynı mekanizmayı kullanır: makine `_successor`'a bir `FlowSuccessor` koyar, motor kapanışla aynı yazıda ardılı
`FlowMachine.Start` ile kurar ve `UpdateFlowRequest.NewRun` olarak yazar; current yeni run'a taşınır.

| Ardıl | Kaynak | Ayrıntı |
| --- | --- | --- |
| Continue-as-new | `ContinueAsNew` [3354](../../src/Seyir.Core/Flows/FlowMachine.cs#L3535) | Tip/kuyruk/süreler boşsa eski run'dan; search attribute'lar yalnızca komuttakiler; retry/cron boşsa zincirinkiler; `Attempt = 1`; zincirin ilk run'ı ve bitiş anı korunur. |
| Workflow retry | `SuccessorAfterFailure` [1714](../../src/Seyir.Core/Flows/FlowMachine.cs#L1849) (Fail komutu ve `TimeOutRun`) | `Attempt + 1`, gecikme retry politikasından; input/header/search attribute motor tarafından eski Started olayından kopyalanır (`CopyStartPayloads`). |
| Cron | `CronSuccessor` [1754](../../src/Seyir.Core/Flows/FlowMachine.cs#L1889) | Sonraki tetiklenişe kadar gecikme; zincir bitişini aşıyorsa ardıl yok. |

Sıkı döngü koruması: run'ın ömrü + istenen gecikme `MinRunInterval`'dan (1 sn) kısaysa ardılın ilk turn'ü aradaki
fark kadar bekletilir (`MinRunBackoff`, [1690](../../src/Seyir.Core/Flows/FlowMachine.cs#L1823)). Cron ifadesinin
ayrıştırılması `WorkflowCron`'dadır ([06](06-flow-ozellikler.md)).

### 4.11 Child workflow ve dış işler (yüzeysel)

Makine yalnızca **kayıt** tutar: `StartChild`, `SignalExternal`, `CancelExternal` bir `LinkInfo` ve bir `Relay`
task'ı ekler. Teslimi `FlowRelay` ve relay kuyruk işleyicisi yapar; sonuç `RecordLinkOutcome`
([1859](../../src/Seyir.Core/Flows/FlowMachine.cs#L1996)), `RecordChildStarted`
([2172](../../src/Seyir.Core/Flows/FlowMachine.cs#L2318)), `RecordChildClosed`
([2188](../../src/Seyir.Core/Flows/FlowMachine.cs#L2334)) ile dış olay olarak döner. Hedefe ulaşılamazsa `DeferLink`
`RelayRetry` alarmıyla 1 sn'den 1 dk'ya geri çekilir (`RelayBackoff`). Teslim kimliği `"{runId}:{initiatedEventId}"`
(`NewLink`) — her yeniden denemede aynı. Ayrıntı: [Flow özellikleri — FlowRelay](06-flow-ozellikler.md).

### 4.12 History okuma ve long-poll

```mermaid
sequenceDiagram
    participant SDK
    participant API as GetWorkflowExecutionHistory
    participant E as FlowEngine
    participant J as IJournalStore
    SDK->>API: (WaitNewEvent, NextPageToken=run+from+txn)
    loop en çok 20 sn (çağıranın süresinden 1 sn önce)
        API->>E: WatchChange(flow)  (önce izleyici)
        API->>E: ReadAsync(NextEventId, IsRunning)
        alt from < NextEventId veya run kapalı
            Note over API: döngüden çık
        else
            API->>API: watch.Closed bekle (en çok 1 sn, sonra yeniden oku)
        end
    end
    API->>E: ReadHistoryPageAsync(flow, from, anchorTxn, pageSize)
    E->>E: ReadAsync -> (JournalLocation, NextEventId)
    E->>J: JournalReader.ReadWholeNodesAsync (pencere 2 katına çıkarak)
    E-->>API: HistoryPage(Events, Next, NextTxn, Resume, ResumeTxn)
    API-->>SDK: olaylar + jeton (sona varıldıysa Resume jetonu)
```

- **İleri sayfa** (`ReadHistoryPageAsync`, [FlowEngine.cs:268-310](../../src/Seyir.Core/Flows/FlowEngine.cs#L297)):
  sayfa **bütün journal düğümlerinden** oluşur, en çok `maxEvents` olay; tek düğüm daha büyükse o düğüm bütün döner.
  İlk sayfa 1'den (çapa txn 0), sonrakiler jetondaki `(from, anchorTxn)` ile — zincir tam bilindiği için başarısız
  yazıların sahipsiz düğümleri karışmaz. Başlangıç düğüm başı değilse `HistoryPageStartException`. Üst sınır
  verilirse (workflow task'ın history'si: `WorkflowTaskStarted`'a kadar) sınırı aşan düğüm kırpılarak alınır
  (`keepStraddling`), çünkü spekülatif turn çevrilirken Scheduled, Started ve tetikleyen olay aynı düğüme yazılır.
- **Ters sayfa** (`ReadHistoryPageReverseAsync`, [300-335](../../src/Seyir.Core/Flows/FlowEngine.cs#L357)): zincirin
  başı bilinmez; sayfanın son düğümü bilinen txn'e (ilk sayfada `Info.LastJournalTxnId`) bağlanmıyorsa pencere
  genişletilir.
- **Workflow task history'si**: `FlowTaskStarter` baştan replay'de en çok 1000 olaylık ilk sayfayı ve devam jetonunu
  verir; sticky'de yalnızca `LastCompletedTurnStartedId`'den sonrasını (`ReadHistoryAsync`) okur
  (`src/Seyir.Core/Lanes/FlowTaskStarter.cs:139-170`).
- **Long-poll**: `WatchChange` ([FlowEngine.cs:399](../../src/Seyir.Core/Flows/FlowEngine.cs#L428)) her commit'te,
  `WatchClose` ([365](../../src/Seyir.Core/Flows/FlowEngine.cs#L422)) kapanış ya da silmede tamamlanan paylaşılan bir
  `TaskCompletionSource` döner. Kural: **önce izleyici, sonra durum** — arada commit edilen yazı kaçmaz. Bildirim
  yalnızca bu düğümde commit edilen yazılar içindir; cell devrinde bildirim gelmez, bu yüzden uç nokta en geç 5 sn'de
  bir durumu yeniden okur (`HistoryRecheck`) ve 20 sn'de (`HistoryLongPoll`) boş sayfa + aynı jetonla döner
  (`src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs:874-923`). `_changeWatchers` sayacı, izleyici yokken
  commit yolunda kilit alınmasını önler ([408-424](../../src/Seyir.Core/Flows/FlowEngine.cs#L465)).
- `HistoryEventFilterType.CloseEvent` (SDK'ların `GetResult`'u) yalnızca son düğümü okur
  (`Info.LastJournalNodeId`'den).

### 4.13 Query (motor tarafı)

`PlanQueryAsync` ([FlowEngine.cs:1415-1413](../../src/Seyir.Core/Flows/FlowEngine.cs#L1506)) query'nin nasıl
cevaplanacağına karar verir: kapalı run + `QueryRejectCondition` → `Rejected`; hiç turn tamamlanmamış kapalı run →
`NotReady`; ilk turn gecikmesi çağıranın süresinden uzunsa → `NotReady`; turn 3. denemede ya da sonrasında →
`NotReady`; en az bir turn tamamlanmışsa ve turn yoksa (ya da run kapalıysa ya da çağıran `direct` istediyse) →
`Direct` (worker'a history ile, sticky'de önce sticky kuyruğa history'siz); turn bekliyor ya da çalışıyorsa →
`Buffered` (`FlowQueryBuffer`, run başına en çok `MaxBufferedQueries` = 1; tampon doluysa `BufferFull`). Turn
başladığı anda tamponda olan query'ler o denemeye eklenir (`TurnCargo`, flow'un kilidi altında toplanır; sonradan gelen bir sonraki
turn'e kalır, bkz. [07](07-lanes-workers.md)), `CompleteTurnAsync`'te turn'ün `query_results`'ı ile cevaplanır
(reddedilen turn'ünkiler de); turn cevapsız biter ve yeni turn kalmazsa `Unblocked` (çağıran doğrudan gönderir);
yazı sonucu belirsizse ya da motor bırakılırsa `Cleared` (istemci yeniden dener). Uç nokta tarafı: [11](11-api.md).

---

## 5. Durum, invariant'lar ve eşzamanlılık

### 5.1 Eşzamanlılık modeli

- **Cell başına bir `FlowEngine`** (`src/Seyir.Features/Node/CellHost.cs:168`). Bir flow her zaman tek bir cell'e
  düşer; cell'in tek sahibi vardır (epoch ile fence'lenir).
- **Flow başına seri işlem.** `Entry.Lock` (`SemaphoreSlim(1,1)`) — yazan (`UpdateAsync`, `DeleteRunAsync`) ve okuyan
  (`ReadAsync`) bütün işlemler aynı kilidi alır; aynı flow'a iki işlem asla aynı anda dokunmaz. Farklı flow'lar tam
  paralel çalışır. Sözlük (`_entries`) ayrı bir `Lock` ile korunur; `Users` sayacı girişin yaşam süresini belirler
  ([FlowEngine.cs:2103-2088](../../src/Seyir.Core/Flows/FlowEngine.cs#L2202)).
- **Optimistic concurrency, iki katman:**
  1. **Epoch** (cell sahipliği): her flow/journal/kuyruk yazısı biletin epoch'unu koşul taşır; tutmazsa
     `LeaseLost`. Kendi kira yenilememiz fence'lediyse (`IsFencedByOwnRenewal`) yeniden denenir; değilse
     `MarkLostAsync` → `CellLost` (istek sahibine yönlendirilir).
  2. **`StateVersion`** (kayıt sürümü): `FlowMutation.ExpectedStateVersion` tutmazsa `ConditionFailed` → önbellek
     atılır, durum yeniden yüklenir, işlem tekrar uygulanır (en çok `MaxConditionRetries + 1 = 4` kez; sonra
     `Conflict`). Tek yazar olduğumuz için normalde olmaz; bayat önbellek (ör. devir) durumunda devreye girer.
- **Makine tek yazarlıdır.** `FlowCodec.EncodeStep`'in yerinde değişikliği ve `FlowExecutionInfo`'nun alt mesajları
  kopyalamadan paylaşması bu varsayıma dayanır: makine bu mesajları yerinde değiştirmez, yeni nesne atar
  ([FlowExecutionInfo.cs:8-12](../../src/Seyir.Core/Flows/FlowExecutionInfo.cs#L8)).
- **Gözlemci ve `committed` geri çağrısı** flow kilidi altında, sıcak yolda çalışır: hızlı ve atmayan olmalı
  ([FlowObserver.cs:5-9](../../src/Seyir.Core/Ports/FlowObserver.cs#L5)); gözlemcinin istisnası yutulur.

### 5.2 Önbellek

- Sınır `MaxCachedFlows` (cell başına 2000; 16 cell'li tek düğümde 32 000 flow). Aşılınca sınırın onda biri kadar yer açılır: önce **kapanmış**, sonra en uzun süredir
  kullanılmayan (`LastUsed`, monoton `_useClock`) girişler; kullanımda olan ya da spekülatif turn'ü olan girişler
  atılmaz ([FlowEngine.cs:2149](../../src/Seyir.Core/Flows/FlowEngine.cs#L2244)). (Sözlük sırasıyla atmak sıcak
  flow'ları atıyordu; yorumda açıklanmış.) Aday dizisi `ArrayPool`'dan kiralanır ve aynı
  kilit altında temizlenip iade edilir; binlerce kayıtlık dizi yoksa her atmada LOH'a düşerdi.
- **Bayt sınırı** `MaxCachedBytes` (cell başına 16 MB; `Seyir:Engine:MaxCachedMegabytes`, 1 – 16 384): sayı sınırı flow'un
  büyüklüğünü bilmez; bekleyen activity girdisi, heartbeat ayrıntısı ya da gelen kutusundaki signal'ı büyük flow'lar (payload
  2 MB'a kadar) 2000'e varmadan gigabaytlar tutabilirdi. Sıradan flow'larda (≈ 4 KB) önce sayı sınırı dolar, bu sınır devreye girmez.
  Aşılınca aynı sırayla (önce kapanmış, sonra en eski) sınırın onda dokuzuna inilene kadar atılır.
  (Temporal'ın karşılığı düğüm genelidir ve varsayılan kapalıdır: `history.cacheSizeBasedLimit`, `history.hostLevelCacheMaxSizeBytes`.)
  - Boyut bir tahmindir ([`EstimateRetainedBytes`](../../src/Seyir.Core/Flows/FlowMachine.Size.cs#L21)): 2 KB taban, `FlowInfo`
    protobuf boyutunun iki katı, parça (step, timer, bağlantı, gelen kutusu olayı ...) başına protobuf boyutu + 512 bayt. Gerçek
    heap'e göre 100 bayt – 200 KB'lık signal'larla %0 – 15 aşağıda ölçüldü (2026-12-17).
  - Flow'un kilidi altında ölçülür (`Entry.Measure`: yükleme ve yeni run; `Entry.Resize`: her commit). Çok parçalı flow'da tam
    ölçüm parça sayısının 64'te biri kadar yazıda bir yapılır; arada yazılan parçalar eklenir, silinenler düşülmez (tahmin
    yukarı sapar). Toplama (`_cachedBytes`) flow'u son bırakan ekler.
  - Kullanımdaki girişler ve **en son kullanılan çalışan flow** bayt için atılmaz: tek başına sınırdan büyük bir flow ardışık
    işlemlerde her seferinde yeniden yüklenmesin. Cell'in belleği bu kadar sınırın üstüne çıkabilir. Başka bir flow
    kullanılınca o da atılır.
- **Kapanmış run listesi** ([ClosedRunSet](../../src/Seyir.Core/Flows/ClosedRunSet.cs)): atılan bir giriş kapanmış
  run'sa RunId'si, cell başına en son `ClosedRunMemory` (16 384, kayıt başına ≈ 40 bayt) run'lık halkaya eklenir.
  `FireAlarmAsync`, önbellekte olmayan ama bu listede bulunan run'ın alarmına (`RelayRetry` dışında) makineyi
  yüklemeden `Closed` der: kapanmış run aynı RunId ile yeniden açılmaz, makine de kapanmış run'da `RelayRetry` dışındaki
  her alarma `Closed` derdi. Zaman aşımı alarmları çoğunlukla run kapandıktan sonra tetiklendiği için bu, bayat alarmın
  veritabanından yüklenmesini önler. Liste yalnızca hızlandırmadır, düğüm ya da sahip değişince boş başlar.
- Sınır `Seyir:Engine:MaxCachedFlows` ile ayarlanır (cell başına; 10 – 100 000; düğümdeki toplam = değer × tuttuğu cell sayısı).
  **Bellek:** önbellekteki bir flow (`Entry` + `FlowMachine` + `FlowInfo` ve koleksiyonları) yaklaşık 4 KB tutar (activity
  senaryosu, 2026-12-09 gcdump ölçümü; geçici koleksiyonlar havuza taşınmadan önce ≈ 5 KB; geçmişi uzun ya da payload'ı büyük run'larda daha çok). Önbellek sunucu belleğinin
  baskın kalemidir: eski varsayılan 10 000 ile 144 000 workflow'luk yükten sonra düğüm 152 000 bitmiş flow tutuyordu (canlı
  heap 812 MB, RSS 1,2 GB); 2000 ile aynı yükte canlı heap 206 MB, RSS ≈ 570 MB, verim ve gecikme değişmedi. Bitmiş run'lar
  önce atıldığı için sınır pratikte "çalışan run'lar + yakın zamanda bitenler" kadardır. Temporal'ın karşılığı shard başına
  512 (`history.cacheMaxSize`). Her işlemin ilk denemesinde isabet ya da ıska, atmada atılan sayısı `FlowEngineOptions.Counters`'a (`NodeCounters`, düğümün bütün motorları paylaşır) yazılır (bayt sınırı için atılanlar ayrıca `CacheByteEvictions`); küme analizi ıska oranı yüksekken atma da varsa `node.flow_cache_churn` bulgusu verir ([API](11-api.md)).
- **Ana invariant:** *bellekteki durum asla kayıttan ileride kalmaz.* Bir işlem çağrıldıktan sonraki her hata,
  iptal ya da belirsiz sonuçta `entry.Forget()` çağrılır; sonraki istek kayıttan yükler
  ([FlowEngine.cs:174-175](../../src/Seyir.Core/Flows/FlowEngine.cs#L195), [920-925](../../src/Seyir.Core/Flows/FlowEngine.cs#L1084)).
  Test: `Canceled_operation_does_not_leave_a_phantom_state_in_the_cache`.
- `Forget` makinede spekülatif turn varsa (ya da işlem başında vardıysa — `SpeculativeAtRisk`) `SpeculativeLost`'u
  çağırır: bekleyen query ve update'ler temizlenir, gözlemciye bildirilir.
- Bırakılmış cell'in önbelleği bayattır: `ReadAsync` önce ve sonra `ThrowIfLost` yapar
  ([1459-1493](../../src/Seyir.Core/Flows/FlowEngine.cs#L1643)).

### 5.3 Store'a ne zaman yazılır

Her başarılı, değişiklik üreten işlem **tam olarak bir** yazıdır:

1. `CellContext.BeginWriteAsync(n, earliestAlarm)` — journal txn'leri ve task ID'leri için ardışık ID bloğu (bilet);
   yazının en erken alarmı okuyucunun sınırını tutar.
2. Journal düğümleri hazırlanır (`AddJournalAppends`, G/Ç yok), sırayla, her biri öncekine bağlı;
   `Info.LastJournalNodeId/TxnId` snapshot/mutation'dan önce ilerletilir ([FlowEngine.cs:1703-1675](../../src/Seyir.Core/Flows/FlowEngine.cs#L1791)).
3. Flow transaction'ı (`IFlowStore.CreateAsync` / `UpdateAsync`): journal düğümleri (`Journal`) + run satırı + parçalar +
   gelen kutusu + kuyruk task'ları (+ ardıl run) tek transaction'da, yani yazı başına tek commit.
4. `CompleteWriteAsync(ticket, outcomeKnown)` her durumda (`finally`), ardından `NoteQueued` ve `AfterWrite`
   (kuyruk işleyicilerini uyandırır).

Flow yazısı (journal dahil) `WriteTimeout` (30 sn) ile sınırlıdır ve **çağıranın iptaline bağlı değildir**: gönderilmiş
bir yazıyı iptal etmek sonucu belirsiz bırakır ve kira yenilemesi gerektirirdi
([FlowEngine.cs:41-38](../../src/Seyir.Core/Flows/FlowEngine.cs#L53)).

Yazı **gerektirmeyen** işlemler (spekülatif turn açma/başlatma/atma, `ResetSticky`, update kabulü, query planı)
yalnızca bellekte kalır; bunlar için de `ThrowIfLost` uygulanır.

### 5.4 Hata durumunda ne olur

| Durum | Davranış |
| --- | --- |
| Store `ConditionFailed` | `Forget`, yeniden yükle, işlemi tekrar uygula (≤ 4 deneme), sonra `Conflict`. |
| `LeaseLost`, kendi yenilememiz | Aynı karar yeni epoch'ta tekrar. |
| `LeaseLost`, gerçek kayıp | `MarkLostAsync` → `CellLost`; çağıran yeni sahibe yönlenir. |
| Store istisnası / zaman aşımı / iptal (sonuç belirsiz) | `outcomeKnown = false` → `CompleteWriteAsync` belirsiz yazıyı kira yenilemesiyle fence'ler (geciken yazı eski epoch'la reddedilir); motor `Forget` + query/update `Clear` + istisnayı fırlatır. Sözleşme dışı istisna da belirsiz sayılır ("kural 1"). |
| `StateTooLargeException` | `LimitExceeded`; sonuç kesin (yazılmadı). |
| `JournalConflictException` (aynı düğüm/txn farklı içerikle var; mantık hatası) | Adapter bütün yazıyı geri almıştır: sonuç kesin (`outcomeKnown = true`), istisna yayılır, önbellek atılır. |
| Tek olay > 8 MB (`SplitEvents` null) | `LimitExceeded`; makine atılır. Payload sınırı (2 MB) bunu önlemek için var. |
| Realm kapatıldı (biletten sonra denetlenir) | `NotFound`; önbellek atılır. |
| Commit edildi ama gözlemci attı | Yutulur; yazı başarılıdır. |

Sonucu belirsiz yazının gözlemleri **bildirilmez** (eksik sayılır, iki kez sayılmaz).

### 5.5 Diğer invariant'lar

- Bir run'ın olay ID'leri boşluksuz ve artandır; `JournalReader` bunu doğrular, beklenmeyen ID'de
  `InvalidOperationException` ([JournalReader.cs:188-205](../../src/Seyir.Core/Flows/JournalReader.cs#L189)).
- Journal okumaları `NextEventId`'de biter: commit edilmemiş (sahipsiz) bir sonraki düğüm okunmaz.
- Turn-kapatan olay her zaman düğüm başıdır (reset çatal noktası).
- Spekülatif turn hiçbir zaman kalıcı yazılmaz (`FlowCodec.ThrowIfSpeculative`); `Append`/`TakeChanges` önce
  `Materialize` eder.
- `FlowChanges`'te aynı parça hem upsert hem delete kümesinde olmaz (makine kümeleri ayrık tutar).
- Kapanmış run'da yalnızca kapanış işleri (`Close` link'i, `RelayRetry`) ve silme ilerler.

---

## 6. Kalıcılık ve diğer alanlarla sınırlar

**Kullandığı portlar:** `IFlowStore`, `IJournalStore` (adapter'lar ve sözleşme testleri: [Persistence](10-persistence.md)),
`CellContext` (bilet, epoch, sahiplik, realm kapanışı; [Cell'ler](04-cell-kuyruklar.md)), `IFlowObserver`
(composition root metriğe bağlar; [Host ve gözlem](12-host-gozlem-ui.md)).

**Kim çağırır:**

| Çağıran | Ne için |
| --- | --- |
| `Seyir.Features/WorkflowApi/WorkflowServiceEndpoint*.cs` | Start, signal, cancel, terminate, `CompleteTurnAsync`, `FailTurnByRunner`, step tamamlama/hata/heartbeat/iptal (jetonla ve ID ile), history okuma ve long-poll, query, update, silme ([API](11-api.md)). |
| `Seyir.Core/Lanes/FlowTaskStarter.cs` | Poll eşleşince `RecordTurnStarted` / `RecordStepStarted` + workflow task history'si ([Lane'ler](07-lanes-workers.md)). |
| `Seyir.Core/Queues/QueueProcessors.cs` | Alarm (`FireAlarm`, `DeleteRunAsync`, `PostponeDeletion`, journal temizliği), relay sonuçları (`RecordLinkOutcome`, `RecordChildStarted/Closed`, `DeferLink`), dispatch ertelemesi (`DeferDispatchAsync`). |
| `Seyir.Core/Flows/FlowRelay.cs` | Hedef flow'a signal/cancel/terminate/child başlatma ve kapanış bildirimi ([06](06-flow-ozellikler.md)). |
| `Seyir.Features/Node/CellHost.cs` | Motoru kurar, `DirectDispatch` (spekülatif turn'ü kalıcı kayıtsız lane'e) ve `AfterWrite` bağlar; cell bırakılınca `ReleaseQueries` / `ReleaseUpdates`. |
| `NamespacePurger` | `CloseRealmAsync`, `PurgeRealmStepAsync` ([Node/küme](03-node-kume.md)). |

**Bakım işleri motor içinde:**
- `DeleteRunAsync` ([1637-1760](../../src/Seyir.Core/Flows/FlowEngine.cs#L1828)): çalışan run silinmez (`Running`),
  kapanış link'i ya da türü tanınmayan (daha yeni bir düğümün) bekleyen link varsa `Busy`, saklama süresi (payıyla, alarmınki gibi) yeniden hesaplanır (`NotDue`); silme ile aynı transaction'da
  görünürlük silme task'ı (`Catalog{Deleted}`) ve hemen ateşlenen `JournalCleanup` alarmı yazılır. Journal ağacı
  ayrıca, alarm başına sınırlı transaction'larla silinir; reset run'ları ağacı paylaşırsa silinmez.
- `EnqueueAlarmAsync(record, ct, delay)`: run'a bağlı olmayan bir alarmı şimdiye ya da `delay` sonraya, flow yazısı
  olmadan (`IFlowStore.EnqueueAsync`, epoch fence'li) yazar. Kullananlar: journal temizliğinin devam alarmı ve bu
  sürümün tanımadığı kayıtların ertelenmesi (kayıt bilinmeyen alanlarıyla yeniden kodlanır; bkz. [04](04-cell-kuyruklar.md)).
- `DeferDispatchAsync(record)`: tanınmayan iş türünü makineye vermeden `DispatchRetry` alarmıyla erteler (makine onu
  "beklenmiyor" sayıp düşürürdü); tanınan türde `FlowMachine.DeferDispatch`.
- `ScavengeJournalAsync` ([1860](../../src/Seyir.Core/Flows/FlowEngine.cs#L2051)): hiçbir run'ın kullanmadığı ve
  önceki epoch'larda yazılmış (artık commit edilemeyecek) ağaçları siler (Temporal: history scavenger).
- `CloseRealmAsync` / `PurgeRealmStepAsync` ([1896-1966](../../src/Seyir.Core/Flows/FlowEngine.cs#L2087)).

**Partial dosyalar ve kardeş sınıflar (bu sayfanın dışında):** `FlowMachine.Updates/Speculative/Sticky/Reset/Rebuild/
Standalone/StepOperations/DispatchRetry/Schedule.cs`, `FlowUpdates`, `FlowRelay`, `WorkflowCron`,
`FlowEngine.Reset.cs`, `CatalogEntries` → [Flow özellikleri](06-flow-ozellikler.md) ve [Schedule](09-schedule.md).

---

## 7. Yapılandırma ve sınırlar

### 7.1 `FlowEngineOptions` ([FlowEngine.cs:10-47](../../src/Seyir.Core/Flows/FlowEngine.cs#L11))

| Ayar | Varsayılan | Anlamı |
| --- | --- | --- |
| `MaxCachedFlows` | 2 000 | Önbellekteki en çok run (cell başına; `Seyir:Engine:MaxCachedFlows`; flow başına ≈ 4 KB, bkz. 5.2). |
| `MaxCachedBytes` | 16 MB | Önbellekteki run'ların tahmini belleği (cell başına; `Seyir:Engine:MaxCachedMegabytes`; bkz. 5.2). |
| `ClosedRunMemory` | 16 384 | Önbellekten atılan kapanmış run'lardan hatırlanan en çok RunId (cell başına; 0: kapalı; bkz. 5.2). |
| `MaxEventBatchBytes` | 8 MB | Tek journal düğümünün en büyük boyutu (girdi + header ≈ iki payload sığmalı). |
| `MachineLimits` | `FlowMachineLimits.Default` | Makine sınırları (tek kaynak). |
| `MaxConditionRetries` | 3 | Koşul hatasında yeniden yükleme sayısı. |
| `WriteTimeout` | 30 sn | Bilet sonrası journal + flow yazılarının süresi. |
| `MaxBufferedQueries` | 1 | Run başına turn'ü bekleyen query (Temporal: `history.MaxBufferedQueryCount`). |
| `Time` | `TimeProvider.System` | Saat (testlerde `FakeTimeProvider`). |
| `Observer` | `NullFlowObserver` | Metrik gözlemcisi. |

### 7.2 `FlowMachineLimits` ([FlowMachine.cs:271-372](../../src/Seyir.Core/Flows/FlowMachine.cs#L275))

| Sınır | Varsayılan | Aşılınca |
| --- | --- | --- |
| `MaxPendingSteps` / `MaxPendingTimers` | 2 000 / 2 000 | Turn reddi (`PendingActivitiesLimitExceeded` / `BadStartTimerAttributes`). |
| `MaxPendingExternalSignals` / `MaxPendingExternalCancels` / `MaxPendingChildren` / `MaxPendingNexusOperations` | 2 000 her biri | Turn reddi (ilgili `Pending*LimitExceeded`). |
| `MaxCallbacks` | 32 | Başlatma `InvalidArgument`, çalışan run'a ekleme `Invalid`. |
| `MaxIdBytes` | 1 000 | Komuttaki ID/namespace/kuyruk adı. |
| `AllowCrossRealmCommands` | `false` | Başka realm'i hedefleyen komut reddedilir. |
| `MaxBufferedSignals` | 1 000 | Turn sürerken gelen kutusu doluysa signal `LimitExceeded` (geçici). İç olaylar reddedilmez. |
| `MaxDuration` | 100 yıl | Daha uzun süreler reddedilir/kırpılır. |
| `MaxHistoryEvents` / `MaxHistoryBytes` | 51 200 / 50 MB | Run sonlandırılır (`EnforceHistoryLimit`). |
| `SuggestContinueAsNewEvents` / `Bytes` | 4 096 / 4 MB | `WorkflowTaskStarted.SuggestContinueAsNew`. |
| `MaxPayloadBytes` | 2 MB | Başlatma/signal: `Invalid`; komut: run sonlanır; activity sonucu: yeniden denenmeyen sunucu hatası. |
| `MaxSignalsPerRun` | 10 000 | Signal `Invalid` (kalıcı). |
| `Retention` | `null` | Realm saklama süresi fonksiyonu; null dönerse 1 saat sonra yeniden denetlenir (`UnknownRetentionRecheck`). Kendisi null ise alarm kurulmaz. |
| `MinRunInterval` | 1 sn | Zincirde art arda iki run'ın ilk turn'leri arası en kısa süre. |
| `MaxUpdatesPerRun` / `MaxInFlightUpdates` / `MaxInFlightUpdateBytes` | 2 000 / 10 / 20 MB | Update kabul reddi ([06](06-flow-ozellikler.md)). |
| `MaxIdentityBytes` / `MaxReasonBytes` | 1 000 / 32 KB | Cancel/terminate istekleri `Invalid`. |
| `MaxTurnHeartbeat` | 30 dk | Komutsuz turn uzatma sınırı → `WorkflowTaskTimedOut`. |
| `Rules` | `null` | Düğümün workflow kuralları (`WorkflowRuleBook`). Varsa durdurulan run'da turn açılmaz, eager işler kapanır, update/query reddedilir ([18](18-workflow-kurallari.md)). |

Sabitler: `TurnBackoffFromAttempt = 3`, en çok turn geri çekilmesi 10 dk, varsayılan turn süresi 10 sn,
`ReservedTaskQueuePrefix = "/_sys/"`, `SignalHistoryHeadroom = 4`, relay geri çekilmesi 1 sn → 1 dk.

---

## 8. Testler

| Test dosyası | Kapsadığı |
| --- | --- |
| `tests/Seyir.Core.Tests/FlowMachineTests.cs` | Başlatma, turn idempotentliği, komut sırası ve doğrulama, gelen kutusu, step olay bağları, kapanış kuralları, `FeatureDisabled`, geçmiş/payload sınırları, timer, turn zaman aşımı ve geri çekilmesi, codec gidiş-dönüşü, task anahtarları, düğüm bölme, alarm tabanı. |
| `FlowMachineRetryTests.cs`, `FlowMachineHeartbeatTests.cs` | Activity retry, dört zaman aşımı türü, heartbeat. |
| `FlowMachineCancelTests.cs`, `FlowMachineContinueAsNewTests.cs`, `FlowMachineWorkflowRetryTests.cs`, `FlowMachineExternalTests.cs`, `FlowMachineChildTests.cs` | Cancel/terminate, continue-as-new, workflow retry/cron, dış signal/iptal, child. |
| `FlowMachineStickyTests.cs`, `FlowMachineSpeculativeTests.cs`, `FlowMachineUpdateTests.cs`, `FlowMachineStepOperationTests.cs`, `FlowMachineRebuildTests.cs`, `FlowMachineStandaloneTests.cs`, `FlowMachineScheduleTests.cs` | Partial'lar ([06](06-flow-ozellikler.md)). |
| `JournalChainTests.cs`, `JournalReaderTests.cs` | Zincir seçimi, sayfalama, atalı dallar. |
| `tests/Seyir.Engine.Tests/FlowEngineTests.cs` | Gerçek SQLite ile motor: başlatma yazısı, idempotentlik, reuse/conflict politikaları, continue-as-new tek yazı, sahipsiz düğümlerin elenmesi, sınırlı sayfa, scavenger, bayat sahip → `CellLost`, önbellekten atma sırası, close watch, realm kapatma/temizleme, saklama ve silme, soğuk motorun kaldığı yerden devamı, iptal edilen işlemin önbellekte iz bırakmaması, büyük flush'ın bölünmesi, kuyruk işleyicileri. |
| `FlowQueryTests.cs`, `FlowInlineTurnTests.cs`, `FlowObserverTests.cs`, `FlowDescriptionTests.cs` | Query planı ve tampon, inline turn, yalnızca commit edilen işlemlerin gözlemlenmesi, Describe. |

Çalıştırma (repo kökünden; `global.json` Microsoft.Testing.Platform runner'ını seçer, testler xUnit v3):

```bash
dotnet test --solution Seyir.slnx                                  # hepsi (README)
dotnet test --project tests/Seyir.Core.Tests/Seyir.Core.Tests.csproj
dotnet test --project tests/Seyir.Engine.Tests/Seyir.Engine.Tests.csproj
```

Tek sınıf filtresi için xUnit v3'ün MTP seçenekleri (`--filter-class Seyir.Core.Tests.FlowMachineTests` gibi)
kullanılabilir; bu ortamda `dotnet` olmadığından komutlar çalıştırılarak doğrulanmadı.

---

## 9. Değişiklik yaparken dikkat

- Saklama payı (`RetentionJitterOf`) alarmı kuran ve silmeyi denetleyen iki yerde aynı hesaplanmalı; ikisi ayrışırsa silme
  ya erken yapılır ya da alarm her ateşlendiğinde yeniden ertelenir.
- **Geçici değişiklikler `Pending` ile yazılır.** `PendingView` yalnızca okumak içindir (nesne yoksa paylaşılan boş örnek
  döner); yeni bir geçici koleksiyon `PendingChanges`'e eklenir ve `HasChanges`, `IsEmpty`, `TooLarge`'a da girer
  (bkz. 3.2 sonu). Makinede her flow'un taşıdığı yeni bir alan, önbellekteki bütün flow'larla çarpılır.
- **Olay biçimi kutsaldır.** SDK'lar replay'de olay sırasını, ID'leri ve alanları birebir bekler; `eng/features`
  koşusu üretilen history'yi Temporal'ın referans geçmişleriyle karşılaştırır. Yeni bir olay/alan eklerken
  Temporal'ın aynı durumda ne yazdığını kontrol edin (koddaki "Temporal: …" yorumları kaynak gösterir).
- **Komut olaylarının kimlikleri ardışıktır.** Worker (Go SDK) bir komutun olay kimliğini önceden hesaplar:
  `WorkflowTaskCompleted`'ın ardından her komuta bir olay (update reddi olay yazmaz), ve aynı turn'deki iptal komutu bu
  tahmini kimliği gösterir (`ScheduledEarlierInTurn` aynı kuralı kullanır). Komutun yan sonucu olan olaylar
  (ör. başlamamış step'in `ActivityTaskCanceled`'ı) komutların arasına `Append` edilmez, `Pending.NewInbox`'a konur;
  Temporal da onları arabelleğe alıp sona yazar. Yeni bir komut ya da komut başına ikinci bir olay eklerken bu kural korunmalı.
- **`UpdateAsync` lambdaları saf olmalı.** Koşul hatasında yeniden çağrılırlar; dış durumu değiştiren bir lambda
  (sayaç, liste) iki kez etki eder. Commit sonrası iş gerekiyorsa `committed` geri çağrısını kullanın
  (`CompleteTurnAsync` örneği, [FlowEngine.cs:1207-1200](../../src/Seyir.Core/Flows/FlowEngine.cs#L1286)).
- **Makine I/O yapamaz.** Journal'dan bir şey gerekiyorsa motor okur ve makineye verir (`CompleteSuccessorAsync`
  kalıbı). Not: `ValidateStartChild` ve `ValidateContinueAsNew` cron doğrulamasında `DateTimeOffset.UtcNow`,
  `AddCloseLink` bir yedek yolda `DateTimeOffset.UtcNow` kullanıyor — "saat dışarıdan verilir" ilkesinden küçük
  sapmalar ([2042](../../src/Seyir.Core/Flows/FlowMachine.cs#L2184), [3330](../../src/Seyir.Core/Flows/FlowMachine.cs#L3511),
  [2308](../../src/Seyir.Core/Flows/FlowMachine.cs#L2454)).
- **Yeni kalıcı alan eklemek:** `FlowInfo`'ya (proto) eklenen alan otomatik yazılır (`Encode(info)` her yazıda bütün
  `FlowInfo`'yu yazar). Ayrı parça gerekiyorsa `FlowPartKind` (değerler şemada saklanır, değiştirilmez), `FlowParts`,
  `FlowSnapshot`/`FlowMutation`, `FlowCodec.ToSnapshot/ToMutation/Load`, makinedeki upsert/delete kümeleri ve
  `FlowChanges.IsEmpty`/`HasPendingChanges` birlikte güncellenmeli. Alpha'da sürümler arası uyum aranmıyor, ama
  `BlobFormat` sürümü artarsa `FlowCodec.Decode` güncellenmeli.
- **Yeni komut desteklemek:** `ValidateCommand`'a doğrulama (+ gerekirse toplu sınır), `ApplyCommandCore`'a uygulama,
  olay türünü `IsCommandEvent`'e (user metadata için), gerekiyorsa `IsCloseCommand`'a ekleyin; varsayılan
  `FeatureDisabled` dalı bunu otomatik kapsar. README'deki "Desteklenen workflow komutları" listesi de güncellenmeli.
- **Yeni alarm türü:** `AlarmRecord` oneof'u (proto), `FireAlarm` switch'i, bayatlık denetimi (deneme / olay ID /
  `FireTime` karşılaştırması) — alarmlar iptal edilince kuyruktan silinmez, ateşlenince kendini bayat bulmalıdır.
  Kuyruk işleyicisi `Stale/Closed/NotFound/Invalid`'i "işlendi" sayar, `Conflict`/`LimitExceeded`'de aralığı yeniden
  işler (`QueueProcessors.cs:895-831`). Tanınmayan tür (`WorkCase == None`) makineye gelmez, ertelenir ([04](04-cell-kuyruklar.md)).
- **Gelen kutusu kuralları:** turn çalışırken journal'a olay yazan yeni bir yol açmayın; `AddExternal` kullanın.
  Turn'ün kendi komutuyla kapanışta gelen kutusu boştur (dolu kutu kapanış komutunu `UnhandledCommand` ile geri çevirir). Run'ı
  sunucu kapatırsa (sonlandırma, run ve zincir süresinin dolması) `EndTurnForClose` başlamış turn'ü `WorkflowTaskFailed` ile bitirir
  ve bekleyen olayları kapanış olayından önce yazar (Temporal ile aynı): reset onları geçmişte bulur.
- **`Materialize` sırası:** spekülatif turn'ün ayrılmış ID'leri, arada başka olay yazılmamasına dayanır. Turn
  başlamadan/bitmeden olay üreten yeni kod `Append` üzerinden gitmeli (o `Materialize` eder).
- **Belgelendirme kusurları:** `FlowEngineOptions.MaxEventBatchBytes` üstünde iki `<summary>` var
  ([FlowEngine.cs:27-25](../../src/Seyir.Core/Flows/FlowEngine.cs#L39)); `TakeChanges`'in özeti
  `TakeObservations`'ın üstüne kaymış ([FlowMachine.cs:1340-1349](../../src/Seyir.Core/Flows/FlowMachine.cs#L1376));
  `RetryStepLater` üstünde başka metodun özeti kalmış ([1616-1617](../../src/Seyir.Core/Flows/FlowMachine.cs#L1749)).
  Davranışa etkisi yok.
- **Journal `Broken` durumu** artık hiç üretilmiyor; enum değeri geriye uyum için duruyor
  ([JournalStore.cs:49-50, 63-64](../../src/Seyir.Core/Ports/JournalStore.cs#L66)).

---

## 10. Bilinen eksikler (bu alana ait)

- Turn tamamlamadaki `BinaryChecksum`, `WorkerVersionStamp`, `DeploymentOptions`, `VersioningBehavior` yok sayılır;
  worker deployment/versioning yok (README "Eksik özellikler").
- Başarısız workflow task'ları her denemede history'ye yazılıyor (Temporal'ın "transient workflow task"
  optimizasyonu kodda görülmedi); geri çekilme 3. denemeden itibaren sınırlıyor.
- Bekleyen query'ler ve kabul edilmemiş update'ler bellekte: cell başka düğüme geçerse `Cleared` / `Unavailable`
  ile biter, istemci yeniden dener (README "Query", "Update").
- `EventVersion` / `LastWriteVersion` çok kümeli replikasyon için ayrılmış, kullanılmıyor.
- Signal tekilleştirme kimlikleri run boyunca tutulur (Temporal teslimden sonra siler) — run başına en çok 10 000
  signal olduğu için sınırlı (README "Dış signal ve dış iptal").
- Silinen run'ın bekleyen alarmları (uzun timer) kuyrukta zamanları gelince atılır; saklama/journal temizliği
  zamanlayıcılarla aynı cell kuyruğunda işlenir (README "Saklama süresi ve silme").
