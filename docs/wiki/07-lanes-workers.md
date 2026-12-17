# 07 — Lane'ler (task queue / matching) ve worker kaydı

> **Önce bilinmesi gerekenler (Temporal kavramları, worker gözünden)**
>
> - **Task queue:** Worker'ın iş beklediği adlandırılmış kuyruk (ör. `orders`). SDK'da worker'ı başlatırken verdiğiniz
>   ad budur. Temporal'da her task queue'nun iki türü vardır: *workflow task* kuyruğu (workflow kodunu ilerletmek için
>   "karar ver" işleri) ve *activity task* kuyruğu (activity fonksiyonunu çalıştırma işleri). Aynı adı taşısalar da
>   ayrı kuyruklardır. Temporal sunucusunda bunları **matching** servisi yönetir.
> - **Workflow task / activity task:** Sunucunun worker'a verdiği iş birimi. Workflow task "geçmişe şu olaylar eklendi,
>   workflow kodunu replay edip yeni komutları ver" demektir; activity task "şu activity'yi şu girdiyle çalıştır"
>   demektir. Seyir'de bunların karşılığı **Turn** (workflow task) ve **Step**'tir (activity task).
> - **Poll / long poll:** Worker iş almak için sunucuya `PollWorkflowTaskQueue` ya da `PollActivityTaskQueue` çağrısı
>   yapar. İş yoksa sunucu yanıtı hemen dönmez, iş gelene ya da süre (Temporal'da ~60 sn) dolana kadar bekletir
>   (*long poll*). Süre dolarsa boş yanıt döner, SDK hemen yeniden poll eder. Worker tarafında bu, SDK'nın arka planda
>   sürekli açık tuttuğu birkaç poll çağrısıdır.
> - **Sync match ve backlog:** İş geldiğinde bekleyen bir poller varsa iş veritabanına hiç yazılmadan doğrudan ona
>   verilir (*sync match*). Bekleyen poller yoksa iş kalıcı olarak kuyruğa yazılır (*backlog*) ve sonraki poll'lara
>   sırayla verilir.
> - **Task queue partition:** Yoğun bir task queue Temporal'da birkaç bölüme ayrılır; her bölüm ayrı bir sunucu
>   düğümünde olabilir. SDK bunu görmez.
> - **Sticky queue:** Workflow task'ı tamamlayan worker, workflow'un durumunu belleğinde (önbellekte) tutar ve kendine
>   özel bir kuyruk adı bildirir. Sonraki workflow task önce o kuyruğa gider ve yalnızca yeni olayları taşır; böylece
>   worker baştan replay etmez. Bu worker süresinde almazsa iş normal kuyruğa düşer ve başka bir worker baştan
>   replay eder.
> - **Query task:** Workflow'un durumunu soran, kalıcı olmayan bir workflow task. Geçmişe bir şey yazmaz.
> - **Worker heartbeat (worker kaydı):** Yeni SDK'lar sunucuya düzenli olarak "ben buradayım, şu task queue'yu
>   dinliyorum, sürümüm şu" bilgisi gönderir (`RecordWorkerHeartbeat`). Bu, *activity heartbeat*'ten (uzun süren
>   activity'nin canlılık bildirimi) farklıdır. `ListWorkers` ve UI'nin "Workers" sayfası bu kayıttan beslenir.
>
> Temporal'ın genel anlatımı için bkz. [Genel bakış](01-genel-bakis.md).

## 1. Özet

Bu alan, Temporal'ın matching servisinin Seyir'deki karşılığıdır. Her task queue bölümü bir **Lane**'dir (Temporal: task
queue partition): bekleyen poller'ları, bellekteki backlog'u ve cevap bekleyen query'leri tutan bir eşleştirici.
Cell'lerin dispatch kuyruğu (bkz. [Cell kuyrukları](04-cell-kuyruklar.md)) bir turn ya da step'i zamanladığında işi
lane'e teklif eder (`Lane.OfferAsync`). Lane işi ya bekleyen bir poller'a verir (sync match) ya da kalıcı backlog'a
(`ILaneStore`) yazar. İş poller'a verilmeden **önce** `FlowTaskStarter` ile flow'da "started" yapılır: verilen her iş
motorda kayıtlıdır (Temporal: matching içinden `RecordWorkflowTaskStarted`). Lane'ler consistent hashing halkasıyla
düğümlere dağıtılır ve sahiplik bir **epoch** ile fence'lenir. Ayrıca bu sayfa, worker heartbeat'lerini bellekte tutan
`WorkerRegistry`'yi ve `DescribeTaskQueue`, `ListWorkers` gibi gözlem uç noktalarını kapsar.

## 2. Dosya haritası

| Dosya | Satır | Sorumluluk |
| --- | --- | --- |
| [Lanes/Lane.cs](../../src/Seyir.Core/Lanes/Lane.cs) | 2133 | Tek lane'in eşleştiricisi: sync match, long poll, backlog'a toplu yazma, arka planda toplu silme, gözlem. `LaneOptions`, `PollRequest`, `ITaskStarter`, istisna tipleri de burada. |
| [Lanes/Lane.Offers.cs](../../src/Seyir.Core/Lanes/Lane.Offers.cs) | 204 | Lane'in cevap beklenen, kalıcı olmayan işleri: query ve Nexus görevinin ortak çekirdeği (`PendingOffer`), `OfferNexusAsync`, `AnswerNexus`. `StartedNexus`, `NexusOfferResult`. |
| [Lanes/LaneRegistry.cs](../../src/Seyir.Core/Lanes/LaneRegistry.cs) | 332 | Düğümdeki lane'ler (Temporal: matching engine). Lane'i ilk kullanımda açar, kapatır, sticky lane'lerin işlerini normal kuyruğa devreder. `LaneDispatchSink` (yalnızca testlerde kullanılan yerel çıkış). |
| [Lanes/LanePartitions.cs](../../src/Seyir.Core/Lanes/LanePartitions.cs) | 59 | Bölüm adlandırması (`/_sys/<ad>/<n>`) ve seçimi. Şimdilik `Count = 1`. |
| [Lanes/FlowTaskStarter.cs](../../src/Seyir.Core/Lanes/FlowTaskStarter.cs) | 258 | `ITaskStarter` uygulaması: işi flow'da `RecordTurnStarted` / `RecordStepStarted` ile başlatır, turn için history'yi okur. `StartedTurn`, `StartedStep`, `StartedQuery`, `TaskStartUnavailableException`. |
| [Lanes/StickyLaneStore.cs](../../src/Seyir.Core/Lanes/StickyLaneStore.cs) | 121 | Sticky ve Nexus lane'lerinin bellekteki `ILaneStore`'u (kalıcı değil; Nexus lane'inin backlog'u hep boştur). |
| [Ports/LaneStore.cs](../../src/Seyir.Core/Ports/LaneStore.cs) | 129 | `ILaneStore` portu, `LaneKey`, `LaneKind`, `LaneTask`, `LaneTaskId`, `LaneCursor`, `LaneSubqueues`. |
| [Workers/WorkerRegistry.cs](../../src/Seyir.Core/Workers/WorkerRegistry.cs) | 401 | Worker heartbeat kaydı (bellekte) ve `ListWorkers`/`CountWorkers` sorgusunun bellekte değerlendirilmesi (`WorkerQuery`). |
| [WorkflowApi/WorkflowServiceEndpoint.cs](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs) | 1512 | `PollWorkflowTaskQueue` (L540), `PollActivityTaskQueue` (L733), `ShutdownWorker` (L1108), `PollLaneAsync` (L1237), `PollAsync` (L1270). |
| [WorkflowApi/WorkflowServiceEndpoint.TaskQueues.cs](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.TaskQueues.cs) | 256 | `DescribeTaskQueue`, `ListTaskQueuePartitions`. |
| [WorkflowApi/WorkflowServiceEndpoint.Workers.cs](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Workers.cs) | 196 | `RecordWorkerHeartbeat`, `ListWorkers`, `DescribeWorker`, `CountWorkers`, `ShutdownWorker`'daki son heartbeat. |
| Bağlam: [Node/LaneRouting.cs](../../src/Seyir.Features/Node/LaneRouting.cs) | 178 | `RoutedDispatchSink` (işi lane sahibine götürür), `LaneController` (üyelik değişince lane'leri kapatır/tazeler). Ayrıntı: [03](03-node-kume.md). |
| Bağlam: [WorkflowApi/NodeServiceEndpoint.cs](../../src/Seyir.Features/WorkflowApi/NodeServiceEndpoint.cs) | — | İç RPC'ler `OfferTask` (L24), `StartTask` (L63), `OfferQuery`, `OfferNexus`. |

## 3. Temel tipler ve sorumlulukları

```mermaid
classDiagram
    class LaneRegistry {
        -Dictionary~LaneKey,Lane~ _lanes
        -StickyLaneStore _sticky
        +Get(LaneKey) Lane
        +TryGet(LaneKey) Lane?
        +StickyLane(LaneKey) Lane?
        +Remove(LaneKey)
        +RemoveRealm(RealmId)
        +DescribeAsync(LaneKey)
        +DrainAndCloseAsync()
        +StickyHandOff
    }
    class Lane {
        -LinkedList~Waiter~ _waiters
        -Subqueue[] _subqueues
        -List _appends
        -Dictionary _pendingDeletes
        -Epoch? _epoch
        -Lock _lock
        -SemaphoreSlim _io
        +OfferAsync(DispatchRecord)
        +PollAsync(PollRequest, timeout)
        +QueryAsync(...)
        +OfferNexusAsync(...)
        +Refresh()
        +Recheck()
        +Dispose()
    }
    class ITaskStarter {
        <<interface>>
        +TryStartAsync(record, poll) StartedTask?
    }
    class FlowTaskStarter
    class ILaneStore {
        <<interface>>
        +AcquireAsync(lane) Epoch
        +AppendAsync(lane, epoch, tasks) bool
        +ReadAsync(lane, subqueue, after, limit)
        +CompleteAsync(lane, epoch, taskIds) bool
        +CountAsync(lane, limit)
        +DeleteRealmAsync(realm, limit)
    }
    class StickyLaneStore
    class SqliteLaneStore
    class PostgresLaneStore
    class WorkerRegistry {
        +Record(realm, heartbeats)
        +List(realm, query, size, after)
        +Count(realm, query)
        +Describe(realm, key)
    }
    LaneRegistry "1" o-- "*" Lane
    LaneRegistry --> StickyLaneStore : sticky ve Nexus lane'leri için
    Lane --> ILaneStore
    Lane --> ITaskStarter
    ITaskStarter <|.. FlowTaskStarter
    ILaneStore <|.. StickyLaneStore
    ILaneStore <|.. SqliteLaneStore
    ILaneStore <|.. PostgresLaneStore
    FlowTaskStarter --> FlowEngine : yerel flow
    FlowTaskStarter --> IPeerNodes : uzak flow (StartTask)
```

### `LaneKey`, `LaneKind`, `LaneTask` ([Ports/LaneStore.cs](../../src/Seyir.Core/Ports/LaneStore.cs#L4))

- `LaneKey(RealmId Realm, string Name, LaneKind Kind)`: bir lane'in kimliği. `Realm` namespace'in kimliğidir (Realm =
  Temporal namespace; bkz. [08](08-gorunurluk-namespace.md)). `Name` bölüm adıdır (bölüm 0 için task queue adının
  kendisi).
- `LaneKind`: `Turn = 1` (workflow task kuyruğu), `Step = 2` (activity task kuyruğu), `StickyTurn = 3` (bir worker'ın
  sticky kuyruğu, yalnızca bellekte), `Nexus = 4` (Nexus görevleri, yalnızca bellekte, backlog'suz; [19](19-nexus.md) §3).
  `LaneKey.IsInMemory` son ikisini ayırır: bu lane'ler kalıcı store'a hiç gitmez.
- `LaneTask(long TaskNo, Blob Payload, short Subqueue, long Pass)`: backlog'daki iş. `TaskNo = (epoch << 32) | sıra`.
  Payload kodlanmış `DispatchRecord`'dur (cell'in dispatch kuyruğundan gelen kaydın aynısı). Epoch her devralmada arttığı
  için yeni sahibin yazdığı işler eskilerinden her zaman büyük numaralıdır: sıra sahip değişse de korunur. `Subqueue`
  öncelik seviyesidir (1 en yüksek, `LaneSubqueues`), `Pass` fairness sırasıdır; store subqueue içinde (`Pass`, `TaskNo`)
  sırasıyla okur ([10 §4.6](10-persistence.md)). `Lane` işi önceliğinin seviyesine yazar
  ([Priorities.Level](../../src/Seyir.Core/Flows/Priorities.cs#L43): `DispatchRecord.priority.priority_key`, 0 ya da
  yoksa `LaneSubqueues.Default` = 3, 5'ten büyükse 5; Temporal: `priorityKey` kırpması), seviye başına ayrı bellek ve
  okuma konumu tutar ve en küçük seviyeden verir. Aynı seviyede sıra fairness kapalıyken geliş sırasıdır (pass 0),
  açıkken pass sırasıdır (§4.11). Küme biçim düzeyi `RecordFormats.LanePriority` gelene kadar (kademeli yükseltmede
  eski sürüm düğüm varken; `LaneOptions.PriorityEnabled`) her iş seviye 3'e pass 0 ile yazılır: eski düğümler başka
  seviyedeki ya da pass'li işleri sırasız okur ([10](10-persistence.md) §3, [17](17-mongodb.md) §3.10).
- `LaneTaskId(Subqueue, Pass, TaskNo)`: işin store'daki tam anahtarı (silme bununla). `LaneCursor(Pass, TaskNo)`:
  subqueue içinde okuma konumu.

### `ILaneStore` ([Ports/LaneStore.cs:34](../../src/Seyir.Core/Ports/LaneStore.cs#L78))

Temporal'daki matching task store'u. Bütün yazılar epoch'la korunur: `AcquireAsync` epoch'u bir artırır (kayıt yoksa 1),
`AppendAsync` ve `CompleteAsync` epoch tutmazsa hiçbir şey yazmadan `false` döner. `CountAsync`'in varsayılan uygulaması
sayfa sayfa okur; adapter'lar sayarak yapar. `DeleteRealmAsync` namespace silmede partilerle çağrılır. SQLite'ta tablolar
`lane_state` (epoch) ve `lane_task`'tır ([SqliteLaneStore.cs](../../src/Seyir.Persistence.Sqlite/SqliteLaneStore.cs));
ayrıntı [10-persistence.md](10-persistence.md).

### `Lane` ([Lane.cs:225](../../src/Seyir.Core/Lanes/Lane.cs#L281))

Tek bir lane bölümünün bütün eşleşme mantığı. Tuttuğu durum:

| Alan | Anlamı |
| --- | --- |
| `_waiters` | Bekleyen poller'lar (FIFO). Her biri bir `Waiter` (bir `TaskCompletionSource<WaitOutcome>`). |
| `_subqueues` | Öncelik seviyesi başına (`Subqueue`, indeks = seviye - 1) bellekteki işler (`Backlog`: store'daki seviyenin sıralı bir ön kesiti; bütün seviyelerde toplam en çok `MaxInMemoryBacklog`), `StoreMayHaveMore` (store'da bellekte olmayan iş olabilir mi), `LoadedUpTo` (store'dan okunan ya da yazılıp belleğe alınan son konum, `LaneCursor`) ve `ParkedMin` (park edilen en küçük konum). |
| `_appends`, `_appending` | Yazılmayı bekleyen işler (group commit kuyruğu) ve yazar görevinin çalışıp çalışmadığı. |
| `_pendingDeletes`, `_deleting`, `_deletedDuringLoad` | Teslim edilmiş ya da bayat çıkmış ama store'dan henüz silinmemiş işler; silici çalışıyor mu; okuma sürerken silinenler. |
| `_offers`, `_offersById` | Poller bekleyen query ve Nexus görevleri; cevabı beklenenlerin hepsi. |
| `_epoch`, `_nextSeq` | Bu düğümün lane üzerindeki geçerli epoch'u ve sıradaki iş sırası. |
| `_pollers`, `_pollerOrder`, `_added`, `_dispatched`, `_lastPoll` | Gözlem: son poll eden worker'lar, 30 sn'lik ekleme/teslim hızı, son poll anı. |
| `_reloadWanted`, `_fenceWanted`, `_fenceDone` | Tazeleme nesil sayaçları (bayrak değil sayaç: süren bir okuma, kendisinden sonra istenen tazelemeyi ezmesin). |

### `ITaskStarter` ve `FlowTaskStarter` ([Lane.cs:40](../../src/Seyir.Core/Lanes/Lane.cs#L41), [FlowTaskStarter.cs:59](../../src/Seyir.Core/Lanes/FlowTaskStarter.cs#L63))

`TryStartAsync(record, poll)` dispatch kaydını flow'da başlatır ve poll yanıtını hazırlamak için gereken her şeyi döner
(`StartedTurn`, `StartedStep`). `null` "iş bayat" demektir (turn/step zaten başlamış, bitmiş ya da flow kapanmış): iş
atılır. Tanınmayan iş türü (daha yeni bir düğüm yazdı) bayat sayılmaz: `TaskStartUnavailableException`. Lane böyle bir işi
başlatmayı denemeden önce tanır (`IsUnknownKind`) ve `UnknownKindHold` (30 sn) boyunca bellekteki `_held` listesinde
bekletir: poll'a verilmez, "ulaşılamıyor" sayacına (`MaxUnavailableSkips`) girmez, kimseyi uyandırmaz, store'da kalır;
süresi dolunca backlog'un sonuna döner (`ReleaseHeldLocked`). Sahiplik kaybında `_held` de temizlenir (store'dan yeniden
yüklenir). Lane yeni sürümlü düğüme geçince iş orada başlar. Aynı kayıt aynı `PollRequest.RequestId` ile yeniden
denenirse idempotenttir. Düğümde bir workflow kuralı varken başlatıcı önce flow'a bakar: run durduruluyorsa
`TaskHeldException` (`TaskStartUnavailableException`'dan türer) atar ve lane işi park eder ([18](18-workflow-kurallari.md)).

**Park etme (workflow kuralları).** `LaneOptions.Rules` verilmişse lane, durdurulan workflow'ların işlerini (kayıttaki
`HoldFacts`'e göre) poller'lara vermez: senkron eşleşme denenmez, iş backlog'a yazılır; okunurken ya da poll'da sayılıp
bellekten atılır (`ParkLocked`), okuma konumu onu geçer. Kural kalkınca `ReleaseParked` konumu en küçük park edilene geri
alır ve store yeniden okunur. Sahibin durdurduğu ama lane düğümünün kurallarının durdurmadığı iş (kurallar düğümlere farklı
anlarda ulaşır) `OwnerHoldRecheck` sonra yeniden okunur. Ayrıntı: [18](18-workflow-kurallari.md). Ayrıntı: [§4.5](#45-flowtaskstarter-pollden-dönen-işin-flowda-started-yapılması).

### `LaneRegistry` ([LaneRegistry.cs:11](../../src/Seyir.Core/Lanes/LaneRegistry.cs#L11))

Düğümdeki lane'lerin sözlüğü. `Get` lane'i ilk kullanımda açar (sticky ise `StickyLaneStore`, değilse kalıcı store ile);
düğüm kapanıyorsa (`_closed`) hemen dispose edilmiş bir lane döner (poll boş, teklif `LaneUnavailableException`).
`TryGet` yeni lane açmaz. `Remove` lane'i kapatır; sticky ise bellekteki işlerini `StickyHandOff` ile normal kuyruğa
devreder. `RemoveRealm` silinen namespace'in lane'lerini devretmeden kapatır.

### `WorkerRegistry` ([WorkerRegistry.cs:25](../../src/Seyir.Core/Workers/WorkerRegistry.cs#L25))

Namespace başına `worker_instance_key → (heartbeat, alınma anı)` sözlüğü. Bellekte ve namespace'in sahibi düğümde durur.
Ayrıntı: [§4.8](#48-worker-heartbeat-kaydı).

## 4. Akışlar

### 4.1 Lane'in hangi düğümde yaşadığı

- Halka (`CellRing`, bkz. [03](03-node-kume.md)) her `LaneKey`'i bir düğüme düşürür.
  [SeyirNode.RouteLane](../../src/Seyir.Features/Node/SeyirNode.cs#L512) üç sonuç döner: `Local`, `Remote(adres)`,
  `Unknown`. Halka lane'i bu düğüme veriyor ama üyelik görüntüsü bayatsa ya da düğüm kendini canlı üyeler arasında
  görmüyorsa sonuç `Unknown`'dır: sahipliği bilinmeyen lane iş vermesin.
- Dispatch tarafı: [RoutedDispatchSink](../../src/Seyir.Features/Node/LaneRouting.cs#L68) işi yerel lane'e ya da
  `IPeerNodes.OfferAsync` ile sahibin `OfferTask` iç RPC'sine götürür. Alan düğüm kendini sahip saymıyorsa lane'i açmaz,
  `Unavailable` döner ([NodeServiceEndpoint.cs:45](../../src/Seyir.Features/WorkflowApi/NodeServiceEndpoint.cs#L45)):
  açsaydı doğru sahibin epoch'unu fence'lerdi.
- Poll tarafı: [PollLaneAsync](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L1353) lane yerelse
  bekler, uzaksa poll'u sahibine iletir (bölüm `seyir-partition` başlığıyla taşınır). Sahip bilinmiyorsa ya da iletilmiş
  poll'u bu düğüm sahiplenmiyorsa 1 sn (`NotOwnedPollWait`) bekleyip boş yanıt döner: SDK sıcak döngüye girmeden yeniden
  poll eder.
- Üyelik değişince [LaneController.Reconcile](../../src/Seyir.Features/Node/LaneRouting.cs#L126) başka düğüme düşen
  lane'leri `Remove` ile kapatır (bekleyen poller'lar boş döner, yeniden poll yeni sahibe gider), kalanlarda
  `Lane.Refresh()` çağırır (epoch yeniden alınır: arada başka düğüm devraldıysa o fence'lenir; backlog store'dan yeniden
  okunur). Görüntü değişmese de her 10 sn'de (`LaneRecheckInterval`,
  [SeyirNode.cs:579](../../src/Seyir.Features/Node/SeyirNode.cs#L930)) `Lane.Recheck()` store'u epoch'a dokunmadan
  yeniden okutur: bayat halkalı bir düğümün o arada yazdığı iş boşta beklemesin.

### 4.2 Teklif: sync match ya da backlog

```mermaid
sequenceDiagram
    participant D as DispatchProcessor (cell)
    participant S as RoutedDispatchSink
    participant L as Lane
    participant T as FlowTaskStarter
    participant E as FlowEngine (flow'un cell'i)
    participant W as Bekleyen poller
    participant St as ILaneStore

    D->>S: DispatchAsync(record)
    S->>L: OfferAsync(record) (yerel ya da OfferTask ile uzak)
    alt bekleyen poller var (sync match)
        L->>L: TakeWaiter()
        L->>T: TryStartAsync(record, waiter.Request)
        T->>E: UpdateAsync(RecordTurnStarted / RecordStepStarted)
        E-->>T: Ok / Stale
        T-->>L: StartedTask ya da null
        L->>W: waiter.Complete(started)
        Note over L,St: iş store'a hiç yazılmaz
    else poller yok
        L->>L: _appends'e ekle (doluysa LaneBusyException)
        L->>St: AppendAsync(epoch, batch) (yazar görevi, toplu)
        St-->>L: true
        L->>L: belleğe al (yer varsa), bir poller'ı dürt
    end
    L-->>S: döndü
    S-->>D: döndü: dispatch kaydı silinebilir
```

[Lane.OfferAsync](../../src/Seyir.Core/Lanes/Lane.cs#L528) döndüğünde iş ya bir poller'a verilip motorda başlatılmış, ya
bayat bulunup atılmış, ya da kalıcı backlog'a yazılmıştır: her durumda dispatch kaydı silinebilir. Bu, işin kaybolmamasının
temel invariant'ıdır. Sync match'te başlatma istisna fırlatırsa poller boş yanıtla bırakılır (SDK yeniden poll eder),
istisna dispatch'e geçer ve kayıt kuyrukta kalıp yeniden denenir.

Poller'a vermeden **önce** başlatmanın nedeni ([Lane.cs:35](../../src/Seyir.Core/Lanes/Lane.cs#L36) yorumu): worker'ın
elindeki her iş motorda kayıtlıdır, task token'ı geçerlidir ve tamamlanabilir.

### 4.3 Backlog'a toplu yazma (group commit) ve geri basınç

[AppendToBacklogAsync](../../src/Seyir.Core/Lanes/Lane.cs#L938) ve [WriteAppendsAsync](../../src/Seyir.Core/Lanes/Lane.cs#L976):

1. Çağıran işini `_appends` listesine ekler. Liste `MaxPendingAppends` (250) doluysa hemen
   [LaneBusyException](../../src/Seyir.Core/Lanes/Lane.cs#L74) alır (Temporal: `ResourceExhausted`).
2. Yazar görevi çalışmıyorsa çağıran onu `Task.Run` ile başlatır. Her çağıran yalnızca kendi işinin
   `TaskCompletionSource`'unu bekler.
3. Yazar döngüsü listeden en çok `MaxAppendBatch` (100) iş alır; `_io`'yu alır, epoch'u garantiler
   (`EnsureEpochIoAsync`), işlere `TaskNo` verir ve tek `AppendAsync` çağrısıyla yazar. Liste boşalana kadar sürer.
4. Yazı `false` dönerse (epoch tutmadı: başka sahip devraldı) lane sıfırlanır (`ResetIo`) ve partideki herkes
   [LaneLostException](../../src/Seyir.Core/Lanes/Lane.cs#L59) alır. `AppendAsync` istisna fırlatırsa sonucu belirsizdir:
   bütün seviyelerde `StoreMayHaveMore = true` yapılır ki yazılmış olabilecek işler sırası gelince store'dan okunsun.
5. Başarılı yazıdan sonra, hâlâ `_io` altında, her iş [AddAppended](../../src/Seyir.Core/Lanes/Lane.cs#L1540) ile belleğe
   alınır (yalnızca işin seviyesinde `StoreMayHaveMore` yanlışsa ve bellekte yer varsa; aksi halde store'dan sırası gelince
   okunur, sıra korunur) ve iş başına bir bekleyen poller dürtülür.

İptal: Çağıranın işi henüz partiye alınmadıysa listeden çıkarılır ve `OperationCanceledException` fırlar; partiye
alındıysa yazının (süre sınırlı) sonucu beklenir. Lane kapandıysa yazar partiyi yazmaz (`ThrowIfClosed`): kapanmış lane'e
yazılan iş kimsenin belleğine girmezdi, dispatch yeni sahipte yeniden denesin.

**Geri basınç zinciri:** `LaneBusyException` bir `LaneUnavailableException` alt tipidir ama ayrı ele alınır. Yerelde
[DispatchProcessor.TryOfferAsync](../../src/Seyir.Core/Queues/QueueProcessors.cs#L277) bunu görünce yalnızca o işi
erteler (`_defer`, run'ın kaydına alarm) ve task queue'yu bekleme süresine (cooldown) **almaz**. Uzakta `OfferTask`
`ResourceExhausted` döner ([NodeServiceEndpoint.cs:58](../../src/Seyir.Features/WorkflowApi/NodeServiceEndpoint.cs#L58)),
[PeerClients.OfferAsync](../../src/Seyir.Features/WorkflowApi/PeerClients.cs#L218) bunu yeniden `LaneBusyException`'a
çevirir. Böylece store yetişemezken bellek büyümez ve kuyruğun sonundaki iş birkaç yazıdan fazla beklemez.

**`StoreWriteTimeout` (varsayılan 10 sn):** Lane'in tek bir store yazısının süre sınırıdır; kendi
`CancellationTokenSource`'u vardır, çağıranın iptaline bağlı değildir ([Lane.cs:90](../../src/Seyir.Core/Lanes/Lane.cs#L97)).
Kapsadığı: yazarda `_io` beklemesi + epoch alma + `AppendAsync`; silicide `CompleteAsync` ve epoch tutmayınca sıfırlamak
için `_io` beklemesi. Kapsamadığı: işin `_appends` kuyruğundaki beklemesi. Süre dolarsa partideki çağıranlar
`OperationCanceledException` alır; dispatch bunu geçici sayar ve yeniden dener
([QueueProcessors.cs:854](../../src/Seyir.Core/Queues/QueueProcessors.cs#L1372)). Yazı aslında commit olmuşsa iş iki kez
backlog'a girebilir; ikinci teslim flow'da bayat çıkar ve silinir (aşağıda §4.5).

### 4.4 Poll: bekleme, backlog'dan okuma ve teslim

```mermaid
sequenceDiagram
    participant SDK as Worker (SDK)
    participant EP as WorkflowServiceEndpoint
    participant L as Lane
    participant St as ILaneStore
    participant T as FlowTaskStarter

    SDK->>EP: PollWorkflowTaskQueue
    EP->>EP: PollLaneAsync: bölüm seç, RouteLane
    EP->>L: PollAsync(PollRequest{yeni RequestId, Deadline}, timeout)
    loop iş verilene ya da süre dolana kadar
        L->>L: TakeOffer() (query'ler backlog'dan önce)
        L->>St: EnsureBacklogLoadedAsync: bellek boş ve store'da olabilir ise ReadAsync(after, 100)
        L->>L: TakeTaskOrWait()
        alt backlog'da iş var
            L->>T: TryStartAsync(record, poll)
            alt başlatıldı ya da bayat
                L->>L: QueueDelete(taskNo) (arka planda toplu silinir)
            else TaskStartUnavailableException
                L->>L: işi sona koy, sıradakine bak (en çok 3 kez)
            end
        else iş yok
            L->>L: Waiter olarak bekle (Complete / Kick / süre)
        end
    end
    L-->>EP: StartedTurn / StartedQuery / StartedNexus / null
    EP-->>SDK: PollWorkflowTaskQueueResponse (boş ya da dolu)
```

Uç nokta tarafı ([WorkflowServiceEndpoint.cs:1362](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L1386)):
long poll süresi `SeyirNodeOptions.LongPollTimeout` (55 sn,
[SeyirNode.cs:43](../../src/Seyir.Features/Node/SeyirNode.cs#L44)); istemcinin gRPC deadline'ı daha yakınsa `deadline - 1 sn`.
Her poll için yeni bir `RequestId` (GUID) üretilir: aynı turn başka bir poll'a ikinci kez verilmez. Lane istisnaları
(`TaskStartUnavailableException`, `LaneLostException`, `LaneUnavailableException`, iç `RpcException`) SDK'ya `Unavailable`
olarak döner; iç ayrıntı sızmaz, worker kalıcı hatayla durmaz. Düğüm kapanıyorsa (`IsDraining`) poll hemen boş döner.

Lane tarafı ([PollCoreAsync](../../src/Seyir.Core/Lanes/Lane.cs#L759)):

- Poll başında ve sonunda (iptal edilmediyse) worker gözlem için kaydedilir ve `_lastPoll` güncellenir. Sonda
  güncellemenin nedeni: aksi halde uzun bir poll dönüp worker yeniden poll edene kadar lane poller'sız görünür ve sticky
  iş gereksiz yere normal kuyruğa düşerdi (Temporal: `UpdatePollerInfo`).
- `timeout` `[0, MaxPollTimeout (5 dk)]` aralığına kırpılır.
- Backlog'dan alınan iş için poll'un `Deadline`'ı geçtiyse iş başa geri konur ve boş dönülür: başlatılıp kimseye
  verilmeyen iş olmasın.
- [TryDeliverFromBacklogAsync](../../src/Seyir.Core/Lanes/Lane.cs#L885): `TaskStartUnavailableException` (flow'un sahibine
  şu an ulaşılamıyor) işi kendi seviyesinin **sonuna** koyar ve `UnavailableRetryDelay` (500 ms) boyunca bekletir
  (`_notBefore`; poll onu atlar): o cell'in tek işi bütün lane'in başını tıkamasın, tek başına kalan öncelikli bir iş de
  poll'ları kendine bağlayıp daha düşük öncelikli işleri bekletmesin. Bir seviyenin belleğinde yalnız bekletilen işler
  kaldıysa arkalarındaki işler store'dan okunur (bellek sınırına kadar; `MustLoadLocked`); okunacak bir şey yoksa poller en
  erken yeniden denenme anında uyanır. "Hangi seviye okunur" (`LoadTargetLocked`) ile "hangi iş verilir"
  (`TakeTaskOrWait`) aynı kurala uyar: biri "oku" deyip öbürü okunacak seviye bulamazsa poll beklemeden döner dururdu.
  Bellek sınırı bekletilen işlerle doluysa arkadakiler o işlerin yeniden denenme anına kadar bekler. Poll en çok `MaxUnavailableSkips = 3` kez sıradakine bakar, sonra istisna yukarı çıkar. Diğer istisnalar işi **başa** koyar.
  Başarılı ya da bayat iş `QueueDelete` ile silinmeye alınır; poll silmeyi beklemez.
- Bekleme: [Waiter](../../src/Seyir.Core/Lanes/Lane.cs#L2067) üç sonuçla biter. `Complete(started)` (sync match teklifi
  işi verdi; `null` ise iş bayattı, boş dönülür), `Kick()` (backlog'a iş geldi, döngü başa döner), zaman aşımı.
  [Waiter.WaitAsync](../../src/Seyir.Core/Lanes/Lane.cs#L2091): süre dolar ya da iptal olursa poller kendini listeden
  çıkarmayı dener; çıkaramazsa bir teklif onu almıştır ve teklifin sonucu (iptal edilmiş olsa bile) beklenir: başlatılmış
  iş kaybolmaz. Teklif `Kick` olduysa uyandırma `KickOne()` ile başka bir poller'a devredilir.
- İptal edilmiş poller'lar `TakeWaiterLocked` sırasında atlanır, onlara iş verilmez.

**Seviyeler ve sıra:** poll seviyeleri 1'den 5'e gezer: belleğinde iş olan ilk seviyeden ilk işi alır. Bir seviyenin
belleği boş ama `StoreMayHaveMore` doğruysa önce o seviye okunur: daha öncelikli bir iş store'da dururken daha düşük
öncelikli bir iş verilmez (Temporal: matching'in priority subqueue'ları).

**Backlog'dan okuma** ([EnsureBacklogLoadedAsync](../../src/Seyir.Core/Lanes/Lane.cs#L1173)): okunacak seviye
(`LoadTargetLocked`), belleğinde iş olan bir seviyeden önce gelen ve `StoreMayHaveMore` doğru olan ilk seviyedir; yoksa
okunmaz. `_io` altında `ReadAsync(seviye, LoadedUpTo, BacklogReadBatch = 100)` yapılır. Store okuması
(subqueue, pass, task_no) sırasıyla sonraki seviyelere de geçer: boş seviyeler ayrı ayrı yoklanmaz (ilk yükleme ve
`Recheck` tek okuma). Okunan işler [AddLoaded](../../src/Seyir.Core/Lanes/Lane.cs#L1465) ile kendi seviyelerinin
belleğine alınır; seviyesinin `LoadedUpTo`'sundan küçük ya da eşit olanlar (o seviyeden zaten okunmuş: bellekte, teslim
edilmiş ya da park edilmiş) ve `_pendingDeletes` ya da `_deletedDuringLoad` içindekiler (teslim edilmiş, silinmeyi
bekleyen ya da okuma sürerken silinmiş) atlanır. Okuma kısa kaldıysa okunan seviyeden sonuncusuna kadar hepsi, dolu
döndüyse son işin seviyesinden öncekiler tamamen okunmuştur (`StoreMayHaveMore` yanlış); son işin seviyesinde doğru kalır.
Okuma sürerken yeni bir tazeleme istendiyse (`generation != _reloadWanted`) hepsi doğru kalır.

**Gözlem seviye başına:** `Describe(backlog)` seviye başına backlog'u (store'dan `CountBySubqueueAsync`, teslim edilip
henüz silinmemiş işler seviyesinden düşülür) ve son 30 sn'nin eklenen/verilen hızlarını `LaneDescription.Levels` olarak
verir (seviyenin hız pencereleri ilk kullanıldığında oluşur). Senkron eşleşen işin verilen hızını teklif eden, backlog'dan
verileninkini poll sayar. `DescribeTaskQueue` bunu `stats_by_priority_key` olarak döner ([11](11-api.md)).

**Poller ölçekleme önerisi** ([DecideScalingLocked](../../src/Seyir.Core/Lanes/Lane.cs#L719)): iş verilen her poll'un
yanıtı, Temporal'daki gibi worker'a poller sayısı önerisi taşıyabilir (`StartedTask.ScalingDelta` → yanıtın
`PollerScalingDecision.poll_request_delta_suggestion`). SDK yalnızca poller ölçeklemesi açıksa
(`PollerBehavior.Autoscaling` ya da namespace'in otomatik katılım bayrağı, aşağıda) dikkate alır. Karar sırası Temporal'ın
`makePollerScalingDecisionImpl`'i ile aynı:
1. Senkron eşleşen iş için poll `PollerScalingWaitTime`'dan (1 sn) uzun beklediyse poller'lar boşta: **-1** (hız sınırı
   yok; backlog'dan gelen işte bekleme okumadan kaynaklanabileceği için sayılmaz).
2. Karar hız sınırı: saniyede `PollerScalingDecisionsPerSecond` (10) × lane'e poll eden worker kimliği sayısı (jeton
   kovası, karar başına 1 / worker sayısı jeton).
3. Backlog'dan verilen iş lane'e girdiğinden beri `PollerScalingTaskAge`'den (200 ms) uzun beklediyse **+1** (Temporal'ın
   backlog yaşı sinyali). Yaş lane'in kendi saatiyle ölçülür (`_acceptedAt`: backlog'a yazıldığı ya da store'dan
   okunduğu an; en çok 100 000 iş için): düğümler arası saat farkı, turn'ün geri çekilmesi ya da dispatch hattının
   gecikmesi yaşa girmez. Senkron eşleşen iş yaş sinyali üretmez.
4. Son 30 sn'de eklenen / (verilen + backlog'da bayat bulunup atılan) iş oranı `PollerScalingAddToDispatchRatio`'yu
   (1,2) aşıyorsa **+1**; yalnızca pencerede en az 10 iş verilmiş ya da atılmışsa (birkaç işlik patlama oranı şişirmesin).
Jeton, sonuç 0 olsa da harcanır (Temporal gibi). Query görevleri ve boş yanıtlar öneri taşımaz (Nexus görevleri taşır: sırada bekledikleri süre backlog yaşı sayılır; boş yanıta öneri koymak
denendi: SDK yanıtı boş saymadı, düğüm ayrılma testleri takıldı; geri alındı). Neden: SDK'nın varsayılanı (sabit 5
poller, bunun yalnızca %20'si normal kuyrukta) yeni workflow oranı yüksek iş yüklerinde ilk task'ları taşıyamıyor; plan
"Teşhis 4" ve "P8".

### 4.5 FlowTaskStarter: poll'den dönen işin flow'da "started" yapılması

```mermaid
sequenceDiagram
    participant L as Lane (lane sahibi düğüm)
    participant FS as FlowTaskStarter
    participant P as PeerClients / NodeService.StartTask
    participant E as FlowEngine (flow sahibi)
    participant M as FlowMachine

    L->>FS: TryStartAsync(record, poll)
    alt flow'un cell'i bu düğümde
        FS->>E: UpdateAsync(...)
    else başka düğümde
        FS->>P: StartAsync(adres, record, poll) (süre: min(10 sn, poll kalan - 2 sn))
        P->>E: FlowTaskStarter.StartAsync (sahipte, 10 sn sınırlı)
    end
    E->>M: RecordTurnStarted(scheduledEventId, poll.RequestId, identity, now, stickyQueue)
    M-->>E: Ok / Stale / Closed
    E-->>FS: FlowCallResult
    FS->>E: ReadHistoryAsync / ReadHistoryPageAsync (30 sn, poll'un iptalinden bağımsız)
    FS->>E: ReadAsync: turn hâlâ bu mu?
    FS-->>L: StartedTurn{History, Continuation, Queries, Messages}
```

- [TryStartAsync](../../src/Seyir.Core/Lanes/FlowTaskStarter.cs#L67): `engineFor(flow)` bu düğümde çalışan motoru verirse
  yerelde başlatır; vermezse `remote` temsilcisi ([SeyirNode.cs:366](../../src/Seyir.Features/Node/SeyirNode.cs#L659))
  halkadan flow'un cell sahibini bulur ve `peers.StartAsync` çağırır. Sahip bilinmiyorsa ya da cell bu düğümde
  devralınıyorsa `TaskStartUnavailableException`: iş backlog'da kalır.
- Turn ([StartTurnAsync](../../src/Seyir.Core/Lanes/FlowTaskStarter.cs#L133)): `FlowMachine.RecordTurnStarted` idempotenttir:
  turn zaten başlamışsa ve `RequestId` aynıysa `Ok`, farklıysa `Stale` döner
  ([FlowMachine.cs:739](../../src/Seyir.Core/Flows/FlowMachine.cs#L760)). Sticky kayıt sticky olmayan bir turn'e ya da
  sticky'si sıfırlanmış run'a verilmez (`Stale`); başka worker alırsa sticky kapanır. Ayrıntı [06](06-flow-ozellikler.md).
- History: sticky kuyruktan alınmış, sticky'si hâlâ açık ve önceden tamamlanmış turn'ü olan run'da yalnızca son
  tamamlanan turn'den sonraki olaylar okunur (kısmi). Diğerlerinde baştan replay: en çok `MaxTurnHistoryPage = 1000`
  olaylık ilk sayfa ve devam jetonu (`HistoryContinuation`); SDK gerisini `GetWorkflowExecutionHistory` ile çeker.
  Spekülatif turn'ün yazılmamış olayları (bkz. [06](06-flow-ozellikler.md)) sona eklenir.
- Okuma 30 sn'lik kendi süresiyle yapılır: turn motorda başladıktan sonra yanıt çağıranın iptaline bağlı değildir
  (yarıda kalırsa turn zaman aşımına düşerdi).
- Okuma bitince turn'ün `StartedEventId`'si yeniden okunur; turn bu arada zaman aşımıyla yeniden başlatıldıysa bekletilmiş
  query'ler ve update mesajları ölü turn'e bağlanmaz.
- Turn'ün taşıyacağı query ve update'ler okumadan sonra değil, **turn'ü başlatan işlemin içinde** (flow'un kilidi altında)
  belirlenir: `FlowEngine.CargoOf` → `TurnCargo` (inline turn'de `InlineTurn.Cargo`; Temporal: `recordworkflowtaskstarted`).
  Okuma sürerken gelen signal turn'ün geçmişinde yoktur; arkasından gelen query bu turn'e eklenseydi signal'ı görmeden,
  eski durumla cevaplanırdı. Sonradan gelenler bir sonraki turn'le gider.
- Step ([StartStepAsync](../../src/Seyir.Core/Lanes/FlowTaskStarter.cs#L257)): `RecordStepStarted(scheduledEventId,
  requestId, identity, now, attempt)`; deneme numarası tutmazsa (önceki denemenin geç dağıtımı), step geri çekilmedeyse
  ya da duraklatılmışsa (activity ya da workflow) `Stale` ([FlowMachine.cs:982](../../src/Seyir.Core/Flows/FlowMachine.cs#L982)).
  Temporal workflow rule'u step'i bu anda duraklatırsa sonuç `Ok` döner (duraklatma yazılsın) ama `StartedTime` boş kalır:
  `StartStepAsync` bunu başlamamış sayar ve iş atılır ([18](18-workflow-kurallari.md)).
- Sonuç eşlemesi ([Stale](../../src/Seyir.Core/Lanes/FlowTaskStarter.cs#L284)): `Stale`, `Closed`, `NotFound`, `Invalid`
  → `null` (iş atılır, backlog'dan silinir). `CellLost`, `Conflict`, `LimitExceeded` ve `CellLostException` →
  `TaskStartUnavailableException` (geçici, iş kalır).
- [Lane.StartAsync](../../src/Seyir.Core/Lanes/Lane.cs#L915): belirsiz sonuçlu hata aynı `PollRequest` ile
  `StartAttempts` (2) kez denenir; yazı işlemişse ikinci deneme "zaten bu poll'a başlatılmış" olarak `Ok` döner.
- `InlineTurnAsync` ([FlowTaskStarter.cs:204](../../src/Seyir.Core/Lanes/FlowTaskStarter.cs#L237)) lane'den geçmez:
  turn tamamlanırken aynı yazıda başlatılan sonraki turn'ün yanıtını hazırlar
  (`RespondWorkflowTaskCompletedResponse.workflow_task`; bkz. [06](06-flow-ozellikler.md)).

**Bayatlık, kaybolmayı önleyen güvencedir:** Bir iş birden çok kez backlog'a girebilir (belirsiz sonuçlu yazı) ya da
silinmeden önce sahip değişince yeniden okunabilir. Her durumda ikinci teslim `RecordTurnStarted` / `RecordStepStarted`
tarafından `Stale` bulunur, poller'a verilmez ve silinir. Bu yüzden lane "en az bir kez" yazar, flow "en çok bir kez
başlatır".

### 4.6 Teslim edilenlerin arka planda toplu silinmesi

[QueueDelete](../../src/Seyir.Core/Lanes/Lane.cs#L1215) → [DeletePendingAsync](../../src/Seyir.Core/Lanes/Lane.cs#L1247):

- Silici tek bir arka plan görevidir (`_deleting` bayrağı). `_io`'yu **tutmaz**: ekleme ve yüklemeyle sıra beklemez;
  store silmeyi epoch'la korur. (Test: `Deletes_do_not_wait_for_a_slow_append`.)
- Bekleyen silme `MaxDeleteBatch`'ten (500) azsa önce `DeleteCoalesceDelay` (50 ms) bekler: her teslim için ayrı küçük
  transaction yerine birkaçı birlikte silinir (Temporal: task GC'sinin ack biriktirmesi).
- `_pendingDeletes` iş numarasından işin tam anahtarına (`LaneTaskId`) giden bir sözlüktür: okunanları numarayla eler,
  silmeyi tam anahtarla yapar.
- `CompleteAsync(epoch, batch)` `true` → işler `_pendingDeletes`'ten çıkar; okuma sürüyorsa `_deletedDuringLoad`'a
  eklenir (okunan anlık görüntüde olabilirler). `false` → lane hâlâ o epoch'taysa `_io` alınıp `ResetIo` (başka sahip
  devraldı); bekleyen silmeler kalır.
- Hata → geri çekilme (100 ms'den iki katına, en çok 5 sn) ve yeniden deneme.
- Silme kalmayınca, lane kapanınca ya da `_epoch == null` iken (sahiplik yeniden doğrulanıyor) durur; epoch'u yeniden
  alan yükleme `StartDeleterIfPending` ile yeniden başlatır.
- Silinmeden kalan işleri yeni sahip okur, teslimde bayat bulur ve siler.
- PostgreSQL silmeyi eşzamansız commit eder (`synchronous_commit = off`): veritabanı çökerse silme kaybolabilir; sonuç
  "silinmeden kalma" ile aynıdır. Ekleme (`AppendAsync`) ise dayanıklı kalmalı: dispatch kaydı ondan sonra silinir
  ([10](10-persistence.md) §8).

### 4.7 Sticky lane'ler

- Sticky kayıt `KeyOf`'ta bölümsüz `LaneKind.StickyTurn` lane'ine düşer
  ([LaneRegistry.cs:270](../../src/Seyir.Core/Lanes/LaneRegistry.cs#L299)). Lane, kalıcı store yerine
  [StickyLaneStore](../../src/Seyir.Core/Lanes/StickyLaneStore.cs#L10)'u kullanır: her worker sürecinin kendine özel kuyruk
  adı veritabanında satır bırakmaz. Epoch'lar store genelinde artar ve hiç yeniden kullanılmaz: `Forget`'tan sonra açılan
  aynı adlı lane'in iş numaraları eskisininkilerle çakışmaz.
- [StickyLane(key)](../../src/Seyir.Core/Lanes/LaneRegistry.cs#L205): lane bu düğümde açıksa **ve** son 10 sn içinde
  (`StickyPollerWindow`) poll görmüşse ya da bekleyen poller'ı varsa döner. Yoksa dispatch işi `Unstick` ile normal
  kuyruğa verir. Çağıran işi dönen örneğe verir, `Get` ile yeniden almaz (arada kaldırılırsa kapanmış örnekte
  `LaneUnavailableException` alır, poller'sız yeni lane'e düşmez).
- Uzak sticky sahibi işi alamıyorsa `OfferTask` `FailedPrecondition` döner, gönderen bunu `StickyUnavailableException`'a
  çevirip normal kuyruğa verir ([LaneRouting.cs:74](../../src/Seyir.Features/Node/LaneRouting.cs#L80)). Sticky sahibine
  ulaşılamaması ise dispatch işleyicisinin cooldown mantığına bırakılır.
- Sticky lane kapanınca (`Remove`: sahiplik değişti, `ShutdownWorker`, 2 dk boşta kalma `EvictIdleInMemory`) bellekteki ve
  henüz teslim edilmemiş işler `StickyHandOff` (düğümde `RoutedDispatchSink.DispatchAsync`) ile normal kuyruğa verilir;
  en çok 10 sn (`StickyHandOffLimit`), en iyi çaba. Teslim olmayan işler turn'ün ScheduleToStart alarmıyla normal kuyruğa
  geçer.
- Düğüm kapanışında [BeginDrain](../../src/Seyir.Features/Node/SeyirNode.cs#L271) → `DrainAndCloseAsync`: önce sticky
  backlog'lar devredilir (normal lane'ler hâlâ açıkken), sonra bütün lane'ler kapanır.

### 4.8 Worker heartbeat kaydı

- Kaydın yeri: [SeyirNode.WorkerRegistryLane(realm)](../../src/Seyir.Features/Node/SeyirNode.cs#L250) =
  `LaneKey(realm, "/_sys/workers", Turn)`. Bu bir lane olarak **açılmaz**, yalnızca halkada sahip düğümü seçmek için
  kullanılır. `/_sys/` öneki kullanıcı task queue adlarında yasaktır (`LanePartitions.IsValidName`), çakışma olmaz.
- [OnWorkerRegistryAsync](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Workers.cs#L154): sahip bu düğümse
  yerelde, değilse (ve istek zaten iletilmemişse) sahibine iletir; sahip bilinmiyorsa `Unavailable`.
- [Record](../../src/Seyir.Core/Workers/WorkerRegistry.cs#L46): anahtarsız heartbeat yok sayılır. Canlı kaydın yerine
  yalnızca daha yeni zamanlı heartbeat geçer; zamanlar eşit ya da yoksa kapanmış (`Shutdown`/`ShuttingDown`) bir worker
  "Running" ile geri dönmez ([Supersedes](../../src/Seyir.Core/Workers/WorkerRegistry.cs#L132)). Namespace başına en çok
  10 000 worker; doluyken süresi dolmuşlar atılmadan yeni worker kaydedilmez.
- Süre: 5 dk heartbeat gelmeyen kayıt okumada görünmez. Süpürme (`SweepIfDue`) `Record` çağrısında, en çok 30 sn'de bir,
  `Interlocked.CompareExchange` ile tek iş parçacığında çalışır; boşalan namespace'i kaldırır. Kaldırılan `Realm` nesnesi
  `Removed` olarak işaretlenir; aynı anda `Record` yapan iş parçacığı bunu görüp yeni nesneyle yeniden dener.
- Sorgu ([WorkerQuery](../../src/Seyir.Core/Workers/WorkerRegistry.cs#L183)): görünürlük sorgu dilinin ayrıştırıcısı
  (`QueryParser`, bkz. [08](08-gorunurluk-namespace.md)) kullanılır, sonuç bellekte değerlendirilir. Alanlar:
  `WorkerInstanceKey`, `WorkerIdentity`, `HostName`, `TaskQueue`, `DeploymentName`, `BuildId`, `SdkName`, `SdkVersion`,
  `Status` (metin), `StartTime`, `HeartbeatTime` (RFC 3339). `GROUP BY`, `ORDER BY`, `LIMIT`, `LIKE` reddedilir. Alan yoksa
  zaman karşılaştırmaları SQL `NULL` gibi hiçbir zaman doğru değildir. `ListWorkers` `worker_instance_key` sırasıyla
  sayfalar; sayfa jetonu son anahtardır.
- Uç nokta sınırları: istek başına en çok 100 heartbeat, heartbeat başına 64 KB, anahtar `MaxIdBytes` içinde.
  `ShutdownWorker`'daki son heartbeat 5 sn'lik süreyle en iyi çabayla kaydedilir
  ([RecordShutdownHeartbeatAsync](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Workers.cs#L103)).
- Namespace'in `Capabilities.WorkerHeartbeats = true` bildirilir; SDK'lar heartbeat göndermeye buna bakarak karar verir
  (bkz. [08](08-gorunurluk-namespace.md), `DescribeNamespace`).

### 4.9 Task queue gözlemi

- [DescribeTaskQueue](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.TaskQueues.cs#L27): istenen türün her
  bölümü sahibinde okunur (başka düğümdeki bölüm için tek türlük istek iletilir) ve sonuçlar birleştirilir (`Merge`: aynı
  worker bir kez, sayılar toplanır). Eski "enhanced" kip sürümsüz worker'lar için `VersionsInfo[""]` altında döner.
  Nexus türü de okunur (poller'lar ve hızlar; backlog hep 0). Enhanced kipte tür verilmezse yalnızca workflow ve activity döner.
- [LaneRegistry.DescribeAsync](../../src/Seyir.Core/Lanes/LaneRegistry.cs#L98): backlog = store'daki sayım (en çok
  `MaxDescribedBacklog = 100 000`) eksi teslim edilip henüz silinmemiş işler; lane bu düğümde açık değilse yalnızca sayım
  (yeni lane açılmaz). Poller listesi son 5 dk (`PollerHistoryTtl`), lane başına en çok 1000 kimlik. Hızlar son 30 sn'nin
  ortalaması (`RateWindow`). Hızını bildirmeyen poller'ın hızı `100 000` gösterilir (Temporal:
  `matching.defaultTaskDispatchRPS`).
- [Lane.Describe](../../src/Seyir.Core/Lanes/Lane.cs#L369) teşhis için ayrıca şunları verir: şu an iş bekleyen poll sayısı (`WaitingPollers`), son poll'un başlangıcından ve son verilen işten bu yana geçen süre (lane bu düğümde açıldığından beri hiç olmadıysa null), yazma kuyruğu dolduğu için reddedilen işler (`LaneBusyException`; son 30 sn'nin hızı ve toplam). Hepsi mevcut kilit altında okunan sayaçlardır; sıcak yolda yalnızca iki zaman damgası ve bir sayaç yazılır. Yönetim servisinin `DiagnoseTaskQueue`'su bunları kullanır (bkz. [11](11-api.md#diagnosetaskqueue-adminserviceendpointcs)). Workflow teşhisi (`DiagnoseWorkflow`) bekleyen işi alınmayan run'ın task queue'su için aynı teşhisi çalıştırır; küme analizi (`AnalyzeCluster`) lane'lere değil düğüm yüküne bakar, `node.schedule_to_start_high` bulgusu (workflow task ve activity ayrı ölçülür, en geç task queue'ya bağlanır) task queue teşhisine yönlendirir (bkz. [11](11-api.md)). Aynı klasördeki `SchedulePreview` (schedule formunun önizlemesi) lane'lere dokunmaz.
- `ListTaskQueuePartitions`: bölüm adları ve sahiplerinin adresi.

### 4.10 Query'nin lane tarafı (kısaca)

[QueryAsync](../../src/Seyir.Core/Lanes/Lane.cs#L596): kalıcı değildir. Bekleyen bir poller varsa ona verilir, yoksa
kuyruğa (`_offers`) girer ve sonraki poller'a backlog'dan **önce** verilir (`TakeOffer`, `TakeTaskOrWait`). Süresi dolmak
üzere olan poll'a query verilmez. Çağıranın süresinin bitmesine 1 sn kala hâlâ verilmediyse ve son 20 sn'de
(`QueryPollerUnavailableWindow`) poll görülmediyse `NoRecentPollerException`. Lane başına en çok 1000 bekleyen query.
Cevap `AnswerQuery` ile, poller'a ulaşmayan query `ReturnQuery` ile sıranın başına döner. Kayıt, sıra ve cevap eşleme
çekirdeği ([`Lane.Give`](../../src/Seyir.Core/Lanes/Lane.Offers.cs#L84)) Nexus göreviyle ortaktır; yanlış türde gelen cevap görevi harcamaz. Query akışının geri kalanı
(`WorkflowServiceEndpoint.Query.cs`, `OfferQuery`, `ReadQueryHistory`) [06](06-flow-ozellikler.md) ve [11](11-api.md)
sayfalarında.

### 4.11 Fairness (varsayılan kapalı)

Temporal'da fairness, aynı öncelik seviyesindeki işleri `fairness_key`'ler (ör. müşteri kimliği) arasında
`fairness_weight` ile orantılı paylaştırır: çok işi olan bir anahtar, az işi olanları arkasında bekletmez. Seyir'de
`LaneOptions.Fairness` (`Seyir:Matching:Fairness`) açıkken:

- **Pass:** backlog'a yazılan her işe yazar görevinde ([WriteAppendsAsync](../../src/Seyir.Core/Lanes/Lane.cs#L976)) bir pass verilir:
  [NextPassLocked](../../src/Seyir.Core/Lanes/Lane.cs#L1119) `pass = max(base, önceki + max(1, 1000 / ağırlık))` (Temporal:
  stride scheduling, `strideFactor` 1000; ağırlık 0 ya da negatifse 1, en az 0,001). `önceki` anahtarın aynı seviyede
  son aldığı pass'tir, `base` seviyenin henüz verilmemiş en küçük pass'i ([BaseLocked](../../src/Seyir.Core/Lanes/Lane.cs#L1142)).
  Store seviye içinde (pass, task_no) sırasıyla okuduğu için ağırlığı 2 olan anahtar, 1 olanın iki katı sıklıkta iş
  alır; uzun süre işi olmayan anahtar sıranın başına girer ama birikmiş avans kazanmaz.
- **Okuma konumunun altına yazma:** yeni anahtarın işi, okunmuş işlerden küçük pass alabilir. Yazı `_io` altında
  olduğundan arada bir yükleme onu okumuş olamaz ([AddAppended](../../src/Seyir.Core/Lanes/Lane.cs#L1540)): bellekte yer varsa
  sıradaki yerine konur (`InsertSortedLocked`), yoksa seviyenin konumu ona geri çekilir ve bellekteki daha büyük işler
  atılıp yeniden okunur (`RewindLocked`; yeniden okunan park edilmiş ya da başlatılmakta olan işler `ReleaseParked`'taki
  gibi bayat sayılır). Durdurulan workflow'un böyle bir işi doğrudan park edilir.
- **Sayaç:** seviye başına bellekte anahtar → son pass (`Subqueue.Passes`). Sahipliğin ilk yazısında seviyenin
  başlangıcı store'dan okunur ([LoadFairnessFloorsIoAsync](../../src/Seyir.Core/Lanes/Lane.cs#L1086), `ILaneStore.MaxPassAsync`):
  sayacı olmayan anahtarın `önceki`si budur (`Subqueue.Floor`). Böylece lane yeni sahibe geçince ya da düğüm yeniden
  başlayınca bir anahtarın yeni işi eski işlerinin önüne geçmez (Temporal bilinmeyen anahtarı 0'dan başlatır ve en sık
  anahtarları kaydeder). Bedeli: o anda backlog'u olan lane'de yeni anahtarlar da o backlog'un arkasına girer.
  `MaxFairnessKeys` (10 000) dolunca sırası geçmiş anahtarlar (pass'i base'in altında) unutulur; yer açılmazsa sayaç
  sıfırlanır ve `Floor` o ana kadar verilen en büyük pass olur ([ForgetKeysLocked](../../src/Seyir.Core/Lanes/Lane.cs#L1148)).
  Sahiplik kaybında (`ResetIo`) sayaç unutulur. Lane yeniden alınınca (fence ya da sıra numarası taşması) arada başka bir
  sahip okuma konumunun altına yazmış olabileceğinden bellek atılıp baştan okunur (`ResetMemory`). Sonucu belirsiz bir
  yazıda konumun altına düşmüş olabilecek işler için konum geri çekilir.
- Kapalıyken iş seviyenin başlangıcını (`Floor`, store'daki en büyük pass) alır: fairness açıkken yazılmış işlerin
  arkasına girer, onları aç bırakmaz (Temporal bunu ayrı bir boşaltma backlog'uyla yapar). Hiç fairness kullanılmamışsa
  `Floor` 0'dır. Bu yüzden başlangıç fairness kapalıyken de seviye başına sahiplikte bir kez okunur.
- Sticky lane'ler de aynı kurala uyar. Senkron eşleşme pass'e bakmaz.

## 5. Durum, invariant'lar ve eşzamanlılık

- **İki kilit, sabit sıra:** Bellekteki durum `_lock` (`System.Threading.Lock`) altındadır ve yalnızca senkron
  yardımcılarda alınır (`await` içermez). Store erişimi `_io` (`SemaphoreSlim(1,1)`) ile sıralanır. Sıra her zaman
  önce `_io` sonra `_lock`. İstisna: arka plan silicisi `_io`'suz çalışır.
- `_epoch` yazıları `_io` **ve** `_lock` altında; okumalar ikisinden biri altında (silici `_lock` altında okur).
- `TaskCompletionSource`'lar `RunContinuationsAsynchronously` ile oluşturulur: `Complete`/`Kick` kilit altından
  çağrılmasa bile devamlar çağıranın iş parçacığında koşmaz.
- Waiter'lar her zaman kilit dışında tamamlanır (önce listeden alınır, sonra `Complete`/`Kick`).
- **Kaybolmama invariant'ı:** dispatch kaydı ancak `OfferAsync` döndükten sonra silinir; `OfferAsync` ancak iş başlatılmış,
  bayat ya da kalıcı yazılmışsa döner.
- **Çift teslim yok:** `_pendingDeletes`/`_deletedDuringLoad` aynı lane örneğinde yeniden okunan teslim edilmiş işi
  belleğe almaz; başka örnekte/başka sahipte ise flow'un `RequestId` denetimi bayat bulur.
- **Uyandırma kaybolmaz:** iş başına bir poller dürtülür; uyandırılan poller giderse (`Kick` sonrası zaman aşımı/iptal,
  ya da istisna) `KickOne()` uyandırmayı devreder.
- **Fence:** `Refresh` bir sonraki store işleminde epoch'u yeniden aldırır (`_fenceWanted`/`_fenceDone`); alma başarısız
  olursa `_fenceDone` güncellenmez, yeniden doğrulama kaybolmaz. `_nextSeq` 2^32'ye ulaşacaksa da epoch yeniden alınır.
- `ResetIo`: epoch'u siler, bütün seviyelerin belleğini atar ve okuma konumlarını başa alır (`LaneCursor.Start`), bütün
  bekleyenleri dürter (store'dan yeniden yüklensin). `_pendingDeletes` korunur.
- `Dispose`: bekleyen poller'lar boş yanıtla, query ve Nexus görevleri `LaneUnavailableException` ile bırakılır. Semafor dispose edilmez
  (süren bir store işlemi bitmeden atılmasın).
- `LaneRegistry` kendi `_lock`'u ile sözlüğü korur; lane'leri kilit dışında dispose eder.
- `WorkerRegistry`: `ConcurrentDictionary<RealmId, Realm>`; her `Realm` kendi nesnesiyle `lock` edilir.

## 6. Kalıcılık / diğer alanlarla sınırlar

| Ne | Nerede | Kalıcı mı |
| --- | --- | --- |
| Normal lane backlog'u ve epoch | `ILaneStore` (SQLite/Postgres: `lane_state`, `lane_task`) | Evet |
| Sync match edilen iş | Hiçbir yerde (dispatch kaydı silinir, flow'da started) | — |
| Sticky lane backlog'u | `StickyLaneStore` (bellek) | Hayır; kaybında turn'ün ScheduleToStart alarmı kurtarır |
| Bekleyen poller'lar, query ve Nexus görevleri, poller geçmişi, hızlar | `Lane` belleği | Hayır |
| Worker heartbeat'leri | `WorkerRegistry` belleği | Hayır; sahiplik değişince sonraki heartbeat'lerle dolar |

Çağıranlar ve çağrılanlar:

- Girdi: `DispatchProcessor` → `IDispatchSink` (`RoutedDispatchSink`) → `Lane.OfferAsync`
  ([04](04-cell-kuyruklar.md)); uzaktan `NodeServiceEndpoint.OfferTask`.
- Poll: `WorkflowServiceEndpoint.PollLaneAsync` → `LaneRegistry.Get(key).PollAsync`.
- Başlatma: `FlowTaskStarter` → `FlowEngine.UpdateAsync` ([05](05-flow-cekirdek.md)); uzaktan `PeerClients.StartAsync` →
  `NodeServiceEndpoint.StartTask`.
- Yaşam döngüsü: `LaneController` (üyelik), `NamespacePurger` (`RemoveRealm`, `ILaneStore.DeleteRealmAsync`),
  `SeyirNode.BeginDrain`.
- Dispatch'in `LaneUnavailableException`'ı task queue'yu bekleme süresine alır (5 sn'den iki katına, en çok 5 dk;
  [QueueProcessors.cs:156](../../src/Seyir.Core/Queues/QueueProcessors.cs#L179)); `LaneBusyException` almaz.

## 7. Yapılandırma ve sınırlar

`LaneOptions` ([Lane.cs:75](../../src/Seyir.Core/Lanes/Lane.cs#L76)); düğümde `SeyirNodeOptions.Lanes` (varsayılan
`new()`; `Seyir.Server` yapılandırmadan yalnızca `PollerScaling`'i (`Seyir:PollerScaling:Enabled`) ve `Fairness`'ı
(`Seyir:Matching:Fairness`) okur). Namespace
yeteneklerindeki otomatik katılım (`PollerAutoscalingAutoEnroll`) `SeyirNodeOptions.PollerAutoscalingAutoEnroll`'dan
(`Seyir:PollerScaling:AutoEnroll`, varsayılan açık; yalnızca `PollerScaling` açıkken bildirilir): poller ayarı verilmemiş
worker'lar (SDK .NET 1.22+, Go 1.47+, Java 1.38+, Python 1.36+) sabit poller yerine önerilerle ölçeklenir.

| Seçenek | Varsayılan | Anlamı |
| --- | --- | --- |
| `MaxInMemoryBacklog` | 1000 | Bellekte tutulan en çok backlog işi; fazlası store'da bekler. |
| `BacklogReadBatch` | 100 | Store'dan tek okumada okunan iş. |
| `StartAttempts` | 2 | Belirsiz sonuçlu başlatmanın aynı poll kimliğiyle deneme sayısı. |
| `StoreWriteTimeout` | 10 sn | Tek store yazısının (toplu ekleme ya da toplu silme) süre sınırı; çağıranın iptalinden bağımsız. |
| `MaxPendingAppends` | 250 | Yazılmayı bekleyen en çok iş; dolunca `LaneBusyException`. |
| `DeleteCoalesceDelay` | 50 ms | Az sayıda silmeyi biriktirme beklemesi. |
| `MaxAppendBatch` | 100 | Tek yazıda eklenen en çok iş. |
| `MaxDeleteBatch` | 500 | Tek yazıda silinen en çok iş. |
| `MaxPollTimeout` | 5 dk | Kabul edilen en uzun long poll. |
| `MaxPendingQueries` | 1000 | Lane başına bekleyen query ve Nexus görevi. |
| `QueryPollerUnavailableWindow` | 20 sn | "Yakın zamanda poller yok" penceresi. |
| `PollerHistoryTtl` / `MaxPollerHistory` | 5 dk / 1000 | Gözlemde poller geçmişi. |
| `PollerScaling` | açık | Poll yanıtlarına poller ölçekleme önerisi (§4.4); `Seyir:PollerScaling:Enabled` ile kapatılır. |
| `PollerScalingTaskAge` | 200 ms | Bundan uzun beklemiş iş poller artırma önerir (Temporal: `matching.pollerScalingMinimumBacklog`). |
| `PollerScalingWaitTime` | 1 sn | Senkron eşleşmeyi bundan uzun bekleyen poll azaltma önerir (Temporal: `matching.pollerScalingWaitTime`). |
| `PollerScalingDecisionsPerSecond` | 10 | Worker başına saniyedeki en çok karar (Temporal: `matching.pollerScalingDecisionsPerSecond`). |
| `Fairness` | kapalı | Aynı seviyede fairness anahtarları arasında ağırlıklı paylaşım (§4.11); `Seyir:Matching:Fairness`. |
| `MaxFairnessKeys` | 10 000 | Fairness'ta seviye başına izlenen en çok anahtar (§4.11). |
| `PriorityEnabled` | null (açık) | Öncelik ve fairness sıralaması açık mı; `SeyirHost` küme biçim düzeyine bağlar (`RecordFormats.LanePriority`). Kapalıyken her iş seviye 3'e pass 0 ile. |
| `UnavailableRetryDelay` | 500 ms | Flow'unun sahibine ulaşılamadığı için başlatılamayan backlog işi bu süre atlanır, sonra yeniden denenir. |
| `OwnerHoldRecheck` | 5 sn | Run'ın sahibi işi durdurulmuş bulduğu halde bu düğümün kuralları durdurmuyorsa park edilen işler bu süre sonra yeniden okunur ([18](18-workflow-kurallari.md)). |
| `PollerScalingAddToDispatchRatio` | 1,2 | Eklenen/verilen oranı bunu aşınca artırma (Temporal: `matching.pollerScalingTaskAddToDispatchRatio`). |

Sabitler: `LaneRegistry.StickyPollerWindow` 10 sn, `StickyIdleTimeout` 2 dk, `StickyHandOffLimit` 10 sn,
`MaxDescribedBacklog` 100 000; `Lane.MaxUnavailableSkips` 3; `LanePartitions.Count` 1;
`FlowTaskStarter.MaxTurnHistoryPage` 1000; `SeyirNodeOptions.LongPollTimeout` 55 sn; `NotOwnedPollWait` 1 sn;
`LaneRecheckInterval` 10 sn; `PeerClients` `OfferTimeout` 30 sn, `StartTimeout` 10 sn, `StartSafetyMargin` 2 sn;
`NodeServiceEndpoint.StartLimit` 10 sn. `WorkerRegistryOptions`: TTL 5 dk, realm başına 10 000 worker, süpürme 30 sn.
Yapılandırma anahtarları: `Seyir:StickyExecution` (sticky'yi kapatır), `Seyir:Metrics:BreakdownByTaskQueue`.

## 8. Testler

| Test dosyası | Kapsam |
| --- | --- |
| [tests/Seyir.Engine.Tests/LaneTests.cs](../../tests/Seyir.Engine.Tests/LaneTests.cs) | Gerçek SQLite store ve motorla: sync match, kalıcı backlog, soğuk registry'nin backlog'u bulması, tekrar dispatch'in düşmesi, `Refresh`/`Recheck`, bölüm adları, query'ler, sticky (kısmi history, normal kuyruğa düşme, devretme, boşta atma, epoch'un yeniden kullanılmaması). |
| [tests/Seyir.Engine.Tests/LaneBacklogWriteTests.cs](../../tests/Seyir.Engine.Tests/LaneBacklogWriteTests.cs) | Toplu ekleme ve silme: silmenin poll'u bekletmemesi, toplu silme, eşzamanlı tekliflerin tek yazıda gitmesi, silinmeden yeniden okunan işin iki kez verilmemesi, iptal edilen teklifin yazılmaması, silmenin yavaş eklemeyi beklememesi, dolu kuyruğun `LaneBusyException` vermesi. |
| [tests/Seyir.Engine.Tests/LaneDescribeTests.cs](../../tests/Seyir.Engine.Tests/LaneDescribeTests.cs) | Poller geçmişi sırası, TTL ve sınır. |
| [tests/Seyir.Engine.Tests/LanePollerScalingTests.cs](../../tests/Seyir.Engine.Tests/LanePollerScalingTests.cs) | Poller ölçekleme önerisi: backlog yaşı ve eklenen/verilen oranı (asgari örnek, bayatların sayılması) +1, uzun bekleyen senkron eşleşme -1, worker başına hız sınırı, kapatma. SDK düzeyinde `TaskQueueTests.Polls_carry_poller_scaling_suggestions_and_autoscaling_workers_run`. |
| [tests/Seyir.Engine.Tests/LaneRoutingTests.cs](../../tests/Seyir.Engine.Tests/LaneRoutingTests.cs) | Uzak sahibe bölümle teklif, sahipsiz teklifin geçici hata olması, `LaneController`. |
| [tests/Seyir.Core.Tests/Workers/WorkerRegistryTests.cs](../../tests/Seyir.Core.Tests/Workers/WorkerRegistryTests.cs) | Heartbeat yerine geçme, süre, sorgu, sayfalama, kapasite, geç gelen eski heartbeat, süpürme. |
| [tests/Seyir.Sdk.Tests/MultiNodeTests.cs](../../tests/Seyir.Sdk.Tests/MultiNodeTests.cs) | İki düğümde task queue ve flow'ların farklı düğümlerde olması, devralma. |
| bench `Core` kategorisi | "lane eşleşmesi (bekleyen poll'a ve backlog'dan)" (README). |

Çalıştırma: `dotnet test --solution Seyir.slnx` (README). Tek alan için ör.
`dotnet test tests/Seyir.Engine.Tests --filter "FullyQualifiedName~Lane"` ve
`dotnet test tests/Seyir.Core.Tests --filter "FullyQualifiedName~WorkerRegistry"` (filtre biçimi standart `dotnet test`
filtresi; bu ortamda koşturulmadı).

## 9. Değişiklik yaparken dikkat

- **Kilit sırası:** `_lock` altında `await` yok; `_io` alındıktan sonra `_lock` alınabilir, tersi yasak. Silici `_io`
  almaz; `_io` gerektiren tek yolu (epoch tutmadığında `ResetIo`) kendi süre sınırlı beklemesiyle alır.
- **Başlatma sonrası iptal:** İş flow'da başladıktan sonra yanıt yolunu çağıranın iptaline bağlamayın (`FlowTaskStarter`
  30 sn'lik kendi süresini, `PeerClients.StartAsync` `CancellationToken.None` kullanır). Aksi halde iş kimseye verilmeden
  zaman aşımına düşer.
- **Bölüm sayısını artırmak:** `LanePartitions.Count` sabit 1. Artırmak için en az: poll'un iş bulamadığı bölümden
  diğerlerine iletilmesi (Temporal: partition forwarding; kodda yok), `KeyOf`'un her çağrıda `Pick()` yaptığı için
  dispatch'te bölüm seçiminin tutarlılığı, `DescribeKindAsync`/`ListTaskQueuePartitions` zaten bölümler üzerinde döner.
  İlk düğüm bölümü seçer ve iletilen istekte taşır; alıcı yeniden seçmemeli.
- **Yeni `ILaneStore` adapter'ı:** `AcquireAsync` epoch'u artırmalı, `AppendAsync`/`CompleteAsync` epoch tutmazsa hiçbir
  şey yazmamalı ve `false` dönmeli, `ReadAsync` yalnızca istenen subqueue'dan (`pass`, `task_no`) sırasıyla dönmeli,
  `CompleteAsync` tam anahtarla silmeli ve tekrarına dayanıklı olmalı.
  Sözleşme testleri `Seyir.Persistence.Conformance`'ta ([10](10-persistence.md), [13](13-test-altyapi.md)).
- **`LaneBusyException` sıralaması:** `LaneUnavailableException`'dan türediği için `catch` sıralamasında önce
  yakalanmalı (bkz. `DispatchProcessor.TryOfferAsync`, `NodeServiceEndpoint.OfferTask`).
- **Sticky lane'i `Get` ile yeniden almayın:** `StickyLane` dönen örneğe teklif edin.
- **Uzak lane'i açmayın:** Bir düğüm kendini sahip saymıyorsa `LaneRegistry.Get` çağırmamalı (epoch'u çalar).
- **Yeni lane türü (`LaneKind`):** `KeyOf`, `KindOf` (`TaskQueues.cs`), `PollLaneAsync`, sticky ayrımları ve
  `ILaneStore` adapter'larındaki `lane_kind` sütunu birlikte güncellenmeli.
- **Worker kaydı:** kalıcı değildir; kalıcı yapmak istenirse sahip değişiminde kaydın taşınması ve namespace silmede
  temizlik ([03](03-node-kume.md) `NamespacePurger`) eklenmeli.

## 10. Bilinen eksikler

- Her task queue tek bölümdür; yapı çok bölüme hazır ama partition forwarding yok (README "Task queue",
  [LanePartitions.cs](../../src/Seyir.Core/Lanes/LanePartitions.cs#L5) yorumu).
- `DescribeTaskQueue`: backlog yaklaşıktır, backlog yaşı verilmez; sürümlü worker yok, istenen build ID'leri boş döner.
- Worker deployment ve versioning yok (`DeploymentOptions`, `VersioningBehavior` yok sayılır; README "Eksik
  özellikler").
- `DiagnoseTaskQueue` Nexus lane'ini kapsamaz.
- Worker heartbeat kaydı bellektedir; sahiplik değişince ya da düğüm yeniden başlayınca kayıt sonraki heartbeat'lerle
  dolana kadar eksik görünür.
- Sticky kuyruklar bellektedir; düğüm çökerse işler sticky süresi dolunca normal kuyruğa geçer (bir kez tam replay).
- Dispatch sırası: sahibine ulaşılamayan task queue işleri alarmla ertelenir, yanıt vermeyen sahip her denemede peer
  zaman aşımı (30 sn) kadar döngünün bir penceresini tutar (README "Dispatch sırası"). Dispatch pencereli işlendiği için
  ([04](04-cell-kuyruklar.md) §3) farklı flow'ların işleri lane'e gönderildikleri sırayla gelmeyebilir; aynı flow'unkiler
  sırayla gelir.
- Öncelik yalnızca backlog'da sıralar: bekleyen poller varken gelen iş hemen verilir (Temporal'da da senkron eşleşme
  önceliğe bakmaz). Fairness kapalıyken aynı seviyede sıra lane'e gelen sıradır, dispatch kuyruğundaki sıra değil
  (yukarıda).
- Fairness'ta ağırlık override'ları (Temporal: `UpdateTaskQueueConfig`), anahtar başına hız sınırları ve pass dither
  yok; anahtar sayaçları kalıcı değil (Temporal en sık anahtarları kaydeder), yeni sahipte bilinmeyen anahtarlar o andaki
  backlog'un arkasına girer (§4.11).
  Workflow'un önceliğini sonradan değiştiren `UpdateWorkflowExecutionOptions` yok.
- Fairness sayacı ve sınırları (bilinçli tasarım, §4.11): lane yeni sahibe geçince ya da anahtar tablosu sıfırlanınca
  yeni işler devralınan backlog'un arkasına girer (o süre için sıra geliş sırasına döner); `Passes` lane ve seviye başına
  10 000 anahtara kadar bellekte tutulur. Tablo doluyken her taramada çok az anahtar unutulabiliyorsa her yeni anahtar
  `_lock` altında tabloyu baştan tarar (`ForgetKeysLocked`; ancak hiç yer açılmazsa tablo sıfırlanır). Anahtarın pass'i
  yazıdan önce ilerler: başarısız yazı tekrarlanınca iş biraz daha geriye düşer (anahtar içi sıra korunur).
- Fairness'ta bellek doluyken okuma konumunun altına düşen her yazı (yeni anahtarın işi) seviyenin bellekteki daha büyük
  işlerini atıp yeniden okutur (`RewindLocked`); yoğun yeni anahtar akışında bu `_io` üzerinde ek okuma demektir.
  Geri çekilme `_held`'deki ve başlatılmakta olan işleri bilmez: yeniden okunan kopyası ikinci kez tutulabilir ya da
  backlog'a dönebilir (motor ikinci başlatmayı bayat sayar), park edilmiş işler yeniden okununca park sayacı fazla sayar.
  `ReturnToBacklog` ve tutulan işlerin bırakılması işi sona eklediğinden bellekteki sıra fairness'ta tam sıralı
  olmayabilir; yalnızca anahtarlar arası paylaşım biraz bozulur, anahtar içi sıra korunur.
- Bekletilen iş (`TaskStartUnavailableException`) için uyanma zamanı yalnızca bekletmeden sonra kayıt olan bekleyenlere
  verilir: o bekleyen başka işle eşleşir ya da poll'u biterse, sessiz bir lane'de bekletilen iş yeni bir poll ya da iş
  gelene kadar (en çok long poll süresi) bekleyebilir. Tutulan (bilinmeyen türdeki) işlerin de zamanlayıcısı yok.
- Boş bir üst seviye için yapılan okuma sonraki seviyelere baştan devam eder: derin bir seviye 3 backlog'unda zaten
  bellekte olan en çok 100 iş yeniden okunup atılabilir (her `StoreMayHaveMore` işaretinde bir kez, döngü değil).
- `UpdateActivityOptions` önceliği değiştirince iş yeni öncelikle yeniden dağıtılır ama eski kopya da geçerli kalır;
  önce başlatılan kopya kazanır (Temporal eski görevi damgasıyla geçersiz kılar).
- `LaneOptions` sunucu yapılandırmasından okunmuyor (`PollerScaling` dışında).
- Sticky poll yanıtları `backlog_count_hint` taşımıyor (SDK sticky/normal dengesinde kullanır).
- SDK öneri taşımayan boş yanıtta poller azaltır; Temporal'da boş yanıt yalnızca long poll süresi dolunca gelir. Seyir'in
  süre dolmadan dönen boş yanıtları (düğüm kapanıyor, lane'in sahibi bilinmiyor, senkron eşleşen iş bayattı) devir ve
  kapanışta poller'ları en aza indirebilir; iş birikince +1 önerileriyle geri büyür.
- Kademeli yükseltmede yeni düğüm poller ölçekleme yeteneğini ve otomatik katılımı bildirirken worker'ın lane'i eski
  düğümdeyse öneri gelmez: ölçeklemeye geçmiş worker boş yanıtlarda poller'ını en aza indirir ve yükseltme bitene kadar
  sabit 5 poller'dan yavaş kalır (bitince önerilerle büyür). Bayraklar küme biçim düzeyine bağlanmadı (karar: şimdilik).
  SDK yetenekleri worker açılışında okur: `Seyir:PollerScaling:*` değişikliği çalışan worker'lara yeniden başlatınca yansır.
