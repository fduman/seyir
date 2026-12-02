# 01 — Genel bakış, Temporal'a giriş ve sözlük

## Seyir nedir?

Seyir, .NET 11 ile yazılmış, **Temporal sunucusunun yerine geçebilen** dayanıklı bir iş akışı (durable execution)
motorudur. Resmî Temporal SDK'ları (Go, Java, .NET, Python, TypeScript) Seyir'e, bir Temporal sunucusuna bağlanır gibi
bağlanır. Tel protokolü Temporal'ın `WorkflowService` gRPC API'sidir. Buna karşılık iç adlar, şema ve mimari
Seyir'e aittir: Temporal'ın Go kodunun birebir çevirisi değil, davranışını izleyen ayrı bir tasarımdır. Bilinçli
olarak port edildiği belirtilen kısım schedule takvim motorudur ([09](09-schedule.md)).

Seyir'i Temporal sunucusundan ayıran başlıca tasarım kararları:

| Konu | Temporal sunucusu | Seyir |
| --- | --- | --- |
| Servisler | frontend, history, matching, worker ayrı servisler (aynı binary'de de çalışabilir) | Her düğüm her şeyi yapar: API, cell'ler (history), lane'ler (matching) |
| Koordinasyon | Ringpop (gossip) üyelik, Cassandra/SQL | Yalnızca paylaşılan veritabanı: heartbeat tablosu + epoch fencing, ek servis yok |
| Depolar | Cassandra, MySQL, PostgreSQL, SQLite; ayrı visibility deposu (Elasticsearch olabilir) | SQLite ya da PostgreSQL; görünürlük aynı veritabanında |
| Schedule | Sistem workflow'u olarak çalışan scheduler; yeni sürümlerde CHASM tabanlı scheduler | Özel tür bir flow, history olayı yazmaz ([09](09-schedule.md)) |
| Standalone activity | CHASM | Tek step'li, turn'süz özel tür bir flow ([06](06-flow-ozellikler.md)) |

---

## Temporal'a giriş: Seyir'i anlamak için gereken kadarı

Bu bölüm Temporal'ı az bilen biri içindir. Burada geçen kavramlar wiki boyunca kullanılır.

### Temel fikir: kod çöküşte kaybolmaz

Normal bir programda süreç çökerse yerel değişkenler, bekleyen `await`'ler ve "şu adımı yapmıştım" bilgisi kaybolur.
Temporal'da iş akışını sıradan kod olarak yazarsın (`await ChargeCardAsync(); await Workflow.DelayAsync(3 gün); await
ShipAsync();`). Sunucu bu kodun **ne yaptığının kaydını** tutar. Worker süreci çökerse başka bir worker kodu baştan
çalıştırır. Önceden olan her şeyin sonucu kayıttan okunduğu için kod kaldığı yere gelir (**replay**). Bunun çalışması
için workflow kodunun **deterministik** olması gerekir: aynı geçmişle aynı kararları vermeli; doğrudan saat,
rastgele sayı ya da ağ çağrısı kullanmamalı.

### Roller

```mermaid
graph LR
    Client[Client<br/>uygulamanın başlatan kodu] -->|StartWorkflow, Signal, Query| Server
    subgraph Server[Temporal sunucusu = Seyir]
      Hist[(History<br/>olay geçmişi)]
      TQ[Task queue'lar]
    end
    Worker[Worker süreci<br/>workflow + activity kodu] -->|Poll*TaskQueue| TQ
    Worker -->|Respond*Completed| Server
```

- **Client:** workflow başlatır, signal/query/update gönderir, sonucu bekler. SDK'daki `TemporalClient`.
- **Worker:** senin workflow ve activity kodunu çalıştıran süreç. Sunucuya sürekli "bana iş var mı?" diye sorar (poll).
- **Sunucu:** kodu kendisi çalıştırmaz. Durumu saklar, zamanlayıcıları tutar, işleri worker'lara dağıtır.

### Workflow, run, history

- **Workflow execution:** bir iş akışının çalışan örneği. `WorkflowId` (kullanıcının verdiği iş kimliği, ör.
  `order-42`) ve `RunId` (sunucunun verdiği UUID) ile tanımlanır. Bir WorkflowId altında zamanla birden çok **run**
  olabilir (yeniden deneme, continue-as-new, cron).
- **History (olay geçmişi):** run'da olan her şeyin sıralı, değişmez olay listesi: `WorkflowExecutionStarted`,
  `WorkflowTaskScheduled`, `ActivityTaskScheduled`, `ActivityTaskCompleted`, `TimerFired`, `WorkflowExecutionSignaled`,
  `WorkflowExecutionCompleted`… Replay bu listeyle yapılır. Her olayın artan bir `EventId`'si vardır.
- **Mutable state:** sunucunun history'den türettiği, hızlı erişim için tuttuğu güncel durum (bekleyen activity'ler,
  timer'lar, workflow task durumu…). Seyir'de bunun karşılığı flow'un **durumu**dur (kalıcı `FlowInfo` kaydı ve onu işleyen `FlowMachine`).

### Workflow task ve command

Workflow kodu, sunucuyla **workflow task** denen turlar üzerinden konuşur:

1. Bir şey olur (workflow başladı, activity bitti, timer çaldı, signal geldi). Sunucu history'ye
   `WorkflowTaskScheduled` yazar ve task'ı workflow'un task queue'suna koyar.
2. Worker poll eder (`PollWorkflowTaskQueue`) ve task'ı alır. Sunucu `WorkflowTaskStarted` yazar. Worker o run'ın
   history'sini alır ve kodu bir sonraki `await`'e kadar ilerletir. Run worker'ın önbelleğinde yoksa history'nin
   tamamı gelir ve kod baştan replay edilir; task sticky kuyruktan geliyorsa yalnızca yeni olaylar gelir (aşağıda).
3. Kodun istedikleri **command** olarak döner: `ScheduleActivityTask`, `StartTimer`, `CompleteWorkflowExecution`,
   `StartChildWorkflowExecution`, `SignalExternalWorkflowExecution`… (`RespondWorkflowTaskCompleted`).
4. Sunucu `WorkflowTaskCompleted` yazar ve her command'ı karşılık gelen olaya çevirir (`ActivityTaskScheduled`,
   `TimerStarted`…). Gerekiyorsa activity task'ları ve timer'ları kurar.

Bir run'da aynı anda en çok bir workflow task açık olabilir. Task sürerken gelen olaylar (ör. signal) bekletilir
(**buffered events**) ve task bitince yazılır. Bu olaylar yeni bir workflow task'ı tetikler. Seyir bu tura **Turn**
der.

Workflow task başarısız olursa (worker hata bildirir ya da zaman aşımı) Temporal `WorkflowTaskFailed`/`TimedOut` yazar
ve task'ı yeniden dener. Art arda tekrar eden denemeler **transient** workflow task olarak yürür: bunların
`Scheduled`/`Started` olayları task başarıyla tamamlanana kadar history'ye yazılmaz, böylece sürekli patlayan bir task
history'yi şişirmez. Seyir'de bu optimizasyon yoktur; her başarısız turn history'ye girer
([14 §6](14-uctan-uca-akislar.md#6-turnün-tamamlanması-ve-komutlar)).

```mermaid
sequenceDiagram
    participant C as Client
    participant S as Sunucu (Seyir)
    participant W as Worker
    C->>S: StartWorkflowExecution
    S->>S: history: Started, WorkflowTaskScheduled
    W->>S: PollWorkflowTaskQueue (long poll)
    S-->>W: workflow task + history
    S->>S: WorkflowTaskStarted
    W->>S: RespondWorkflowTaskCompleted [ScheduleActivityTask]
    S->>S: WorkflowTaskCompleted, ActivityTaskScheduled
    W->>S: PollActivityTaskQueue
    S-->>W: activity task (input)
    W->>S: RespondActivityTaskCompleted (sonuç)
    S->>S: ActivityTaskStarted + ActivityTaskCompleted, WorkflowTaskScheduled
    W->>S: PollWorkflowTaskQueue
    S-->>W: workflow task (yeni olaylar)
    W->>S: RespondWorkflowTaskCompleted [CompleteWorkflowExecution]
    S->>S: WorkflowTaskCompleted, WorkflowExecutionCompleted
    C->>S: GetWorkflowExecutionHistory (long poll, sonucu bekler)
    S-->>C: sonuç
```

### Activity

**Activity**, yan etkisi olan gerçek işi (HTTP çağrısı, veritabanı, e-posta) yapan sıradan koddur. Deterministik
olması gerekmez, ama yeniden denenebileceği için idempotent olması iyi olur. Sunucu tarafında:

- **Retry policy:** başarısız denemeler artan aralıklarla yeniden denenir (initial interval, backoff coefficient,
  maximum interval, maximum attempts, non-retryable error types).
- **Dört zaman aşımı:** *ScheduleToStart* (kuyrukta bekleme), *StartToClose* (tek deneme), *ScheduleToClose* (bütün
  denemeler), *Heartbeat* (uzun activity'nin "hâlâ yaşıyorum" bildirimleri arası en uzun süre).
- **Heartbeat:** uzun activity'ler `RecordActivityTaskHeartbeat` ile ilerleme ayrıntısı gönderir; iptal bilgisi de
  bu yanıtla döner.
- Temporal'da yeniden denemeler history'ye ayrı olay olarak yazılmaz; yalnızca son sonuç (`ActivityTaskCompleted`/
  `Failed`/`TimedOut`) yazılır. `ActivityTaskStarted` olayı da activity başladığı anda değil, sonuçla birlikte yazılır
  (son denemenin bilgisini taşır). Seyir de böyledir.
- **Local activity:** worker'ın kendi içinde, sunucuya task olarak gitmeden çalıştırdığı kısa activity. Sunucu yalnızca
  `RecordMarker` command'ıyla bir marker olayı görür.

### Task queue ve poll

**Task queue**, worker'ların iş çektiği adlandırılmış kuyruktur (ör. `orders`). Workflow task'ları ve activity
task'ları ayrı türdür ama aynı adı paylaşabilir. Worker **long poll** yapar: istek, iş gelene kadar ya da ~60 sn
dolana kadar açık kalır.

- **Sync match:** iş geldiğinde bekleyen bir poller varsa iş ona doğrudan verilir, veritabanına yazılmaz. En hızlı yol budur.
- **Backlog:** bekleyen poller yoksa iş kalıcı olarak kuyruğa yazılır, poller gelince oradan okunur.
- **Sticky queue:** worker, bir run'ın durumunu belleğinde (cache) tutar. Bir sonraki workflow task'ı o worker'ın
  kendine özel kuyruğuna gönderilirse tüm history yerine yalnızca yeni olaylar gider, replay gerekmez. Worker belli
  sürede almazsa task normal kuyruğa döner.
- Temporal'da bunları **matching** servisi yürütür. Seyir'de karşılığı **Lane**'lerdir ([07](07-lanes-workers.md)).

### Workflow'a dışarıdan dokunmak

| Kavram | Ne işe yarar | History'ye yazılır mı |
| --- | --- | --- |
| **Signal** | Çalışan workflow'a eşzamansız mesaj ("ödeme onaylandı") | Evet: `WorkflowExecutionSignaled` |
| **Query** | Workflow'un durumunu salt okunur sorma; worker kodu replay edip cevaplar | Hayır |
| **Update** | Senkron, doğrulanabilir istek-cevap (signal + sonuç). Kabul edilirse `UpdateAccepted`, bitince `UpdateCompleted` | Kabul edilirse evet |
| **Cancel** | Workflow'dan kibarca durmasını ister; kod iptali yakalayıp temizlik yapabilir | Evet |
| **Terminate** | Workflow'u zorla bitirir; kod çalışmaz | Evet |
| **Reset** | Run'ı geçmişindeki bir workflow task sonuna geri sarar, oradan yeni run başlatır | Yeni run |

### Run zincirleri

- **Continue-as-new:** workflow kendini bitirip aynı WorkflowId ile yeni bir run başlatır (history çok büyümesin diye).
- **Retry (workflow düzeyi):** başarısız run'ın yeni run'la yeniden denenmesi.
- **Cron:** `CronSchedule` verilmiş workflow her tetiklenmede yeni run doğurur.
- **Child workflow:** bir workflow'un başlattığı alt workflow. Ebeveyn kapanınca child'a ne olacağını
  `ParentClosePolicy` belirler (Terminate, RequestCancel, Abandon).
- **Schedule:** cron'un gelişmiş hâli; sunucudaki ayrı bir nesnedir, workflow'ları takvime göre başlatır ([09](09-schedule.md)).

### Namespace, visibility, search attribute

- **Namespace:** kiracı/izolasyon birimi. Her workflow bir namespace'e aittir. Saklama süresi (retention), yani
  kapanmış run'ların ne kadar tutulacağı, namespace'e göre belirlenir.
- **Visibility:** "şu namespace'teki çalışan workflow'ları listele" gibi sorgular için tutulan, run başına bir
  satırlık özet. Temporal'ın SQL benzeri bir filtre dili vardır (`WorkflowType = 'X' AND ExecutionStatus = 'Running'`).
- **Search attribute:** workflow'a eklenen, sorgulanabilir tipli alan (Keyword, Text, Int, Double, Bool, Datetime,
  KeywordList).
- **Memo:** sorgulanamayan, listede gösterilen ek veri.

### Sunucunun içi (Seyir'in neyi karşıladığını görmek için)

- **History shard:** Temporal'da bütün workflow'lar sabit sayıda shard'a bölünür. Her shard'ı bir history düğümü
  sahiplenir ve o shard'ın workflow'larına yalnızca o yazar. Sahiplik `RangeID` ile fence'lenir: yeni sahip sayıyı
  artırır, eski sahibin yazıları reddedilir. **Seyir'de karşılığı: Cell + Epoch.**
- **Transfer/timer queue:** shard içi görev kuyrukları. Transfer, "hemen yap" işleridir (activity task'ı matching'e
  gönder, signal'ı başka workflow'a teslim et; visibility güncellemeleri yeni sürümlerde ayrı bir visibility queue'dadır). Timer ise "şu zamanda yap" işleridir (timer
  çaldı, zaman aşımı, retry bekleme). Bu görevler, mutable state yazısıyla **aynı transaction'da** yazılır (transactional
  outbox). **Seyir'de: Dispatch, Alarm, Relay ve Catalog kuyrukları** ([04](04-cell-kuyruklar.md)).

---

## Seyir sözlüğü

Kodda kullanılan Seyir adları ve Temporal karşılıkları. Wiki'nin geri kalanı bu adları kullanır.

| Seyir terimi | Kodda | Temporal karşılığı | Kısaca |
| --- | --- | --- | --- |
| **Flow** | `FlowEngine`, `FlowMachine`, `FlowRef` | Workflow execution (ve schedule, standalone activity) | Bir run'ın durumu ve onu işleyen makine |
| **FlowRef** | `Identity.cs` | WorkflowId + RunId (+ namespace) | `(RealmId, FlowId, RunId)` |
| **Realm** | `RealmId`, `NamespaceRegistry` | Namespace | Kiracı alanı. API'de "namespace", çekirdekte "realm" |
| **Cell** | `CellId`, `CellContext` | History shard | Flow'ların bölündüğü mantıksal bölüm (varsayılan 16, küme kurulunca sabit) |
| **Epoch** | `Epoch` | Shard `RangeID` | Cell kirasının nesli; yanlış sahibin yazılarını reddetmek için |
| **Kira (lease)** | `CellContext` | Shard ownership | Bir düğümün bir cell'i sahiplenmesi |
| **Journal** | `JournalStore`, `JournalReader` | History (olay geçmişi) | Olaylar journal **düğümleri** hâlinde saklanır; reset'te dal çatallanır |
| **Turn** | `CompleteTurn`, `InlineTurn` | Workflow task | Worker'ın bir karar turu |
| **Step** | `StepInfo`, `FlowMachine.StepOperations` | Activity (sunucudaki kaydı) | Activity'nin zamanlanması, denemeleri, zaman aşımları |
| **Runner** | (yorumlarda) | Worker | Turn ve step'leri çalıştıran SDK süreci |
| **Lane** | `Lane`, `LaneRegistry` | Task queue (+ matching servisi) | Poller'ların beklediği, işlerin eşleştiği kuyruk |
| **Sticky lane** | `StickyLaneStore` | Sticky task queue | Worker'a özel, bellekte tutulan kuyruk |
| **Inbox** | `FlowMachine` (`_inbox`) | Buffered events | Turn sürerken gelen ve bekletilen olaylar |
| **Dispatch kuyruğu** | `CellQueueKind.Dispatch` | Transfer queue (matching'e giden task'lar) | Turn/step'i lane'e ulaştırır |
| **Alarm kuyruğu** | `CellQueueKind.Alarm` | Timer queue | Timer, zaman aşımı, retry bekleme, silme, schedule uyanması |
| **Relay** | `FlowRelay`, `CellQueueKind.Relay` | Transfer queue'nun signal/cancel/child/kapanış task'ları | Bir flow'dan diğerine teslim |
| **Catalog** | `CatalogStore`, `CellQueueKind.Catalog` | Visibility (ve visibility queue) | Listeleme/sorgu kaydı |
| **Park edilmiş task** | `ParkedQueueKind` | DLQ benzeri | Art arda işlenemeyen kuyruk görevi |
| **Node / düğüm** | `SeyirNode` | Sunucu süreci (bütün servisler bir arada) | |
| **Halka** | `CellRing` | Ringpop hash ring | Cell ve lane'leri düğümlere dağıtan consistent hashing |
| **Port** | `src/Seyir.Core/Ports/*` | Persistence interface'leri | Çekirdeğin dış dünyayla sözleşmesi |
| **Speculative turn** | `FlowMachine.Speculative` | Speculative workflow task | Yalnızca bellekte duran, update için açılan turn |

## Bir isteğin büyük resmi

```mermaid
sequenceDiagram
    participant SDK
    participant API as WorkflowServiceEndpoint<br/>(herhangi bir düğüm)
    participant Own as Cell sahibi düğüm<br/>FlowEngine/FlowMachine
    participant DB as Store
    participant Q as Cell kuyrukları
    participant L as Lane sahibi düğüm<br/>Lane
    SDK->>API: StartWorkflowExecution
    API->>Own: cell sahibine ilet (gerekirse peer gRPC)
    Own->>DB: flow + journal + dispatch görevi (tek transaction, epoch koşullu)
    Own-->>SDK: RunId
    Q->>L: dispatch işleyicisi turn'ü lane'e gönderir
    SDK->>L: PollWorkflowTaskQueue (lane sahibine iletilir)
    L->>Own: FlowTaskStarter: turn'ü "started" yap
    L-->>SDK: workflow task
```

Ayrıntılı uçtan uca akışlar için bkz. [14-uctan-uca-akislar.md](14-uctan-uca-akislar.md).

## Nereden başlamalı?

Okuma sırası için [00-index.md](00-index.md) sayfasına bak. Kısaca: önce bu sayfa ve [02](02-proje-yapisi.md), sonra
çekirdeğin kalbi [05](05-flow-cekirdek.md), ardından ölçek ve dayanıklılık için [04](04-cell-kuyruklar.md) ve
[03](03-node-kume.md).
