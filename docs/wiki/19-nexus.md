# 19 — Nexus

Nexus, Temporal'da bir workflow'un **başka bir namespace'teki** işlemi (operation) adıyla çağırmasıdır. Çağıran taraf
işlemin hangi namespace'te, hangi task queue'da çalıştığını bilmez; yalnızca bir **endpoint** adı bilir. Endpoint, küme
genelinde kayıtlı bir addır ve bir hedefe bağlanır: bir namespace ve task queue (worker hedefi) ya da dış bir HTTP adresi.
İşlemi hedef task queue'yu dinleyen worker'daki Nexus handler'ı yapar. Handler hemen sonuç dönebilir (eşzamanlı işlem) ya da
bir workflow başlatıp sonucu o bitince bildirebilir (eşzamansız işlem, §5).

## 1. Durum

Worker hedefli endpoint'ler, eşzamanlı ve eşzamansız işlemler ve iptal tamam. Yapılmayanlar §9'da.

| Parça | Durum |
| --- | --- |
| Endpoint kaydı (bu sayfa, §2) | Var: depo, önbellek, yönetim RPC'leri, arayüz listesi |
| `StartWorkflowExecution.OnConflictOptions` ve linkler | Var: [05](05-flow-cekirdek.md) (handler'ın başlattığı workflow'un çakışmada paylaşılması) |
| Nexus task queue'su (`PollNexusTaskQueue`, `RespondNexusTask*`) | Var (§3): lane, iç teslim, worker RPC'leri |
| `ScheduleNexusOperation` komutu | Var (§4): çağrı, yeniden deneme, süreler, eşzamanlı sonuç |
| `RequestCancelNexusOperation` komutu | Var (§4.6): istek handler'a iletilir, dört SDK iptal türü |
| Tamamlanma geri çağrıları (`CompletionCallbacks`), eşzamansız işlemin sonucu | Var (§5): yalnızca küme içi adres (`temporal://system`) |
| `DescribeWorkflowExecution`, reset, metrikler, teşhis | Var (§6) |
| Arayüz | Endpoint listesi; workflow sayfasında işlemler, bekleyen işlemler ve geri çağrılar ([12](12-host-gozlem-ui.md)) |
| `GetSystemInfo` `capabilities.nexus` | Açık; küme biçim düzeyi 8 gelene kadar (kademeli yükseltme) kapalı |

## 2. Endpoint kaydı

### 2.1 Anahtar dosyalar

| Dosya | Sorumluluk |
| --- | --- |
| [NexusEndpointStore.cs](../../src/Seyir.Core/Ports/NexusEndpointStore.cs) | `INexusEndpointStore` portu ve sonuç tipleri |
| [NexusEndpointRegistry.cs](../../src/Seyir.Core/Nexus/NexusEndpointRegistry.cs) | `NexusEndpoint`, bellekteki liste ve yazılar |
| [nexus.proto](../../protos/seyir/persistence/v1/nexus.proto) | `NexusEndpointData`: açıklama, hedef, zamanlar |
| [OperatorServiceEndpoint.Nexus.cs](../../src/Seyir.Features/WorkflowApi/OperatorServiceEndpoint.Nexus.cs) | Yönetim RPC'leri ve doğrulama |
| `PostgresNexusEndpointStore`, `SqliteNexusEndpointStore`, `MongoNexusEndpointStore` | Adapter'lar ([10](10-persistence.md), [17](17-mongodb.md)) |
| [NexusEndpoints.razor](../../src/Seyir.Ui/Components/Pages/NexusEndpoints.razor) | `/nexus`: liste; `Seyir:Ui:ReadOnly=false` iken oluşturma, düzenleme ve silme |

### 2.2 Depo

Her endpoint `nexus_endpoints` tablosunda bir satırdır: kimlik (UUIDv7), tekil ad, **satır sürümü** (ilk kayıtta 1, her
güncellemede +1) ve gövde. Worker hedefinin namespace'i **kimliğiyle** saklanır.

Ayrı, tek satırlık `nexus_endpoints_version` tablosu **tablo sürümünü** tutar (Temporal: `nexus_endpoints_partition_status`).
Invariant'lar:

- Değişiklik yazan her çağrı tablo sürümünü satırla aynı transaction'da bir artırır. Reddedilen yazı (`NameTaken`,
  `VersionMismatch`, `NotFound`) hiçbir şeyi değiştirmez.
- Yazılar sıralıdır: Postgres'te ve Mongo'da yazı önce sürüm satırını artırır (satır kilidi / WriteConflict), SQLite'ta tek
  yazar kapısı yeter. Ad ve sürüm denetimi bu yüzden aynı transaction'daki okumayla yapılabilir. Adın tekil indeksi ek güvencedir.
- `ListAsync` sürümü satırlardan **önce** okur: satırlar sürümden yeni olabilir, eski olamaz. Okuyan en kötü ihtimalle bir
  kez fazladan okur.

Tablolar şema adımı 6'dır (`0006_nexus_endpoints`, expand): eski düğümler tabloyu bilmez, kademeli yükseltmeyi etkilemez.

### 2.3 Bellekteki liste

[NexusEndpointRegistry](../../src/Seyir.Core/Nexus/NexusEndpointRegistry.cs) düğüm başına birdir (`SeyirNode.NexusEndpoints`).
Arka plan döngüsü yoktur; Nexus kullanmayan küme bu tabloları hiç okumaz.

- `FindAsync(ad)`: liste tazeyse depoya gitmez. `RefreshInterval` (5 sn) geçtiyse ya da liste geçersiz kılındıysa önce yalnızca
  tablo sürümü okunur, değiştiyse liste yenilenir.
- Bulunamayan ad listeyi beklemeden yeniden denetletir, düğüm başına en çok `MissRefreshInterval`'da (1 sn) bir.
- Depo okunamazsa son liste kullanılır (1 sn'de bir yeniden denenir). Hiç okunmadıysa hata çağırana geçer.
- `ListAsync` ve `GetAsync` (yönetim RPC'leri) her zaman depodan doğrulanır; depo yoksa hata verir.
- `FindVerifiedAsync(kimlik, ad)` (çağrının yolu): listede olmayan endpoint depodan doğrulanır, çünkü "yok" cevabı işlemi kalıcı olarak
  bitirir. Depo okunamazsa `RelayUnavailableException`: çağrı sonra yeniden denenir.
- Geçersiz kılma bir kuşak sayacıdır (`Invalidate`): değişiklikten önce başlamış bir okuma, sonra bitse de yeni listenin
  yerine geçmez.

Değişiklik yapan düğüm diğerlerine `RefreshMembership` iç RPC'siyle haber verir (`SeyirNode.NexusEndpointsChangedAsync`;
workflow kurallarıyla aynı haber, [03](03-node-kume.md)). Haber alan düğüm sonraki kullanımda sürümü denetler. Haber
kaybolursa değişiklik en geç `RefreshInterval` sonra görülür.

```mermaid
sequenceDiagram
    participant C as Yönetici
    participant A as Düğüm A
    participant D as Depo
    participant B as Düğüm B
    C->>A: CreateNexusEndpoint(orders)
    A->>D: sürüm +1 ve satır (tek transaction)
    A->>A: Invalidate
    A->>B: RefreshMembership (iç RPC)
    B->>B: Invalidate
    A-->>C: Endpoint (version 1)
    Note over B: sonraki kullanım
    B->>D: tablo sürümü
    B->>D: sürüm değişti, liste
```

### 2.4 Yönetim RPC'leri

`OperatorService`'in beş RPC'si; sınırlar, hata kodları ve mesajlar Temporal'ın `nexus_endpoint_client.go` dosyasınınkiler.

| RPC | Davranış |
| --- | --- |
| `CreateNexusEndpoint` | Ad kayıtlıysa `AlreadyExists` |
| `UpdateNexusEndpoint` | `version` satırınkiyle aynı olmalı, değilse `FailedPrecondition`; bilinmeyen kimlik `NotFound`; ad başkasınınsa `AlreadyExists` |
| `DeleteNexusEndpoint` | `version` pozitif olmalı ama karşılaştırılmaz (Temporal da karşılaştırmaz); bilinmeyen kimlik `NotFound` |
| `GetNexusEndpoint` | Kimlikle; yoksa `NotFound` |
| `ListNexusEndpoints` | Kimlik sırasıyla; sayfa varsayılanı 100, üst sınır 1 000; `name` verilirse sayfalama yok sayılır, en çok bir sonuç |

Doğrulama: ad 200 bayt ve `[a-zA-Z][a-zA-Z0-9-]*[a-zA-Z0-9]`; açıklama 20 000 bayt; dış adres 4 096 bayt, http ya da https;
task queue 1 000 bayt. Sorunların hepsi tek `InvalidArgument`'ta virgülle birleşir. Kayıtsız hedef namespace `FailedPrecondition`.

Hedefi bir endpoint olan namespace silinemez: `DeleteNamespace` `FailedPrecondition` döner (Temporal'ın varsayılanı).

Kademeli yükseltmede endpoint tablosunu (şema adımı 6) bekleyen bir contract adımı geciktirebilir. Tablo kurulana kadar
(`ClusterFormat.AppliedVersion`) beş RPC `FailedPrecondition` döner, `DeleteNamespace` endpoint denetimini atlar.

Temporal'dan bilinçli farklar:

- Güncelleme ilk kayıt zamanını korur (Temporal kaybeder).
- Namespace kaydı bulunamayan bir hedef listede kimliğiyle görünür; Temporal bütün listeyi `NotFound` ile reddeder.

## 3. Worker tarafı: Nexus task queue'su

Bir Nexus isteği, hedef task queue'yu `PollNexusTaskQueue` ile dinleyen worker'a verilir; worker handler'ı çalıştırıp
`RespondNexusTaskCompleted` ya da `RespondNexusTaskFailed` ile cevaplar. Bu görev **kalıcı değildir**: kaydı çağıranın
tarafındadır, burada yalnızca cevabı beklenen bir istektir (Temporal'da da matching'in belleğindedir). Yolda kaybolan
isteği çağıran, aynı `request_id` ile yeniden dener.

### 3.1 Akış

```mermaid
sequenceDiagram
    participant O as Çağıran (SeyirNode.OfferNexusAsync)
    participant L as Nexus lane'i (sahip düğüm)
    participant W as Worker
    W->>L: PollNexusTaskQueue
    O->>L: OfferNexus(NexusTask, timeout)
    L-->>W: istek, jeton, kalan süre başlıkları
    W->>L: RespondNexusTaskCompleted / Failed (jeton)
    L-->>O: cevap, handler hatası ya da süre aşımı
```

| Parça | Sorumluluk |
| --- | --- |
| [`SeyirNode.OfferNexusAsync`](../../src/Seyir.Features/Node/SeyirNode.cs#L523) | Lane'in yerini bulur: buradaysa doğrudan, değilse sahibine `OfferNexus` iç RPC'siyle verir |
| [`Lane.OfferNexusAsync`](../../src/Seyir.Core/Lanes/Lane.Offers.cs#L31) | Görevi bekleyen poller'a verir ya da sıraya koyar, cevabı bekler |
| [`WorkflowServiceEndpoint.PollNexusTaskQueue`](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Nexus.cs#L30) | Poll yanıtı, jeton (tür 4: realm, lane adı, görev kimliği) |
| [`WorkflowServiceEndpoint.AnswerNexusAsync`](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Nexus.cs#L152) | Cevabı jetondaki lane'in sahibine ulaştırır |

### 3.2 Kurallar

- Lane türü `LaneKind.Nexus`'tur ve yalnızca bellektedir ([07](07-lanes-workers.md)). Query ile aynı çekirdeği kullanır. Lane
  başına en çok `MaxPendingQueries` (1 000) görev cevap bekler, fazlası `LaneBusyException`.
- Sonuç üç türlüdür (`NexusOfferResult`): worker'ın cevabı, handler'ın hatası (`failure` ya da eski SDK'ların `error` biçimi)
  ya da süre aşımı. Süre aşımı, görevin bir worker'a verilip verilmediğini de söyler (`Delivered`).
- İstisna, isteğin worker'a **ulaşmadığı** ya da ulaştığının bilinmediği durumdur: sahip bilinmiyor, ulaşılamıyor ya da lane
  kapandı (`LaneUnavailableException`). Handler bu yüzden aynı isteği iki kez görebilir; `request_id` tekrarı ayırt ettirir.
- Poll yanıtı hazırlanırken poller gitmişse görev sıranın başına döner (`ReturnNexus`). Kapanan worker'ın poll'u istemcinin
  iptaliyle biter; `ShutdownWorker` ayrıca bir şey yapmaz.
- Başlıklar: `request-timeout` ve `Request-Timeout` (Java SDK ikincisini okur) isteğe, `operation-timeout` işlemin bütününe
  kalan süredir. Milisaniye olarak yazılır, görev verilirken hesaplanır. Düğümler arasında an değil süre taşınır: saat
  farkı karışmaz.
- Cevap bir kez kabul edilir. Geçersiz cevap (`InvalidArgument`: jetonsuz ya da 4 096 bayttan uzun jetonlu eşzamansız başlatma,
  JSON olmayan eski hata ayrıntısı, `NexusHandlerFailureInfo` taşımayan hata) görevi harcamaz. Süresi geçmiş ya da
  bilinmeyen görev `NotFound`.
- Poll'la gelen worker heartbeat'leri kayda işlenir (en iyi çaba).
- Kademeli yükseltmede lane'in sahibi Nexus'u bilmiyorsa poll boş döner (worker kalıcı hata almaz), teslim ise
  `LaneUnavailableException` olur.
- `DescribeTaskQueue` Nexus türü için poller'ları ve iş hızlarını verir; backlog hep 0'dır.

## 4. Çağıran taraf: workflow'dan işlem

### 4.1 Anahtar dosyalar

| Dosya | Sorumluluk |
| --- | --- |
| [FlowMachine.Nexus.cs](../../src/Seyir.Core/Flows/FlowMachine.Nexus.cs) | Komutun doğrulanması, işlem kaydı, sonuç olayları, yeniden deneme, süreler, reset'te katlama |
| [NexusOutboundHandler.cs](../../src/Seyir.Core/Nexus/NexusOutboundHandler.cs) | Giden kuyruktaki çağrıyı yapar; `INexusTransport` hedefe giden yoldur (`NexusTransport`, [LaneRouting.cs](../../src/Seyir.Features/Node/LaneRouting.cs)) |
| [NexusFailures.cs](../../src/Seyir.Core/Nexus/NexusFailures.cs) | Worker cevabının sonuca çevrilmesi, hata biçimleri, hangi hatanın yeniden deneneceği |
| [NexusLinks.cs](../../src/Seyir.Core/Nexus/NexusLinks.cs) | Temporal linkleri ile Nexus'un `temporal:///…` URL'leri arasında çeviri |
| [NexusCallOutcome.cs](../../src/Seyir.Core/Nexus/NexusCallOutcome.cs) | Bir denemenin sonucu: `Completed`, `Started`, `Failed`, `Canceled`, `Retry`, `TimedOut` |

### 4.2 Akış

```mermaid
sequenceDiagram
    participant W as Çağıran worker
    participant M as FlowMachine (çağıran cell)
    participant Q as Giden kuyruk (Outbound)
    participant H as NexusOutboundHandler
    participant T as Hedef Nexus lane'i
    W->>M: ScheduleNexusOperation komutu
    M->>Q: NexusOperationScheduled olayı, işlem kaydı, çağrı task'ı (tek yazı)
    Q->>H: CallAsync
    H->>M: işlemi ve zamanlama olayını oku (kilit tutulmaz)
    H->>T: OfferNexusAsync (en çok 10 sn)
    T-->>H: cevap, handler hatası ya da süre aşımı
    H->>M: RecordNexusOutcome
    M->>W: sonuç olayı ve yeni turn
```

1. API komutlardaki endpoint adlarını kayıttan çözer (`TurnCompletion.NexusEndpoints`). Kümede biçim düzeyi 7
   (`RecordFormats.NexusOperation`) yoksa çözmez ve makine komutu `FeatureDisabled` ile reddeder.
2. [`FlowMachine.ScheduleNexusOperation`](../../src/Seyir.Core/Flows/FlowMachine.Nexus.cs#L110) olayı yazar, `NexusOperationInfo` kaydını ve `OutboundRecord`'u ekler. Girdi yalnızca
   olaydadır; kayıt onu taşımaz. İstek kimliği 128 bit rastgeledir: handler tekrarı onunla tanır, geri çağrının
   kanıtı da odur (§5.4).
3. [`NexusOutboundHandler.CallAsync`](../../src/Seyir.Core/Nexus/NexusOutboundHandler.cs#L55) işlemin hâlâ bu denemeyi beklediğine bakar (`NexusCallOf`), endpoint'i kimliğiyle, silinmişse adıyla
   bulur, isteği geri çağrının adresiyle (`Callback`, `CallbackHeader`) kurar ve hedefin lane'ine verir.
4. Cevap [`NexusFailures.Classify`](../../src/Seyir.Core/Nexus/NexusFailures.cs#L35) ile sonuca çevrilir ve [`FlowMachine.RecordNexusOutcome`](../../src/Seyir.Core/Flows/FlowMachine.Nexus.cs#L239) ile yazılır.

Eşzamanlı işlem çağıranın flow'una iki yazıdır: zamanlama (turn'ün tamamlanmasıyla aynı yazı) ve sonuç.

### 4.3 İşlemin durumları

```mermaid
stateDiagram-v2
    [*] --> Scheduled: komut
    Scheduled --> BackingOff: yeniden denenebilir hata
    BackingOff --> Scheduled: NexusRetry alarmı, deneme + 1
    Scheduled --> Started: eşzamansız başladı
    Scheduled --> [*]: sonuç, kalıcı hata ya da süre aşımı
    BackingOff --> [*]: süre aşımı
    Started --> [*]: geri çağrı ya da süre aşımı
    BackingOff --> [*]: geri çağrı
```

- **Kayıt** `FlowPartKind.NexusOperation` parçasıdır (MongoDB'de `flow_run.nexus`) ve yalnızca işlem sürerken durur. Makinedeki sözlük
  ilk işlemle kurulur: Nexus kullanmayan flow bellekte fazladan yer tutmaz.
- **Bayatlık:** sonuç ancak aynı istek kimliği, aynı deneme ve aynı erteleme sayısıyla kabul edilir. Kayıt ilk sonuçta
  değişir; turn sürerken gelen sonuç olayı gelen kutusunda beklese bile ikinci sonuç `Stale` olur.
- **Yeniden deneme:** 1 sn'den başlar, iki katına çıkar, en çok 1 saat; %20'ye kadar aşağı sapma. Denemeler geçmişe yazılmaz,
  son hata kayıtta durur (4 KB'ı aşarsa yalnızca iletisinin başı). Deneme sayısı sınırsızdır, işlemi süreler bitirir.
- **Erteleme** (`DeferNexusCall`): hedefin sırası dolu ya da devre kesicisi açıksa ([04](04-cell-kuyruklar.md)) çağrı yapılmadan alarma
  konur; durum `Scheduled` kalır, deneme sayısı artmaz.
- **Süreler:** schedule-to-close run süresini, öbür ikisi schedule-to-close'u aşamaz. Çağrının süresi en çok 10 sn'dir ve
  kalan süreyi aşmaz (schedule-to-start önceliklidir); 1,5 sn'den az kaldıysa çağrı yapılmaz, süre dolmuş yazılır.
- **Kapanış:** run kapanınca bekleyen işlemlerin kaydı silinir; süren çağrının sonucu atılır. Handler haberdar edilmez, gönderilmemiş
  iptal isteği de düşer (Temporal ile aynı).
- **Reset:** işlemler geçmişten aynı istek kimliğiyle kurulur, bekleyen yeniden çağrılır, süreler yeniden sayılır.

### 4.4 Hatalar

| Worker'ın cevabı | Sonuç | Devre kesici |
| --- | --- | --- |
| Cevap yok | `Retry` (`UPSTREAM_TIMEOUT`) | Hata |
| Handler hatası, yeniden denenebilir | `Retry` | Hata |
| Handler hatası: `BAD_REQUEST`, `UNAUTHENTICATED`, `UNAUTHORIZED`, `NOT_FOUND`, `CONFLICT`, `NOT_IMPLEMENTED` | `Failed` | Başarı (hedef cevap verdi) |
| İşlemin kendi hatası ya da iptali | `Failed` / `Canceled` | Başarı |
| Lane dolu ya da sahibine ulaşılamadı | Yazılmaz; kuyruk bellekte üç kez dener, sonra alarma erteler (en çok 30 sn) | Sayılmaz |
| Cevap işlenirken beklenmeyen hata (bozuk ayrıntı) | Ayrıntı düşer, ileti kalır | Cevabın türüne göre |
| Endpoint silinmiş, dış hedef | `Failed` (`NOT_FOUND`, `NOT_IMPLEMENTED`) | Sayılmaz |

Hatanın `RetryBehavior` alanı türün varsayılanını ezer; bilinmeyen tür denenir. Kalıcı tür listesi Nexus belirtiminindir
(resmî `nexusrpc` Python paketindekiyle aynı). Workflow'a giden hata
`NexusOperationExecutionFailureInfo` taşır, asıl neden `Cause`'dadır. Eski SDK'ların Nexus biçimli hataları (`nexus.HandlerError`,
`nexus.OperationError`, Temporal hatası) Temporal hatasına çevrilir; çözülemeyen ayrıntı düşer, ileti kalır.

**Cevabın yazılması:** geçici yazı hatasında çağrı değil yalnızca yazı yinelenir (en çok 5 kez, 100 ms'den ikiye katlanarak): handler'ın
hemen sonuç dönen işlemi boşuna ikinci kez çalışmasın. Yine yazılamazsa çağrı yeniden yapılır; işlem **en az bir kez** çalışır, handler istek
kimliğiyle tekilleştirir. Çağıranın kaydına sığmayan sonuç yinelenmez, işlem küçük bir kalıcı hatayla biter.

### 4.5 Sınırlar

`FlowMachineLimits`: bekleyen işlem 2 000 (`MaxPendingNexusOperations`, nedeni `PendingNexusOperationsLimitExceeded`), servis ve işlem adı 1 000 bayt,
başlıklar toplam 8 KB. Sunucunun kendi başlıkları (`request-timeout`, `xdc-redirection*`, `caller-name`, `caller-type`,
`call-initiation`, `temporal-principal-*`) reddedilir. Girdi ve eşzamanlı sonuç `MaxPayloadBytes`'ı aşamaz (girdi aşarsa run
sonlanır), eşzamansız işlem jetonu 4 096 bayttır.
Handler'ın linkleri API'dekilerle aynı kurallardan geçer ([`LinkRules.Sanitize`](../../src/Seyir.Core/Nexus/LinkRules.cs)): en çok 10, link başına 4 000 bayt; uymayan link atılır, işlem bozulmaz.

### 4.6 İptal

Workflow süren bir işlemin iptalini `RequestCancelNexusOperation` komutuyla ister. İptal bir **istektir**: handler onu alıp yok
sayabilir, işlemin nasıl bittiğini yine sonuç (çoğunlukla geri çağrı, §5) söyler. SDK'nın `WorkflowRunOperation`'ı isteği arkadaki
workflow'un iptaline çevirir. Workflow `Canceled` biterse çağıran `NexusOperationCanceled` alır.

```mermaid
stateDiagram-v2
    [*] --> Unspecified: komut, işlem henüz başlamadı
    [*] --> Scheduled: komut, işlem başlamış
    Unspecified --> Scheduled: işlem başladı
    Scheduled --> BackingOff: yeniden denenebilir hata
    BackingOff --> Scheduled: NexusRetry alarmı (cancellation)
    Scheduled --> Succeeded: handler isteği aldı
    Scheduled --> Failed: kalıcı hata ya da süre yetmiyor
```

- Durum işlemin kaydındadır (`NexusOperationInfo.cancellation`), kendi deneme ve erteleme sayaçlarıyla. Çağrı `OutboundRecord.cancel` olarak aynı
  kuyruktan, aynı hedef kotası ve kesiciyle gider. Geri çekilme başlatmanınkiyle aynıdır (1 sn'den 1 saate).
- Handler'ın jetonu olmadan istek gönderilemez: başlamamış işlemde bekler, işlem başlamadan biterse hiç gitmez.
- [`NexusOutboundHandler.CancelAsync`](../../src/Seyir.Core/Nexus/NexusOutboundHandler.cs#L114) kullanıcının zamanlamada verdiği başlıkları da taşır. İşlemin süresine 1,5 sn'den az kaldıysa
  istek gönderilmez, `TimeoutFailureInfo` ile başarısız yazılır.
- Kesin sonuç `NexusOperationCancelRequestCompleted` ya da `NexusOperationCancelRequestFailed` olayıdır (`worker_may_ignore`) ve turn zamanlar: SDK'nın
  `WaitCancellationRequested` türü onu bekler. Yinelenen denemeler geçmişe yazılmaz.
- Komut reddedilir (`BadRequestCancelNexusOperationAttributes`): işlem yok ya da bitmiş, iptal zaten istenmiş. Sonucu gelen kutusunda
  bekleyen işlemde kabul edilir: worker bittiğini bilemezdi, olay yazılır, istek gönderilmez.
- Reset'te iletilmemiş istek yeniden gönderilir, iletilmiş olan gönderilmez.

## 5. Eşzamansız işlem: tamamlanma geri çağrıları

Uzun süren işlemde handler bir workflow başlatır ve hemen bir **jetonla** (operation token) döner; işlem `Started` olur.
Çağıran sonucu beklerken hiçbir çağrı açık tutulmaz. Workflow bitince sonucunu bildireceği yer, başlatma isteğindeki
**tamamlanma geri çağrısıdır** (Temporal: completion callback): bir adres ve başlıkları.

### 5.1 Anahtar dosyalar

| Dosya | Sorumluluk |
| --- | --- |
| [NexusCallbacks.cs](../../src/Seyir.Core/Nexus/NexusCallbacks.cs) | Adres ve jeton, kapanış olayının işlem sonucuna çevrilmesi, başlangıç linki |
| [FlowMachine.Callbacks.cs](../../src/Seyir.Core/Flows/FlowMachine.Callbacks.cs) | Handler workflow'undaki kayıt: durumlar, ardıla taşıma, teslimin zamanlanması ve geri çekilmesi |
| [CompletionCallbacks.cs](../../src/Seyir.Features/WorkflowApi/CompletionCallbacks.cs) | Başlatma isteğindeki geri çağrıların doğrulanması |
| [QueueProcessors.cs](../../src/Seyir.Core/Queues/QueueProcessors.cs) | `FlowRelayHandler.HandleCallbackAsync`: teslimi yapar ([04](04-cell-kuyruklar.md)) |
| [FlowRelay.cs](../../src/Seyir.Core/Flows/FlowRelay.cs) | `RelayTarget.CompleteNexusAsync`: sonucu çağıranın run'ına uygular |

### 5.2 Akış

```mermaid
sequenceDiagram
    participant C as Çağıran run
    participant W as Handler worker'ı (SDK)
    participant H as Handler'ın workflow'u
    participant R as Relay kuyruğu (handler'ın cell'i)
    C->>W: StartOperation (callback = temporal://system, jeton)
    W->>H: StartWorkflowExecution (completion_callbacks)
    W-->>C: eşzamansız başladı (operation token)
    Note over C: NexusOperationStarted
    H->>H: zincir bitti, geri çağrı Scheduled
    H->>R: RelayRecord (callback_index), kapanışla aynı yazı
    R->>R: kapanış olayını journal'dan oku
    R->>C: DeliverNexusCompletion (gerekirse düğümler arası)
    Note over C: NexusOperationCompleted / Failed / Canceled, yeni turn
    R->>H: Succeeded yazılır
```

### 5.3 Handler tarafı

- **Kayıt:** `CompletionCallbackInfo` (`FlowPartKind.Callback`, MongoDB'de `flow_run.callbacks`), 1'den başlayan sıra numarasıyla. Başlatmayla ya
  da çalışan run'a eklemeyle (`OnConflictOptions.AttachCompletionCallbacks`, [05](05-flow-cekirdek.md) §4.2) doğar, run silinene kadar durur. Sözlük yalnızca
  geri çağrısı olan run'da kurulur.
- **Durumlar:** `Standby` → `Scheduled` (zincir bitti) → `Succeeded` ya da `Failed`. Hedefe ulaşılamazsa `BackingOff`, sonra yeniden
  `Scheduled`: 1 sn'den 1 saate, alarm `RelayRetry` (`callback_index`). Hepsi **kapanmış run'da** olur.
- **Zincir:** continue-as-new, retry ve cron'da geri çağrılar ardıl run'a kopyalanır ve kapanan run bildirmez; sonuç zincirin son
  run'ından gider. Reset'te de yeni run devralır: reset noktasından önce eklenenler geçmişten, sonrakiler yeniden uygulanarak.
  Sonlandırılan run yalnızca yeni run'ın devralmadıklarını (reset başka zincirin run'ından yapıldıysa) bildirir.
- **Silme:** `HasPendingCallbacks` olan run silinmez (`DeleteRunAsync` `Busy` döner). Son geri çağrı kesinleşince bekleyen
  silme hemen sürer (`ResumeDeletion`).
- **Sonuç:** tamamlanmada ilk payload; başarısızlıkta hata olduğu gibi; iptalde `operation canceled`; sonlandırma ve zaman
  aşımında yalnızca tür (`operation terminated`, `operation exceeded internal timeout`): iç neden başka namespace'e söylenmez.

### 5.4 Çağıran tarafı

[`FlowMachine.CompleteNexusOperation`](../../src/Seyir.Core/Flows/FlowMachine.Nexus.cs#L335) sonucu uygular:

- **Kanıt** istek kimliğidir (128 bit rastgele). Jeton (`NexusCallbackToken`) realm, flow, run, zamanlama olayı ve istek
  kimliğini taşır, imzalı değildir; kimliği tutmayan sonuç `Invalid` olur.
- **Erken sonuç:** workflow, başlatma çağrısının cevabından önce bitebilir. O zaman `NexusOperationStarted` olayı geri çağrıdaki
  jeton, başlama zamanı ve linkle önce yazılır. Geç gelen cevap `Stale` olur.
- **Reset edilmiş çağıran:** işlem jetondaki run'da yoksa ya da run kapalıysa bir kez güncel run'a bakılır; reset işlemi aynı
  istek kimliğiyle taşımıştır. İstek kimliği tutmadıysa bakılmaz.
- **Bekleyen yoksa** (çağıran kapandı, işlem süresi doldu, ikinci teslim) teslim `NotFound` döner, geri çağrı `Failed` olur ve
  yinelenmez.
- 2 MB'ı aşan sonuç işlemi başarısız bitirir. Sınırı aşan jeton `Invalid`'dir; tanınmayan sonuç türü (daha yeni sürümün düğümü) geçici hatadır.

Teslim **en az bir kezdir**: sonuç çağırana yazılıp kaydın `Succeeded` yapılması arasında düğüm düşerse yineleme `NotFound` alır ve kayıt
`Failed` görünür. Çağıranın sonucu yine doğrudur.

### 5.5 Sınırlar ve biçim kapısı

Run başına en çok 32 geri çağrı (`FlowMachineLimits.MaxCallbacks`), adres 1 000 bayt, başlıklar 8 192 bayt. `temporal://system` dışındaki adres
`InvalidArgument`'tır. Başlık adları küçük harfe çevrilir; geri çağrının taşıdığı link istekte de varsa olaya bir kez yazılır.

Küme biçim düzeyi 8 (`RecordFormats.NexusCallback`) gelene kadar `completion_callbacks`'li başlatma `Unavailable` alır: eski düğüm bu
parçayı taşıyan run'ı yükleyemez. Bu yüzden kademeli yükseltme sürerken eşzamansız işlem başlatılamaz, çağrı geri çekilerek bekler
(`FailedPrecondition` olsaydı SDK handler'ı işlemi kalıcı olarak başarısız bitirirdi). Workflow'ların endpoint çözmesi de aynı düzeye bağlıdır.

## 6. İşletim: describe, reset, duraklatma, metrikler

### 6.1 `DescribeWorkflowExecution`

[`FlowDescription.Of`](../../src/Seyir.Features/WorkflowApi/FlowDescription.cs) üretir:

- `pending_nexus_operations`: süren işlemler. `attempt` **tamamlanmış** deneme sayısıdır (Temporal ile aynı): ilk çağrı sürerken 0.
  İptal istenmişse `cancellation_info` kendi durumu ve denemesiyle gelir.
- Sıradaki çağrı devre kesiciyi bekliyorsa durum `BLOCKED`, `blocked_reason` "The circuit breaker is open." olur. Kesici düğüm
  belleğindedir (`SeyirNode.NexusBreakers`, [`OutboundBreakers.IsTripped`](../../src/Seyir.Core/Queues/OutboundBreakers.cs)); describe flow'un sahibi düğümde çalıştığı için doğru kesiciye bakar.
- `callbacks`: handler workflow'undaki tamamlanma geri çağrıları. Kapanmış run'da da görünür, teslim kapanıştan sonra yapılır.
- `propagated_nexus_serialization_context`: başlatma isteğindeki endpoint, servis ve işlem adları. SDK'nın payload codec'i bu adlara göre şifreliyorsa
  çözen tarafın da bilmesi gerekir. Başlangıç olayına yazılır, ardıl run'lara taşınır; geçmiş okuması da döner.

### 6.2 Reset

Reset noktasından (R) önce zamanlanmış işlem yeni run'a geçer. Base'in R'den sonra yazdığı sonuçlar (başladı, bitti, iptal isteği iletildi) yeni
run'a da yazılır ([`ReapplyNexusEvent`](../../src/Seyir.Core/Flows/FlowMachine.Nexus.cs)), böylece handler ikinci kez çağrılmaz:

- Gelen kutusunda bekleyen sonuçlar da alınır. Yalnızca base run'ın olaylarına bakılır: zincirin sonraki run'larında olay kimlikleri başka işlemleri gösterir.
- R'den sonra zamanlanmış işlemin sonucu atlanır: kod o komutu yeniden verirse yeni bir işlem olur. İstek kimliği tutmayan sonuç da atlanır.
- `reset_reapply_exclude_types` içinde `NEXUS` varsa sonuçlar taşınmaz ve işlem **aynı istek kimliğiyle** yeniden çağrılır. Eski
  `reset_reapply_type` alanı Nexus'u etkilemez (Temporal ile aynı).
- Hariç tutmanın riski: arkasında workflow çalışan işlem sonucunu bir kez bildirir. R'den önce başlamış işlem yeniden çağrılmaz. Başlamamış
  olan çağrılır ama bitmiş handler workflow'u aynı istek kimliğini tanır ve sonucu yeniden göndermez. İki durumda da yeni run işlemin zaman
  aşımına kadar, yoksa süresiz bekler. Asıl run'ı sonuçları taşıyarak yeniden reset'lemek kurtarır. Arayüz diyaloğu bunu yazar.

### 6.3 Duraklatma

Duraklatılmış workflow'un giden çağrıları sürer (Temporal ile aynı). Sonuç geçmişe yazılır ama turn, duraklatma kalkınca zamanlanır.

### 6.4 Metrikler ve teşhis

Adlar ve etiketler Temporal'ınkilerdir; liste [12](12-host-gozlem-ui.md)'de. `nexus_outbound_requests` **her çağrıyı** (`method`, `outcome`),
`nexus_operation_*` **işlemin sonucunu** sayar. Worker'a verilemeden ertelenen çağrı sayılmaz. `outcome`'daki hata türü worker'dan gelir, bu yüzden
yalnızca Nexus belirtimindeki adlar geçer, öbürleri `UNKNOWN` olur ([`NexusFailures.OutcomeTag`](../../src/Seyir.Core/Nexus/NexusFailures.cs)).

`DiagnoseWorkflow` ([11](11-api.md)): `workflow.nexus_blocked`, `workflow.nexus_retrying`, `workflow.waiting_nexus`.

## 7. Testler

- `NexusEndpointStoreContract`: bellek içi depo, SQLite, PostgreSQL ve MongoDB'de aynı sözleşme ([13](13-test-altyapi.md)).
- `NexusEndpointRegistryTests`: önbellek ne zaman depoya gider, depo hatası, geç biten okuma.
- `NexusEndpointApiTests`: RPC davranışı ve hata mesajları, namespace silme engeli, arayüzün listesi, oluşturması, düzenlemesi ve silmesi.
- `MultiNodeTests.A_nexus_endpoint_changed_on_one_node_is_seen_by_the_other_at_once`: iki düğüm, SQLite, PostgreSQL ve MongoDB.
- `LaneTests` (Nexus bölümü): poller'a verme, geri koyma, süre aşımı, sınır, lane'in kapanması.
- `NexusTaskTests`: iç yoldan verilen istek gerçek .NET SDK worker'ından döner; jeton ve doğrulama.
- `FlowMachineNexusTests`: zamanlama, doğrulama, sonuçlar, bayatlık, geri çekilme, erteleme, süreler, kapanış; reset için
  `FlowMachineRebuildTests.Nexus_operations_are_rebuilt_and_called_again`.
- `NexusAsyncOperationTests.Canceled_operation_follows_the_cancellation_type`: dört iptal türü gerçek SDK ile. Durum makinesi için
  `FlowMachineNexusTests`'in iptal bölümü, çağrı için `NexusOutboundHandlerTests`.
- `NexusFailuresTests`: cevap sınıflandırması, hata ve link çevirisi.
- `NexusOutboundHandlerTests`: gerçek SQLite ve sahte hedefle istek, sonuç, motorun yeniden yüklenmesi, erteleme.
- `NexusOperationTests`: gerçek .NET SDK worker'ıyla workflow'dan çağrı: sonuç, yeniden deneme, hata, süre aşımı.
- `MultiNodeTests.A_nexus_request_offered_on_either_node_returns_from_the_worker_of_the_other`: teslim iki düğümden de yapılır.
- `NexusCallbackTests`: geri çağrılar gerçek SQLite ile: erken ve olağan sonuç, yanlış istek kimliği, ulaşılamayan çağıran, silmenin
  beklemesi, zincir, paylaşılan workflow, iki tarafın reset'i, bozuk jeton, hata türleri.
- `NexusAsyncOperationTests`: .NET SDK'nın `WorkflowRunOperationHandler`'ı, çağıran ve handler ayrı namespace'lerde.
- `MultiNodeTests.Nexus_operations_survive_a_node_leaving_while_they_run`: çağıranın, handler'ın ya da ikisinin düğümü işlem sürerken ayrılır.
- `ClusterFormatTests.Nexus_waits_until_every_node_knows_it`: kademeli yükseltmede kapılar.
- `MultiNodeTests.Nexus_operations_finish_when_the_caller_and_the_handler_live_on_different_nodes`: sonuç düğüm değiştirir.
- `NexusCallbackTests.Reset_caller_takes_over_the_results_recorded_after_the_reset_point`: sonucun taşınması ve hariç tutulması.
- `UiResetNexusTests`: arayüzün reset seçimi gerçek SDK ile (eşzamanlı işlem yeniden çağrılır, bitmiş workflow'lu işlemde yeni run bekler, yeniden reset kurtarır).
- `NexusAsyncOperationTests.Describe_metrics_and_a_reset_caller_follow_the_operation`: yetenek, describe, metrikler ve reset gerçek SDK ile.
  Kesici ve iptal alanları için `FlowDescriptionTests`.
- `StartMetadataTests.Completion_callbacks_are_validated_normalized_and_written_to_the_start_event`: API doğrulaması.

- `WorkflowPauseApiTests`, `NexusFailuresTests`: query cevabındaki workflow linki (handler'ın query'si işlemi workflow'a bağlar).
- `UiHistoryTests.Nexus_operation_is_one_row_and_a_late_cancel_receipt_does_not_reopen_it`: arayüzde işlemin tek satırı.
- Python SDK'nın `tests/nexus` paketi (`eng/python-sdk/run.sh`, son geçiş): 292 test geçer; dışarıda kalanlar nedenleriyle
  `deselect.txt`'te ve hepsi §9'daki eksiklerdir. İki test, sunucu signal cevabında link vermediği için kendini atlar.
- `temporalio/features`'ın Go'daki 21 Nexus senaryosu (`eng/features/go.txt`) geçer.
- Yük: LoadGen'in `nexus` ve `nexusasync` senaryoları ([13](13-test-altyapi.md) §3.8), `namespaces.sh` karışımında da koşar.

## 8. Değişiklik yaparken dikkat

- Sonucu geçmişe yazan yeni bir olay türü `IsNexusOutcome` ve `ReapplyNexusEvent`'e de eklenmeli; yoksa reset onu kaybeder.
- `INexusEndpointStore`'a yeni bir yazı eklersen tablo sürümünü aynı transaction'da artırmalı; yoksa diğer düğümler
  değişikliği hiç görmez (yalnızca sürüme bakarlar).
- `NexusEndpoint.Data` düğüm içinde paylaşılır: yanıta koymadan önce kopyala, yerinde değiştirme.
- Ad değişebilir: kalıcı kayıtlarda endpoint'in kimliğini de sakla.
- İşlemin durumunu değiştiren yeni bir yol `Pending.UpsertNexus`'a eklemeli ve bekleyen çağrı kaydını bayatlatmalı (deneme ya da
  erteleme sayısı); yoksa kuyruktaki eski kayıt ikinci bir çağrı yapar.
- `NexusCallOutcome` rastgelelik (sapma) dışarıdan alır: makine belirlenimci kalmalı.
- Run'ı kapatan ya da ardıl run doğuran yeni bir yol geri çağrıları ya teslim etmeli ya da ardıla taşımalı (`ScheduleCallbacks`,
  `CallbacksToCarry`); ikisi birden olursa çağıran sonucu erken alır, hiçbiri olmazsa süresiz bekler.

## 9. Bilinen eksikler

- Geri çağrı yalnızca workflow'un kapanışında ve küme içindedir: update (`Unimplemented`) ve standalone activity (`InvalidArgument`) geri
  çağrıları, dış HTTP adresi yok.
- `propagated_nexus_serialization_context` yalnızca workflow başlatmada saklanır; update ve activity isteklerindeki yok sayılır.
- Standalone işlemler (`StartNexusOperationExecution` ve öbür `*NexusOperationExecution` RPC'leri) yok: `Unimplemented`.
- Yerleşik `__temporal_system` endpoint'i (workflow'dan Temporal API'si çağırma) yok.
- Signal, iptal ve terminate cevaplarında link yok; handler'ın gönderdiği signal çağıranın geçmişinde bağlantı olarak görünmez.
- `DiagnoseTaskQueue` Nexus lane'ini kapsamaz.
- Poll'daki worker sürümü alanları (`deployment_options`) yok sayılır; öbür poll'lardaki gibi.
- Dış (`external`) hedefli endpoint kaydedilebilir ama çağrılamaz.
- Arayüz endpoint oluşturmaz ve değiştirmez; Temporal CLI'ın `temporal operator nexus endpoint` komutları kullanılır.
- `DeleteNamespace` denetimiyle silme arasında kaydedilen bir endpoint silinmiş namespace'i gösterebilir (Temporal'da da öyle).
