# 19 — Nexus

Nexus, Temporal'da bir workflow'un **başka bir namespace'teki** işlemi (operation) adıyla çağırmasıdır. Çağıran taraf
işlemin hangi namespace'te, hangi task queue'da çalıştığını bilmez; yalnızca bir **endpoint** adı bilir. Endpoint, küme
genelinde kayıtlı bir addır ve bir hedefe bağlanır: bir namespace ve task queue (worker hedefi) ya da dış bir HTTP adresi.
İşlemi hedef task queue'yu dinleyen worker'daki Nexus handler'ı yapar. Handler hemen sonuç dönebilir (eşzamanlı işlem) ya da
bir workflow başlatıp sonucu o bitince bildirebilir (eşzamansız işlem).

## 1. Durum

Yapım aşamasında. Bugün var olanlar:

| Parça | Durum |
| --- | --- |
| Endpoint kaydı (bu sayfa, §2) | Var: depo, önbellek, yönetim RPC'leri, arayüz listesi |
| `StartWorkflowExecution.OnConflictOptions` ve linkler | Var: [05](05-flow-cekirdek.md) (handler'ın başlattığı workflow'un çakışmada paylaşılması) |
| Nexus task queue'su (`PollNexusTaskQueue`, `RespondNexusTask*`) | Var (§3): lane, iç teslim, worker RPC'leri. İsteği üreten taraf henüz yok |
| Workflow komutları (`ScheduleNexusOperation`, `RequestCancelNexusOperation`) | Yok: turn `FeatureDisabled` |
| Tamamlanma geri çağrıları (`CompletionCallbacks`) | Yok: reddedilir ([11](11-api.md)) |
| `GetSystemInfo` `capabilities.nexus` | Kapalı |

## 2. Endpoint kaydı

### 2.1 Anahtar dosyalar

| Dosya | Sorumluluk |
| --- | --- |
| [NexusEndpointStore.cs](../../src/Seyir.Core/Ports/NexusEndpointStore.cs) | `INexusEndpointStore` portu ve sonuç tipleri |
| [NexusEndpointRegistry.cs](../../src/Seyir.Core/Nexus/NexusEndpointRegistry.cs) | `NexusEndpoint`, bellekteki liste ve yazılar |
| [nexus.proto](../../protos/seyir/persistence/v1/nexus.proto) | `NexusEndpointData`: açıklama, hedef, zamanlar |
| [OperatorServiceEndpoint.Nexus.cs](../../src/Seyir.Features/WorkflowApi/OperatorServiceEndpoint.Nexus.cs) | Yönetim RPC'leri ve doğrulama |
| `PostgresNexusEndpointStore`, `SqliteNexusEndpointStore`, `MongoNexusEndpointStore` | Adapter'lar ([10](10-persistence.md), [17](17-mongodb.md)) |
| [NexusEndpoints.razor](../../src/Seyir.Ui/Components/Pages/NexusEndpoints.razor) | `/nexus`: yalnızca okuyan liste |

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
| [`SeyirNode.OfferNexusAsync`](../../src/Seyir.Features/Node/SeyirNode.cs#L520) | Lane'in yerini bulur: buradaysa doğrudan, değilse sahibine `OfferNexus` iç RPC'siyle verir |
| [`Lane.OfferNexusAsync`](../../src/Seyir.Core/Lanes/Lane.Offers.cs#L31) | Görevi bekleyen poller'a verir ya da sıraya koyar, cevabı bekler |
| [`WorkflowServiceEndpoint.PollNexusTaskQueue`](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Nexus.cs#L28) | Poll yanıtı, jeton (tür 4: realm, lane adı, görev kimliği) |
| [`WorkflowServiceEndpoint.AnswerNexusAsync`](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Nexus.cs#L121) | Cevabı jetondaki lane'in sahibine ulaştırır |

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

## 4. Testler

- `NexusEndpointStoreContract`: bellek içi depo, SQLite, PostgreSQL ve MongoDB'de aynı sözleşme ([13](13-test-altyapi.md)).
- `NexusEndpointRegistryTests`: önbellek ne zaman depoya gider, depo hatası, geç biten okuma.
- `NexusEndpointApiTests`: RPC davranışı ve hata mesajları, namespace silme engeli, arayüzün listesi.
- `MultiNodeTests.A_nexus_endpoint_changed_on_one_node_is_seen_by_the_other_at_once`: iki düğüm, SQLite, PostgreSQL ve MongoDB.
- `LaneTests` (Nexus bölümü): poller'a verme, geri koyma, süre aşımı, sınır, lane'in kapanması.
- `NexusTaskTests`: iç yoldan verilen istek gerçek .NET SDK worker'ından döner; jeton ve doğrulama.
- `MultiNodeTests.A_nexus_request_offered_on_either_node_returns_from_the_worker_of_the_other`: teslim iki düğümden de yapılır.

## 5. Değişiklik yaparken dikkat

- `INexusEndpointStore`'a yeni bir yazı eklersen tablo sürümünü aynı transaction'da artırmalı; yoksa diğer düğümler
  değişikliği hiç görmez (yalnızca sürüme bakarlar).
- `NexusEndpoint.Data` düğüm içinde paylaşılır: yanıta koymadan önce kopyala, yerinde değiştirme.
- Ad değişebilir: kalıcı kayıtlarda endpoint'in kimliğini de sakla.

## 6. Bilinen eksikler

- Workflow'lar henüz Nexus işlemi başlatamaz: `OfferNexusAsync`'i çağıran yok.
- Poll'daki worker sürümü alanları (`deployment_options`) yok sayılır; öbür poll'lardaki gibi.
- Dış (`external`) hedefli endpoint kaydedilebilir ama çağrılamaz.
- Arayüz endpoint oluşturmaz ve değiştirmez; Temporal CLI'ın `temporal operator nexus endpoint` komutları kullanılır.
- `DeleteNamespace` denetimiyle silme arasında kaydedilen bir endpoint silinmiş namespace'i gösterebilir (Temporal'da da öyle).
