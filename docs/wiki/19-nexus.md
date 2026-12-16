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
| Nexus task queue'su (`PollNexusTaskQueue`, `RespondNexusTask*`) | Yok: `Unimplemented` |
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

## 3. Testler

- `NexusEndpointStoreContract`: bellek içi depo, SQLite, PostgreSQL ve MongoDB'de aynı sözleşme ([13](13-test-altyapi.md)).
- `NexusEndpointRegistryTests`: önbellek ne zaman depoya gider, depo hatası, geç biten okuma.
- `NexusEndpointApiTests`: RPC davranışı ve hata mesajları, namespace silme engeli, arayüzün listesi.
- `MultiNodeTests.A_nexus_endpoint_changed_on_one_node_is_seen_by_the_other_at_once`: iki düğüm, SQLite, PostgreSQL ve MongoDB.

## 4. Değişiklik yaparken dikkat

- `INexusEndpointStore`'a yeni bir yazı eklersen tablo sürümünü aynı transaction'da artırmalı; yoksa diğer düğümler
  değişikliği hiç görmez (yalnızca sürüme bakarlar).
- `NexusEndpoint.Data` düğüm içinde paylaşılır: yanıta koymadan önce kopyala, yerinde değiştirme.
- Ad değişebilir: kalıcı kayıtlarda endpoint'in kimliğini de sakla.

## 5. Bilinen eksikler

- Dış (`external`) hedefli endpoint kaydedilebilir ama çağrılamaz.
- Arayüz endpoint oluşturmaz ve değiştirmez; Temporal CLI'ın `temporal operator nexus endpoint` komutları kullanılır.
- `DeleteNamespace` denetimiyle silme arasında kaydedilen bir endpoint silinmiş namespace'i gösterebilir (Temporal'da da öyle).
