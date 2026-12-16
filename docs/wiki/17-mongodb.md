# 17 — MongoDB adaptörü

> **Önce bilinmesi gerekenler**
>
> - Port sözleşmeleri, şema kavramları ve PostgreSQL adaptörü [10 — Persistence](10-persistence.md)'tadır; bu sayfa
>   yalnızca MongoDB'ye özgü olanı anlatır. Temporal kavramları için [01](01-genel-bakis.md).
> - **Replica set:** Mongo'nun çoğaltma birimi. Çok belgeli transaction yalnızca replica set ya da shard'lı kümede
>   vardır; geliştirmede tek düğümlü replica set yeterlidir.
> - **Write concern** (`w`, `j`): commit'in neyi bekleyeceği. `w: majority` = üyelerin çoğunluğu, `j: true` = journal
>   (Mongo'nun WAL'i) diske fsync edildi.
> - **Read concern** `snapshot` / `majority`: transaction tek anlık görüntüden okur; `majority` yalnızca çoğunluğa
>   yazılmış (geri alınamaz) veriyi görür.

## 1. Özet

`src/Seyir.Persistence.Mongo`, Seyir'in depolama portlarının MongoDB uygulamasıdır (MongoDB 8.0+, resmî
`MongoDB.Driver`). Tasarım kararları ve gerekçeleri plan belgesinde (2026-12-09, kullanıcı onaylı): run başına tek belge,
fence şeritleri, `w: majority, j: true`, sürücünün transaction döngüsü. Uygulama adım adım geliyor; bugün altyapı (bağlam,
transaction çalıştırıcı, hata tablosu, anahtar yardımcıları), migration, `ICellLeaseStore` (fence şeritleriyle),
`IFlowStore`, `IJournalStore`, `ICellQueueStore`, `ILaneStore`, `IMembershipStore`, `IClusterSettingsStore` ve
`ICatalogStore` (görünürlük) var ve ortak sözleşmeleri geçiyor. Sunucu `Seyir:Store=mongodb` ile seçer (§3.13).

## 2. Dosya haritası

| Dosya | Sorumluluk |
| --- | --- |
| [MongoContext.cs](../../src/Seyir.Persistence.Mongo/MongoContext.cs) | `MongoStoreOptions` (veritabanı adı, `FenceStripes`), `MongoContext`: istemci, veritabanı, write concern profilleri (`Durable`, `Relaxed`), transaction ayarları (`DurableTxn`, `RelaxedTxn`), açılışta replica set denetimi (`OpenAsync`) |
| [MongoTransactions.cs](../../src/Seyir.Persistence.Mongo/MongoTransactions.cs) | `MongoTransactions.RunAsync` (sürücünün `WithTransactionAsync` döngüsü + belirsiz commit eşlemesi), `MongoErrors` (tek hata sınıflandırma tablosu) |
| [MongoSchema.cs](../../src/Seyir.Persistence.Mongo/MongoSchema.cs) | `MongoNames` (koleksiyon adları), `MongoIndex`, kodlu şema adımı `MongoSchemaStep`, adım listesi `MongoSchema.Steps`, `MongoSchemaSession` (kilit, geçmiş) |
| [MongoCellLeaseStore.cs](../../src/Seyir.Persistence.Mongo/MongoCellLeaseStore.cs) | `MongoCellLeaseStore` (Temporal: ShardStore), `MongoFence` (fence şeritleri: koşul, taşıma, oluşturma modelleri) |
| [MongoFlowStore.cs](../../src/Seyir.Persistence.Mongo/MongoFlowStore.cs) | `MongoFlowStore`: run belgesi, current, step input'ları; koşullu bulk yazısı ve kararı (`ExecuteAsync`, `Decide`), silmeler, yetim ağaç taraması |
| [MongoJournalAndQueueStores.cs](../../src/Seyir.Persistence.Mongo/MongoJournalAndQueueStores.cs) | `MongoJournalStore`, `MongoJournalWrites` (düğüm upsert'i ve içerik karşılaştırması), `MongoCellQueueStore`, `MongoLeaseProbe` (yazısız kira denetimi) |
| [MongoLaneStore.cs](../../src/Seyir.Persistence.Mongo/MongoLaneStore.cs) | `MongoLaneStore` (Temporal: matching'in task store'u): epoch belgesi, lane fence şeritleri, işler |
| [MongoMembershipStores.cs](../../src/Seyir.Persistence.Mongo/MongoMembershipStores.cs) | `MongoMembershipStore` (sunucu saatiyle heartbeat), `MongoClusterSettingsStore` |
| [MongoNexusEndpointStore.cs](../../src/Seyir.Persistence.Mongo/MongoNexusEndpointStore.cs) | `MongoNexusEndpointStore`: `nexus_endpoints` (`{_id, name, ver, d}`) ve tek belgelik `nexus_endpoints_version`; her yazı önce sürümü artırır, eşzamanlı yazılar orada çakışıp yeniden çalışır ([19](19-nexus.md)) |
| [MongoCatalogStore.cs](../../src/Seyir.Persistence.Mongo/MongoCatalogStore.cs) | `MongoCatalogStore` (Temporal: visibility store): görünürlük belgesi, sürüm korumalı upsert, liste/sayım, search attribute takma adları ve temizliği, namespace kayıtları |
| [MongoCatalogFilter.cs](../../src/Seyir.Persistence.Mongo/MongoCatalogFilter.cs) | `MongoCatalogFilter`: `CatalogFilter` → Mongo sorgusu (SQL'in üç değerli mantığıyla), Text kelimelerine bölme |
| [MongoKeys.cs](../../src/Seyir.Persistence.Mongo/MongoKeys.cs) | `MongoKeys`: sıralı ikili kodlama (büyük uçlu, işaret biti çevrilmiş), UUID ve blob dönüşümleri, harita anahtarlarının alan adına kaçışlanması. `MongoIds`: belge kimlikleri ve `_id` aralıkları |

## 3. Temel kurallar

### 3.1 Bağlantı ve okuma/yazma düzeyleri

- [MongoContext.OpenAsync](../../src/Seyir.Persistence.Mongo/MongoContext.cs#L74) `hello` komutuyla sunucunun replica set
  (`setName`) ya da shard yönlendiricisi (`msg: isdbgrid`) olduğunu denetler; değilse açılış `InvalidOperationException`
  ile durur.
- Veritabanı varsayılanları: okuma birincilden ve `majority`, yazı `Durable` (`w: majority, j: true`). İkincilden okuma
  yapılmaz (bayat okuma).
- `DurableTxn`: `readConcern: snapshot`, birincil, `Durable`. `RelaxedTxn`: aynısı ama `w: 1, j: false`; PostgreSQL'de
  `synchronous_commit=off` ile yazılan arka plan silmelerinin karşılığı ([10 §8](10-persistence.md)).

### 3.2 Transaction çalıştırıcı

[MongoTransactions.RunAsync](../../src/Seyir.Persistence.Mongo/MongoTransactions.cs#L20) bir oturum açar ve gövdeyi
sürücünün `WithTransactionAsync` döngüsünde çalıştırır. Yeniden denemeyi yalnızca sürücü yapar (Temporal MongoDB plugin'i
dersi): `TransientTransactionError` (ör. WriteConflict) gelirse gövde baştan çalışır, koşullar yeniden sınanır;
`UnknownTransactionCommitResult` gelirse yalnızca commit tekrarlanır. Sürücü toplamda 120 sn'ye kadar dener; çağıranın
iptal jetonu daha önce keser.

- Koşul tutmazsa gövde `AbortTransactionAsync` çağırıp sonucu döndürür; transaction açık olmadığı için sürücü commit etmez.
- Gövde başarıyla döndükten sonra (commit aşamasında) gelen ve `TransientTransactionError` taşımayan her hata
  `CommitOutcomeUnknownException`'dır (yazı işlenmiş olabilir). Gövdenin kendi hataları kesin reddir, olduğu gibi yayılır.
- Boyut hataları `StateTooLargeException` olur ve yeniden denenmez: `BSONObjectTooLarge` 10334 (belge ya da komutun
  kendisi 16 MB'ı aşıyor; istemci düzeyi bulk'ta iç hatadadır), güncellenen belgenin sınırı aşması 17419,
  `TransactionTooLarge` 257.

### 3.3 `MongoErrors`

Tek sınıflandırma tablosu ([MongoErrors](../../src/Seyir.Persistence.Mongo/MongoTransactions.cs#L59)):
`IsTransient` (etiket), `IsDuplicateKey` (11000; tek yazı, komut ve istemci düzeyi toplu yazı hataları), `IsTooLarge`.
Plugin dersi (boyut hatası geçici hata gibi görünüp sonsuz yeniden denenmesin) burada sınıflandırmayla karşılanır: Seyir
yazmadan önce belge boyutunu ölçmez, sunucunun boyut hataları kesin `StateTooLargeException`'dır ve motor bunu
`LimitExceeded` olarak işler (PostgreSQL'de karşılığı yok; satırlar 1 GB'a kadar büyüyebilir).

### 3.4 Anahtarlar ve blob'lar

- Sıralı taranan koleksiyonların `_id`'si sabit uzunluklu ikilidir: sayılar büyük uçlu ve işaret biti çevrilmiş
  (`MongoKeys.WriteInt64`), UUID'ler RFC 4122 bayt sırasıyla. Mongo aynı uzunluktaki ikili değerleri bayt bayt
  karşılaştırdığı için bayt sırası sayısal sırayla aynıdır; satır-değer aralıkları tek `_id` aralığına döner.
- UUID alanları standart UUID (BSON alt türü 4).
- Blob: `{f: (codec << 16) | sürüm, d: BinData}` (PostgreSQL'deki `_codec`/`_ver` sütunlarının karşılığı). Baytlar
  dizinin tamamıysa kopyalanmadan sürücüye verilir (`MongoKeys.Bytes`).
- Harita anahtarları alan adı olur. Alarm anahtarları kullanıcı metni (timer ID) olabildiğinden `%`, `.`, `$` ve NUL
  yüzde kodlanır (`MongoKeys.Field` / `Unfield`).
- Mongo ikili değerleri önce **uzunluğa**, sonra baytlara göre sıralar. Bu yüzden bir koleksiyonun bütün ikili anahtarları
  ve aralık sınırları aynı uzunluktadır ([MongoIds](../../src/Seyir.Persistence.Mongo/MongoKeys.cs#L126)).
- Metin içeren kimlikler (flow ID) alt belge `_id`'dir. Mongo alt belgeleri alan alan, sırayla karşılaştırır ve kısa olan
  önce gelir; böylece önek aralığı `_id` indeksinden taranır: realm'in run'ları `{c, r}` ≤ `_id` ≤ `{c, r, f: MaxKey}`,
  bir run'ın input'ları `{c, r, f, u}` ≤ `_id` ≤ `{c, r, f, u, k: MaxKey}`. Alan sırası her yerde aynı kurulmalı
  (`{c, r}` ile `{r, c}` farklı değerlerdir).

| Koleksiyon | `_id` | Alanlar |
| --- | --- | --- |
| `cell_queue` | ikili 22 bayt: cell(4) · tür(2) · fire_at(8) · task_no(8) | `p` (blob) |
| `journal_node` | ikili 52 bayt: cell(4) · ağaç(16) · dal(16) · düğüm(8) · ~txn(8) | `t` (txn), `p` (prev_txn), `v` (event_version), `e` (blob) |
| `flow_current` | `{c, r, f}` | `run`, `req`, `st`, `es`, `start` (UTC tick), `lwv` |
| `flow_run` | `{c, r, f, u}` | `tree`, `req`, `st`, `es`, `start`, `ver`, `ne`, `lwv`, `info`, `steps`/`alarms`/`links` (anahtar → blob), `nexus` (aynı biçim; yalnızca Nexus işlemi olmuş run'da), `callbacks` (aynı biçim; yalnızca tamamlanma geri çağrısı olan run'da), `inbox` (blob dizisi), `pin` (reset tabanı sayacı) |
| `flow_input` | `{c, r, f, u, k}` | `d` (blob) |
| `lane_state` | epoch belgesi `{r, n, k}`, şerit `{r, n, k, s}` | `epoch`; şeritte ayrıca `w` |
| `lane_task` | seviye 1–2 `{r, n, k, q, a, t}` (subqueue, pass, task_no); seviye 3 pass 0 `{r, n, k, t}` (öncelikten önceki biçim); diğerleri `{r, n, k, u, a, t}` (§3.10) | `p` (blob) |
| `cluster_member` | düğüm adı | `addr`, `sid`, `ss` (oturum başlangıcı), `sv` (şema sürümü), `hb`, `exp` (sunucu saati) |
| `cluster_setting` | ayar adı | `v` |

Journal anahtarında txn **ters çevrilmiş** (`~txn`) yazılır: artan `_id` taraması düğüm artan, aynı düğümde txn azalan
sırayı verir; `JournalChain`'in beklediği sıra budur, sıralama ya da ters çevirme gerekmez.

### 3.5 Migration

SQL dosyası yoktur; adımlar kodla tanımlanır ([MongoSchemaStep](../../src/Seyir.Persistence.Mongo/MongoSchema.cs#L45)):
oluşturulacak koleksiyonlar ve indeksler. Ortak `MigrationRunner` (sürüm atlama, checksum, contract kapısı;
[10 §7.3](10-persistence.md)) aynen kullanılır.

| Sürüm | Ad | Faz | İçerik |
| --- | --- | --- | --- |
| 1 | `baseline` | Expand | Bütün koleksiyonlar; ikincil indeksler `flow_run_by_tree (_id.c, tree)`, `namespaces_name` (benzersiz), `search_attributes_column (_id.r, col)` (benzersiz); görünürlük indeksleri (§3.12) |
| 2 | `contract_format_batch` | Contract | Şema değişikliği yok; küme biçim düzeyi 2 (batch flow'u). PostgreSQL/SQLite'taki `0002_contract_format_batch` ile aynı sürüm |
| 3 | `visibility_pause_info` | Expand | Kısmi `vis_by_temporalpauseinfo (_id.r, sa.TemporalPauseInfo, ck, start_time, _id.u)` indeksi (`sa.TemporalPauseInfo` varsa). Alan zaten `sa` belgesinde yazılır. PostgreSQL/SQLite'taki `0003_visibility_pause_info` ile aynı sürüm |
| 4 | `lane_task_subqueue` | Expand | Şema değişikliği yok: lane işlerinin seviye ve pass'li `_id` biçimleri (§3.10). Eski belgeler yerinde kalır, taşınmaz. PostgreSQL/SQLite'taki `0004_lane_task_subqueue` ile aynı sürüm |
| 5 | `contract_format_lane_priority` | Contract | Şema değişikliği yok; küme biçim düzeyi 5 (`RecordFormats.LanePriority`): o zamana kadar lane yalnızca `{r, n, k, t}` biçimini yazar (§3.10). PostgreSQL/SQLite'taki `0005_contract_format_lane_priority` ile aynı sürüm |
| 6 | `nexus_endpoints` | Expand | `nexus_endpoints` ve `nexus_endpoints_version` koleksiyonları, tekil `name` indeksi. Sürüm belgesi ilk yazıda oluşur |
| 7 | `contract_format_nexus_operation` | Contract | Şema değişikliği yok; küme biçim düzeyi 7 (`RecordFormats.NexusOperation`). PostgreSQL/SQLite'taki `0007_contract_format_nexus_operation` ile aynı sürüm |
| 8 | `contract_format_nexus_callback` | Contract | Şema değişikliği yok; küme biçim düzeyi 8 (`RecordFormats.NexusCallback`). PostgreSQL/SQLite'taki `0008_contract_format_nexus_callback` ile aynı sürüm |

- **Checksum:** adımın kanonik metninin (sürüm, ad, faz, koleksiyon adları, indeks tanımlarının JSON'u) SHA-256'sı. Bir
  indeks tanımı değişirse uygulanmış veritabanı açılmaz (alfa'da baseline yerinde düzenlenir, [10 §13.1](10-persistence.md)).
- **İdempotent:** var olan koleksiyon atlanır (yarışta `NamespaceExists` yutulur); aynı tanımlı indeks yeniden
  oluşturulmaz. `Transactional = true` (Mongo'da `_notx` kavramı yok); `SchemaPolicyTests` Mongo adımlarını da sınar.
- **Kilit** ([TryLockAsync](../../src/Seyir.Persistence.Mongo/MongoSchema.cs#L189)): `schema_lock` koleksiyonunda
  `_id: "migration"` belgesi, sahibi ve bitişi (`$$NOW + 10 dk`, sunucu saati). Upsert filtresinde `$expr` kullanılamadığı
  için (sunucu hatası 224) önce belge yoksa eklenir, sonra "bizimse ya da süresi dolmuşsa" koşuluyla güncellenir.
  Çöken düğümün kilidi süre dolunca devralınır. Alınamazsa 1 sn aralıkla 5 dk denenir, sonra `TimeoutException`.
  `DisposeAsync` kendi kilidini siler.
- **Geri alma karşılığı:** Mongo DDL'i transaction'a alınamaz. Geçmiş kayıtları bellekte toplanır ve
  [CommitAsync](../../src/Seyir.Persistence.Mongo/MongoSchema.cs#L284)'te yazılır; commit edilmeden kapanan oturumun
  adımları kaydedilmez, sonraki açılışta yeniden (idempotent olarak) çalışır. `applied_at` istemci saatidir
  (`DateTime.UtcNow`, SQLite'taki gibi adaptör istisnası).

### 3.6 Kira ve fence şeritleri

**Sorun:** PostgreSQL flow yazısında kira satırını `FOR SHARE` okur; kira değişimi (`UPDATE`) devam eden yazıları bekler, bu
yüzden eski sahibin yazısı ya devralmadan önce commit edilir ya da reddedilir ([10 §7.1](10-persistence.md)). Mongo'da
paylaşımlı kilit yoktur, transaction snapshot okur ve yalnızca **aynı belgeye iki yazı** çakışma sayılır. Kira belgesini
yalnızca okuyan bir flow yazısı, kendi snapshot'ından sonra commit edilen kira değişimini fark etmez.

**Çözüm** ([MongoFence](../../src/Seyir.Persistence.Mongo/MongoCellLeaseStore.cs#L110)): `cell_fence` koleksiyonunda cell
başına `FenceStripes` (varsayılan 64) belge, `{_id: {c, s}, epoch, w}`.

- Cell'e yazan her transaction ilk işlem olarak bir şeride
  [CheckModel](../../src/Seyir.Persistence.Mongo/MongoCellLeaseStore.cs#L124) yazar: `{_id, epoch: beklenen}` filtresiyle
  `$inc w`. Eşleşme yoksa kira kaybedilmiştir (`LeaseLost` / `false`). Flow yazıları şeridi flow kimliğinin karmasıyla
  seçer (`StripeOf`), diğerleri rastgele (`AnyStripe`); doğruluk hangi şeride yazıldığına bağlı değildir.
- [UpdateAsync](../../src/Seyir.Persistence.Mongo/MongoCellLeaseStore.cs#L50) tek transaction'da kira belgesini
  `{_id, epoch: expected}` koşuluyla, bütün şeritleri `MoveModel` ile (`_id` aralığı `{c}` ≤ `{c, s}` < `{c+1}`) yeni epoch'a
  yazar ve eksik şeritleri ekler (şerit sayısı artırıldıysa). Kira koşulu tutmazsa transaction iptal edilir, kayıttaki
  epoch okunup `Lost` döner.
- Bir flow yazısı ile kira değişimi aynı anda çalışırsa ikisi aynı şerit belgesine yazar; ikinci yazan WriteConflict alır ve
  sürücü onu yeniden dener. Kira önce commit edildiyse flow yazısı yeni epoch'u görüp kira kaybı döner; flow yazısı önce
  commit edildiyse kira ondan sonra gelir. Sonuç PostgreSQL'dekiyle aynı sıralamadır (`MongoFenceTests`).
- Neden şerit: Temporal MongoDB plugin'i shard başına tek belgeye yazar ve 512 shard'la ölçmüştür. Seyir'de cell sayısı
  varsayılan 16 ve `CellContext` aynı cell'in birçok yazısını aynı anda uçuşta tutar; tek belge bütün bu yazıları birbirine
  çarptırırdı. İki yazı ancak aynı şeride düşerse çarpışır.
- `GetOrCreateAsync`: kira ve şeritler tek transaction'da `$setOnInsert` upsert'iyle (yarışta tek kayıt kalır).
- Şerit sayısı artırılabilir: yeni şeritler bir sonraki kira değişiminde eklenir; o zamana kadar yeni şeride düşen yazı
  kira kaybı görür ve cell yeniden devralınınca düzelir. Bütün düğümler aynı değeri kullanmalı.

### 3.7 Flow yazısı

[MongoFlowStore](../../src/Seyir.Persistence.Mongo/MongoFlowStore.cs#L23) bir run'ı tek belgede tutar: özet alanlar,
haritalar ve gelen kutusu gömülüdür; step input'ları ayrı belgelerdir (step kaydı her yazıda yeniden yazılırken input'lar
yazılmaz, [10 §3](10-persistence.md)'teki ayrımın karşılığı). Her yazı **iki gidiş-dönüştür**: denetimler ve bütün
yazılar tek bir sıralı istemci `bulkWrite`'ında, sonra commit.

Bulk'ın başında denetimler, koşullu yazılar olarak durur:

| Yazı | 0 | 1 | 2 | 3 |
| --- | --- | --- | --- | --- |
| [CreateAsync](../../src/Seyir.Persistence.Mongo/MongoFlowStore.cs#L30) | fence | current: BrandNew'de `$setOnInsert` upsert (eklendi mi?), ReplaceClosed'da `{run: önceki, st: Closed}` koşullu taşıma | — | — |
| [UpdateAsync](../../src/Seyir.Persistence.Mongo/MongoFlowStore.cs#L73) | fence | run: `{_id, ver: beklenen}` koşullu güncelleme | current: `{run: bu run}` koşulu | reset tabanı: `$inc pin` |
| [DeleteRunAsync](../../src/Seyir.Persistence.Mongo/MongoFlowStore.cs#L327) | fence | run: `{_id, ver}` koşullu silme | — | — |

Ardından journal düğümleri (`$setOnInsert` upsert), run yazıları, input'lar ve görevler gelir.

- **Karar** ([Decide](../../src/Seyir.Persistence.Mongo/MongoFlowStore.cs#L559)): eşleşmeyen koşul hata vermez, eşleşme
  sayısı 0 olur. Fence tutmazsa `LeaseLost`, başka bir denetim tutmazsa `ConditionFailed`; transaction iptal edilir. Sıralı
  bulk bir yazı hatasında durur ve kısmi sonuç önceki modellerin sonuçlarını taşır
  ([ExecuteAsync](../../src/Seyir.Persistence.Mongo/MongoFlowStore.cs#L541)); böylece sonucu belirsiz bir yazının
  tekrarında (run ya da görev zaten var, yinelenen anahtar hatası) karar yine denetimlere göre verilir. Denetimler tuttuğu
  halde bir yazı hata verdiyse hata gerçektir ve yayılır. Hata bir denetim modelindeyse sonuçları eksiktir, hata yayılır.
- **Gelen kutusu:** ekleme `$push`'tur (yerine geçmez); temizle + ekle tek `$set inbox: [yeni]` olur (aynı alana `$set`
  ve `$push` birlikte yazılamaz).
- **Harita delta'ları:** `$set steps.<k>` / `$unset steps.<k>`. Aynı yazıda hem eklenen hem silinen anahtarda ekleme kazanır
  (PostgreSQL'de silmeler önce uygulanır). Silinen step'in input belgesi de silinir.
- **Current:** UpdateCurrent'ta `{run: bu run}` koşuluyla durum (ya da continue-as-new'de yeni run) yazılır; değer
  değişmediyse Mongo belgeyi yazmaz ama eşleşme sayılır. BypassCurrent'ta aynı koşulla değişmeyen bir `$set`: eşleşme varsa
  run current'tır ve yazı reddedilir. Değişmeyen yazı çakışma üretmez; bu güvenlidir, çünkü current'ı yazmayan bir yazının
  sonucu, current'ı taşıyan eşzamanlı yazıdan önce sıralanmasıyla aynıdır.
- **Reset tabanı** bir okuma değil gerçek yazıdır (`$inc pin`): tabanı silen eşzamanlı yazıyla aynı belgeye yazdığı için
  çarpışır ve sıralanır (PostgreSQL'de tabanın `FOR SHARE` kilidi).
- **Okuma** ([GetAsync](../../src/Seyir.Persistence.Mongo/MongoFlowStore.cs#L205)): snapshot oturumu, run belgesi ve
  input'lar aynı anlık görüntüden.
- **Silmeler:** `DeleteRealmRunsAsync` ve `DeleteJournalTreeAsync` transaction içinde önce kimlikleri okur, sonra `$in` ile
  siler (Mongo'da `deleteMany` limit almaz). Ağacın kullanımda olup olmadığı `flow_run_by_tree` indeksiyle bakılır.
- **Yetim ağaç taraması:** ağaçtan ağaca atlanır (sıradaki ağacın ilk düğümü, `_id > cell·ağaç·FF…`); kullanılmayan
  ağaçta eşikten yeni bir düğüm `t` alanıyla aranır.
- Eşzamanlı yazılar aynı belgeye (şerit, run, current) yazdıkları için WriteConflict alır ve sürücünün döngüsünde baştan
  yeniden denenir (`MongoFlowStoreTests`: tek şeritte eşzamanlı yazıların hepsi commit edilir).

### 3.8 Journal

[MongoJournalStore](../../src/Seyir.Persistence.Mongo/MongoJournalAndQueueStores.cs#L14): düğüm yazısı `$setOnInsert`
upsert'tür (PostgreSQL'deki `ON CONFLICT DO NOTHING`). Eklenmediyse düğüm zaten vardır: `prev_txn` ve olay baytları
karşılaştırılır, farklıysa `JournalConflictException`. Flow yazısında karşılaştırma aynı transaction'da, bulk'tan sonra
yapılır ([CheckInsertedAsync](../../src/Seyir.Persistence.Mongo/MongoJournalAndQueueStores.cs#L105)); hata bütün yazıyı
geri alır. Okuma tek `_id` aralığıdır, sayfalama ortak `JournalPaging` ile.

### 3.9 Kuyruk

[MongoCellQueueStore](../../src/Seyir.Persistence.Mongo/MongoJournalAndQueueStores.cs#L143): `(fire_at, task_no)`
aralığı tek `_id` aralığıdır.

- `RangeCompleteAsync` ve `ParkAsync` `RelaxedTxn` ile (eşzamansız commit) yazılır.
- **Okumalar `local` okuma düzeyindedir.** Eşzamansız commit edilen silme çoğunluk anlık görüntüsüne journal yazılınca
  girer (en geç 100 ms); `majority` okuyan okuyucu silinmiş görevleri yeniden görebilirdi. PostgreSQL'de de commit edilen
  yazı hemen görünür.
- **Fence yazısızdır** ([MongoLeaseProbe](../../src/Seyir.Persistence.Mongo/MongoJournalAndQueueStores.cs#L225)): kira
  belgesi `{_id: cell, epoch}` filtresiyle değişmeyen bir `$set` ile eşleştirilir; eşleşme transaction'ın snapshot'ına
  göredir, yazı ve oplog kaydı yoktur. Bu yeterlidir, çünkü silme ve park yalnızca snapshot'ta görünen görevlere dokunur:
  snapshot yeni sahibin yazdığı bir görevi içeriyorsa ondan önce commit edilen kira değişimini de içerir ve epoch tutmaz;
  snapshot kira değişiminden eskiyse yeni sahibin görevlerini görmez. Yeni belge yazan flow yazıları ise şeride yazmak
  zorundadır (§3.6). Ayrıca eşzamansız yazılar şerit belgelerine dokunmaz.
- Park: görev transaction'da okunur; park kopyası `$setOnInsert` upsert'iyle eklenir, asıl görev silinir. Görev yoksa
  (zaten park edildi) yalnızca fence denetlenir.

### 3.10 Lane

[MongoLaneStore](../../src/Seyir.Persistence.Mongo/MongoLaneStore.cs#L36) cell kuyruğuyla aynı iki fence türünü kullanır:

- **Devralma** ([AcquireAsync](../../src/Seyir.Persistence.Mongo/MongoLaneStore.cs#L44)): tek transaction'da epoch
  belgesinde `$inc epoch` (yoksa 1 ile eklenir) ve lane'in `Stripes` (8) şeridine yeni epoch.
- **Ekleme** ([AppendAsync](../../src/Seyir.Persistence.Mongo/MongoLaneStore.cs#L62)) yeni belge yazdığı için rastgele bir
  şeride `{epoch}` koşuluyla `$inc w` yazar (dayanıklı). Devralmadan önce başlayıp sonra commit edilen bir ekleme yeni
  sahibin okuma konumunun gerisine iş bırakabilirdi; şerit yazısı bunu devralmayla sıralar. Şerit, aynı lane'e farklı
  cell'lerden gelen eşzamanlı eklemelerin birbirine çarpmasını azaltır. İş `$setOnInsert` upsert'iyle yazılır (tekrar
  zararsız).
- **Silme** ([CompleteAsync](../../src/Seyir.Persistence.Mongo/MongoLaneStore.cs#L140)) yalnızca snapshot'taki işlere dokunur:
  epoch belgesinde yazısız denetim ve `RelaxedTxn` (eşzamansız commit), §3.9 ile aynı gerekçe.
- **Subqueue ve `_id` biçimleri:** belge karşılaştırması aynı türdeki (sayı) değerlerde önce alan adına baktığı için
  (`q` < `t` < `u`) üç biçim okuma sırasıyla dizilir: seviye 1–2 `{r, n, k, q: seviye, a: pass, t: no}`, varsayılan
  seviye 3 pass 0 `{r, n, k, t: no}`, seviye 3 pass'li ve seviye 4–5 `{r, n, k, u: seviye, a: pass, t: no}`
  ([TaskId](../../src/Seyir.Persistence.Mongo/MongoLaneStore.cs#L208)). [ReadAsync](../../src/Seyir.Persistence.Mongo/MongoLaneStore.cs#L89)
  konumdan lane'in sonuna kadar tek `_id` aralığıyla tarar; varsayılan seviyenin başı pass'siz biçimin başıdır
  (`CursorId`). Ortadaki biçim öncelikten önceki biçimdir: öncelik ve fairness kullanmayan lane'lerin işleri değişmez,
  taşıma gerekmez. Kademeli yükseltmede eski sürüm düğümler yalnızca bu biçimi doğru okur (öbürlerini aralıklarının
  dışında bırakır ya da yanlış numarayla okur); lane öbür biçimleri ancak küme biçim düzeyi 5 gelince yazar
  (`LaneOptions.PriorityEnabled`, [10](10-persistence.md) §3). Aralık sınırları `MinKey`/`MaxKey` değil sayı ya da kısa
  belgedir (`{r, n, k, u: seviye}`, kendisiyle başlayan daha uzun belgelerden küçüktür): `MinKey`/`MaxKey` türü
  farklı olduğundan alan adından önce karşılaştırılır ve biçimleri karıştırırdı. Öncelik desteğinin geliştirme
  sürümünde bütün seviyeler `{q, a, t}` biçimindeydi; o sürümle seviye 3'e yazılmış işler okunmaz (yayımlanmadı,
  geliştirme veritabanı silinmeli).
- **Seviye başına sayım** ([CountBySubqueueAsync](../../src/Seyir.Persistence.Mongo/MongoLaneStore.cs#L104)): lane'in
  `_id` aralığında `$match`, `$sort`, `$limit`, `$group` (`_id.q ?? _id.u ?? 3`).
- **En büyük pass** ([MaxPassAsync](../../src/Seyir.Persistence.Mongo/MongoLaneStore.cs#L121)): fairness'ta yeni sahibin
  başlangıcı; seviyenin pass'li biçimdeki aralığında (`{.., q|u: seviye}` ile `{.., q|u: seviye + 1}` arası) ters
  sırada tek belge; varsayılan seviyenin pass'siz işlerinin pass'i 0.
- Okumalar `local` okuma düzeyinde. `DeleteRealmAsync` lane kayıtlarını (epoch ve şeritler) ilk çağrıda siler, işleri
  kimlik okuyup `$in` ile en çok `limit` tane.

### 3.11 Üyelik ve küme ayarları

[MongoMembershipStore.HeartbeatAsync](../../src/Seyir.Persistence.Mongo/MongoMembershipStores.cs#L16) sunucu saatini
(`$$NOW`) kullanır. Upsert filtresinde `$expr` olamadığı için (hata 224) filtre yalnızca `_id`'dir; koşul ("kayıt yok, oturum
daha yeni ya da aynı, ya da eski kaydın süresi dolmuş") güncelleme boru hattında `$cond` ile uygulanır: tutmazsa alanlar
kendi değerlerinde kalır. Yazılıp yazılmadığı dönen belgedeki oturumdan anlaşılır (tek gidiş-dönüş). Adres `$literal` ile
yazılır (`$` ile başlayan metin alan yolu sanılmasın). Canlılık ve temizlik `$expr` ile `$$NOW`'a göre sorgulanır. Zamanlar
milisaniye hassasiyetindedir.

[MongoClusterSettingsStore](../../src/Seyir.Persistence.Mongo/MongoMembershipStores.cs#L72): `$setOnInsert` upsert'i, dönen
belgenin değeri; eşzamanlı ilk yazımda yinelenen anahtar hatası gelirse kayıtlı değer okunur. `CompareAndSetAsync` (workflow kuralları,
[18](18-workflow-kurallari.md)): beklenen değer varsa `{_id, v: beklenen}` koşullu `$set` (eşleşme yoksa false), yoksa
`InsertOne` (yinelenen anahtar false).

### 3.12 Katalog (görünürlük)

Görünürlük, Temporal'daki "visibility store"un karşılığıdır: run'ların listelenip sorgulandığı ikincil kayıt
(`ListWorkflowExecutions` ve benzeri). Belgeyi catalog kuyruğunun işleyicisi run'ın durumundan yazar.

- Belge: `_id: {r, u}` (realm, run). Run alanları PostgreSQL sütun adlarıyla, zamanları UTC tick (Int64). `ck` (kapanış
  anahtarı) kapanış zamanıdır, çalışan run'da `long.MaxValue`: PostgreSQL'deki `COALESCE(close_time, infinity)`. Search
  attribute'lar JSON'dan çözülüp `sa` alt belgesine yazılır (boş değerler yazılmaz; Datetime attribute'ları Unix
  mikrosaniye). Text attribute'larının kelimeleri `tok.<sütun>` dizisinde: harf ve rakam dizileri, küçük harfle
  ([MongoCatalogFilter.Words](../../src/Seyir.Persistence.Mongo/MongoCatalogFilter.cs#L71)).
- Upsert: [MongoCatalogStore.Upsert](../../src/Seyir.Persistence.Mongo/MongoCatalogStore.cs#L59) boru hattıyla tek
  komuttur: `$replaceWith` + `$cond`, kayıttaki sürüm yeniden büyükse belge olduğu gibi kalır. Filtrede sürüm olmadığı için
  eski sürüm yinelenen anahtar hatası vermez; `UpsertManyAsync` bu sayede bütün partiyi tek transaction'da istemci düzeyi
  bulk yazısıyla yazar.
- Liste: sıralama `ck`, `start_time`, `_id.u` azalan; imleç bu üçlünün "küçüğü" koşuludur
  ([ListFilter](../../src/Seyir.Persistence.Mongo/MongoCatalogStore.cs#L158)). Sayım `CountDocuments`, gruplu sayım `$group`.
- Filtre çevirisi ([MongoCatalogFilter.True](../../src/Seyir.Persistence.Mongo/MongoCatalogFilter.cs#L28)): Mongo'nun
  `$ne`/`$nin`'i eksik alanı da eşleştirir, SQL'de ise NULL karşılaştırması ne doğrudur ne yanlış. Bu yüzden her koşulun
  "doğru" ve "yanlış" çevirisi ayrı üretilir; `NOT` ikisini yer değiştirir. `!=` ve `NOT IN` listeye `null` eklenmiş
  `$nin`'dir. KeywordList ve Text koşulları PostgreSQL'de boş sütunda yanlıştır: olumsuzlamaları (`$nor`) boş belgeleri
  kapsar. `STARTS_WITH` başa bağlı, ASCII noktalama karakterleri kaçışlanmış düzenli ifadedir (büyük/küçük harf duyarlı,
  indeks aralığına döner). Text eşleşmesi: token'lardan biri (VEYA), bir token birden çok kelimeye bölünürse hepsi (`$all`).
- İndeksler ([MongoSchema.VisibilityIndexes](../../src/Seyir.Persistence.Mongo/MongoSchema.cs#L155)) PostgreSQL'dekilerin
  karşılığı: hepsi `_id.r` ile başlar ve sıralama alanlarıyla biter. Her belgede dolu alanlar ve bölüm
  (`sa.TemporalNamespaceDivision`, filtresiz her sorgunun "boş" koşulu için) tam indekslidir; search attribute'lar ve
  çoğu belgede boş alanlar `$exists: true` ile kısmidir. KeywordList ve `tok` dizileri çok anahtarlıdır (multikey).
- Takma adlar `search_attributes` koleksiyonunda (`_id: {r, n}`, `(_id.r, col)` benzersiz): ad ya da sütun çakışması
  yinelenen anahtar hatasıdır ve transaction geri alınır. Silinen takma adın sütunu `search_attribute_scrub`'a sunucu
  saatiyle (`$$NOW`) işaretlenir; [ScrubSearchAttributeColumnAsync](../../src/Seyir.Persistence.Mongo/MongoCatalogStore.cs#L302)
  önce işarete yazar (yeniden ekleme ile çarpışsın), sonra en çok `limit` belgeden alanı `$unset` eder.
- Namespace güncellemesi `{_id, ver}` filtreli replace'tir; ad çakışması benzersiz indeksten gelir. `PurgedAt` yazılınca
  cell ilerleme kayıtları silinir. [MarkCellPurgedAsync](../../src/Seyir.Persistence.Mongo/MongoCatalogStore.cs#L414)
  namespace belgesinde bir sayaç artırır (PostgreSQL'deki `FOR SHARE` yerine): temizlendi işaretiyle eşzamanlı yazı
  çarpışır, temizlenmiş namespace'e kayıt eklenmez.

### 3.13 Sunucu bağlaması

`Seyir:Store=mongodb` seçilince `SeyirHost` tek bir `MongoContext`'i singleton kaydeder (`MongoContext.Create`: bağlantı
kurmaz) ve bütün store'ları ondan kurar. Ayarlar `Seyir:Mongo:ConnectionString` (zorunlu), `Seyir:Mongo:Database`,
`Seyir:Mongo:FenceStripes` (`SeyirHost.MongoOptionsOf`). Migration'dan önce `VerifyTopologyAsync` sunucunun replica set ya
da shard'lı küme olduğunu denetler; değilse açılış açık bir hatayla durur. Migration oturumu `MongoSchemaSession`'dır;
şema izleyicisinin havuz boşaltması yoktur (Mongo'da sunucuda hazırlanmış ifade yok).

## 4. Testler

`tests/Seyir.Persistence.Conformance/MongoContracts.cs`: `MongoFixture` tek bir `mongo:8.0` konteyneri açar
(Testcontainers, `WithReplicaSet("rs0")`), her test kendi veritabanını kullanır. Docker yoksa testler başarısız olur.
`MongoCellLeaseStoreTests`: ortak kira sözleşmesi (`CellLeaseStoreContract`). `MongoStoreSetTests`: flow, journal ve
kuyruk sözleşmesi (`StoreSetContract`). `MongoLaneStoreTests`, `MongoLaneTaskIdTests` (varsayılan seviyede pass'siz işin eski `_id` biçiminde kalması), `MongoMembershipStoreTests`,
`MongoClusterSettingsStoreTests`, `MongoNexusEndpointStoreTests`, `MongoCatalogStoreTests`: ortak lane, üyelik, küme ayarları, Nexus endpoint ve katalog sözleşmeleri.
`MongoCatalogPlanTests`: search attribute filtrelerinin kısmi indeksleri kullandığı (explain) ve değeri olmayan
belgelerin bu indekslere girmediği (`validate` anahtar sayıları). `MongoFlowStoreTests`: 16 MB'ı aşan durum (tek dev blob ya da küçük yazılarla
büyüyen belge) `StateTooLargeException` olur ve hiçbir şey yazılmaz; tek şeride düşen eşzamanlı yazıların hepsi commit
edilir. `MongoFenceTests`: kira değişimi
commit edilmemiş fence'li yazıyı bekler ve devraldıktan sonra eski epoch'lu yazı şeridi eşleştiremez; şerit sayısı
artırılınca eksik şeritler kira değişiminde eklenir. `MongoMigrationTests`: iki kez migration no-op ve her adım kayıtlı, baseline koleksiyon ve indeksleri, kilidin
bırakılana kadar dışlayıcı olması, commit edilmemiş oturumun kayıt bırakmaması. `MongoDriverAssumptionTests` adaptörün dayandığı sürücü/sunucu davranışlarını sınar: istemci düzeyi `bulkWrite`
(`IMongoClient.BulkWriteAsync`, MongoDB 8.0+) transaction içinde iki koleksiyona yazar; gövdenin iptali sonraki yazıları
da geri alır. Sürücü ya da sunucu sürümü yükseltilirken ilk bakılacak testler bunlardır.

```bash
dotnet test --project tests/Seyir.Persistence.Conformance -- --filter-class "*Mongo*"
```

## 5. Bilinen eksikler

- İlk ölçüm (2026-12-09, `a62979f`, `eng/load` varsayılan sınırlar: Seyir 4 CPU, veritabanı 4 CPU / 4 GB, tek düğüm,
  dayanıklı commit): activity taramasında PostgreSQL 800/sn'de 764/sn, MongoDB 600/sn'de 593/sn ve 800/sn'de 484/sn
  tamamladı. child (150/sn önerilen) PostgreSQL 79/sn, MongoDB 52–54/sn. İki koşuda da veritabanı CPU'su sınırdaydı
  (MongoDB ortalama ≈ %350/400); MongoDB aynı CPU ile PostgreSQL'in işinin yaklaşık üçte ikisini yapıyor. `FenceStripes`
  64 → 256 WriteConflict'i 350/sn'den 88/sn'ye indirdi ama verimi değiştirmedi: darboğaz şerit çakışması değil, işlem
  başına mongod CPU'su. `flow_run` güncellemeleri oplog'a neredeyse bütün belgeyi yazar (her yazıda değişen `info` blob'u).
  Alarm işleme hızı ve flow yeniden yüklemeleri bu turda ölçülmedi.
- Text eşleşmesi PostgreSQL'in `to_tsvector('simple')` bölmesine yakındır ama aynı değildir (ör. noktalı sayılar,
  e-posta adresleri farklı bölünebilir); doğrulanmadı.
- Flow yazısı ölçülmedi: şerit başına WriteConflict oranı ve uygun `FenceStripes` değeri yük testinde belirlenecek.
- Kaos testleri geçti; üç üyeli replica set'te birincil devri ve `w:1` commit'lerin geri alınması dahil
  ([13](13-test-altyapi.md) §4.6). Fsync dayanıklılığı (elektrik kesintisi) sınanmadı.
