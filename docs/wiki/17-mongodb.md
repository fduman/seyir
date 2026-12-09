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
fence şeritleri, `w: majority, j: true`, sürücünün transaction döngüsü. Uygulama adım adım geliyor; bugün yalnızca
altyapı (bağlam, transaction çalıştırıcı, hata tablosu, anahtar yardımcıları) migration ve `ICellLeaseStore` (fence şeritleriyle) var; diğer portlar henüz yok
(bkz. §5 Bilinen eksikler).

## 2. Dosya haritası

| Dosya | Sorumluluk |
| --- | --- |
| [MongoContext.cs](../../src/Seyir.Persistence.Mongo/MongoContext.cs) | `MongoStoreOptions` (veritabanı adı, `FenceStripes`), `MongoContext`: istemci, veritabanı, write concern profilleri (`Durable`, `Relaxed`), transaction ayarları (`DurableTxn`, `RelaxedTxn`), açılışta replica set denetimi (`OpenAsync`) |
| [MongoTransactions.cs](../../src/Seyir.Persistence.Mongo/MongoTransactions.cs) | `MongoTransactions.RunAsync` (sürücünün `WithTransactionAsync` döngüsü + belirsiz commit eşlemesi), `MongoErrors` (tek hata sınıflandırma tablosu) |
| [MongoSchema.cs](../../src/Seyir.Persistence.Mongo/MongoSchema.cs) | `MongoNames` (koleksiyon adları), `MongoIndex`, kodlu şema adımı `MongoSchemaStep`, adım listesi `MongoSchema.Steps`, `MongoSchemaSession` (kilit, geçmiş) |
| [MongoCellLeaseStore.cs](../../src/Seyir.Persistence.Mongo/MongoCellLeaseStore.cs) | `MongoCellLeaseStore` (Temporal: ShardStore), `MongoFence` (fence şeritleri: koşul, taşıma, oluşturma modelleri) |
| [MongoKeys.cs](../../src/Seyir.Persistence.Mongo/MongoKeys.cs) | Sıralı ikili `_id` kodlaması (büyük uçlu, işaret biti çevrilmiş), UUID ve blob dönüşümleri, harita anahtarlarının alan adına kaçışlanması |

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
- Boyut hataları (`BSONObjectTooLarge` 10334, `TransactionTooLarge` 257) `StateTooLargeException` olur.

### 3.3 `MongoErrors`

Tek sınıflandırma tablosu ([MongoErrors](../../src/Seyir.Persistence.Mongo/MongoTransactions.cs#L60)):
`IsTransient` (etiket), `IsDuplicateKey` (11000; tek yazı, komut ve istemci düzeyi toplu yazı hataları), `IsTooLarge`.
`MaxDocumentBytes = 12 MB`: store'lar büyük belgeleri yazmadan önce bu sınırla keser (16 MB'ın %80'i; plugin dersi:
Mongo'nun boyut hatası çağırana geçici hata gibi görünüp sonsuz yeniden denenmesin).

### 3.4 Anahtarlar ve blob'lar

- Sıralı taranan koleksiyonların `_id`'si sabit uzunluklu ikilidir: sayılar büyük uçlu ve işaret biti çevrilmiş
  (`MongoKeys.WriteInt64`), UUID'ler RFC 4122 bayt sırasıyla. Mongo aynı uzunluktaki ikili değerleri bayt bayt
  karşılaştırdığı için bayt sırası sayısal sırayla aynıdır; satır-değer aralıkları tek `_id` aralığına döner.
- UUID alanları standart UUID (BSON alt türü 4).
- Blob: `{f: (codec << 16) | sürüm, d: BinData}` (PostgreSQL'deki `_codec`/`_ver` sütunlarının karşılığı). Baytlar
  dizinin tamamıysa kopyalanmadan sürücüye verilir (`MongoKeys.Bytes`).
- Harita anahtarları alan adı olur. Alarm anahtarları kullanıcı metni (timer ID) olabildiğinden `%`, `.`, `$` ve NUL
  yüzde kodlanır (`MongoKeys.Field` / `Unfield`).

### 3.5 Migration

SQL dosyası yoktur; adımlar kodla tanımlanır ([MongoSchemaStep](../../src/Seyir.Persistence.Mongo/MongoSchema.cs#L43)):
oluşturulacak koleksiyonlar ve indeksler. Ortak `MigrationRunner` (sürüm atlama, checksum, contract kapısı;
[10 §7.3](10-persistence.md)) aynen kullanılır.

| Sürüm | Ad | Faz | İçerik |
| --- | --- | --- | --- |
| 1 | `baseline` | Expand | Bütün koleksiyonlar; ikincil indeksler `flow_run_by_tree (_id.c, tree)`, `namespaces_name` (benzersiz), `search_attributes_column (_id.r, col)` (benzersiz). Görünürlük indeksleri katalog adımında eklenecek |
| 2 | `contract_format_batch` | Contract | Şema değişikliği yok; küme biçim düzeyi 2 (batch flow'u). PostgreSQL/SQLite'taki `0002_contract_format_batch` ile aynı sürüm |

- **Checksum:** adımın kanonik metninin (sürüm, ad, faz, koleksiyon adları, indeks tanımlarının JSON'u) SHA-256'sı. Bir
  indeks tanımı değişirse uygulanmış veritabanı açılmaz (alfa'da baseline yerinde düzenlenir, [10 §13.1](10-persistence.md)).
- **İdempotent:** var olan koleksiyon atlanır (yarışta `NamespaceExists` yutulur); aynı tanımlı indeks yeniden
  oluşturulmaz. `Transactional = true` (Mongo'da `_notx` kavramı yok); `SchemaPolicyTests` Mongo adımlarını da sınar.
- **Kilit** ([TryLockAsync](../../src/Seyir.Persistence.Mongo/MongoSchema.cs#L187)): `schema_lock` koleksiyonunda
  `_id: "migration"` belgesi, sahibi ve bitişi (`$$NOW + 10 dk`, sunucu saati). Upsert filtresinde `$expr` kullanılamadığı
  için (sunucu hatası 224) önce belge yoksa eklenir, sonra "bizimse ya da süresi dolmuşsa" koşuluyla güncellenir.
  Çöken düğümün kilidi süre dolunca devralınır. Alınamazsa 1 sn aralıkla 5 dk denenir, sonra `TimeoutException`.
  `DisposeAsync` kendi kilidini siler.
- **Geri alma karşılığı:** Mongo DDL'i transaction'a alınamaz. Geçmiş kayıtları bellekte toplanır ve
  [CommitAsync](../../src/Seyir.Persistence.Mongo/MongoSchema.cs#L237)'te yazılır; commit edilmeden kapanan oturumun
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

## 4. Testler

`tests/Seyir.Persistence.Conformance/MongoContracts.cs`: `MongoFixture` tek bir `mongo:8.0` konteyneri açar
(Testcontainers, `WithReplicaSet("rs0")`), her test kendi veritabanını kullanır. Docker yoksa testler başarısız olur.
`MongoCellLeaseStoreTests`: ortak kira sözleşmesi (`CellLeaseStoreContract`). `MongoFenceTests`: kira değişimi
commit edilmemiş fence'li yazıyı bekler ve devraldıktan sonra eski epoch'lu yazı şeridi eşleştiremez; şerit sayısı
artırılınca eksik şeritler kira değişiminde eklenir. `MongoMigrationTests`: iki kez migration no-op ve her adım kayıtlı, baseline koleksiyon ve indeksleri, kilidin
bırakılana kadar dışlayıcı olması, commit edilmemiş oturumun kayıt bırakmaması. `MongoDriverAssumptionTests` adaptörün dayandığı sürücü/sunucu davranışlarını sınar: istemci düzeyi `bulkWrite`
(`IMongoClient.BulkWriteAsync`, MongoDB 8.0+) transaction içinde iki koleksiyona yazar; gövdenin iptali sonraki yazıları
da geri alır. Sürücü ya da sunucu sürümü yükseltilirken ilk bakılacak testler bunlardır.

```bash
dotnet test --project tests/Seyir.Persistence.Conformance -- --filter-class "*Mongo*"
```

## 5. Bilinen eksikler

- Portların hiçbiri henüz uygulanmadı; `SeyirHost` MongoDB'yi seçemez. Plan sırası:
  flow/journal/kuyruk, lane/üyelik/küme ayarları, katalog, sunucu bağlaması, yük ortamı ve ölçüm.
