# 10 — Persistence: port'lar, SQLite/PostgreSQL adapter'ları, şema ve migration

> **Önce bilinmesi gerekenler (Temporal'ı az bilenler için)**
>
> - **Workflow / run / history:** SDK tarafında yazdığınız workflow kodu, sunucuda bir *workflow execution* olarak yaşar.
>   Aynı workflow ID'sinin ardışık çalıştırmalarının her birine *run* denir (continue-as-new, retry, cron yeni run doğurur).
>   Sunucu her run için olaylardan (`HistoryEvent`) oluşan, yalnızca sona eklenen bir **history** tutar; worker'lar
>   kodu bu geçmişi yeniden oynatarak (replay) ilerletir. Seyir'de run = **Flow** çalıştırması, history = **Journal**.
> - **Mutable state:** Geçmişin "özet" hâli: bekleyen activity'ler, timer'lar, child'lar, açık workflow task... Sunucu
>   her adımda tüm geçmişi okumasın diye ayrıca saklanır. Seyir'de `FlowInfo` + `flow_part` haritaları.
> - **Workflow task / activity task:** Worker'a verilen iş birimleri. *Workflow task*, worker'dan "geçmişe bak, sıradaki
>   komutları söyle" ister (Seyir: **Turn**); *activity task* bir yan etkili işi çalıştırır (Seyir: **Step**).
> - **Task queue:** Worker'ların *poll* ettiği (uzun süreli bekleyen istekle iş istediği) adlı kuyruk. Seyir: **Lane**.
> - **Shard:** Temporal history servisi run'ları sabit sayıda shard'a böler; her shard'ı tek bir host sahiplenir ve
>   `range_id` ile fence'ler. Seyir: **Cell** ve **epoch**.
> - **Namespace:** Kiracı/izolasyon birimi. Seyir: **Realm** (kimliği `RealmId`).
> - **Visibility / search attribute:** "Listele/say" sorgularına (`ListWorkflowExecutions`, `CountWorkflowExecutions`)
>   cevap veren ikincil, sorgulanabilir kopya. *Search attribute*, run'a iliştirilen ve bu sorgularda filtrelenebilen
>   tipli alandır (`Keyword`, `Int`, `Datetime`...). Seyir: **Catalog**.
>
> Genel kavramlar için: [Genel bakış](01-genel-bakis.md).

## 1. Özet

Persistence katmanı Seyir çekirdeğinin (`Seyir.Core`) veritabanını hiç bilmeden çalışabilmesi için tanımlanmış **port
arayüzlerinden** (`src/Seyir.Core/Ports/*`) ve bunların iki uygulamasından (`Seyir.Persistence.Sqlite`,
`Seyir.Persistence.Postgres`) oluşur. Üçüncü adapter `Seyir.Persistence.Mongo` yapım aşamasındadır: [17](17-mongodb.md). Port'lar kaba tanelidir: *bir use case = bir transaction = bir port çağrısı*
([StoreContracts.cs](../../src/Seyir.Core/Ports/StoreContracts.cs#L3)). Doğruluk iki mekanizmaya dayanır: (1) her yazı
sahibin **epoch**'unu koşul olarak taşır (fencing), (2) flow kaydı **sürüm numarasıyla** (optimistic concurrency) yazılır.
Kayıtlar Seyir'e ait protobuf mesajları (`protos/seyir/persistence/v1/flow.proto`) olarak blob sütunlarına yazılır; journal
düğümleri ise doğrudan Temporal `HistoryEvent` baytlarıdır. `Seyir.Persistence` adapter'lar arası ortak parçayı, yani
sürüm atlayan, checksum'lı, expand/contract **migration çatısını** taşır; sunucu açılışta migration'ı çalıştırır ve
çalışırken şemayı izler. Her adapter `tests/Seyir.Persistence.Conformance` sözleşme paketini geçmek zorundadır.

## 2. Temporal'ın persistence katmanı ve Seyir karşılıkları

Temporal sunucusu persistence'ı birkaç "store" arayüzüne böler (Cassandra/MySQL/PostgreSQL/SQLite uygulamaları vardır).
Seyir aynı ayrımı, daha az tabloyla izler. Metrik ve span adları da bu eşlemeyi kullanır
([MeteredStores.cs](../../src/Seyir.Observability/MeteredStores.cs#L75)).

| Temporal store | Temporal'da ne tutar | Seyir port'u | Seyir tablosu |
| --- | --- | --- | --- |
| **ExecutionStore — execution kısmı** | `executions` (mutable state), `current_executions` (ID → güncel run), `activity_info_maps`, `timer_info_maps`, `child_execution_info_maps`, `signal_info_maps`, `request_cancel_info_maps`, `buffered_events` | `IFlowStore` | `flow_run`, `flow_current`, `flow_part` (tüm haritalar tek tabloda, `part_kind` ile), `flow_inbox` |
| **ExecutionStore — history kısmı** (eski adı HistoryStore) | `history_node` (olay partileri), `history_tree` (dallar) | `IJournalStore` (+ `IFlowStore.DeleteJournalTreeAsync`, `ScanOrphanJournalTreesAsync`) | `journal_node`. Ayrı `history_tree` tablosu yok: ağaç kimliği `flow_run.journal_tree_id`'de, dal ataları `FlowInfo.journal_ancestors`'ta |
| **ExecutionStore — task tabloları** | `transfer_tasks`, `timer_tasks`, `visibility_tasks`, `replication_tasks` | yazma: `IFlowStore` (aynı transaction'da); okuma/silme: `ICellQueueStore` | `cell_queue` (`queue_kind`: Dispatch=transfer, Alarm=timer, Catalog=visibility, Relay ve Outbound=outbound) |
| **ShardStore** | `shards` (`range_id` ile sahiplik) | `ICellLeaseStore` | `cell_lease` (`epoch` ≈ `range_id`) |
| **TaskStore** (matching) | `task_queues` (kira, `range_id`), `tasks` (backlog) | `ILaneStore` | `lane_state`, `lane_task` |
| **MetadataStore** | `namespaces` | `ICatalogStore` (namespace yöntemleri) | `namespaces`, `namespace_purge` |
| **ClusterMetadataStore** | `cluster_metadata`, `cluster_membership` | `IClusterSettingsStore`, `IMembershipStore` | `cluster_setting`, `cluster_member` |
| **VisibilityStore** | `executions_visibility` (+ ES/OpenSearch seçeneği) | `ICatalogStore` | `executions_visibility` (+ SQLite FTS5 tablosu), `search_attributes`, `search_attribute_scrub` |
| Şema araçları (`temporal-sql-tool`) | `schema_version`, `schema_update_history` | `ISchemaSession` / `MigrationRunner` | `schema_history` |

Temporal'dan önemli farklar:

- Temporal'da şema yükseltmesi ayrı bir araçla (`temporal-sql-tool`) yapılır; Seyir'de sunucu açılışta kendisi uygular ve
  küme çapında bir "contract kapısı" işletir (bkz. §7.3).
- Temporal SQL'de özel search attribute takma adları namespace kaydındadır (metadata); Seyir'de görünürlük deposunun
  `search_attributes` tablosundadır (yorum: [MeteredStores.cs](../../src/Seyir.Observability/MeteredStores.cs#L355)).
- Temporal'ın replikasyon tabloları yok; yalnızca `event_version` / `last_write_version` sütunları "ilk günden şemada"
  ([JournalStore.cs](../../src/Seyir.Core/Ports/JournalStore.cs#L32)).
- Temporal `history_tree` tutar; Seyir tutmaz (yukarıda).

## 3. Dosya haritası

| Dosya | Satır | Sorumluluk |
| --- | --- | --- |
| `src/Seyir.Core/Ports/StoreContracts.cs` | 58 | `Blob`, `BlobFormat`, `CellLease`, `LeaseResult`, `ICellLeaseStore` (Temporal: ShardStore) |
| `src/Seyir.Core/Ports/StoreErrors.cs` | 12 | `CommitOutcomeUnknownException`, `StateTooLargeException` |
| `src/Seyir.Core/Ports/FlowStore.cs` | 254 | `IFlowStore` ve istek/sonuç tipleri (`FlowSnapshot`, `FlowMutation`, `CurrentRun`, `FlowWriteOutcome` ...) |
| `src/Seyir.Core/Ports/FlowParts.cs` | 66 | `FlowPartKind` ve haritaları `flow_part` satırlarına çeviren ortak yardımcı |
| `src/Seyir.Core/Ports/JournalStore.cs` | 174 | `IJournalStore`, `JournalConflictException`, sahipsiz düğüm eleme (`JournalChain`) ve ortak sayfalama (`JournalPaging`) |
| `src/Seyir.Core/Ports/CellQueueStore.cs` | 34 | `ICellQueueStore` (okuma, aralık silme, park etme) |
| `src/Seyir.Core/Ports/LaneStore.cs` | 129 | `ILaneStore`, `LaneKey`, `LaneKind`, `LaneTask`, `LaneTaskId`, `LaneCursor`, `LaneSubqueues` |
| `src/Seyir.Core/Ports/MembershipStore.cs` | 51 | `IMembershipStore`, `IClusterSettingsStore` |
| `src/Seyir.Core/Ports/NexusEndpointStore.cs` | 50 | `INexusEndpointStore`, `NexusEndpointRow`, `NexusEndpointWrite` |
| `src/Seyir.Core/Ports/CatalogStore.cs` | 150 | `ICatalogStore`, `CatalogEntry`, `NamespaceRecord`, `SearchAttributeAlias` ... |
| `src/Seyir.Core/Ports/CatalogFilter.cs` | 69 | Görünürlük filtresinin AST'si (`CatalogFilter` alt tipleri), `CatalogColumn`, `CatalogValueType` |
| `src/Seyir.Core/Ports/IClock.cs` | 16 | Zaman portu (`TimeProvider` sarmalayıcı) |
| `src/Seyir.Core/Ports/FlowObserver.cs`, `NodeEvents.cs` | 35 / 97 | Gözlem port'ları (persistence değil; [12-host-gozlem-ui.md](12-host-gozlem-ui.md)) |
| `src/Seyir.Persistence/MigrationRunner.cs` | 200 | `ISchemaStep`, `ISchemaSession`, `MigrationPhase`, `MigrationRunner`, `SchemaIncompatibleException` |
| `src/Seyir.Persistence/EmbeddedSqlSteps.cs` | 86 | Gömülü `Schema/NNNN_ad.sql` kaynaklarından `SqlStep` üretimi, checksum, `_notx`/`contract_` ad kuralları |
| `src/Seyir.Persistence.Sqlite/SqliteDatabase.cs` | 143 | Tek yazar kapısı (bekleme `NodeCounters`'a), WAL, yazı bağlantısı |
| `src/Seyir.Persistence.Sqlite/SqliteSchema.cs` | 99 | SQLite adımları ve `SqliteSchemaSession` |
| `src/Seyir.Persistence.Sqlite/SqliteFlowStore.cs` | 596 | `IFlowStore` + `SqliteBlobs` yardımcıları |
| `src/Seyir.Persistence.Sqlite/SqliteJournalAndQueueStores.cs` | 215 | `IJournalStore`, `ICellQueueStore`, `SqliteJournalWrites` (journal ekleme, flow yazısıyla ortak) |
| `src/Seyir.Persistence.Sqlite/SqliteCellLeaseStore.cs` | 99 | `ICellLeaseStore` |
| `src/Seyir.Persistence.Sqlite/SqliteLaneStore.cs` | 140 | `ILaneStore` |
| `src/Seyir.Persistence.Sqlite/SqliteMembershipStore.cs` | 84 | `IMembershipStore` (süreç saatiyle) |
| `src/Seyir.Persistence.Sqlite/SqliteClusterSettingsStore.cs` | 28 | `IClusterSettingsStore` |
| `src/Seyir.Persistence.Sqlite/SqliteNexusEndpointStore.cs` | 127 | `INexusEndpointStore` |
| `src/Seyir.Persistence.Sqlite/SqliteCatalogStore.cs` | 433 | `ICatalogStore` |
| `src/Seyir.Persistence.Sqlite/SqliteCatalogFilter.cs` | 124 | `CatalogFilter` → SQLite SQL (json_each, FTS5) |
| `src/Seyir.Persistence.Sqlite/Schema/0001_baseline.sql` | 345 | SQLite şeması (gömülü kaynak) |
| `src/Seyir.Persistence.Postgres/PostgresSchema.cs` | 149 | PostgreSQL adımları ve `PostgresSchemaSession` (advisory lock, `_notx`) |
| `src/Seyir.Persistence.Postgres/PostgresFlowStore.cs` | 690 | `IFlowStore` (güncelleme ve oluşturma 2 gidiş-dönüş), blob yardımcıları |
| `src/Seyir.Persistence.Postgres/PostgresJournalAndQueueStores.cs` | 219 | `IJournalStore`, `ICellQueueStore`, `PostgresJournalWrites` (journal ekleme, flow yazısıyla ortak) |
| `src/Seyir.Persistence.Postgres/PostgresCellLeaseStore.cs` | 122 | `ICellLeaseStore` + `PostgresErrors` (belirsiz commit eşlemesi) |
| `src/Seyir.Persistence.Postgres/PostgresLaneStore.cs` | 162 | `ILaneStore` |
| `src/Seyir.Persistence.Postgres/PostgresMembershipStore.cs` | 61 | `IMembershipStore` (`clock_timestamp()`) |
| `src/Seyir.Persistence.Postgres/PostgresClusterSettingsStore.cs` | 30 | `IClusterSettingsStore` |
| `src/Seyir.Persistence.Postgres/PostgresNexusEndpointStore.cs` | 119 | `INexusEndpointStore` |
| `src/Seyir.Persistence.Postgres/PostgresCatalogStore.cs` | 381 | `ICatalogStore` |
| `src/Seyir.Persistence.Postgres/PostgresCatalogFilter.cs` | 82 | `CatalogFilter` → PostgreSQL SQL (JSONB `@>`, tsvector) |
| `src/Seyir.Persistence.Postgres/Schema/0001_baseline.sql` | 318 | PostgreSQL şeması (gömülü kaynak) |
| `protos/seyir/persistence/v1/flow.proto` | 506 | Kalıcı kayıt mesajları |
| `src/Seyir.Observability/MeteredStores.cs` | 360 | Metrik + span dekoratörleri |
| `tests/Seyir.Persistence.Conformance/*` | ~2 100 | Sözleşme paketleri ve adapter bağlayıcıları |

Gömülü SQL kaynakları csproj'larda bildirilir:
`<EmbeddedResource Include="Schema/**/*.sql" LogicalName="Seyir.Persistence.Sqlite.Schema.%(Filename)%(Extension)" />`
([Seyir.Persistence.Sqlite.csproj](../../src/Seyir.Persistence.Sqlite/Seyir.Persistence.Sqlite.csproj#L6),
[Seyir.Persistence.Postgres.csproj](../../src/Seyir.Persistence.Postgres/Seyir.Persistence.Postgres.csproj#L7)).
Bugün her iki adapter'da beş adım var: `0001_baseline.sql` (expand), `0002_contract_format_batch.sql` (contract; şema
değişikliği yok, yalnızca batch flow'unun küme biçim düzeyi 2'yi işaretler, [16](16-batch.md)) ve
`0003_visibility_pause_info.sql` (expand; `executions_visibility`'ye türetilmiş `TemporalPauseInfo` sütunu, Postgres'te
kısmi GIN indeksiyle; Temporal'ın visibility v1.7 `add_pause_info_search_attribute` adımının karşılığı). Postgres'te
`STORED` sütun eklemek tabloyu yeniden yazar ve bu sürede tabloyu kilitler (Temporal'ın adımı da öyle); SQLite'ta
`VIRTUAL` sütun yeniden yazmaz. Adım yeni olduğu için var olan alfa veritabanları checksum'a takılmadan açılır (§13.1).
`0004_lane_task_subqueue.sql` (expand) `lane_task`'a `subqueue` (varsayılan 3) ve `pass` (varsayılan 0) sütunlarını ekler
ve birincil anahtarı `(realm_id, lane_name, lane_kind, subqueue, pass, task_no)` yapar (§4.6). Postgres'te sütunlar
varsayılanla eklenir ve PK yeniden kurulur (indeks yeniden yazılır, bu sürede tablo kilitli); SQLite PK'yi değiştiremediği
için tablo `lane_task_new` olarak yeniden kurulup satırlar kopyalanır. Eski işler orta seviyeye (3) pass 0 ile düşer:
önceki FIFO sırası korunur. `0005_contract_format_lane_priority.sql` (contract; şema değişikliği yok) küme biçim düzeyi
5'i (`RecordFormats.LanePriority`) işaretler: o zamana kadar lane her işi seviye 3'e pass 0 ile yazar, çünkü eski sürüm
düğüm başka seviyedeki ya da pass'li işleri sırasız okur (MongoDB'de hiç göremez; [17](17-mongodb.md)). Seçenek
`LaneOptions.PriorityEnabled`, `SeyirHost`'ta `format.Supports(RecordFormats.LanePriority)`'ye bağlanır; düzey gelince
öncelik ve fairness sıralaması yeniden başlatma gerekmeden açılır ([07](07-lanes-workers.md) §4.11).
`0006_nexus_endpoints.sql` (expand) Nexus endpoint tablosunu ve tek satırlık tablo sürümünü ekler ([19](19-nexus.md) §2.2).
`0007_contract_format_nexus_operation.sql` (contract; şema değişikliği yok) küme biçim düzeyi 7'yi (`RecordFormats.NexusOperation`)
işaretler: giden kuyruk, işlem parçası (`part_kind` 5) ve Nexus alarmları ancak o zaman yazılır.
`0008_contract_format_nexus_callback.sql` (contract; şema değişikliği yok) düzey 8'i (`RecordFormats.NexusCallback`) işaretler:
tamamlanma geri çağrıları (`part_kind` 6) ve onların relay kayıtları ancak o zaman yazılır.

## 4. Temel tipler ve sözleşmeler

```mermaid
classDiagram
    direction LR
    class ICellLeaseStore {
      GetOrCreateAsync(cell, initialState)
      UpdateAsync(cell, expected, next, owner, state) LeaseResult
      AssertLeaseAsync(cell, expected, owner) LeaseResult
    }
    class IFlowStore {
      CreateAsync(CreateFlowRequest) CreateFlowResult
      UpdateAsync(UpdateFlowRequest) FlowWriteOutcome
      GetAsync / GetCurrentAsync / ListRunsAsync
      FindStoredAsync(cell, flows)
      DeleteRunAsync / DeleteRealmRunsAsync
      DeleteJournalTreeAsync / ScanOrphanJournalTreesAsync
      EnqueueAsync(cell, epoch, tasks)
    }
    class IJournalStore {
      AppendAsync(JournalAppend)
      ReadAsync(JournalRead) JournalPage
    }
    class ICellQueueStore {
      ReadAsync(cell, kind, min, max, batch) QueuePage
      RangeCompleteAsync(cell, epoch, kind, min, max) bool
      ParkAsync(cell, epoch, kind, key) bool
    }
    class ILaneStore {
      AcquireAsync(lane) Epoch
      AppendAsync / CompleteAsync (epoch) bool
      ReadAsync / CountAsync / DeleteRealmAsync
    }
    class IMembershipStore
    class IClusterSettingsStore
    class ICatalogStore
    ICellLeaseStore <|.. SqliteCellLeaseStore
    ICellLeaseStore <|.. PostgresCellLeaseStore
    IFlowStore <|.. SqliteFlowStore
    IFlowStore <|.. PostgresFlowStore
    IFlowStore <|.. MeteredFlowStore
    MeteredFlowStore o-- IFlowStore : inner
    SqliteFlowStore --> SqliteDatabase
    PostgresFlowStore --> NpgsqlDataSource
```

### 4.1 Ortak kurallar ([StoreContracts.cs](../../src/Seyir.Core/Ports/StoreContracts.cs#L3), [StoreErrors.cs](../../src/Seyir.Core/Ports/StoreErrors.cs))

- **Beklenen sonuçlar sonuç tipiyle döner, istisna atılmaz:** kira kaybı (`FlowWriteOutcome.LeaseLost`,
  `LeaseOutcome.Lost`, lane/kuyrukta `false`), koşul hatası (`FlowWriteOutcome.ConditionFailed`, namespace/search attribute
  yöntemlerinde `false`). Çağıran durumu yeniden yükler.
- **`CommitOutcomeUnknownException`:** Commit gönderildi ama cevabı alınamadı (zaman aşımı, bağlantı kopması, iptal).
  Asla koşul hatası olarak raporlanmaz; çağıran veritabanını yeniden okuyarak karar verir. Örn. `CellContext` kira
  güncellemesinde (epoch artırma; periyodik değil, bkz. [04-cell-kuyruklar.md](04-cell-kuyruklar.md)) bu istisnayı yakalayıp `AssertLeaseAsync(cell, next, owner)` ile "yazım işledi mi"yi sorar
  ([CellContext.cs](../../src/Seyir.Core/Cells/CellContext.cs#L475)). Bu yüzden kira kaydı **epoch + sahip jetonu**
  (`owner_token`) taşır: araya giren başka bir düğümün aynı epoch'a geçişi bizimki sanılmasın
  ([StoreContracts.cs](../../src/Seyir.Core/Ports/StoreContracts.cs#L17)). Yalnızca PostgreSQL adapter'ı atar
  (`PostgresErrors`, [PostgresCellLeaseStore.cs](../../src/Seyir.Persistence.Postgres/PostgresCellLeaseStore.cs#L98));
  SQLite süreç içidir ve commit'i iptal edilemez kılar, bu yüzden sonucu hep bilir
  ([SqliteCellLeaseStore.cs](../../src/Seyir.Persistence.Sqlite/SqliteCellLeaseStore.cs#L7),
  [SqliteDatabase.cs](../../src/Seyir.Persistence.Sqlite/SqliteDatabase.cs#L77)).
- **`StateTooLargeException`:** "Durum ya da transaction veritabanı sınırını aşıyor; kısmi yazı bırakılmaz." `FlowEngine`
  bunu yakalayıp `LimitExceeded` döner ([FlowEngine.cs](../../src/Seyir.Core/Flows/FlowEngine.cs#L902)). **Kodda hiçbir
  adapter bu istisnayı atmıyor** (grep ile doğrulandı); boyut sınırları bugün çekirdekte (`FlowMachineLimits`, journal
  düğümü 8 MB) uygulanıyor.
- **`JournalConflictException`:** Aynı (düğüm, txn) farklı içerikle ikinci kez yazıldı: çağıranda mantık hatası
  (Temporal: `ConditionFailedError`). Flow yazısıyla gelen düğümde (`CreateFlowRequest.Journal`, `UpdateFlowRequest.Journal`)
  bütün yazı geri alınır; sonuç kesindir (motor bunu belirsiz saymaz).
- **Blob'lar** `ReadOnlyMemory<byte>` olarak geçer; adapter mümkünse kopyalamadan sürücüye verir (Postgres:
  `NpgsqlParameter<ReadOnlyMemory<byte>>`; SQLite: segment tam dizi ise dizinin kendisi, [SqliteFlowStore.cs](../../src/Seyir.Persistence.Sqlite/SqliteFlowStore.cs#L606)).
- Hiçbir port `IClock` almaz; zaman ya veritabanı saatinden ya da çağırandan gelir (istisnalar §5.4'te).

### 4.2 `ICellLeaseStore` — cell kirası (Temporal: ShardStore)

[StoreContracts.cs:39](../../src/Seyir.Core/Ports/StoreContracts.cs#L39)

| Yöntem | Sözleşme |
| --- | --- |
| `GetOrCreateAsync(cell, initialState)` | Kayıt yoksa epoch 0, jeton `Guid.Empty` ile oluşturur; varsa okur. Yarışta tek satır (`Concurrent_get_or_create_returns_one_row`). |
| `UpdateAsync(cell, expected, nextEpoch, owner, state)` | `UPDATE ... WHERE epoch = expected`. Tutarsa jeton `owner` olur, `Held(next)`; tutmazsa kayıttaki epoch okunup `Lost(actual)` (kayıt yoksa `-1`). Sonuç bilinmezse `CommitOutcomeUnknownException`, **asla** `Lost`. |
| `AssertLeaseAsync(cell, expected, owner)` | Epoch **ve** jeton eşitse `Held`. |

`state` blob'u `CellState` mesajıdır: kuyrukların ack seviyeleri ve kapatılmış (silinen namespace'lerin) realm'leri
([flow.proto:660](../../protos/seyir/persistence/v1/flow.proto#L703)). Kira akışı [03-node-kume.md](03-node-kume.md) ve
[04-cell-kuyruklar.md](04-cell-kuyruklar.md)'de.

### 4.3 `IFlowStore` — run durumu (Temporal: ExecutionStore'un execution kısmı)

[FlowStore.cs:11](../../src/Seyir.Core/Ports/FlowStore.cs#L11). **Doğruluk kuralı 4**: run'ın özet durumu (`FlowInfo`),
haritaları, gelen kutusu, o yazıyla doğan kuyruk task'ları ve yazının journal düğümleri (`Journal`) **tek transaction'da**
yazılır; her yazı cell epoch'unu
koşul olarak taşır (numaralı "doğruluk kuralları" koddaki yorumlarda anılıyor; tam listesi repoda — README dahil — bulunamadı).

Veri tipleri:

- `FlowSnapshot` (Temporal: WorkflowSnapshot): tam durum. Yeni run'ın `StateVersion`'ı 1'dir. `Steps`, `Alarms`, `Links`,
  `StepInputs`, `NexusOperations`, `Callbacks` haritaları; `Tasks` (aynı transaction'da kuyruğa yazılacak `QueuedTask`'lar); `JournalTreeId`.
- `FlowMutation` (Temporal: WorkflowMutation): delta. Haritalar *upsert + delete* kümeleri (`Callbacks` yalnızca upsert: run silinene kadar durur); `AppendInbox` bir
  **eklemedir, değiştirme değil**; `ClearInbox` eklemeden önce uygulanır (yorum: "Mongo plugin'indeki buffered events
  dersi", [FlowStore.cs:200](../../src/Seyir.Core/Ports/FlowStore.cs#L236)). Koşul: kayıttaki `state_version ==
  ExpectedStateVersion`; yazıdan sonra sürüm `+1`.
- `CurrentRun` (Temporal: `current_executions`): run kimliği, `CreateRequestId` (aynı start isteğinin tekrarını tanımak),
  `Status` (Running/Closed), `ExecutionStatus` (Temporal enum değeri), `StartTime`, `LastWriteVersion`. ID yeniden kullanım
  ve çakışma politikaları buna göre verilir.
- `FlowRecord`: snapshot + gelen kutusu (eklenme sırasıyla).

| Yöntem | Koşullar | Atomik olarak yazılan |
| --- | --- | --- |
| `CreateAsync(CreateFlowRequest)` | epoch; `BrandNew`: current yok; `ReplaceClosed`: current `PreviousRunId`'yi göstermeli ve `Closed` olmalı | `journal_node` (`Journal`: yeni run'ın ilk olayları), `flow_current` (ekle ya da taşı), `flow_run`, bütün `flow_part`'lar, `cell_queue` task'ları. Koşul hatasında `CreateFlowResult.Existing` gerçek current'ı taşır (dedup/politika için). |
| `UpdateAsync(UpdateFlowRequest)` | epoch; `state_version`; `UpdateCurrent` ise run current olmalı, `BypassCurrent` ise olmamalı (ör. continue-as-new sonrası eski run'a geç gelen yazı); `NewRunBase` verilmişse taban run hâlâ var olmalı | `journal_node` (`Journal`: run'ın yeni olayları, ardıl run'ınkiler dahil), `flow_run` güncelleme, parça silme/upsert, inbox temizleme/ekleme, task'lar; `UpdateCurrent` + `NewRun` (continue-as-new / reset): yeni run eklenir ve current ona taşınır; aksi halde current'ın durum alanları güncellenir |
| `GetAsync` | — | Tek anlık görüntüden okuma (SQLite: deferred okuma transaction'ı + WAL; Postgres: `REPEATABLE READ`) |
| `FindStoredAsync(cell, flows)` | — | Verilen run'lardan kaydı duranlar; yalnızca varlık, durum yüklenmez (Postgres ve MongoDB: tek sorgu; SQLite: tek bağlantıda run başına bir arama) |
| `GetCurrentAsync`, `ListRunsAsync(cell, after, limit)` | — | `(realm, flow, run)` sırasıyla cell taraması |
| `DeleteRunAsync(DeleteRunRequest)` | epoch; sürüm | run'ın durumu, parçaları, inbox'ı, run'ı gösteriyorsa current; `Tasks` (görünürlük ve journal temizliği) aynı transaction'da. Journal'a dokunmaz. |
| `DeleteRealmRunsAsync(DeleteRealmRunsRequest)` | epoch | Namespace silme: en çok `Limit` run seçilir, önce ağaçlarından en çok `JournalNodeLimit` (motor 1000 verir) düğüm silinir; sınır dolarsa run'lar sonraki çağrıya kalır. **Run satırı ağacından sonra silinir**: yarıda kalan iş tekrarlanabilir. Dönüş: silinen run + düğüm sayısı (0 = bitti). |
| `DeleteJournalTreeAsync(cell, tree, limit)` | **epoch yok**; ağacı kullanan run varsa hiçbir şey silmez | Ağacın en çok `limit` düğümü. Epoch'suz olması güvenli: kullanılmayan ağaca yeni run bağlanamaz (reset tabanın varlığını koşul koyar). |
| `EnqueueAsync(cell, epoch, tasks)` | epoch | Run'a bağlı olmayan task'lar (ör. büyük ağaç silmenin devamı) |
| `ScanOrphanJournalTreesAsync(cell, after, writtenBeforeTxn, limit)` | — | Temporal history scavenger karşılığı: hiçbir run'ın kullanmadığı ve bütün düğümleri `writtenBeforeTxn`'den önceki txn'lerle yazılmış (artık commit edilemeyecek) ağaçlar. Gevşek indeks taraması (birincil anahtar önekiyle sıradaki ağaca atlama). |

**PostgreSQL: tablo taraması yasağı.** `flow_part` ve `flow_inbox`'a dokunan transaction'lar (`GetAsync`, parça ya da
gelen kutusu yazan `UpdateAsync`, `DeleteRunAsync`, `DeleteRealmRunsAsync`) batch'lerine `SET LOCAL enable_seqscan = off`
koyar ([`AddIndexOnly`](../../src/Seyir.Persistence.Postgres/PostgresFlowStore.cs#L595)). Bu tablolarda az canlı satır, çok
yazma ve silme vardır: satır sayısı tahmini sıfıra yakınken ölü kayıtlarla şişmiş indeks planlayıcıya pahalı görünür ve tam
anahtarla yapılan silme bütün tabloyu tarar (yükte onlarca saniyelik tıkanma). Ayar transaction'la biter, havuzdaki
bağlantıda kalmaz (test: `Run_parts_are_never_found_by_scanning_the_table`). Bu tabloların birine yeni bir sorgu ekleyen
değişiklik de onu kullanmalı.

`UpdateFlowRequest.Validate()` adapter'lar yazmadan önce çağırır: `NewRun` yalnızca `UpdateCurrent` ile, eski run
`Closed` olmalı, yeni run aynı realm/flow ID'yi ve farklı run ID'yi taşımalı
([FlowStore.cs:173](../../src/Seyir.Core/Ports/FlowStore.cs#L179)). `CreateFlowRequest.Validate()` ve
`UpdateFlowRequest.Validate()` journal düğümlerinin yazının cell'inde olduğunu da denetler (`JournalAppend.ValidateCell`).

Journal düğümleri koşullardan sonra, aynı transaction'da yazılır; koşul tutmazsa (`LeaseLost`, `ConditionFailed`) ya da
yazı commit edilmezse düğümler de yazılmaz. Tekrar kuralı `IJournalStore.AppendAsync` ile aynıdır: aynı (düğüm, txn) aynı
içerikle zaten varsa kabul, farklı içerikle varsa transaction geri alınır ve `JournalConflictException`. Uygulama iki
adapter'da da tek başına yazıyla ortaktır (`PostgresJournalWrites`, `SqliteJournalWrites`).

`FlowParts` ([FlowParts.cs](../../src/Seyir.Core/Ports/FlowParts.cs)) haritaları `flow_part` satırlarına çevirir; anahtar
`long` ise invariant kültürle metne yazılır. Önemli ayrıntı: **step silinince `StepInput` parçası da silinir**
([FlowParts.cs:46](../../src/Seyir.Core/Ports/FlowParts.cs#L46)). `FlowPartKind` değerleri şemada saklanır, değiştirilmez.

### 4.4 `IJournalStore` — geçmiş (Temporal: history_node)

[JournalStore.cs:9](../../src/Seyir.Core/Ports/JournalStore.cs#L12)

- Bir **journal düğümü** bir toplu yazıdaki olaylardır; anahtarı ilk olayın ID'si (`NodeId`). Her yazı bir **txn** kimliği
  alır (yazı biletinden, cell içinde artan; [FlowCodec.cs](../../src/Seyir.Core/Flows/FlowCodec.cs) `TxnIdOf`) ve bir
  önceki geçerli düğümün txn'ini (`PrevTxnId`) taşır. Böylece düğümler bağlı bir zincir oluşturur.
- Motorun düğümleri **flow yazısıyla aynı transaction'da** gider (`CreateFlowRequest.Journal`, `UpdateFlowRequest.Journal`;
  [FlowEngine.AddJournalAppends](../../src/Seyir.Core/Flows/FlowEngine.cs#L1791)): yazı başına tek commit, başarısız
  yazı düğüm bırakmaz. Temporal'ın SQL deposu history'yi ayrı transaction'da önce yazar ("önce history, sonra durum");
  Seyir bunu eskiden aynen yapıyordu ve her başlatma iki dayanıklı commit (PostgreSQL'de iki WAL fsync'i) ödüyordu.
  Txn kimlikleri G/Ç'den önce yazı biletinden geldiği için ayrı commit'e doğruluk açısından gerek yoktur.
- `AppendAsync` tek başına (kendi transaction'ında) yazar; motor kullanmaz (testler ve araçlar). Eski sürümlerin ayrı
  journal yazısından ya da bu yoldan kalmış **sahipsiz** düğümler hâlâ olabilir: okumada `JournalChain.Select` onları
  eler, yetim ağaçları scavenger siler. Bu mekanizmalar korunur.
- `AppendAsync`: aynı (düğüm, txn) **aynı içerikle** ikinci kez yazılırsa sessizce kabul (belirsiz commit sonrası tekrar);
  farklı içerikse `JournalConflictException`. Uygulama: `INSERT ... ON CONFLICT DO NOTHING`, etkilenen satır yoksa mevcut
  satırın `prev_txn_no` ve baytları karşılaştırılır.
- `ReadAsync`: `[MinNodeId, ExclusiveMaxNodeId)` aralığındaki geçerli zinciri en çok `PageSize` düğüm olarak döner.
- **`JournalChain.Select`** ([JournalStore.cs:66](../../src/Seyir.Core/Ports/JournalStore.cs#L83)): satırlar `node asc,
  txn desc` gelir; çapa yoksa ilk düğümde en yüksek txn seçilir, sonraki her düğümde `prev_txn == önceki seçilen txn` olan
  en yüksek txn. Eşleşen yazısı olmayan düğüm tümüyle sahipsizdir ve atlanır (Temporal ile aynı). `JournalPageStatus.Broken`
  "geriye uyum için" duruyor, artık hiç dönmez.
- **`JournalPaging`** ([JournalStore.cs:100](../../src/Seyir.Core/Ports/JournalStore.cs#L117)): adapter `PageSize*4` ham
  satır okur; ham sayfa doluysa son düğüm eksik olabilir, o düğüm sonraki sayfaya kalır. Ham sayfa tek bir düğümün
  (çok sayıda sahipsiz) satırlarıyla dolduysa adapter o düğümün tamamını ayrıca okur (`NeedsWholeNode`), yoksa yanlış
  "zincir bitti" sonucu çıkardı. Bu mantık iki adapter'da birebir aynı biçimde kullanılır.
- Reset yeni dalı tabanın düğümlerinden çatallar, olaylar kopyalanmaz (`FlowInfo.journal_ancestors`).

### 4.5 `ICellQueueStore` — cell kuyrukları (Temporal: history task tabloları)

[CellQueueStore.cs:9](../../src/Seyir.Core/Ports/CellQueueStore.cs#L9). Task'lar **yalnızca** flow yazısıyla (ya da
`EnqueueAsync`) eklenir; bu port okur ve işlenmişleri siler.

- Anahtar `QueueKey(FireAtTicks, TaskId)`; hemen kuyruklarda `FireAtTicks = 0`
  ([QueueKeys.cs:39](../../src/Seyir.Core/Queues/QueueKeys.cs#L39)). Türler: `Dispatch=1`, `Alarm=2`, `Catalog=3`,
  `Relay=4`, `Outbound=5`; park edilmiş tür `0x40 | asıl tür` ([QueueKeys.cs:28](../../src/Seyir.Core/Queues/QueueKeys.cs#L28)).
- `ReadAsync`: `[min, max)` aralığından en çok `batchSize` task, anahtar sırasıyla; `batchSize+1` okunur, fazlası
  `NextKey` olur. Dispatch kuyruğunda üst sınır `CellContext.DispatchReadLimit`'i aşamaz (kural 1, çağıranın sorumluluğu).
- `RangeCompleteAsync(cell, epoch, ...)`: aralığı **yalnızca kira hâlâ `epoch` ise** siler. Neden: cell'i kaybettiğini
  henüz bilmeyen eski sahip, yeni sahibin yazdığı alarmları kendi bayat durumuna göre "işlendi" sayıp silmesin.
  `QueueRange.Validate` sınırsız ya da boş aralığı reddeder (Mongo plugin dersi).
- `ParkAsync`: task'ı tek transaction'da park türüne taşır (silmez); yoksa ya da zaten park edildiyse no-op.

### 4.6 `ILaneStore` — task queue backlog'u (Temporal: matching TaskStore)

[LaneStore.cs:34](../../src/Seyir.Core/Ports/LaneStore.cs#L78). Senkron eşleşmeyen işler (bekleyen poller yoksa) burada
kalıcı olarak bekler; dispatch kuyruğundaki kayıt ancak lane'e yazıldıktan sonra silinir (iş kaybolmaz).

- `AcquireAsync`: lane'i devralır, `epoch` +1 (yoksa 1) ve yeni epoch'u döner. Upsert + `RETURNING`.
- `AppendAsync`/`CompleteAsync(lane, epoch, ...)`: epoch tutmazsa hiçbir şey yazmaz, `false`. İkisi de idempotent
  (`ON CONFLICT DO NOTHING`; tekrar silmek zararsız). Silme işin tam anahtarıyla (`LaneTaskId`: subqueue, pass, task_no)
  yapılır.
- **Subqueue ve pass** (Temporal: matching'in öncelik subqueue'ları ve fairness'ın "fair level"ı): her iş bir
  `Subqueue`'dadır (öncelik seviyesi, 1 en yüksek, `LaneSubqueues.Levels = 5`, önceliksiz iş `Default = 3`) ve subqueue
  içinde (`Pass`, `TaskNo`) sırasıyla okunur. `ReadAsync(lane, subqueue, after, limit)` backlog'u (subqueue, pass,
  task_no) sırasıyla, (`subqueue`, `after`)'dan sonrasını okur: önce o seviyede `LaneCursor` konumundan (`(pass, task_no)`,
  sözlük sırası) büyük işler, sonra sonraki seviyelerin hepsi baştan (SQL'de üç sütunlu satır-değer karşılaştırması, PK
  aralık taraması). Böylece boş seviyeler tek okumada geçilir. Fairness kapalıyken `Pass` 0'dır, sıra `TaskNo`'nun
  sırasıdır. `Lane` işi önceliğinin seviyesine yazar; pass fairness kapalıyken 0, açıkken stride sırasıdır
  ([07](07-lanes-workers.md)).
  Okuma konumunun gerisine (daha küçük pass ile) yazılan bir iş o konumdan okunmaz; baştan okumak gerekir.
- `TaskNo`: `(epoch << 32) + sıra` ([LaneStore.cs:26](../../src/Seyir.Core/Ports/LaneStore.cs#L26),
  [Lane.cs:871](../../src/Seyir.Core/Lanes/Lane.cs#L1010)); yeni sahibin numaraları eskininkilerle çakışmaz.
- `MaxPassAsync(lane, subqueue)`: seviyedeki en büyük pass (iş yoksa 0); fairness'ta yeni sahip bilinmeyen anahtarları
  bundan başlatır. SQL'de PK'nin sonundan tek satır (`ORDER BY pass DESC, task_no DESC LIMIT 1`), Mongo'da seviyenin `_id`
  aralığının sonundan tek belge; varsayılan gövde seviyeyi baştan okur.
- `CountBySubqueueAsync`: seviye başına iş sayısı (toplam sınırlı; `DescribeTaskQueue`'nun `stats_by_priority_key`'i).
  SQL'de sınırlı alt sorgu üzerinde `GROUP BY subqueue`, Mongo'da `$match`/`$limit`/`$group`; varsayılan gövde sayfa sayfa
  okur (sticky store bellekte sayar).
- `CountAsync`: yaklaşık backlog (Temporal: approximate backlog count); arayüzde sayfa sayfa okuyan bir varsayılan gövde
  var, iki adapter da `COUNT(*) ... LIMIT` ile override eder.
- `DeleteRealmAsync(realm, limit)`: lane kayıtlarını ilk çağrıda siler (sahiplerin sonraki yazıları epoch'u bulamayıp
  reddedilir), işleri partiler hâlinde.
- `LaneKind.StickyTurn = 3` ve `LaneKind.Nexus = 4` bellekte tutulur (`StickyLaneStore`), veritabanına yazılmaz; şema yorumu yalnızca 1 ve 2'yi
  anar.

### 4.7 `IMembershipStore` ve `IClusterSettingsStore` (Temporal: ClusterMetadataStore)

[MembershipStore.cs](../../src/Seyir.Core/Ports/MembershipStore.cs)

- Canlılık **yalnızca veritabanı saatiyle** hesaplanır: heartbeat `şimdi + ttl` yazar, okuma `şimdi`'den sonra dolanları
  döner. Düğüm saatleri arasındaki kayma halkaları ayırmasın diye.
- `HeartbeatAsync`: aynı adla daha yeni başlamış oturum (`session_start` büyük) kayıtlıysa yazmaz ve `false` döner (bu süreç
  yerine geçilmiştir). İstisna: kayıt süresi dolmuşsa öncelik aranmaz (düğüm saati geri gitmiş olabilir).
- `SchemaVersion`: düğümün bildiği en yüksek şema sürümü; migration'ın contract kapısı buradan hesaplanır (§7.3).
- `LeaveAsync(node, session)`: yalnızca oturum hâlâ aynıysa siler. `PruneAsync(expiredFor)`.
- `IClusterSettingsStore.GetOrInitAsync(name, proposed)`: yarışta ilk yazan kazanır (ör. `Seyir:CellCount`).
  `CompareAndSetAsync(name, expected, value)`: kayıtlı değer `expected` ise (null: kayıt yok) yazar; çalışırken değişen
  ayarlar (`workflow_rules`, [18](18-workflow-kurallari.md)) yalnızca böyle yazılır. `GetAsync`: kayıt yoksa null.
  `workflow_rules` kaydı kural girdisi başına ayrı çözülür: çözülemeyen girdi `WorkflowRuleSet.broken_rules`'a gider
  (depoda bu alan yoktur) ve sonraki yazılarda ham baytlarıyla `rules` girdisi olarak geri yazılır.
  `WorkflowRule` hem Seyir kurallarını (`hold`, `block_start`) hem Temporal workflow rule'larını (`activity_pause`,
  `activity_predicate`; bitişi boş olabilir) taşır; bir girdi ikisinden yalnızca birine ait olabilir.
- Üyelik tavsiyedir; asıl güvenlik cell epoch fence'idir.

### 4.7.1 `INexusEndpointStore` (Temporal: NexusEndpointManager)

[NexusEndpointStore.cs](../../src/Seyir.Core/Ports/NexusEndpointStore.cs): küme geneli endpoint satırları ve tablo sürümü.
`CreateAsync`, `UpdateAsync` (satır sürümüyle iyimser) ve `DeleteAsync` tablo sürümünü aynı transaction'da artırır;
`ListAsync` sürümü satırlardan önce okur. Ayrıntı ve invariant'lar: [19](19-nexus.md) §2.2.

### 4.8 `ICatalogStore` (Temporal: VisibilityStore + MetadataStore'un namespace kısmı)

[CatalogStore.cs:95](../../src/Seyir.Core/Ports/CatalogStore.cs#L95). Ayrıntılı iş mantığı:
[08-gorunurluk-namespace.md](08-gorunurluk-namespace.md).

| Yöntem grubu | Sözleşme |
| --- | --- |
| `UpsertAsync(CatalogEntry)` | En az bir kez gelir (catalog kuyruğu işleyicisi, [QueueProcessors.cs:1764](../../src/Seyir.Core/Queues/QueueProcessors.cs#L2121)). `ON CONFLICT ... DO UPDATE ... WHERE excluded.version >= version`: eski sürüm sessizce yok sayılır. |
| `UpsertManyAsync(entries)` | Toplu hâli; atomik, tek dayanıklı commit (catalog işleyicisi bir sayfanın run'larını böyle yazar). Aynı run birden çok kez gelebilir, sürüm kuralı satır başına. PostgreSQL: aynı ifadelerden bir `NpgsqlBatch` (örtük tek transaction); SQLite: tek yazı transaction'ı. Varsayılan arayüz uygulaması tek tek yazar. |
| `DeleteExecutionAsync`, `DeleteRealmVisibilityAsync(realm, limit)` | Kayıt yoksa no-op. Realm silmede kayıt kalmadıysa (`deleted < limit`) takma ad ve scrub kayıtları da silinir. |
| `ListAsync(CatalogListRequest)` | Temporal SQL sırası: `COALESCE(close_time, ∞) DESC, start_time DESC, run_id DESC`; imleç (`CatalogCursor`) son satır, satır-değer karşılaştırmasıyla sayfalar (önceki sayfalar taranmaz). `PageSize+1` okunur. |
| `CountAsync(CatalogCountRequest)` | Toplam ya da `GROUP BY` (yalnızca bilinen sütun). |
| `List/Add/RemoveSearchAttributesAsync` | Ekleme hep-ya-hiç (çakışmada `false`); eklenen sütunların scrub işareti aynı transaction'da silinir. Kaldırma, sütunu scrub'a işaretler. |
| `ListSearchAttributeScrubsAsync`, `ScrubSearchAttributeColumnAsync(realm, column, limit, settle)` | İşaret varsa en çok `limit` satırdan değeri JSON'dan siler; değer kalmadıysa ve işaret `settle`'dan eskiyse işareti de siler (sütun yeniden verilebilir). Sütun adı SQL'e yazıldığı için yalnızca `VisibilityQueries.PreallocatedColumns` kabul edilir. |
| `ListNamespacesAsync`, `InsertNamespaceAsync`, `UpdateNamespaceAsync(record, expectedVersion)` | Ekleme: kimlik ya da ad çakışırsa `false`. Güncelleme: **iyimser eşzamanlılık** (`WHERE version = expected`) ve ad başka kayıtta kullanılmıyorsa; `PurgedAt` doluysa `namespace_purge` ilerleme satırları da silinir. |
| `MarkCellPurgedAsync`, `CountPurgedCellsAsync` | Namespace silmenin cell başına ilerlemesi; namespace zaten temizlendi işaretliyse geç kalan düğüm yetim satır bırakmaz. |

## 5. Şema

### 5.1 ER diyagramı

Şemada **hiç yabancı anahtar yok** (SQLite bağlantı dizesinde `ForeignKeys=true` açık olsa da). İlişkiler mantıksaldır;
diyagramdaki çizgiler anahtar paylaşımını gösterir.

```mermaid
erDiagram
    cell_lease ||--o{ cell_queue : "cell_no"
    cell_lease ||--o{ flow_current : "cell_no (epoch fence)"
    cell_lease ||--o{ journal_node : "cell_no"
    flow_current |o--|| flow_run : "cell,realm,flow + run_id"
    flow_run ||--o{ flow_part : "cell,realm,flow,run"
    flow_run ||--o{ flow_inbox : "cell,realm,flow,run"
    flow_run }o--|| journal_node : "journal_tree_id = tree_id"
    namespaces ||--o{ flow_run : "id = realm_id"
    namespaces ||--o{ executions_visibility : "id = realm_id"
    namespaces ||--o{ search_attributes : "id = realm_id"
    namespaces ||--o{ search_attribute_scrub : "id = realm_id"
    namespaces ||--o{ namespace_purge : "id = namespace_id"
    namespaces ||--o{ lane_state : "id = realm_id"
    lane_state ||--o{ lane_task : "realm,name,kind"

    cell_lease {
      int cell_no PK
      bigint epoch
      uuid owner_token
      bytes state_blob "CellState"
    }
    cell_queue {
      int cell_no PK
      smallint queue_kind PK
      bigint fire_at PK
      bigint task_no PK
      bytes payload "Dispatch/Alarm/Relay/CatalogRecord"
    }
    journal_node {
      int cell_no PK
      uuid tree_id PK
      uuid branch_id PK
      bigint node_no PK
      bigint txn_no PK
      bigint prev_txn_no
      bigint event_version
      bytes events "temporal History"
    }
    flow_current {
      int cell_no PK
      uuid realm_id PK
      text flow_id PK
      uuid run_id
      text create_request_id
      smallint status
      smallint exec_status
      time start_time
      bigint last_write_version
    }
    flow_run {
      int cell_no PK
      uuid realm_id PK
      text flow_id PK
      uuid run_id PK
      bigint state_version
      bigint next_entry_id
      bytes info "FlowInfo"
      uuid journal_tree_id
    }
    flow_part {
      int cell_no PK
      uuid realm_id PK
      text flow_id PK
      uuid run_id PK
      smallint part_kind PK
      text part_key PK
      bytes data
    }
    flow_inbox {
      int cell_no PK
      uuid realm_id PK
      text flow_id PK
      uuid run_id PK
      bigint seq PK
      bytes data "InboxEntry"
    }
    lane_state {
      uuid realm_id PK
      text lane_name PK
      smallint lane_kind PK
      bigint epoch
    }
    lane_task {
      uuid realm_id PK
      text lane_name PK
      smallint lane_kind PK
      smallint subqueue PK
      bigint pass PK
      bigint task_no PK
      bytes payload "DispatchRecord"
    }
    cluster_member {
      text node_id PK
      text address
      uuid session_id
      bigint session_start
      int schema_version
      time heartbeat_at
      time expires_at
    }
    cluster_setting {
      text name PK
      text value
    }
    executions_visibility {
      uuid realm_id PK
      uuid run_id PK
      bigint version
      text workflow_id
      smallint status
      time start_time
      time close_time
      json search_attributes
      bytes info "WorkflowExecutionInfo"
    }
    search_attributes {
      uuid realm_id PK
      text name PK
      text column_name UK
      smallint value_type
    }
    search_attribute_scrub {
      uuid realm_id PK
      text column_name PK
      text name
      smallint value_type
      time removed_at
    }
    namespaces {
      uuid id PK
      text name UK
      smallint state
      bigint version
      text data
    }
    namespace_purge {
      uuid namespace_id PK
      int cell_no PK
      time done_at
    }
    schema_history {
      int version PK
      text name
      text checksum
      smallint phase
    }
```

(Postgres tipleri gösterildi; SQLite karşılıkları aşağıdaki tabloda. `schema_history` migration oturumu tarafından
oluşturulur, `0001_baseline.sql`'de değil.)

### 5.2 Tablolar

Her blob sütunu üçlüdür: `<ad>` (bayt), `<ad>_codec` (codec; bugün 1 = protobuf), `<ad>_ver` (format sürümü). Tablo
adlarındaki "kullanan port" yazan/okuyanı gösterir.

| Tablo | Birincil anahtar / benzersizlik | İndeksler | Port | Notlar |
| --- | --- | --- | --- | --- |
| `cell_lease` | `cell_no` | — | `ICellLeaseStore` (yazar), flow/kuyruk yazıları epoch'u okur | `epoch`, `owner_token` (16 bayt / uuid), `state_blob` (`CellState`) |
| `cell_queue` | `(cell_no, queue_kind, fire_at, task_no)` | PK yeterli (satır-değer aralık taraması) | yazma `IFlowStore`, okuma/silme `ICellQueueStore` | `payload`: `DispatchRecord` / `AlarmRecord` / `RelayRecord` / `CatalogRecord` |
| `journal_node` | `(cell_no, tree_id, branch_id, node_no, txn_no)` | PK; orphan taraması `(cell_no, tree_id)` önekini kullanır. `tree_id` UUIDv7: eklemeler indeksin sağ ucunda toplanır | `IJournalStore`; silme/tarama `IFlowStore` | `events`: Temporal `History` mesajı. `events_ver DEFAULT 1` |
| `flow_current` | `(cell_no, realm_id, flow_id)` | — | `IFlowStore` | Temporal `current_executions`. `start_time`: SQLite Unix **ms**, Postgres `timestamptz` |
| `flow_run` | `(cell_no, realm_id, flow_id, run_id)` | `flow_run_by_tree (cell_no, journal_tree_id)` | `IFlowStore` | `state_version` her yazıda +1; `info` = `FlowInfo` (değişen alanlar önce, nadiren değişenler sonda: HOT güncellemede sabit son WAL'a girmez, [05](05-flow-cekirdek.md)); `journal_tree_id` silmede ağacı bulmak için |
| `flow_part` | `(cell_no, realm_id, flow_id, run_id, part_kind, part_key)` | — | `IFlowStore` | `part_kind`: 1 Step, 2 Alarm, 3 Link ("subflow"), 4 StepInput, 5 NexusOperation, 6 Callback. **Şema yorumu yalnızca 1–3'ü anar** ([0001_baseline.sql:80](../../src/Seyir.Persistence.Sqlite/Schema/0001_baseline.sql#L80)); 4, 5 ve 6 koddadır ([FlowParts.cs:11](../../src/Seyir.Core/Ports/FlowParts.cs#L11)) |
| `flow_inbox` | `(cell_no, realm_id, flow_id, run_id, seq)` | — | `IFlowStore` | Temporal `buffered_events`; `seq = MAX(seq)+1` ile eklenir; yalnızca eklenir ya da toptan silinir |
| `lane_state` | `(realm_id, lane_name, lane_kind)` | — | `ILaneStore` | `epoch` |
| `lane_task` | `(realm_id, lane_name, lane_kind, subqueue, pass, task_no)` | — | `ILaneStore` | `payload`: `DispatchRecord` (workflow'larınki `HoldFacts` taşır, [18](18-workflow-kurallari.md)) |
| `cluster_member` | `node_id` | — | `IMembershipStore` | Zamanlar: SQLite UTC tick (INTEGER), Postgres `timestamptz` |
| `cluster_setting` | `name` | — | `IClusterSettingsStore` | Bir kez yazılır; `workflow_rules` karşılaştır-ve-yaz ile değişir |
| `nexus_endpoints` | `id`, `name UNIQUE` | — | `INexusEndpointStore` | `data`: `NexusEndpointData`; `version` satır sürümü |
| `nexus_endpoints_version` | `id` (hep 1) | — | `INexusEndpointStore` | Tablo sürümü; her endpoint değişikliğinde artar |
| `executions_visibility` | Postgres: PK `(realm_id, run_id)`; SQLite: `id INTEGER PRIMARY KEY` + `UNIQUE (realm_id, run_id)` | `vis_default` ve her sorgulanabilir sütun için `(realm_id, <sütun>, COALESCE(close_time, ∞) DESC, start_time DESC, run_id DESC)`; Postgres'te KeywordList/predefined liste sütunları için GIN `jsonb_path_ops`, Text için GIN tsvector | `ICatalogStore` | Ayrıntı §5.3 |
| `executions_visibility_fts_text` (yalnızca SQLite) | FTS5 sanal tablo, `content='executions_visibility'`, `content_rowid='id'` | — | `ICatalogStore` | Tetikleyicilerle eşitlenir (insert/delete/update; yalnızca Text değeri değişince) |
| `search_attributes` | `(realm_id, name)`, `UNIQUE (realm_id, column_name)` | — | `ICatalogStore` | `value_type` = `CatalogValueType` (kalıcı enum) |
| `search_attribute_scrub` | `(realm_id, column_name)` | — | `ICatalogStore` | `removed_at`: SQLite Unix µs, Postgres `timestamptz` |
| `namespaces` | `id`, `name UNIQUE` | — | `ICatalogStore` | `data` metin (`NamespaceData.Encode`), `retention_ms`, `version` (iyimser kilit), silinme alanları |
| `namespace_purge` | `(namespace_id, cell_no)` | — | `ICatalogStore` | Namespace silmenin cell başına ilerlemesi |
| `schema_history` | `version` | — | `ISchemaSession` | `name`, `checksum` (SHA-256 hex), `phase` (1 expand, 2 contract), `applied_at`, `duration_ms` |

### 5.3 `executions_visibility` ayrıntısı

- Sistem sütunları: `workflow_id`, `workflow_type_name`, `task_queue`, `status`, `start_time`, `execution_time`,
  `close_time`, `history_length`, `history_size_bytes`, `execution_duration` (ns), `parent_*`, `root_*`,
  `state_transition_count` (Seyir saymaz, hep NULL), `info` (`WorkflowExecutionInfo`, store çözmez).
- `search_attributes`: sütun adıyla JSON nesnesi (`{"Keyword01":"a"}`); takma ad → sütun eşlemesi `search_attributes`
  tablosundan. Tipli sütunlar JSON'dan **türetilir** (generated column):
  - SQLite: `GENERATED ALWAYS AS (json_extract(...)) VIRTUAL`; tablo bu yüzden `STRICT` değil.
  - Postgres: `GENERATED ALWAYS AS (search_attributes->>'X' ...) STORED`; Keyword'ler `text COLLATE "C"`; KeywordList ve
    `TemporalChangeVersion`/`BinaryChecksums`/`BuildIds` `jsonb`; Text için ayrıca `TextNN_tsv tsvector` ('simple').
- Önceden ayrılmış sütunlar (Temporal SQL gibi): `Keyword01..10`, `KeywordList01..03`, `Text01..03`, `Int01..03`,
  `Double01..03`, `Bool01..03`, `Datetime01..03`; önceden tanımlılar: `TemporalChangeVersion`, `BinaryChecksums`,
  `BuildIds`, `BatcherUser`, `TemporalScheduledStartTime`, `TemporalScheduledById`, `TemporalSchedulePaused`,
  `TemporalPauseInfo` (adım 3), `TemporalNamespaceDivision`
  ([VisibilityQuery.cs:52](../../src/Seyir.Core/Visibility/VisibilityQuery.cs#L52)).
- Zaman birimi (bu tabloda): SQLite'ta bütün zamanlar Unix **mikrosaniye** INTEGER; Postgres'te sistem zamanları `timestamptz`,
  search attribute `Datetime`'ları bigint Unix µs.
- SQLite açık `id`: FTS dizini satırlara bununla bağlanır, `VACUUM` onu yeniden numaralamaz.
- **İndeks farkı:** SQLite'ta KeywordList ve önceden tanımlı liste sütunları için indeks yok (`json_each` taraması);
  Postgres'te GIN.
- **Kısmi indeksler:** varsayılan sıralamanın (`vis_default`) ve her satırda dolu sistem sütunlarının (`workflow_id`,
  `workflow_type_name`, `status`, `task_queue`, `execution_time`, `root_workflow_id`) indeksleri tamdır;
  `TemporalNamespaceDivision`'ınki de tamdır, çünkü filtresiz her sorguya eklenen `TemporalNamespaceDivision IS NULL`
  koşulunu karşılar. Search attribute sütunlarının (`Keyword01..10`, `Int/Double/Bool/Datetime01..03`, `BatcherUser`,
  `TemporalScheduled*`), seyrek sistem sütunlarının (`parent_workflow_id`; yalnızca kapanmışta dolu `history_length`,
  `execution_duration`, `state_transition_count`) ve Postgres'teki JSONB/tsvector GIN indekslerinin hepsi
  `WHERE sütun IS NOT NULL` ile kısmidir: değeri olmayan satır indekse hiç girmez. Neden: her görünürlük yazısı (ekleme ve
  kapanış güncellemesi; tabloda HOT güncelleme olmaz) bütün indekslere kayıt yazıyordu; ölçümde tablo WAL'in yarısından
  fazlasıydı ve kısmi indeksler toplam WAL'i ~%40 azalttı. Postgres'te `TextNN_tsv` attribute yoksa NULL'dur (eskiden boş
  tsvector'dü ve GIN'e "boş öğe" olarak giriyordu). Planlayıcı kısmi indeksi ancak sorgu koşulu sütunun NULL olmadığını
  gerektiriyorsa kullanır: çeviri olumlu koşulları katı operatörlerle ve parametreyle yazar (§7.4), liste ve metin koşulu
  `IS NOT NULL`'u ayrıca açıkça yazar. `IS NULL` ve boş satırı kapsayan olumsuz liste/metin koşulları bu indeksleri
  kullanamaz (varsayılan indeksten taranır). Testler: `PostgresCatalogPlanTests`, `SqliteCatalogPlanTests` (EXPLAIN).

### 5.4 Hangi port hangi saati kullanır

| Yer | SQLite | Postgres |
| --- | --- | --- |
| Üyelik canlılığı | Store'a verilen `TimeProvider` (süreç saati; SQLite tek süreç olduğundan "veritabanı saati" budur) | `clock_timestamp()` |
| Scrub `removed_at` ve `settle` karşılaştırması, `namespace_purge.done_at` | `DateTimeOffset.UtcNow` doğrudan ([SqliteCatalogStore.cs:213](../../src/Seyir.Persistence.Sqlite/SqliteCatalogStore.cs#L213), [:267](../../src/Seyir.Persistence.Sqlite/SqliteCatalogStore.cs#L267), [:390](../../src/Seyir.Persistence.Sqlite/SqliteCatalogStore.cs#L390)) | `now()` |
| Run/görünürlük zamanları | Çağırandan (motorun `TimeProvider`'ı) | Çağırandan |

SQLite'taki `DateTimeOffset.UtcNow` kullanımı `IClock` kuralının ("domain kodu `UtcNow` çağırmaz") adapter'daki
istisnasıdır; sahte saatle yapılan testler bu yolları etkileyemez.

## 6. Kayıtların proto ile serileştirilmesi

- Port'lar baytları bilmez; çeviri `FlowCodec`'tedir ([FlowCodec.cs:22](../../src/Seyir.Core/Flows/FlowCodec.cs#L22)).
  `FlowCodec.Current = BlobFormat(Protobuf=1, Version=1)`. Yazar yalnızca güncel formatı yazar; okuyucu desteklenen bütün
  sürümleri okumalı (bugün yalnızca 1; başka değer `UnsupportedBlobFormatException`).
- Proto kuralı: alan numaraları asla yeniden kullanılmaz, kaldırılan alan `reserved` olur; `BlobFormat.Version` yalnızca
  geriye uyumsuz değişiklikte artar ([flow.proto:2](../../protos/seyir/persistence/v1/flow.proto#L2)). Örnek: `FlowInfo`'da
  `reserved 25`, `StepInfo`'da `reserved 2`, `StepTimeout`'ta `reserved 2`.

| Sütun | Mesaj |
| --- | --- |
| `flow_run.info` | `FlowInfo` ([flow.proto:22](../../protos/seyir/persistence/v1/flow.proto#L22)): kimlikler, zaman aşımları, journal ucu (`last_journal_node_id/txn_id`), `TurnInfo`, sayaçlar, zincir (continue-as-new/retry/cron), ebeveyn/kök, update'ler, sticky, dal ataları, search attribute ve memo, standalone activity (`kind=1`), schedule (`kind=2`, `ScheduleState`) ve batch (`kind=3`, `BatchState`; sorgulu terminate'in yeniden tarama sayısı `rescans`, [16](16-batch.md)) alanları; `chain_start_time` (zincirin ilk run'ının başlangıcı, workflow kuralları için); schedule'da kuralın engellediği çalışma sayısı (`rule_blocked_count`, `last_blocking_rule`); workflow duraklatması
(`pause` = `FlowPause`: zaman, kimlik, gerekçe, istek kimliği; [06 §10](06-flow-ozellikler.md)) |
| `flow_part` kind 1 | `StepInfo` — **`scheduled` alanı boşaltılarak** yazılır ([FlowCodec.cs:404](../../src/Seyir.Core/Flows/FlowCodec.cs#L423)) |
| `flow_part` kind 4 | `temporal.api.history.v1.ActivityTaskScheduledEventAttributes` (step'in input'u; heartbeat'te yeniden yazılmaz) |
| `flow_part` kind 2 | `AlarmInfo` |
| `flow_part` kind 3 | `LinkInfo` (signal/cancel/child/close/scheduled-start) |
| `flow_inbox.data` | `InboxEntry` (`repeated HistoryEvent`) |
| `journal_node.events` | `temporal.api.history.v1.History` (doğruluk kuralı 5: olaylar Temporal proto baytlarıdır; okuma yolunda parse edilmeden aktarılabilir) |
| `cell_queue.payload` | `DispatchRecord`, `AlarmRecord` (oneof: timer, zaman aşımları, retry'lar, retention, journal cleanup, schedule wake, dispatch retry), `RelayRecord`, `CatalogRecord`, `OutboundRecord` (Nexus çağrısı) |
| `lane_task.payload` | `DispatchRecord` (`priority`: işin birleştirilmiş önceliği; eski kayıtlarda yok) |
| `cell_lease.state_blob` | `CellState` (boş bayt = varsayılan durum) |
| `executions_visibility.info` | `temporal.api.workflow.v1.WorkflowExecutionInfo` |

Proto'ların derlenmesi ve `Seyir.Protocol` projesi için [02-proje-yapisi.md](02-proje-yapisi.md).

## 7. Akışlar

### 7.1 Flow yazısı (journal + flow transaction)

```mermaid
sequenceDiagram
    participant E as FlowEngine
    participant C as CellContext
    participant F as IFlowStore
    participant DB as Veritabanı
    E->>C: BeginWriteAsync(ids, earliestAlarm) → WriteTicket(epoch, txn/task id bloğu)
    E->>E: AddJournalAppends: düğüm başına JournalAppend(txn = ticket.Start + i, prevTxn), FlowInfo zincir ucu ilerler
    E->>F: UpdateAsync(UpdateFlowRequest: epoch, mutation, newRun?, Journal)
    F->>DB: BEGIN
    F->>DB: epoch oku (PG: FOR SHARE) + run'ı sürüm koşuluyla güncelle (PG: RETURNING; SQLite: state_version oku) + current (PG: FOR UPDATE) [+ reset tabanı FOR SHARE]
    alt epoch farklı
        F-->>E: LeaseLost (rollback)
    else sürüm/current/taban tutmadı
        F-->>E: ConditionFailed (rollback)
    else hepsi tuttu
        F->>DB: INSERT journal_node ON CONFLICT DO NOTHING, flow_part sil/upsert, flow_inbox, INSERT cell_queue, current güncelle/taşı (PG; run satırı denetimde güncellendi)
        F->>DB: eklenmeyen düğüm varsa içerik karşılaştır (farklıysa ROLLBACK + JournalConflictException)
        F->>DB: COMMIT
        F-->>E: Committed  (PG'de cevap gelmezse CommitOutcomeUnknownException)
    end
    E->>C: CompleteWriteAsync(ticket, outcomeKnown)
```

Ayrıntılar:

- `FlowEngine` adapter'dan gelen **her** beklenmeyen istisnayı "sonuç bilinmiyor" sayar (`outcomeKnown = false`, "kural 1
  delinmesin"); yalnızca `StateTooLargeException` ve `JournalConflictException` hariç (ikisinde de adapter kesin olarak
  hiçbir şey yazmamıştır; [FlowEngine.cs:1670](../../src/Seyir.Core/Flows/FlowEngine.cs#L1753)).
- PostgreSQL'de journal düğümleri koşulların ardından, yazılarla aynı batch'te gider (güncellemede ve oluşturmada
  koşullar + düğümler + yazılar tek batch). Eklenmeyen düğüm yoksa (olağan yol) ek gidiş-dönüş yoktur.
- PostgreSQL'de **güncelleme iki gidiş-dönüştür** (kural 8): koşullar (epoch `FOR SHARE`, run satırının sürüm koşullu
  güncellemesi, current `FOR UPDATE`, reset tabanı `FOR SHARE`) ve bütün yazılar tek `NpgsqlBatch`'te gider. Run denetimi
  ayrı bir kilitli okuma değil, `UPDATE flow_run ... WHERE state_version = beklenen RETURNING 1`'in kendisidir: satır dönmezse
  run yok ya da sürümü başka (`ConditionFailed`). Güncelleme satırı commit'e kadar zaten kilitler ve kilit sırası (kira, run,
  current) aynıdır; yazı başına bir ifade ve bir satır kilidi WAL kaydı (`Heap/LOCK`) eksilir. Koşul tutmazsa istemci `ROLLBACK`,
  tutarsa `COMMIT` gönderir. Yazılar koşullardan sonra çalıştığı için anlam ayrı gidiş-dönüşlerle aynıdır. Bir yazı hata
  verirse koşul sonuçları zaten okunmuştur: koşul tutmuyorsa (ör. sonucu belirsiz commit'in tekrarında ardıl run ya da
  görev anahtarı zaten var) sonuç koşula göre döner, tutuyorsa hata yeniden atılır. `flow_current` güncellemesi yalnızca
  kapanışta (ve `IS DISTINCT FROM` ile yalnızca fark varsa satır yazarak) batch'e konur. Süren run'ın yazısı bu satırı değiştirmez: denetimde
  kilitlenip okunan satır yazının durumuyla karşılaştırılır, beklenmedik bir fark varsa aynı transaction'da ek bir gidiş-dönüşle düzeltilir
  (`KeepsCurrentStatus`, test: `A_running_write_still_corrects_a_current_row_that_differs`).
  Aynı yazının parçaları ve kuyruk görevleri ayrı ifadelerdir: `unnest` dizileriyle tek ifadede birleştirmek denendi (2026-12-17), ifade sayısı
  %7–8 daha azaldı ama yürütme süresi bu ifadelerde arttı (yazı başına 2–3 satırda dizi açmanın bedeli), işlemci, WAL ve gecikme değişmedi; alınmadı.
  **Oluşturma da iki gidiş-dönüştür**, aynı düzenle
  ([PostgresFlowStore.cs:8](../../src/Seyir.Persistence.Postgres/PostgresFlowStore.cs#L8),
  [`CreateAsync`](../../src/Seyir.Persistence.Postgres/PostgresFlowStore.cs#L21),
  [`UpdateAsync`](../../src/Seyir.Persistence.Postgres/PostgresFlowStore.cs#L108)): epoch `FOR SHARE`, `BrandNew`'de
  current'ın `INSERT ... ON CONFLICT DO NOTHING RETURNING 1` ile şartlı eklenmesi (satır dönmezse yarışı başkası
  kazanmıştır ve current rollback'ten sonra ayrıca okunup döndürülür), `ReplaceClosed`'da current `FOR UPDATE`; ardından
  düğümler, current taşıma, run, parçalar ve task'lar. Koşul tutmazsa `ROLLBACK`; sonuçlar (`LeaseLost`, `ConditionFailed`
  ve gerçek current, `JournalConflictException`) eskisiyle aynıdır. Başlatma eskiden üç gidiş-dönüştü (koşullar, yazılar,
  commit).
- Postgres'te **kira satırı her flow yazısında güncellenmez**, `FOR SHARE` ile okunur. Kira değişimi (`UPDATE cell_lease`)
  bu paylaşımlı kilidi bekler; dolayısıyla epoch artışı ile devam eden flow yazıları sıralanır ve eski epoch'la başlayan
  yazı commit edildiyse, yeni sahip ondan sonra devralır ([PostgresCellLeaseStore.cs:11](../../src/Seyir.Persistence.Postgres/PostgresCellLeaseStore.cs#L11)).
- Current işaretçisi asla koşulsuz yazılmaz: taşıma `UPDATE ... WHERE run_id = önceki`. SQLite'ta taşıma 1 satırı
  değiştirmezse `InvalidOperationException` ("Current run changed inside a write transaction") atılır; tek yazar kilidi
  nedeniyle olmaması gerekir ([SqliteFlowStore.cs:455](../../src/Seyir.Persistence.Sqlite/SqliteFlowStore.cs#L480)).
- SQLite'ın tek yazar kapısında beklenen süre ([SqliteDatabase.cs:62](../../src/Seyir.Persistence.Sqlite/SqliteDatabase.cs#L62)) düğümün `NodeCounters`'ına yazılır (composition root verir); küme analizi bundan `node.sqlite_writer_busy` bulgusunu üretir.
- SQLite'ta her yazı `SqliteDatabase.WriteAsync` içinde `BEGIN IMMEDIATE` transaction'ıdır; koşullar tek tek okunur ama
  tek yazar olduğundan transaction boyunca değişmez ([SqliteFlowStore.cs:7](../../src/Seyir.Persistence.Sqlite/SqliteFlowStore.cs#L7)).

### 7.2 Kuyruk aralığının fence'li silinmesi (PostgreSQL)

Tek ifade, kira satırı `FOR SHARE` ([PostgresJournalAndQueueStores.cs:123](../../src/Seyir.Persistence.Postgres/PostgresJournalAndQueueStores.cs#L180)):

```sql
WITH lease AS (SELECT 1 FROM cell_lease WHERE cell_no = $1 AND epoch = $7 FOR SHARE),
gone AS (DELETE FROM cell_queue WHERE EXISTS (SELECT 1 FROM lease) AND cell_no = $1 AND queue_kind = $2
         AND (fire_at, task_no) >= ($3, $4) AND (fire_at, task_no) < ($5, $6) RETURNING 1)
SELECT EXISTS (SELECT 1 FROM lease)
```

`ParkAsync` aynı kalıpla `DELETE ... RETURNING` + `INSERT ... SELECT FROM moved ON CONFLICT DO NOTHING` yapar. SQLite'ta
aynı işler `EpochMatchesAsync` + DELETE (ya da INSERT…SELECT + DELETE) olarak tek yazı transaction'ında.

### 7.3 Migration: açılış, kapı ve izleyici

```mermaid
sequenceDiagram
    participant H as SeyirHost
    participant R as MigrationRunner
    participant S as ISchemaSession
    participant M as IMembershipStore
    Note over H,R: 1. geçiş: kapı kapalı, yalnızca expand
    H->>R: MigrateAsync(gate = Closed)
    R->>S: AcquireLockAsync (SQLite: BEGIN IMMEDIATE / PG: pg_try_advisory_lock döngüsü)
    R->>S: GetAppliedAsync → CheckCompatibility (checksum, bilinmeyen contract, delik)
    R->>S: ApplyAsync + RecordAppliedAsync (her bekleyen adım)
    R->>S: CommitAsync
    Note over H,R: 2. geçiş: kapı kilit altında hesaplanır
    H->>R: MigrateAsync(gate = f(üyeler))
    R->>S: AcquireLockAsync
    R->>H: kapı geri çağrısı (kilit altında)
    H->>M: ListLiveAsync (diğer düğümler)
    Note over R: gate = min(diğer düğümlerin SchemaVersion)<br/>açılışta başka canlı düğüm varsa Closed<br/>Seyir:Migration:ContractGateOpen=true ise Open
    R->>S: ilk kapıyı geçemeyen contract adımında dur (BlockedBy)
    H->>H: ClusterFormat.Observe(uygulanan en yüksek sürüm)
    loop her WatchInterval (varsayılan 30 sn)
        H->>R: PlanAsync (kilitsiz uyumluluk denetimi)
        alt bekleyen contract var ve 3 tur üst üste eski üye yok
            H->>R: MigrateAsync(gate)
            H->>H: NpgsqlDataSource.Clear() (hazırlanmış ifadeler)
        else bilinmeyen contract (daha yeni biçim)
            H->>H: ExitCode=1, StopApplication
        end
    end
```

Kaynaklar: açılış [SeyirHost.cs:556](../../src/Seyir.Server/SeyirHost.cs#L660), iki geçişli `MigrateAsync`
[SeyirHost.cs:643](../../src/Seyir.Server/SeyirHost.cs#L753), izleyici [SeyirHost.cs:702](../../src/Seyir.Server/SeyirHost.cs#L812),
`ClearTicksBeforeContract = 3` [SeyirHost.cs:775](../../src/Seyir.Server/SeyirHost.cs#L885). Ek olarak düğüm üyeliğe
kaydolduktan sonra, cell sahiplenmeden önce kapalı kapıyla bir doğrulama daha yapılır (`verifySchema`,
[SeyirHost.cs:596](../../src/Seyir.Server/SeyirHost.cs#L700)): bilinmeyen contract adımı düğümü durdurur, geçici hatalar
geri çekilmeyle (200 ms → 10 sn) yeniden denenir.

**`MigrationRunner` korumaları** ([MigrationRunner.cs:54](../../src/Seyir.Persistence/MigrationRunner.cs#L54)):

- **Sürüm atlama:** veritabanı hangi desteklenen sürümde olursa olsun eksik adımları sırayla uygular; ara sürümlere tek tek
  yükseltme gerekmez.
- **Adım listesi** 1'den boşluksuz olmalı (yoksa `InvalidOperationException`, kurucu).
- `CheckCompatibility` ([MigrationRunner.cs:151](../../src/Seyir.Persistence/MigrationRunner.cs#L151)):
  geçersiz sürüm (≤0), uygulanmış adımın checksum'ı değişmiş, geçmişte delik → `SchemaIncompatibleException`.
  Veritabanında sunucunun bilmediği adımlar varsa: hepsi expand ise başlar (kademeli yükseltmede yeni düğüm şemayı
  genişletmiştir), içlerinde contract varsa başlamaz. Bu yüzden `schema_history` fazı da kaydeder.
- **Contract kapısı:** `ContractGateFor(diğer düğüm sürümleri) = min(...)`, başka canlı düğüm yoksa `int.MaxValue` (açık).
  Planlama ilk kapıyı geçemeyen contract adımında **durur**; sonraki expand adımları da bekler (sıra bozulmaz).
- Kapı, kilit alındıktan **sonra** hesaplanır (`Func<CancellationToken, ValueTask<int>>` aşırı yüklemesi): kilidi beklerken
  katılan eski bir düğüm kaçmaz.
- Bütün adımlar ve geçmiş kayıtları aynı oturum transaction'ındadır; `CommitAsync` çağrılmazsa geri alınır.

**Checksum:** `SqlStep` dosya içeriğinin UTF-8 SHA-256'sının hex'i ([EmbeddedSqlSteps.cs:38](../../src/Seyir.Persistence/EmbeddedSqlSteps.cs#L38)).
Tek karakter, yorum ya da satır sonu değişikliği bile checksum'ı değiştirir.

**Ad kuralları** ([EmbeddedSqlSteps.cs:7](../../src/Seyir.Persistence/EmbeddedSqlSteps.cs#L7)):
`NNNN_ad.sql` (4 hane sürüm); `contract_` öneki → `MigrationPhase.Contract`; `_notx` soneki → `Transactional = false`
(ör. `CREATE INDEX CONCURRENTLY`) ve dosya tam olarak **tek ifade** içermeli (kaba sayım: `--` satırları atlanır,
noktalı virgülle bölünür). Kaynak adında `.Schema.` geçmeli ve `.sql` ile bitmeli.

**Oturumlar:**

- `SqliteSchemaSession` ([SqliteSchema.cs:15](../../src/Seyir.Persistence.Sqlite/SqliteSchema.cs#L15)): kilit =
  `BEGIN IMMEDIATE`; `schema_history`'yi `CREATE TABLE IF NOT EXISTS ... STRICT` ile kurar; DDL transaction içinde çalıştığı
  için `_notx` adımları da aynı transaction'da çalışır.
- `PostgresSchemaSession` ([PostgresSchema.cs:20](../../src/Seyir.Persistence.Postgres/PostgresSchema.cs#L20)): oturum düzeyi
  advisory lock (`pg_try_advisory_lock(0x5365_7969_725F_4D47)` = "Seyir_MG"), 1 sn aralıkla dener, varsayılan 5 dk sonra
  `TimeoutException`. `_notx` adımında o ana kadarki iş commit edilir, adım transaction dışında çalışır, yeni transaction
  açılır. `DisposeAsync` commit edilmemişi geri alır ve **koşulsuz** `pg_advisory_unlock_all()` çağırır: bağlantı havuza
  `No Reset On Close` ile döndüğünden kilit oturumda kalırdı.

**Expand/contract ve küme biçimi:** `ClusterFormat` ([ClusterFormat.cs](../../src/Seyir.Features/Node/ClusterFormat.cs))
uygulanmış en yüksek contract adımını "biçim düzeyi" olarak tutar; yalnızca yükselir. Kalıcı verisini eski düğümlerin
yanlış okuyacağı özellikler bu düzey gelene kadar `FailedPrecondition` ile reddedilir
(`WorkflowServiceEndpoint.RequireFormat`, [WorkflowServiceEndpoint.cs:584](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L590)).
İki contract adımı var: `0002_contract_format_batch` (batch işleri `RequireFormat(RecordFormats.BatchFlow, …)` ile
reddedilir, [16](16-batch.md)) ve `0005_contract_format_lane_priority` (reddedilen istek yok: lane işleri düzey gelene
kadar öncelik bilgisi olmadan yazılır, `LaneOptions.PriorityEnabled`).

**Şema politikası testi** (`SchemaPolicyTests`, [MigrationRunnerTests.cs:165](../../tests/Seyir.Persistence.Conformance/MigrationRunnerTests.cs#L165)):
contract adımları `contract_format_*` adını taşımalı (sürümü bir küme biçim düzeyi olur); **`_notx` adımı eklenmez**
("INVALID index kontrolü gelene kadar": `CREATE INDEX CONCURRENTLY` yarıda kalırsa geride `INVALID` bir indeks bırakır ve
`IF NOT EXISTS` onu geçerli sanar). Yıkıcı bir contract adımı eklenince bu test bilinçli olarak güncellenir.

### 7.4 Visibility sorgusunun SQL'e çevrimi

Temporal sorgu dili `VisibilityQueries.Parse` ile çözümlenip tipleri denetlenmiş bir `CatalogFilter` ağacına dönüşür
([08-gorunurluk-namespace.md](08-gorunurluk-namespace.md)); sütun adları **yalnızca bilinen sütun sözlüğünden** gelir,
sorgu metninden asla. Sorgu `TemporalNamespaceDivision`'a değinmiyorsa `TemporalNamespaceDivision IS NULL` eklenir
([VisibilityQuery.cs:14](../../src/Seyir.Core/Visibility/VisibilityQuery.cs#L14)). Store bu ağacı SQL'e çevirir; bütün
değerler parametredir.

| `CatalogFilter` | SQLite ([SqliteCatalogFilter.cs](../../src/Seyir.Persistence.Sqlite/SqliteCatalogFilter.cs)) | PostgreSQL ([PostgresCatalogFilter.cs](../../src/Seyir.Persistence.Postgres/PostgresCatalogFilter.cs)) |
| --- | --- | --- |
| `And/Or/Not` | `(a AND b)`, `(a OR b)`, `(NOT a)` | aynı |
| `Compare`, `In`, `Between`, `IsNull` | `col op $fN` | `col op $N` (tipli `NpgsqlParameter<T>`) |
| `StartsWith` | `substr(col,1,length(p)) = p`; olumluda indeks için ayrıca `col >= p AND col < üstSınır` (son kod noktası +1; vekil karakterde atlanır) | `col LIKE 'p%'` (`\`, `%`, `_` kaçışlanır); `COLLATE "C"` sayesinde normal B-tree indeksi kullanılır |
| `ListContains` (KeywordList `=`/`IN`) | `EXISTS (SELECT 1 FROM json_each(col) WHERE value IN (...))` | `col IS NOT NULL AND (col @> jsonb_build_array($N::text) OR ...)` (GIN) |
| `TextMatch` (Text `=`) | `rowid IN (SELECT rowid FROM executions_visibility_fts_text WHERE ... MATCH 'TextNN : ("a" OR "b")')` | `TextNN_tsv IS NOT NULL AND TextNN_tsv @@ (plainto_tsquery('simple',$N) || ...)` (attribute yoksa tsvector NULL) |
| Olumsuz liste/metin | `NOT EXISTS` / `rowid NOT IN`: boş sütunlu satırlar da kapsanır | `(NOT COALESCE((koşul), FALSE))`: boşta koşul FALSE olduğundan olumsuzu boş satırı kapsar (SQLite ile aynı sonuç) |
| `CatalogNone` | `0 = 1` | `FALSE` |
| Değer dönüşümü | `DateTimeOffset` → Unix µs; `Guid` → 16 bayt; `bool` → 0/1 | Sistem sütununda `DateTimeOffset` → `timestamptz`, search attribute'ta → bigint µs; `status` → `smallint`; Int sütununa ondalık değer → `numeric` (kesin karşılaştırma), Double sütununa tam sayı → `double` |

Liste sorgusu: `SELECT ... WHERE realm_id = ? AND <filtre> AND (closeKey, start_time, run_id) < (imleç) ORDER BY closeKey
DESC, start_time DESC, run_id DESC LIMIT pageSize+1`. `closeKey` = SQLite `COALESCE(close_time, 9223372036854775807)`,
Postgres `COALESCE(close_time, 'infinity'::timestamptz)`; indeksler bu ifadeyle tanımlı olduğundan sıralama indeksten gelir.
Postgres'te filtre parametreleri sabit parametrelerden sonra numaralanır (`$` + `parameters.Count`).

Store'lar arası bilinen farklar (README "Görünürlük"): metin araması SQLite'ta unicode61 + `remove_diacritics 2` (aksan
duyarsız), Postgres'te 'simple' (aksan duyarlı, e-posta/alan adı tek kelime); `GROUP BY` boş grubu SQLite'ta başta, Postgres'te
sonda verir.

## 8. Durum, invariant'lar ve eşzamanlılık

**Fencing invariant'ları**

1. Bir cell'e ait her yazı (`IFlowStore` yazıları, `RangeCompleteAsync`, `ParkAsync`, `EnqueueAsync`) aynı transaction'da
   `cell_lease.epoch == istekteki epoch` koşulunu sınar. Tek istisna `DeleteJournalTreeAsync` (gerekçe §4.3).
2. Lane yazıları ve silmeleri `lane_state.epoch` ile fence'lenir; Postgres'te `FOR SHARE`, devralma satırı güncellediği için
   bunlarla sıralanır.
3. Kira değişimi yalnızca `WHERE epoch = expected` ile yapılır.

**Dayanıklılık: hangi yazılar eşzamansız commit edilir (PostgreSQL)**

Varsayılan her yazı dayanıklıdır: commit, WAL diske yazılana (fsync) kadar bekler. Yalnızca kaybı "işlenmiş işin yeniden
görünmesi" olan arka plan silmeleri eşzamansız commit edilir: [PostgresAsyncCommit](../../src/Seyir.Persistence.Postgres/PostgresJournalAndQueueStores.cs#L245)
transaction'ın başına `SELECT set_config('synchronous_commit', 'off', true)` ekler (aynı batch, ek gidiş-dönüş yok;
ayar yalnızca o transaction'a geçerli, havuza dönen bağlantıda kalmaz: `PostgresAsyncCommitTests`). Eşzamansız commit
yük altında fsync sayısını ve fsync kuyruğunu azaltır; flow yazılarının (istemcinin beklediği) fsync'i daha az beklemesi
amaçtır.

PostgreSQL'in garantisi: WAL sırayla diske yazılır; sonraki herhangi bir eşzamanlı commit, önceki eşzamansızları da
dayanıklı kılar; bekleyeni WAL yazıcısı en geç birkaç `wal_writer_delay` (200 ms) içinde yazar. Çökmede son eşzamansız
commit'ler kaybolabilir (transaction hiç olmamış olur; veri bozulmaz). İki çökme türü ayrı düşünülmeli: (a) PostgreSQL
ve Seyir birlikte yeniden başlar: bellek durumu sıfırdan kurulur, kuyruklar baştan okunur. (b) Yalnızca PostgreSQL
çöker, Seyir ayakta kalır: cell ve lane'ler bellekte kalır (kiranın süresi yok), okuma konumları kaybolan satırların
ötesindedir ve çökmeden **sonra** yapılan yazılar yeni WAL'de dayanıklıdır.

| Yazı | Commit | Kaybolursa |
| --- | --- | --- |
| `ICellQueueStore.RangeCompleteAsync` | Eşzamansız | İşlenmiş task'lar yeniden görünür. (a) Kuyruk baştan okunur, yeniden işlenir. (b) Konum bellekte ilerlemiştir; sonraki devralmada yeniden işlenir. Handler'lar zaten en az bir kez çalışır (kural 5); "silinmeden çökme" ile aynı sonuç. |
| `ICellQueueStore.ParkAsync` | Eşzamansız | Task park edilmemiş olur, asıl kuyrukta kalır ve yeniden denenir/park edilir. |
| `ILaneStore.CompleteAsync` | Eşzamansız | Teslim edilmiş işler backlog'da yeniden görünür; lane yeniden yüklenince okunur, flow'un `RequestId` denetimi `Stale` bulur ve siler. |
| `ICatalogStore.UpsertAsync`, `UpsertManyAsync`, `DeleteExecutionAsync` | **Dayanıklı** | (b)'de kayıp yazı geri gelmeyebilir: catalog task'ının silinmesi (A'dan sonra, çökmeden sonra yapılan, dayanıklı) kaynağı yok eder; kayıt kalıcı olarak eksik/bayat kalır (kapanmış run "Running" görünür ya da silinmiş run listede kalır). |
| `ILaneStore.AppendAsync` | **Dayanıklı** | (b)'de aynı nedenle iş kaybolur: dispatch kaydı ekleme döndükten sonra silinir; workflow task'ının ScheduleToStart zaman aşımı yoktur, run takılı kalır. |
| Flow yazıları, kira, lane devralma, journal, namespace, üyelik | **Dayanıklı** | İstemciye verilen sonuçlar ve fence'ler. |

Kural: bir yazı ancak kaybı kendiliğinden yeniden üretilecekse eşzamansız olabilir; kaynağını sonradan bir başka yazının
sildiği türev yazılar (görünürlük, lane'e ekleme) olamaz, çünkü (b)'de "önceki eşzamansız yazı, sonraki yazı dayanıklıysa
dayanıklıdır" sıralaması çökmenin iki yanında geçerli değildir. Görünürlük ve lane eklemesini eşzamansız yapmak, (b)'yi
algılayan bir mekanizma ister (ör. çökme kurtarmasında boşalan `UNLOGGED` bir tabloda cell başına "devralındı" işareti;
işaret yoksa aralık silme reddedilir ve cell yeniden devralınır); bugün yok. SQLite'ta karşılığı gerekmez: yazı
bağlantısı `synchronous=NORMAL` (WAL kipinde commit başına fsync zaten yok).

**Optimistic concurrency**

- `flow_run.state_version` (çağıran `ExpectedStateVersion` verir; yazı `+1` yazar). Postgres'te güncellemede run satırı sürüm
  koşullu `UPDATE` ile (oluşturma ve silme yollarında `FOR UPDATE` ile) kilitlenir; bu, inbox ekindeki `MAX(seq)+1` yarışını
  da önler.
- `namespaces.version` (`UpdateNamespaceAsync`).
- `executions_visibility.version` (eskiyi ezmez, eşit sürüm yazılır: en az bir kez teslim).

**Kilitleme modeli**

| | SQLite | PostgreSQL |
| --- | --- | --- |
| Yazar | Süreç içi tek kapı (`SemaphoreSlim(1)`), tek açık yazı bağlantısı, `BEGIN IMMEDIATE` (yazı kilidi transaction başında; `SQLITE_BUSY` yerine sıralı bekleme). Hata sonrası bağlantı atılır, sonraki yazıda yeniden açılır. Commit `CancellationToken.None` ile (iptal ancak commit'ten önce etkili). | Bağlantı başına transaction, varsayılan READ COMMITTED + açık satır kilitleri (`FOR SHARE` kira/lane satırı, `FOR UPDATE` run/current). Satır düzeyinde paralel yazı. |
| Okur | WAL: okumalar yazıları beklemez; `GetAsync` deferred transaction ile tek anlık görüntü. Okumalar havuzdan ayrı bağlantı açar. | `GetAsync` `REPEATABLE READ`; diğer okumalar tek ifade. |
| Çok düğüm | Tek dosya; README'ye göre iki düğümlü testler SQLite ile de koşar (aynı makinede, aynı dosya). Süreç içi kapı yalnızca bir süreç için geçerlidir; süreçler arası sıralamayı SQLite dosya kilidi yapar. | Asıl küme deposu. |

`SqliteDatabase` sınıf yorumu "Microsoft.Data.Sqlite'ın async metotları aslında senkron çalışır; Faz 1'de yazılar tek bir
yazar iş parçacığına (Channel + grup commit) taşınacak" der ([SqliteDatabase.cs:9](../../src/Seyir.Persistence.Sqlite/SqliteDatabase.cs#L9));
bu taşıma kodda görülmedi: yazılar hâlâ çağıranın iş parçacığında, kapı altında çalışıyor.

## 9. SQLite ve PostgreSQL farkları (özet)

| Konu | SQLite | PostgreSQL |
| --- | --- | --- |
| Sürücü | `Microsoft.Data.Sqlite` | `Npgsql` (`NpgsqlDataSource`) |
| Bağlantı ayarı | `ForeignKeys=true` bağlantı dizesinde; `journal_mode=WAL` kurucuda bir kez (kurulamazsa açılış durur); yazı bağlantısında `synchronous=NORMAL`; `Mode=Memory` ise paylaşımlı bellek veritabanını açık tutan `_keepAlive` bağlantısı | `SeyirHost.PostgresConnectionString` verilmemişse `No Reset On Close=true`, `Max Auto Prepare=64` ve `Options=-c idle_in_transaction_session_timeout=10s` ekler ([SeyirHost.cs:125](../../src/Seyir.Server/SeyirHost.cs#L126)) |
| Varsayılan bağlantı | `Seyir:Sqlite:ConnectionString` yoksa `Data Source=seyir.db` | `Seyir:Postgres:ConnectionString` zorunlu |
| Bağlantı havuzu | Okumalar sürücü havuzundan; yazılar tek kalıcı bağlantı | Npgsql havuzu; Seyir boyut ayarlamaz (bağlantı dizesinden) |
| Prepared statement | Açık hazırlama yok; komutlar her çağrıda kurulur (`CompleteAsync`'te tek komut, parametre değeri döngüde değişir) | `Max Auto Prepare=64`: sık ifadeler sunucuda otomatik hazırlanır. Şema değişince izleyici `NpgsqlDataSource.Clear()` ile havuzu boşaltır. PgBouncer transaction modunda `Max Auto Prepare=0` önerilir (README) |
| Toplu işlem | Her ifade ayrı komut ama aynı süreç içi transaction'da (gidiş-dönüş maliyeti yok) | `NpgsqlBatch`: flow güncellemesi ve oluşturması 2 gidiş-dönüş; realm silmede `unnest($3::text[], $4::uuid[])` ile toplu silme; lane `CompleteAsync`'te `task_no = ANY($4)` |
| Parametre | Adlı (`$cell`, `$f0`...) | Konumlu (`$1`...), tipli `NpgsqlParameter<T>` |
| Satır sınırlı silme | `WHERE (pk...) IN (SELECT ... LIMIT n)` | journal: `ctid = ANY(ARRAY(SELECT ctid ... LIMIT n))`; diğerleri PK `IN (SELECT ... LIMIT)` |
| Belirsiz commit | Olmaz (commit iptal edilemez) | `CommitOutcomeUnknownException` (flow commit, kira `UPDATE`, tek başına journal `INSERT`, lane commit). Catalog yazıları sarılmaz (idempotent; çağıran yeniden dener) |
| Eşzamansız commit | Yok (`synchronous=NORMAL`, commit başına fsync yok) | Kuyruk aralığı silme, park, lane `CompleteAsync` (`synchronous_commit = off`, transaction'a yerel; §8) |
| Tipler | `STRICT, WITHOUT ROWID` tablolar; uuid → 16 bayt BLOB; zaman → INTEGER (ms / µs / tick) | `uuid`, `timestamptz`, `smallint`, `jsonb`, `tsvector` |
| Görünürlük | VIRTUAL generated sütunlar, FTS5, `json_each` | STORED generated sütunlar, GIN (`jsonb_path_ops`, tsvector), `COLLATE "C"` |
| Migration kilidi | `BEGIN IMMEDIATE` | Advisory lock (5 dk zaman aşımı) |
| `_notx` | Aynı transaction'da çalışır | Transaction dışında, tek ifade |
| Üyelik saati | Süreç `TimeProvider`'ı | `clock_timestamp()` |
| `start_time` hassasiyeti (`flow_run`, `flow_current`) | Unix ms (alt-ms kesilir) | µs |

## 10. Kalıcılık ve diğer alanlarla sınırlar

| Port | Çağıranlar |
| --- | --- |
| `IFlowStore` | `FlowEngine` ([05-flow-cekirdek.md](05-flow-cekirdek.md)), `CellHost`, `SeyirNode` (silme/scavenger) |
| `IJournalStore` | `JournalReader` (okuma); `AppendAsync`'i motor kullanmaz (yazılar `IFlowStore` üzerinden), yalnızca testler |
| `ICellQueueStore` | `QueueProcessors` ([04-cell-kuyruklar.md](04-cell-kuyruklar.md)), `CellHost` |
| `ICellLeaseStore` | `CellContext` (kira, belirsiz commit çözümü) |
| `ILaneStore` | `Lane`, `LaneRegistry`, `NamespacePurger` ([07-lanes-workers.md](07-lanes-workers.md)) |
| `IMembershipStore` | `MembershipAgent`, `AdminServiceEndpoint`, `SeyirHost` (migration kapısı) |
| `IClusterSettingsStore` | `SeyirNode` (cell sayısı), `WorkflowRuleStore` (workflow kuralları) |
| `INexusEndpointStore` | `NexusEndpointRegistry` ([19](19-nexus.md)) |
| `ICatalogStore` | `QueueProcessors` (catalog kuyruğu), `NamespaceRegistry`, `SearchAttributeRegistry`, `NamespacePurger`, `WorkflowServiceEndpoint` |

**Bağlama:** `SeyirHost.AddStores<...>` her somut store'u kendi tipiyle kaydeder, arayüzleri `Metered*Store`
dekoratörüyle verir ([SeyirHost.cs:29](../../src/Seyir.Server/SeyirHost.cs#L30)); adapter seçimi `Seyir:Store`
(`sqlite` varsayılan / `postgres`, [SeyirHost.cs:243](../../src/Seyir.Server/SeyirHost.cs#L282)). Test ve yük sunucuları depoyu
`StoreRegistration` ile dışarıdan da verebilir; o zaman `Seyir:Store` ve migration kullanılmaz, store'lar yine `AddStores`
ile ölçülerek kaydedilir. Tek kullanıcısı `bench/Seyir.MemoryServer` (bellek içi depo, yalnızca yük testi;
[Host](12-host-gozlem-ui.md)).

**`MeteredStores` (dekoratör, yüzeysel):** her çağrıyı `persistence_requests`/`persistence_latency`/hata metriklerine
(görünürlük işlemlerinde `visibility_persistence_*`) yazar ve yalnızca bir ebeveyn span varsa `persistence.<Store>/<Method>`
yaprak span'ı açar. İşlem adları Temporal'ınkiler (`CreateWorkflowExecution`, `AppendHistoryNodes`, `GetTransferTasks`,
`UpdateShard`...; journal düğümleri flow yazısının içinde gittiğinden olağan çalışmada `AppendHistoryNodes` görülmez); Temporal'da karşılığı olmayanlar `Seyir` önekli (`SeyirEnqueueTasks`, `SeyirDeleteRealmExecutions`...).
`OperationCanceledException` ve `JournalConflictException` "beklenen" sayılır, `persistence_errors`'a girmez
([MeteredStores.cs:68](../../src/Seyir.Observability/MeteredStores.cs#L68)). Senkron tamamlanan çağrı allocation'sızdır.
Ayrıntı: [12-host-gozlem-ui.md](12-host-gozlem-ui.md).

## 11. Yapılandırma ve sınırlar

| Ayar / sabit | Değer | Yer |
| --- | --- | --- |
| `Seyir:Store` | `sqlite` (varsayılan) / `postgres` / `mongodb`; `StoreRegistration` verilmişse ayarlanmamalı (açılış durur) | `SeyirHost.cs:194` |
| `Seyir:Sqlite:ConnectionString` | `Data Source=seyir.db` | `SeyirHost.cs:154` |
| `Seyir:Postgres:ConnectionString` | zorunlu; `No Reset On Close`, `Max Auto Prepare=64`, `idle_in_transaction_session_timeout=10s` (`Options` verilmemişse) eklenir; üyelik (heartbeat) aynı ayarlarla ayrı, en çok 2 bağlantılık bir havuz kullanır ([12](12-host-gozlem-ui.md)) | `SeyirHost.cs:104` |
| `Seyir:Mongo:ConnectionString`, `Seyir:Mongo:Database`, `Seyir:Mongo:FenceStripes` | mongodb için bağlantı zorunlu; veritabanı `seyir`, şerit 64 ([17](17-mongodb.md)) | `SeyirHost.MongoOptionsOf` |
| `Seyir:Migration:WatchInterval` | 30 sn (100 ms–1 sa) | `SeyirHost.WatchIntervalOf` |
| `Seyir:Migration:ContractGateOpen` | `false`; `true` kapıyı elle açar | `SeyirHost.cs:317` |
| Contract için temiz tur sayısı | 3 | `ClearTicksBeforeContract` |
| Postgres migration kilidi zaman aşımı | 5 dk | `PostgresSchemaSession` |
| `DeleteRealmRunsRequest.JournalNodeLimit` | varsayılanı yok; motor `FlowEngine.PurgeBatchJournalNodes` (1000) verir | `FlowEngine.cs` |
| Journal ham okuma sınırı | `PageSize × 4` | `JournalPaging.RawLimit` |
| Önceden ayrılmış sütunlar | Keyword 10; diğer tipler 3'er | `VisibilityQueries.BuildPreallocated` |

## 12. Testler

`tests/Seyir.Persistence.Conformance` (xunit v3, Microsoft.Testing.Platform; `global.json`). Yapı: soyut **sözleşme
sınıfları** testleri içerir; her adapter yalnızca bir fabrika yöntemini uygulayan ince bir alt sınıf yazar.

| Sözleşme sınıfı | Fabrika | Kapsam (örnek testler) |
| --- | --- | --- |
| `StoreSetContract` ([StoreSetContract.cs](../../tests/Seyir.Persistence.Conformance/StoreSetContract.cs)) | `CreateStoresAsync() → StoreSet(Leases, Flows, Journal, Queue)` | Create/get gidiş-dönüşü, eşzamanlı `BrandNew`'de tek kazanan, commit edilmiş başlatmanın tekrarı (`ConditionFailed` + gerçek current; eski epoch'la `LeaseLost`), eski epoch hiçbir şey yazmaz (task'lar dahil), yanlış sürüm, inbox ekleme, realm silme partileri ve fence, orphan ağaç taraması, flow yazısıyla journal düğümleri (commit'te birlikte, koşul hatasında hiçbiri, çakışmada bütün yazı geri alınır), reset tabanı koşulu, delta parçalar, `StepInput` ayrı parça, continue-as-new current taşıma, kuyruk sırası/sayfalama/park/fence, journal sahipsiz düğüm eleme, dallar, sayfalar arası zincir |
| `CellLeaseStoreContract` | `CreateStoreAsync()` | epoch 0 başlangıç, eski epoch reddi, jeton eşleşmesi, eksik cell `-1`, eşzamanlı güncellemede tek kazanan, bayt-bayt durum |
| `LaneStoreContract` | `CreateStoreAsync()` | epoch artışı, realm silme ve fence, sıra (seviye, pass, task_no; varsayılan seviyede pass'siz işler önce), eski sahip reddi, idempotentlik, sayım üst sınırı, en büyük pass, izolasyon |
| `MembershipStoreContract` | `CreateStoreAsync()`, `AdvanceAsync(TimeSpan)` | store saatiyle sona erme, oturum önceliği, süresi dolmuş kaydın eski saatle yeniden başlaması, leave/prune |
| `ClusterSettingsStoreContract` | `CreateStoreAsync()` | ilk öneri kalır, eşzamanlı ilk öneride uzlaşma |
| `NexusEndpointStoreContract` | `CreateStoreAsync()` | kimlik sırası, tekil ad, reddedilen yazının iz bırakmaması, satır sürümü, tablo sürümü, eşzamanlı yazıların sıralanması |
| `CatalogStoreContract` | `CreateStoreAsync()` | sürüm koruması, sıralama ve imleç, Temporal semantiğiyle filtreler (`VisibilityQueries.Parse` üzerinden gerçek sorgular), olumsuzlama/önek/bölüm uyumu, takma ad atomikliği, namespace iyimser güncelleme, realm temizliği, metin dizininin güncellemeyi izlemesi, scrub |
| `MigrationRunnerTests` | sahte `ISchemaStep`/`ISchemaSession` | sürüm atlama, bilinmeyen contract reddi, bilinmeyen expand toleransı, delik, checksum, kapının kilit altında hesaplanması, kapalı kapıda durma, küme kapısı, başarısız adımın commit edilmemesi, `_notx` tek ifade |
| `SchemaPolicyTests` | — | contract adı `contract_format_*`, `_notx` yok |

Bağlayıcılar:

- `SqliteContracts.cs`: bellek içi (`Mode=Memory;Cache=Shared`) ve **dosya tabanlı (WAL)** veritabanları; her test sınıfı
  migration'ı kendisi uygular. `SqliteMigrationTests`: iki kez migration no-op, adımlar 1'den ardışık.
- `PostgresContracts.cs`: `PostgresFixture` tek bir `postgres:17-alpine` Testcontainers konteyneri açar, her test için yeni
  veritabanı oluşturup migration uygular. Ek testler: `_notx` adımının transaction dışında çalışıp kaydedilmesi, başarısız
  adımın geri alınıp advisory lock'u bırakması, gerçek komut zaman aşımında kira yazısının `CommitOutcomeUnknownException`
  vermesi, `PostgresErrors` eşlemesi.
- `InMemoryContracts.cs`: çekirdek testlerinin sahte `InMemoryCellLeaseStore`'u (`tests/Seyir.Testing`) kira
  sözleşmesini; `bench/Seyir.MemoryStore` içindeki bellek içi adapter'lar da (store kümesi, lane, catalog, üyelik, küme
  ayarları) ilgili sözleşmeleri geçer. Bu adapter'lar yalnızca tek düğümlü yük testleri içindir: veriler süreç bitince
  kaybolur, bütün cell'ler tek kilidi paylaşır ve metin arama sonuçları SQL depolarının tokenlaştırmasıyla birebir aynı
  olmayabilir. `InMemoryIsolationTests.cs` verinin kopyalanmasını ve eşzamanlı ilk yazıyı sınar.

Çalıştırma:

```bash
dotnet test --project tests/Seyir.Persistence.Conformance     # SQLite + PostgreSQL (Docker gerekir)
dotnet test --solution Seyir.slnx                             # bütün testler
```

`PostgresFixture` yorumuna göre Docker yoksa PostgreSQL testleri atlanmaz, **başarısız olur** (CI her PR'da koşar). README'deki
"`dotnet test --solution Seyir.slnx` # SQLite ile, kurulum gerekmez" satırı bununla çelişiyor görünüyor; yalnızca SQLite
koşmak için test filtresi kullanmak gerekir (filtre sözdizimi kodda/README'de belgelenmemiş).

## 13. Değişiklik yaparken dikkat

### 13.1 "Alfa" ilkesi

Proje ilkesi: *alfa sürümler arasındaki uyumsuzluk göz ardı edilebilir (veritabanı silinip yeniden kurulabilir) ama
üretimde de kalacak upgrade mekanizmaları korunmalı.* Kodda karşılığı:

- `MigrationRunner` checksum hatası mesajı açıkça "Alpha versions do not upgrade each other's databases: delete the
  database and start again." der ([MigrationRunner.cs:174](../../src/Seyir.Persistence/MigrationRunner.cs#L174)); README
  "Alpha sürümler arasında yükseltme desteklenmez: sürüm değiştirirken veritabanı sıfırdan kurulmalı" der.
- Bu nedenle alfa döneminde şema değişiklikleri çoğunlukla **`0001_baseline.sql` yerinde düzenlenerek** yapıldı (biçim
  işaretleri ayrı contract adımlarıdır, ör. `0002_contract_format_batch.sql`; şema
  yorumu "Sonraki değişiklikler yeni adımlarla gelir" diyor). Düzenleme mevcut alfa veritabanlarını checksum ile açılmaz
  kılar; bu kabul edilen bedeldir. Yalnızca ekleyen değişiklikler yeni expand adımıyla da gelebilir (ör.
  `0003_visibility_pause_info.sql`): var olan veritabanları açılmaya devam eder.
- Korunması gerekenler (silinmemeli, "alfa" gerekçesiyle gevşetilmemeli): checksum denetimi, bilinmeyen contract adımında
  başlamama, sürüm deliği denetimi, contract kapısı ve `ClusterFormat`, izleyici, `schema_history.phase`, advisory lock /
  `BEGIN IMMEDIATE` kilidi, `_notx` ayrımı, blob format sürümü (`*_codec`, `*_ver` sütunları ve `FlowCodec`'in sürüm
  denetimi), proto `reserved` kuralı, `event_version`/`last_write_version` sütunları.

Baseline'ı yerinde değiştirmek yerine yeni adım ne zaman gerekir: ilk üretim sürümünden sonra her değişiklik yeni bir
`NNNN_*.sql` olmalı; uygulanmış bir adımın içeriği **asla** değişmemeli.

### 13.2 Yeni migration eklemek

1. Her iki adapter'a `src/Seyir.Persistence.{Sqlite,Postgres}/Schema/NNNN_ad.sql` ekleyin (bir sonraki ardışık sürüm;
   iki adapter'ın sürüm numaraları aynı tutulmalı, çünkü `cluster_member.schema_version` ve kapı bu sayıyı karşılaştırır —
   koddaki zorunluluk değil, `MigrationRunner` her adapter'ın listesini ayrı doğrular; bu bir tavsiye).
2. İdempotent yazın (`IF NOT EXISTS`, `ON CONFLICT`, koşullu indeks): yarıda kalan migration aynı komutla tekrar
   çalışabilmeli ([MigrationRunner.cs:3](../../src/Seyir.Persistence/MigrationRunner.cs#L3)).
3. **Expand** (varsayılan): eski kodun çalışmaya devam edebildiği eklemeler (yeni tablo/sütun/indeks, NULL'lanabilir ya da
   varsayılanlı sütun). Kademeli yükseltmede eski düğümler canlıyken uygulanır.
4. **Contract**: eski düğümlerin kullandığı yapıyı değiştiren/kaldıran ya da eski kodun yanlış okuyacağı veri biçimi.
   Dosya adı `NNNN_contract_format_<ad>.sql` olmalı (`SchemaPolicyTests`). Bu sürüme bağlı yeni özellikleri
   `RequireFormat(NNNN, "...")` ile kapılayın.
5. `_notx` (Postgres `CREATE INDEX CONCURRENTLY`) **bugün yasak**; önce `INVALID` indeks denetimi eklenmeli ve
   `SchemaPolicyTests` güncellenmeli.
6. Sorgular sütunları adıyla seçmeli (`SELECT *` yok): hazırlanmış ifadeler ve eski düğümler yeni sütunlardan etkilenmesin.
7. `dotnet test --project tests/Seyir.Persistence.Conformance` (Docker ile) ve `Seyir.Sdk.Tests`'teki kademeli yükseltme
   testleri (sahte contract adımı `SeyirHost.BuildAsync(args, schemaSteps)` ile verilir).

### 13.3 Yeni bir store yöntemi / sütun eklemek

- Port'a yöntem eklemek: iki adapter + `Metered*Store` (Temporal işlem adı ya da `Seyir` önekli ad) + sözleşme testi
  (soyut sınıfa `[Fact]`) birlikte değişmeli; `InMemoryCellLeaseStore` gibi test sahteleri de (yalnızca kira için var).
- Yeni bir `FlowPartKind` ya da `CellQueueKind` değeri sona eklenmeli; mevcut değerler şemada saklanır. `ParkedQueueKind`
  `0x40` bayrağıyla çakışmamalı.
- `CatalogValueType` değerleri `search_attributes.value_type`'ta kalıcıdır: sıra değişmez, yeni tip sona.
- Yeni bir görünürlük sütunu: iki şemada generated sütun + indeks, `VisibilityQueries` sözlüğü, iki `*CatalogFilter`'ın
  değer dönüşümü (Postgres tipli parametre), `CatalogStoreContract`'a karşılaştırmalı test.
- Postgres'te yeni yazı yolları `PostgresErrors.IsOutcomeUnknown` ile commit'i sarmalı; aksi halde zaman aşımı "kira
  kaybı" ya da sıradan hata gibi görünür.

### 13.4 Yeni bir adapter (ör. Oracle, MongoDB) yazmak

Gerekenler:

1. **Sekiz port'un uygulaması**: `ICellLeaseStore`, `IFlowStore`, `IJournalStore`, `ICellQueueStore`, `ILaneStore`,
   `IMembershipStore`, `IClusterSettingsStore`, `ICatalogStore`.
2. **Migration**: `ISchemaSession` (kilit, uygulanmış adımlar + faz, kayıt, commit/geri alma). SQL tabanlıysa
   `ISqlSchemaSession` + gömülü `.sql` dosyaları ve `EmbeddedSqlSteps.Load`. SQL dışı (MongoDB) bir depo için
   `ISchemaStep`'i kodla uygulayın (`ApplyAsync(session)` istediği oturum tipine cast eder; `SqlStep` yalnızca
   `ISqlSchemaSession` ile çalışır). Checksum'ı adım içeriğinden deterministik üretin.
3. **Composition**: `SeyirHost`'ta `Seyir:Store` dalı (`AddStores<...>`, [SeyirHost.cs:254](../../src/Seyir.Server/SeyirHost.cs#L293))
   ve migration oturumu açan `open` fonksiyonu ([SeyirHost.cs:571](../../src/Seyir.Server/SeyirHost.cs#L675)). Hazırlanmış
   ifade önbelleği olan sürücülerde izleyicinin `schemaChanged` geri çağrısını bağlayın.
4. **Görünürlük filtre çevirmeni**: `CatalogFilter` ağacının bütün düğümleri (§7.4), Temporal semantiği (önek büyük/küçük
   harf duyarlı ve joker yok; olumsuz liste/metin koşulları boş sütunu kapsar; bayt sırası karşılaştırma).
5. **Sözleşme testleri**: her soyut sözleşmeden bir alt sınıf (fabrika yöntemleri), gerekiyorsa Testcontainers fixture'ı;
   `SchemaPolicyTests`'e adapter adını ekleyin.

Sözleşmenin adapter'dan beklediği garantiler (kontrol listesi):

- Flow yazısında epoch denetimi, sürüm/current koşulları ve bütün yazılar **tek atomik transaction**; koşul tutmazsa
  hiçbir şey (task'lar dahil) yazılmamış olmalı. MongoDB'de bu çok belgeli transaction ya da tek belge modeli demektir;
  `flow_inbox` için "ekle, değiştirme" kuralı (yorumlardaki "Mongo plugin dersi").
- Kira değişimi ile devam eden flow yazıları sıralanmalı: Postgres'te `FOR SHARE`/`UPDATE` etkileşimi bunu sağlar; başka
  bir depoda eşdeğer bir mekanizma (ör. kira kaydını transaction'a okuma kümesi olarak katmak) gerekir. Aksi halde yeni sahip
  devraldıktan sonra eski sahibin yazısı commit edilebilir.
- Commit sonucu bilinemiyorsa `CommitOutcomeUnknownException`; sunucunun kesin reddi kendi istisnasıyla. Asla `Lost` /
  `ConditionFailed` değil.
- Journal ekleme idempotent (aynı içerik) ve çakışmada `JournalConflictException`; flow yazısıyla gelen düğümler
  (`Journal`) o yazının transaction'ında, koşullardan sonra yazılmalı. Okuma `JournalPaging`/`JournalChain`'i
  kullanmalı (`node asc, txn desc` sırası).
- Kuyruk okuma `(fire_at, task_no)` sözlük sırası, aralık `[min, max)`; satır-değer karşılaştırmasını desteklemeyen
  depolarda eşdeğer `(a > x) OR (a = x AND b >= y)` yazımı gerekir.
- Görünürlük upsert'i sürüm korumalı; liste sırası ve imleç Temporal SQL'inki.
- Üyelik zamanları depo saatinden.
- Sınırlı silmeler (`LIMIT`'li) uzun transaction açmamalı.

### 13.5 Tuzaklar

- Uygulanmış bir `.sql` dosyasında boşluk/yorum değişikliği bile checksum'ı bozar: üretim veritabanı açılmaz.
- Postgres sütun adları tırnaksız yazıldığından küçük harfe katlanır (`Keyword01` → `keyword01`); SQL'de tırnaklı ad
  kullanmaya başlarsanız mevcut sorgular kırılır. `ScrubSearchAttributeColumnAsync` sütunu açıkça `ToLowerInvariant()` ile
  yazar ([PostgresCatalogStore.cs:233](../../src/Seyir.Persistence.Postgres/PostgresCatalogStore.cs#L233)).
- `executions_visibility` SQLite'ta `STRICT` değil; tip hataları sessizce geçebilir.
- `No Reset On Close=true`: oturum durumu (SET, geçici tablo, LISTEN, advisory lock) havuzda kalır; yeni kod oturum durumu
  kullanırsa kendisi temizlemeli.
- SQLite `start_time` ms hassasiyetindedir; Postgres µs. Sürecin karşılaştırma yaptığı yerlerde (ör. `CurrentRun.StartTime`
  ile politika kararları) bu fark sonuç değiştirebilir mi, doğrulanmadı.

## 14. Bilinen eksikler

- `StateTooLargeException` hiçbir adapter'da atılmıyor; çekirdek onu yakalıyor ama veritabanı sınırı aşımı (ör. Postgres
  1 GB satır/alan, SQLite `SQLITE_TOOBIG`) bugün sıradan bir istisna olarak yayılır ve "belirsiz sonuç" sayılır.
- `_notx` adımları `INVALID` indeks denetimi gelene kadar yasak (`SchemaPolicyTests`).
- `0004_lane_task_subqueue` Postgres'te birincil anahtarı `ACCESS EXCLUSIVE` kilidiyle yeniden kurar ve `lock_timeout`
  koymaz: büyük `lane_task`'ta adım süresince lane yazıları bekler. Kademeli yükseltmede adım uygulandıktan sonra eski
  sürüm düğümlerin `task_no`'ya göre okumaları yeni anahtarın ön ekini kullanamaz (lane taraması); contract adımı 5
  gelene kadar sürer.
- SQLite yazıları tek yazar iş parçacığına / grup commit'e taşınmadı (sınıf yorumundaki plan).
- Şema yorumlarında eksik: `flow_part.part_kind` 4 (StepInput), 5 (NexusOperation) ve 6 (Callback) anılmıyor; `lane_kind` 3 (StickyTurn, bellekte) anılmıyor.
- Görünürlükte metin uzunlukları sınırsız (README); `StateTransitionCount` hep NULL.
- Eski sürümlerin başarısız yazılarından (ya da tek başına `AppendAsync`'ten) kalmış sahipsiz journal düğümleri namespace
  silmede silinmez (README "Namespace'ler"); scavenger yalnızca epoch'u geçmiş, hiçbir run'ın kullanmadığı ağaçları siler.
  Motorun yazıları artık sahipsiz düğüm bırakmaz.
- Çok kümeli replikasyon (`event_version`, `last_write_version`) yalnızca şemada; davranış yok (Faz 8).
- Ayrı `history_tree` tablosu yok; dal bilgisi `FlowInfo`'da, dolayısıyla run silinince dal meta verisi de gider (ağaç
  düğümleri `journal_tree_id` ile bulunur).
