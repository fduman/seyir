# 15 — Değişiklik rehberi: nasıl yapılır?

> Bu sayfa, sık yapılan değişiklikler için "hangi dosyalara dokunmalıyım ve neyi kırarım" kontrol listesidir. Her
> madde ilgili alan sayfasının "Değişiklik yaparken dikkat" bölümüne dayanır; ayrıntı ve gerekçe orada.

## Önce: değişmez kurallar

Bu kurallardan biri çiğnenirse hata çoğu zaman sessizdir ve ancak yük altında, düğüm devrinde ya da bir SDK
replay'inde ortaya çıkar.

| # | Kural | Neden | Sayfa |
| --- | --- | --- | --- |
| 1 | **Olay biçimi kutsaldır.** History olaylarının sırası, kimlikleri ve alanları Temporal'ınkiyle aynı olmalı. | SDK'lar replay'de birebir eşleşme bekler; `eng/features` üretilen history'yi Temporal'ın referans geçmişleriyle karşılaştırır. | [05](05-flow-cekirdek.md) |
| 2 | **`FlowEngine.UpdateAsync` lambdaları saf olmalı.** | Koşul hatasında (`StateVersion`) lambda yeniden çağrılır: toplam en çok 4 kez (ilk çağrı + `MaxConditionRetries` = 3 yeniden deneme). Commit sonrası iş için `committed` geri çağrısını kullan. | [05](05-flow-cekirdek.md) |
| 3 | **`FlowMachine` I/O yapmaz, saati dışarıdan alır.** | Saf durum makinesi test edilebilir ve tekrar oynatılabilir olmalı. Journal'dan veri gerekiyorsa motor okur ve makineye verir. | [05](05-flow-cekirdek.md) |
| 4 | **Her yazı aynı protokolü izler:** `BeginWriteAsync` → journal düğümlerini hazırla (`AddJournalAppends`) → store (journal düğümleri + durum + task'lar tek transaction, epoch koşullu; `CreateFlowRequest.Journal` / `UpdateFlowRequest.Journal`) → `finally { CompleteWriteAsync(outcomeKnown); NoteQueued; AfterWrite }`. Motor journal'ı `IJournalStore.AppendAsync` ile ayrı yazmaz. | Sonucu belirsiz yazılar fence'lenmeli, kuyruk işleyicileri uyandırılmalı. Alarm işleyicisi sıradaki alarmı bellekte izler ve bildirilmeyen alarmı ancak `IdleDelay` (10 sn) sonra görür: `NoteQueued` unutulursa timer geç ateşlenir; `TakeEarliestAlarm` da kuyruk okumasından önce çağrılmalıdır. Yazı başına tek commit (PostgreSQL'de tek WAL fsync'i); ayrı journal commit'i başlatma gecikmesinin kuyruğunu (p99) uzatıyordu. | [04](04-cell-kuyruklar.md), [10](10-persistence.md) |
| 5 | **Kuyruk handler'ları idempotent olmalı.** Görevler en az bir kez işlenir. | Devralmada kuyruk baştan okunur; silinmemiş görev yeniden işlenir. | [04](04-cell-kuyruklar.md) |
| 6 | **Alarmlar iptalde silinmez, ateşlenince bayatlığını denetler.** Alarm handler'ında `true` alarmı siler. | Timer/timeout kaybı olmasın. | [04](04-cell-kuyruklar.md), [05](05-flow-cekirdek.md) |
| 7 | **Turn çalışırken journal'a doğrudan olay yazılmaz.** `AddExternal` (gelen kutusu) ve `Append` (spekülatif turn'ü `Materialize` eder) kullanılır. | Olay sırası ve spekülatif turn'ün ayrılmış kimlikleri bozulur. | [05](05-flow-cekirdek.md), [06](06-flow-ozellikler.md) |
| 8 | **Yönlendirme her yerel yan etkiden önce gelir.** Flow/lane'e bağlı RPC'de önce `EngineAsync`/`RoutedAsync`; iletilmiş istek bir daha iletilmez. | Çift uygulama ve iletim döngüsü olmasın. | [11](11-api.md), [03](03-node-kume.md) |
| 9 | **Kalıcı sayısal kodlar değişmez, yeni değer sona eklenir:** `FlowPartKind`, `CellQueueKind`, `LaneKind`, `CatalogValueType`, proto alan numaraları. | Değerler veritabanında saklanır. | [10](10-persistence.md) |
| 10 | **Küme çapında sabitler çalışan kümede değişmez:** `CellRouter` hash'i, `CellRing` hash'i, `cell_count`, `TaskIdBlockBits`, `RealmNames.IdOf`, schedule jitter tohumu. | Flow'lar bulunamaz, ID'ler geriye düşer, schedule anları kayar. | [03](03-node-kume.md), [04](04-cell-kuyruklar.md), [09](09-schedule.md) |
| 11 | **Çekirdek altyapı bilmez.** `Seyir.Core`'a log, gRPC, DB ya da OTel girmez; olaylar port'lardan bildirilir. | Mimari testleri kırılır. | [02](02-proje-yapisi.md) |
| 12 | **Bileşenler `TimeProvider.System`'ı doğrudan kullanmaz**, seçeneklerindeki `Time`'ı kullanır. | Motor testleri sahte saatle koşar. | [13](13-test-altyapi.md) |
| 13 | **Geçici istisna listeleri üç yerde tutulur ve birlikte güncellenmelidir:** `NodeServiceEndpoint.IsTransient`, `PeerClients.IsUnreachable`, `PageProcessor.IsTransient`. | Eksik kalırsa görev 10 deneme ve 10 dk sonra park edilir. | [03](03-node-kume.md), [04](04-cell-kuyruklar.md) |
| 14 | **Eşzamansız commit yalnızca kaybı kendiliğinden yeniden üretilen yazılara.** PostgreSQL'de kuyruk aralığı silme, park ve lane `CompleteAsync` `synchronous_commit = off` ile commit edilir (`PostgresAsyncCommit`). Görünürlük (`UpsertAsync`, `DeleteExecutionAsync`), lane `AppendAsync`, flow, kira ve journal yazıları dayanıklı kalmalı. | Veritabanı çöküp Seyir ayakta kalırsa kaybolan bir yazının kaynağı (kuyruk kaydı) çökmeden sonraki dayanıklı bir silmeyle yok olabilir: görünürlük kalıcı bayat kalır, iş kaybolur. Silme kaybı ise yalnızca yeniden işlemedir (kural 5). | [10](10-persistence.md) §8 |
| 15 | **`FlowMachine`'de yazıya girecek değişiklik `Pending` ile yazılır, `PendingView` ile okunur.** Yeni bir geçici koleksiyon `PendingChanges`'e eklenir ve `HasChanges`/`IsEmpty`/`TooLarge`'a da girer. | `PendingView` boştayken süreç genelinde paylaşılan bir örnektir; ona yazmak bütün makineleri bozar. Koleksiyonlar önbellekteki boştaki makinelerde tutulmasın diye havuzdan alınıp boşalınca geri verilir (flow başına ≈ 800 bayt). | [05](05-flow-cekirdek.md) |

## Tarifler

### Yeni bir Temporal RPC'sini desteklemek

1. RPC'nin Temporal'daki davranışını öğren (Temporal sunucu kaynağı; koddaki "Temporal: …" yorumları iyi bir başlangıç).
2. `src/Seyir.Features/WorkflowApi/` altında ilgili partial'a `public override` ekle. Uygulanmamış RPC'lerin listesi
   [11](11-api.md) sayfasında.
3. Flow'a bağlıysa `RoutedAsync(context, local, remote)` kalıbını kullan. Lane'e bağlıysa `PollLaneAsync`/`RouteLane`
   kalıbını kullan. Rastgele kimlikleri (ör. `RequestId`) **yönlendirmeden önce** üret.
4. Çekirdekte gereken işlemi `FlowMachine`'e saf bir metot olarak ekle (`FlowOpResult` döner). Motor tarafında
   `engine.UpdateAsync(flow, (m, now) => m.YeniIslem(...))` ile çağır.
5. `FlowCallStatus` ve istisnaları gRPC durumuna eşle. Hata metinleri Temporal'ınkiyle aynı olsun (SDK'lar mesaj
   önekine bakabilir). Zengin hata ayrıntısı gerekiyorsa trailer'a ekle.
6. Workflow'a özgü bir işlemse standalone activity ve schedule flow'larında `Stale` dönmeli (`HasTurns`,
   `IsSystemFlowId`). Endpoint kimliği `ResolveRunAsync`/`UpdateExecutionAsync` üzerinden ya da başta kendisi denetlemeli;
   yoksa `Stale` genel eşlemede `Internal`'a düşer.
7. Metrik: operation adı RPC adından otomatik gelir. OperatorService/AdminService ise `OperationOf` önekini kontrol et.
   Yetkilendirme: RPC'yi `ApiMetadata`'ya ekle (Temporal RPC'si ise `common/api/metadata.go`'daki Scope/Access/Polling ile);
   eksikse `ApiMetadataTests` kırılır. İstek `task_token` taşıyorsa jetonu `ReadLiveTokenAsync(…, request.Namespace, context)`
   ile oku (namespace uyuşmazlığı denetimi) ve `ApiMetadata.TaskTokenMethods`'a ekle ([11](11-api.md)).
8. Test: `tests/Seyir.Sdk.Tests` altında gerçek Temporal .NET SDK'sıyla bir test. İki düğümde de çalışmalıysa
   `MultiNodeTests`.
9. README'deki ilgili bölümü güncelle.

### Yeni bir workflow komutunu desteklemek

1. `FlowMachine.ValidateCommand`: doğrulama (gerekirse toplu sınır).
2. `ApplyCommandCore`: uygulama, olay üretimi, gereken kuyruk görevleri.
3. Olay türünü `IsCommandEvent`'e (user metadata için) ekle; kapanış komutuysa `IsCloseCommand`'a da ekle.
4. Kalıcı durum üretiyorsa `FlowMachine.Rebuild`'deki `Fold`'a dal ekle; yoksa reset sonrası durum eksik kalır ([06](06-flow-ozellikler.md)).
5. README'deki "Desteklenen workflow komutları" listesi.
6. Test: `Seyir.Core.Tests` (makine düzeyi) + `Seyir.Sdk.Tests` (SDK ile) + mümkünse `eng/features` senaryosu.

### Flow'a yeni bir kalıcı alan eklemek

- **Basit alan:** `protos/seyir/persistence/v1/flow.proto` içindeki `FlowInfo`'ya ekle. Her yazıda bütün `FlowInfo`
  kodlanır, ayrıca bir şey gerekmez.
- **Ayrı parça (büyük ya da seyrek değişen veri):** `FlowPartKind` (sona ekle), `FlowParts`,
  `FlowSnapshot`/`FlowMutation`, `FlowCodec.ToSnapshot/ToMutation/Load`, makinedeki upsert/delete kümeleri,
  `FlowChanges.IsEmpty`/`HasPendingChanges`. `CanOpenSpeculative` da etkilenebilir ([05](05-flow-cekirdek.md), [06](06-flow-ozellikler.md)).
- Reset'te korunması gerekiyorsa `Rebuild`'i güncelle.
- Describe'da görünecekse `FlowDescription`'ı güncelle ([11](11-api.md)).

### Yeni bir alarm (zamanlanmış iş) türü

1. `flow.proto` içinde `AlarmRecord` oneof'una yeni dal ekle.
2. `FlowMachine.FireAlarm` switch'i ve bayatlık denetimi (deneme / olay ID / `FireTime`).
3. Alarm workflow'u ilerletiyor ya da kuyrukta beklemeyi ölçüyorsa `HoldGate.Defers`'e ekle (workflow kuralı onu ertelesin;
   çalışan işin süresini ölçenler ertelenmez, [18](18-workflow-kurallari.md)). Kaydı `AddAlarmTask`'tan geçir.
4. `QueueProcessors.TaskTypeOf` eşlemesi. Eklenmezse span adı `SeyirUnknownTimer` olur ([12](12-host-gozlem-ui.md)).
   Not: `ScheduleWake` bugün bu eşlemede yok.
5. `RecordFormats.Alarms`'a ekle (eklenmezse `RecordFormatTests` düşer). Karışık sürümlü kümede eski düğüm yeni alarmı
   tanımaz; içeriğiyle yaklaşık 1 dk erteler (kuyruk tıkanmaz, park edilmez, [04](04-cell-kuyruklar.md)). Yani alarm,
   cell yeni sürümlü düğüme geçene kadar ateşlenmez. Zamanlaması ya da anlamı önemliyse kapıla: her store'a (Postgres ve
   SQLite, **aynı sürüm numarasıyla**) yalnızca yorum ya da `SELECT 1;` içeren bir `NNNN_contract_format_<ad>.sql` adımı ekle
   (adlandırma ve politika: [10](10-persistence.md)), türün düzeyini `NNNN` yap ve türü üreten komut/RPC'yi düzey
   desteklenmiyorsa reddet (ilk kapılı tür motorda düzey denetimini de getirir; bkz. [04](04-cell-kuyruklar.md) §9).
   Bekleyen contract adımı sonraki expand adımlarını da bekletir. Reddedecek bir istek yoksa (kalıcı biçim değişikliği)
   yeni biçim düzey gelene kadar hiç yazılmaz: örnek lane öncelik biçimi (`RecordFormats.LanePriority`,
   `LaneOptions.PriorityEnabled`). MongoDB'de eski düğümün okuduğu `_id` biçimi korunmalıdır; yeni biçimler onunla
   karışmayacak alan adlarıyla eklenir ([17](17-mongodb.md) §3.10).

### Yeni bir relay iş türü (flow'dan flow'a teslim)

`flow.proto` `Delivery.work` oneof'u ve gerekiyorsa yeni `LinkKind` (ikisi de `RecordFormats`'a; kapı kuralı alarmdakiyle
aynı) → `RelayTarget.ApplyAsync` switch'i ve sonuç eşlemesi →
`FlowMachine.RecordLinkOutcome` → tekilleştirme kimliği kuralı (`"{runId}:{initiatedEventId}"`). İç servis üzerinden
gittiği için `node.proto`'da değişiklik gerekebilir ([06](06-flow-ozellikler.md), [03](03-node-kume.md)).

### Yeni bir kuyruk türü

`CellQueueKind`'a değer ekle (≤ 7; `0x40` park bayrağıyla çakışmamalı). Ardından işleyici sınıfı (`ImmediateQueueLoop`
ya da kendi döngüsü), `CellHost.RunOwnedAsync`'te kurulum, `AfterWrite`'a `Notify`, `processors` `WhenAll`'ı,
`PageProcessor.IsTransient` ve span görev türü ([04](04-cell-kuyruklar.md), [03](03-node-kume.md)).

### Store port'una yöntem eklemek

1. `src/Seyir.Core/Ports/` içindeki arayüze ekle.
2. **İki adapter:** `Seyir.Persistence.Sqlite` ve `Seyir.Persistence.Postgres`. Epoch/sürüm koşulları aynı
   transaction'da olmalı. Postgres'te commit `PostgresErrors.IsOutcomeUnknown` ile sarılmalı. Yazı dayanıklı mı
   eşzamansız mı commit edilecek, kural 14'e göre karar ver ve port'un XML belgesine yaz; şüphede dayanıklı.
3. `Seyir.Observability/MeteredStores.cs` içindeki sarmalayıcı. Arayüzü uyguladığı için eklenmezse derleme kırılır.
   İşlem adı olarak Temporal persistence adını ya da `Seyir` önekli bir ad kullan.
4. `tests/Seyir.Persistence.Conformance` içine sözleşme testi ekle. İki adapter da geçmeli.

([10](10-persistence.md))

### Şema değişikliği (migration)

Alfa döneminde değişiklikler bugün `0001_baseline.sql` **yerinde düzenlenerek** yapılıyor ve veritabanı sıfırdan
kuruluyor. Uygulanmış bir dosyada boşluk değişikliği bile checksum'ı bozar. Üretim sürümünden sonra izlenecek yol:

1. Her iki adapter'a `Schema/NNNN_ad.sql` ekle (bir sonraki ardışık sürüm).
2. İdempotent yaz (`IF NOT EXISTS`, `ON CONFLICT`).
3. **Expand** (varsayılan): eski kodun çalışmaya devam edebildiği değişiklikler. **Contract** (`contract_` öneki):
   eski düğümlerin yanlış okuyacağı ya da kullandığı yapıyı kaldıran değişiklikler. Contract, kümedeki bütün canlı
   düğümler yeni sürümü bildiğinde uygulanır.
4. `_notx` adımları bugün yasak (`SchemaPolicyTests`).
5. Sorgularda `SELECT *` kullanma.
6. Korunması gerekenler: checksum denetimi, bilinmeyen contract adımında durma, küme biçimi kapısı.
   Bunlar "alfa" gerekçesiyle gevşetilmemeli.

([10](10-persistence.md))

### Görünürlüğe yeni sütun, operatör ya da search attribute tipi

- **Yeni sistem sütunu:** iki şemada generated sütun ve indeks, `VisibilityQueries.SystemColumns`/`PredefinedColumns`,
  iki `*CatalogFilter` çevirmeni, `CatalogEntries.Of`.
- **Yeni operatör:** `QueryParser` (token ve kural), `Resolver.Compare` tip tablosu, yeni `CatalogFilter` düğümü ve iki
  adapter çevirmeni. Hata mesajları Temporal'la birebir olmalı.
- **Ayrılmış sütun sayısı:** `BuildPreallocated` ve iki şema birlikte değişir.
- Catalog görevi **veri taşımamalı**; işleyici durumu okur.

([08](08-gorunurluk-namespace.md), [10](10-persistence.md))

### Yeni yapılandırma anahtarı

`SeyirHost.BuildAsync` içinde elle ayrıştır (trim/AOT nedeniyle `GetValue<T>` kullanılmıyor). Hatalı değerde
`InvalidOperationException` fırlat. Değeri `SeyirNodeOptions`'a (ya da ilgili options sınıfına) ekle. README'deki ayar
tablosunu ve gerekiyorsa testlerdeki `TestServer` argümanlarını güncelle ([12](12-host-gozlem-ui.md), [13](13-test-altyapi.md)).

### Yeni metrik ya da span

- **Metrik:** `SeyirMetrics` kurucusunda enstrüman yarat. Temporal'da karşılığı varsa aynı ad ve etiketleri kullan, yoksa
  `seyir_` öneki ver. Etiketleri `TagList` ile ver (allocation bütçesi). İstemciden gelen değerleri
  `Bound`/`BoundNamespace`'ten geçir (kardinalite sınırı). Çekirdekten tetikleniyorsa `IFlowObserver`/`INodeEvents`
  port'una olay ekle.
- **Span:** `SeyirTracing` içinde: yaprak işler için `StartLeaf`, ayrı bir işin kökü için `StartDetachedTask`.

([12](12-host-gozlem-ui.md))

### Yeni bir iç (düğümler arası) RPC

`protos/seyir/node/v1/node.proto` (alan numarası asla yeniden kullanılmaz) → `NodeServiceEndpoint` (önce
`RequireInternal`, sonra sahiplik denetimi) → `PeerClients` (süre sınırı ve hata çevirisi) → gerekirse `IPeerNodes`.
Karışık sürümde eski düğüm `Unimplemented` döner; bunu ele al ([03](03-node-kume.md), [11](11-api.md)). `ApiMetadata`'ya
`ApiScope.Internal` girdisini ekle.

### Lane / task queue davranışı

- `Lane` kilit sırası: `_lock` altında `await` yok. `_io` alındıktan sonra `_lock` alınabilir, tersi yasak.
- İş flow'da başladıktan sonra yanıt yolunu çağıranın iptaline bağlama (`FlowTaskStarter` kendi süresini kullanır).
- Bölüm sayısını artırmak (`LanePartitions.Count = 1`) için yapılması gerekenler [07](07-lanes-workers.md) sayfasında.
- Kendini sahip saymayan düğüm `LaneRegistry.Get` çağırmamalı; çağırırsa lane'in epoch'unu çalar.
- Workflow kuralıyla park edilen iş bellekte tutulmaz; okuma konumunu geri alan her yol `_releases`'i artırmalı (süren
  okuma park bilgisini ezmesin). Yeni dispatch kaydı yolları `AddDispatchTask`'tan geçmeli (`HoldFacts` orada yazılır;
  [18](18-workflow-kurallari.md)).
- Workflow duraklatma (`PauseWorkflowExecution`) lane'de değil makinede uygulanır: turn ya da step dağıtan, turn açan yeni
  bir makine yolu `IsPaused`'a bakmalı ya da `ScheduleTurn`/`AddTurnDispatch`/`AddStepDispatch`/`DispatchStep`'ten
  geçmeli; `UnpauseWorkflow` bekletilen işi yeniden dağıtmalı ([06 §10](06-flow-ozellikler.md)). Duraklatma anında
  başlamamış turn düşürülür (cause 39), unpause yeni turn açar. Bir step'in `Paused` bayrağını değiştiren ya da duraklatılmış
  step'i kaldıran yeni yol `RefreshPauseInfoAttribute`'u çağırmalı; yoksa `TemporalPauseInfo` bayat kalır.

### Schedule ya da takvim motoru

- Takvim kodu Temporal'ın Go kodunun portudur. Değişiklikten önce Temporal'daki karşılığını karşılaştır.
  `eng/features` `schedule/*` senaryoları uyumu doğrular.
- Yeni `ScheduleState` alanı: `flow.proto`, `DescribeOf`, liste özeti.
- Yeni örtüşme politikası gelirse `ProcessBuffer`'ın `default` dalı onu sessizce `BufferAll` gibi işler; açıkça ele al.

([09](09-schedule.md))

### Arayüze (Seyir.Ui) değiştiren bir işlem eklemek

`SeyirApi`'de `RequireWritable()`, `WorkflowActions`'ta `Options.ReadOnly` denetimi, diyalog başına `requestId`
(idempotentlik). Yeni sayfa `IDisposable` + nesil sayacıyla yarışları önlemeli ([12](12-host-gozlem-ui.md)).

## Test stratejisi: hangi değişiklik hangi teste

| Değişiklik | Test projesi | Not |
| --- | --- | --- |
| `FlowMachine` mantığı, codec, journal zinciri | `Seyir.Core.Tests` | Saf, hızlı |
| Motor, kuyruk işleyicileri, lane eşleşmesi, üyelik, devralma | `Seyir.Engine.Tests` | Gerçek SQLite, `FakeTimeProvider` |
| Store davranışı | `Seyir.Persistence.Conformance` | SQLite + Postgres (Docker gerekir) |
| SDK uyumu, RPC, iki düğüm, metrik/trace, UI servis katmanı | `Seyir.Sdk.Tests` | Gerçek Temporal .NET SDK, `TestServer` = `SeyirHost.BuildAsync` |
| Katman kuralları | `Seyir.Architecture.Tests` | Otomatik |
| Performans / allocation | `bench/Seyir.Benchmarks` + `eng/allocation-budget.json` | Gece CI'ı bütçeyi zorlar |
| Temporal davranış uyumu | `eng/features`, `eng/python-sdk` | Docker, çalışan Seyir |

Komutlar için [13](13-test-altyapi.md) sayfasına bak.

## Tespit edilen tutarsızlıklar ve olası hatalar

Wiki yazılırken kodda göze çarpan, düzeltilmesi düşünülebilecek noktalar. Hiçbiri çalıştırılarak doğrulanmadı.

| Konu | Ayrıntı | Sayfa |
| --- | --- | --- |
| `ScheduleWake` span adı | `TaskTypeOf`'ta yok → `queue.Execute/SeyirUnknownTimer` | [12](12-host-gozlem-ui.md) |
| Tanınmayan kayıtlar yalnızca ertelenir, sayılmaz | Alarm, dispatch, `DispatchRetry`, `RelayRetry`, relay bağlantısı, lane işi ve iç RPC'ler tanınmayan türü erteler; erteleme sayısı sınırsız, metrik yok. Blob biçim sürümü > 1 ve flow parçalarındaki yeni alanlar yalnızca biçim kapısıyla korunur | [04](04-cell-kuyruklar.md) |
| Yavaş store, lane'in yerel ya da uzak olmasına göre farklı davranıyor | Yerelde `StoreWriteTimeout` → geçici, yeniden dene. Uzakta → `LaneUnavailableException` → task queue bekleme süresine alınır. | [07](07-lanes-workers.md) |
| Bayat okuma penceresi | `FlowEngine.ReadAsync` yalnızca bellekteki `IsOwned`'a bakar; devri fark etmemiş eski sahip önbellekten okuyabilir | [04](04-cell-kuyruklar.md) |
| Geç signal çift yazımı | Saat kayması 10 sn'yi ya da continue-as-new sayısı 8'i aşarsa | [06](06-flow-ozellikler.md) |
| `MeteredStores` senkron istisna | Adapter `ValueTask` dönmeden fırlatırsa metrik yazılmaz, span kapanmaz | [12](12-host-gozlem-ui.md) |
| Makinede duvar saati | `ValidateStartChild`, `ValidateContinueAsNew`, `AddCloseLink` yedek yolu `DateTimeOffset.UtcNow` kullanıyor | [05](05-flow-cekirdek.md) |
| SQLite catalog store duvar saati | Scrub/purge zamanlarında `DateTimeOffset.UtcNow`, Postgres `now()` | [10](10-persistence.md) |
| Log EventId çakışması | `LoggingNodeEvents` ile `MigrationLog`/`ClusterLog` aynı numaraları kullanıyor | [12](12-host-gozlem-ui.md) |
| Sonlandırılan standalone activity | Step kaydı silinmiyor; `StandaloneStep` yorumu "kapanmışsa null" diyor | [06](06-flow-ozellikler.md) |
| Ölü kod | `CompiledScheduleSpec.Clean`, `JournalPageStatus.Broken`, `EventVersion`/`LastWriteVersion` (hep 0) | [09](09-schedule.md), [05](05-flow-cekirdek.md) |
| Belge kusurları | Kaymış ya da çift `<summary>`: `FlowEngine.cs:15-20`, `FlowMachine.cs:1259, 1604`, `ScheduleCalendar.cs:326`, `CellHost.cs:217` ("DisposeAsync kirayı bırakır" yanıltıcı) | ilgili sayfalar |
| README güncel değil | `StateTransitionCount` "hep boş" deniyor ama kod sayıyor; `GROUP BY TemporalSchedulePaused` anılmıyor; `src/Seyir.Features/README.md` RPC tablosu eski, `DescribeNamespace` "her adı kabul eder" diyor | [08](08-gorunurluk-namespace.md), [11](11-api.md) |
| Şema yorumları | `part_kind` 4 (StepInput) ve `lane_kind` 3 (StickyTurn) anılmıyor | [10](10-persistence.md) |
