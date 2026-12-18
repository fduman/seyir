# 13 — Test altyapısı, benchmark'lar, yük testi ve CI

> **Önce bilinmesi gerekenler** (ayrıntı: [Genel bakış](01-genel-bakis.md))
>
> - **SDK, worker, istemci:** Temporal'da uygulama kodu sunucuda değil, uygulamanın kendi sürecinde resmî bir *SDK* ile koşar. *İstemci* workflow başlatır, signal/update gönderir, sonuç bekler; *worker* bir **task queue**'yu (Seyir'de **Lane**) long poll ile dinleyip **workflow task**'ları (Seyir'de **Turn**: workflow kodunu geçmişe göre ilerletip *command* döndürme) ve **activity task**'ları (Seyir'de **Step**: yan etkili işin bir denemesi) yürütür. Seyir'in "Temporal uyumlu" iddiasının kanıtı, bu SDK'ların hiçbir değişiklik olmadan Seyir'e bağlanıp çalışmasıdır; test altyapısının en ağır kısmı bunu sınar.
> - **History / event:** bir workflow çalıştırmasının (run; Seyir'de **Flow**) olay günlüğü, Seyir'de **Journal**. Worker bunu *replay* eder; bu yüzden sunucunun ürettiği olay dizisi Temporal'ınkiyle **birebir** aynı olmalıdır (features koşusu bunu "geçmiş karşılaştırması" ile denetler).
> - **Timer, signal, query, update, continue-as-new, child workflow, reset, schedule:** workflow özellikleri; testler bunların her birini hem saf durum makinesi düzeyinde hem SDK ile uçtan uca sınar.
> - **Namespace** (Seyir'de **Realm**): ad alanı; kayıt zorunlu, `default` hazır.
> - **Shard** (Seyir'de **Cell**) ve **epoch:** workflow durumunun bölündüğü parça ve sahipliği koruyan sayaç. Küme testleri iki düğümün cell'leri bölüşmesini ve devralmasını sınar.
> - **Dispatch / alarm / relay / catalog kuyrukları:** Temporal'ın transfer / timer / outbound / visibility task kuyruklarının Seyir karşılıkları (bkz. [Cell ve kuyruklar](04-cell-kuyruklar.md)).

## 1. Özet

Seyir'in doğrulaması dört katmanlıdır: (1) **saf çekirdek testleri** (`Seyir.Core.Tests`: durum makinesi, codec, cell context; I/O yok, saat parametre); (2) **motor testleri** (`Seyir.Engine.Tests`: motor, lane'ler, üyelik, iki düğüm, gerçek SQLite store'larıyla, sahte saatle); (3) **adapter sözleşme testleri** (`Seyir.Persistence.Conformance`: her store adapter'ının geçmesi gereken soyut test sınıfları; SQLite her zaman, PostgreSQL Testcontainers ile); (4) **tel uyumu testleri** (`Seyir.Sdk.Tests`: resmî Temporal .NET SDK'sı `SeyirHost` ile kurulan gerçek bir sunucuya bağlanır). Bunlara mimari kurallar (`Seyir.Architecture.Tests`), dış davranış paketleri (`eng/features`: `temporalio/features`; `eng/python-sdk`: Python SDK'nın kendi test paketi), BenchmarkDotNet ölçümleri ve allocation bütçeleri (`bench/Seyir.Benchmarks`, `eng/*benchmark*`), açık döngü yük üreticisi (`bench/Seyir.LoadGen`, `eng/load`) ve tek bir GitHub Actions iş akışı eklenir.

## 2. Dosya haritası

### 2.1 Projeler ve kök dosyalar

| Yol | Satır | Sorumluluk |
| --- | ---: | --- |
| [Directory.Build.props](../../Directory.Build.props) | 18 | `net11.0`, `Nullable`, `TreatWarningsAsErrors`, `AnalysisLevel=latest-recommended`, `EnforceCodeStyleInBuild`, `InvariantGlobalization`, server GC + concurrent GC + tiered PGO, merkezi paket sürümleri. |
| [Directory.Build.targets](../../Directory.Build.targets) | 13 | Test/benchmark olmayan projelere `IsAotCompatible=true`; test projelerine `OutputType=Exe` ve global `using Xunit`. |
| [Directory.Packages.props](../../Directory.Packages.props) | 34 | Bütün paket sürümleri (xunit.v3 4.0.4, Microsoft.NET.Test.Sdk 18.13.0, Testcontainers.PostgreSql 4.17.0, Temporalio 1.23.0, BenchmarkDotNet 0.15.8, Microsoft.Extensions.TimeProvider.Testing 11.1.0, OpenTelemetry 1.21.0, MudBlazor 9.14.0, Microsoft.AspNetCore.Components.QuickGrid 11.0.1, Grpc 2.85.0 …). |
| [global.json](../../global.json) | 4 | SDK `11.0.100` (`latestFeature`), test runner `Microsoft.Testing.Platform`. |
| [Seyir.slnx](../../Seyir.slnx) | — | src, tests, bench klasörleri. |
| `tests/Seyir.Testing` | 153 | Paylaşılan test kütüphanesi (test projesi değil). |
| `tests/Seyir.Core.Tests` | 7 670 | 343 `[Fact]`/`[Theory]`. |
| `tests/Seyir.Engine.Tests` | 6 407 | 196 test. |
| `tests/Seyir.Persistence.Conformance` | 2 139 | 91 test (soyut sınıflardaki her test, her adapter için ayrı koşar). |
| `tests/Seyir.Sdk.Tests` | 4 920 | 103 test. |
| `tests/Seyir.Architecture.Tests` | 104 + 50 + 34 | 7 katman kuralı + 5 kayıt türü testi + kaynak kuralı (`src`'de `Guid.NewGuid` yok, kimlikler UUIDv7). |
| `bench/Seyir.Benchmarks` | 881 | BenchmarkDotNet, `Core` ve `Store` kategorileri. |
| `bench/Seyir.LoadGen` | 1751 | Açık döngü yük üreticisi (Temporal .NET SDK). |
| `eng/` | 616 | Bütçe/karşılaştırma betikleri, features ve python-sdk koşucuları, yük ortamı, proto senkronizasyonu. |
| [.github/workflows/ci.yml](../../.github/workflows/ci.yml) | 70 | `build-test` (her push/PR) ve `benchmarks` (gece/elle). |

### 2.2 `tests/Seyir.Testing`

| Dosya | Satır | Sorumluluk |
| --- | ---: | --- |
| [InMemoryCellLeaseStore.cs](../../tests/Seyir.Testing/InMemoryCellLeaseStore.cs) | 73 | `ICellLeaseStore`'un deterministik bellek içi uygulaması (`Lock` ile); `Row(cell)`, `ForceTakeover(cell, epoch, owner)` (başka düğümün devralmasını taklit). Gerçek adapter'larla **aynı sözleşme paketinden** geçer (`InMemoryCellLeaseStoreTests`). |
| [FaultInjectingCellLeaseStore.cs](../../tests/Seyir.Testing/FaultInjectingCellLeaseStore.cs) | 67 | Gerçek store'u sarar; `InjectNext(Fault.LostBeforeCommit / LostAfterCommit)` ile `UpdateAsync`'e **belirsiz commit** (`CommitOutcomeUnknownException`) enjekte eder; `BeforeProbe` belirsiz hatadan sonraki çözümleme okumasından (`AssertLeaseAsync`) önce çalışır (arada başka düğümün devralmasını taklit için). Kod yorumu: "Mongo plugin'indeki ders: belirsiz commit asla kira kaybı ya da koşul hatası olarak raporlanmamalı." |
| [LaneStoreTesting.cs](../../tests/Seyir.Testing/LaneStoreTesting.cs) | 21 | `ReadAllAsync(lane, limit)`: lane'in bütün subqueue'larındaki işler (motor testleri store'da kalan backlog'a bakar). `Describe(lane, backlogCount)`: backlog'un hepsi varsayılan seviyedeymiş gibi gözlem. |
| [Seyir.Testing.csproj](../../tests/Seyir.Testing/Seyir.Testing.csproj) | 5 | Yalnızca `Seyir.Core`'a bağlı; yorumda "sahte saat" de geçer ama projede saat yardımcısı **yok** — testler doğrudan `Microsoft.Extensions.Time.Testing.FakeTimeProvider` kullanır. |

Her test projesinde ayrıca bir `TestCancellation.cs` var: `global using static …TestCancellation;` ile `Ct` (= `TestContext.Current.CancellationToken`, xunit v3) her dosyada kullanılabilir. SDK testlerindeki sürümünde ek olarak `Within(Func<Task> body, int seconds = 120)` vardır: SDK çağrılarının çoğu test belirtecini almadığından gövde süre sınırıyla beklenir, asılı kalan çağrı testi sonsuza dek tutmaz ([TestCancellation.cs](../../tests/Seyir.Sdk.Tests/TestCancellation.cs)).

### 2.3 `tests/Seyir.Core.Tests` (saf çekirdek)

| Dosya | Satır | Kapsam |
| --- | ---: | --- |
| `FlowMachineTests.cs` | 975 | Durum makinesinin olay ve task üretimi; saf, saat dışarıdan. |
| `FlowMachineRetryTests.cs` | 513 | Activity yeniden denemeleri ve dört zaman aşımı; denemeler journal'a yazılmaz. |
| `FlowMachineStepOperationTests.cs` | 427 | Pause/Unpause/Reset/UpdateActivityOptions (öncelik değişince yeniden dağıtım, geçersiz activity önceliğinin turn'ü reddetmesi dahil). |
| `PrioritiesTests.cs` | 32 | Öncelik birleştirme (`Priorities.Merge`) ve Temporal'ın doğrulama mesajları. |
| `FlowMachinePauseTests.cs` | 617 | Workflow duraklatma kapıları, başlamamış turn'ün cause 39 ile düşürülmesi (spekülatif, sticky, geri çekilmede), `TemporalPauseInfo` değerleri ve Temporal workflow rule'unun activity duraklatması (başlama, yeniden deneme, hak bitince, `BackoffInterval`, tetikleme), koşul dili. |
| `FlowMachineSpeculativeTests.cs` | 370 | Spekülatif turn: bellekte açılır, retle atılır, gerekince normal turn'e çevrilir. |
| `FlowMachineScheduleTests.cs` | 372 | Schedule flow'u: alarm, relay ile başlatma (workflow kuralının engellediği çalışma dahil), kapanış izleme. |
| `FlowMachineBatchTests.cs` | 110 | Batch flow'u: uyanma alarmı, checkpoint, bayat uyanma/checkpoint, kapanış. |
| `FlowMachineRebuildTests.cs` | 350 | Reset'in geçmişten yeniden kurduğu durum = canlı makinenin durumu. |
| `FlowMachineExternalTests.cs` | 309 | Dış signal ve iptal. |
| `FlowMachineChildTests.cs` | 286 | Child workflow. |
| `FlowMachineStickyTests.cs` | 236 | Sticky yürütme. |
| `FlowMachineEagerActivityTests.cs` | 150 | Eager activity: kendi lane'ine zamanlanan step turn'ü tamamlayan yazıda başlar (dispatch ve ScheduleToStart alarmı yok); sunucuda kapalı, istenmemiş ya da başka lane'e giden step dispatch'ten gider; aynı turn'de kapanan run'da başlatılmaz; `LastEagerSteps` yalnızca son tamamlamayı raporlar. |
| `FlowMachineWorkflowRetryTests.cs` | 226 | Workflow retry ve cron. |
| `FlowMachineUpdateTests.cs` | 189 | Update mesajları. |
| `FlowMachineCancelTests.cs` | 188 | İptal ve sonlandırma. |
| `FlowMachineContinueAsNewTests.cs` | 185 | Continue-as-new, ilk turn gecikmesi, zincir süresi. |
| `FlowMachineHeartbeatTests.cs` | 155 | Local activity: turn uzatma ve marker'lar. |
| `FlowMachineStandaloneTests.cs` | 225 | Standalone activity flow'u. |
| `CellContextTests.cs` | 411 | Okuma sınırları, kira, drain; `InMemoryCellLeaseStore` + `FaultInjectingCellLeaseStore`, deterministik. |
| `WakeSignalTests.cs` | 203 | Kuyruk uyandırma sinyali: kayıpsız bildirim, istisnasız süre dolumu (süreç geneli istisna sayımı, bu yüzden paralelsiz koleksiyon), kesirli sürenin yukarı yuvarlanması, iptal, yarış. |
| `JournalReaderTests.cs` / `JournalChainTests.cs` | 122 / 61 | Atalı daldan okuma; düğüm başına en yüksek geçerli txn seçimi. |
| `FlowInfoEncodingTests.cs` | 169 | Run bilgisinin kaydı (`FlowCodec.EncodeInfo`): bütün alanlar doldurulmuşken geri okuma ve sıra (kararlı alanlar sonda), bilinmeyen alanın korunması, değişen alanlar değişince kararlı sonun bayt bayt aynı kalması. |
| `CellRouterTests.cs`, `QueueRangeTests.cs`, `CatalogEntriesTests.cs`, `SeyirTracingTests.cs` | 96 / 26 / 64 / 70 | Yönlendirme, sınırsız aralık silme reddi, görünürlük kaydı üretimi, span bağlamı. |
| `Realms/NamespaceRegistryTests.cs` | 280 | Namespace kaydı ve önbelleği (FakeTimeProvider). |
| `FlowMachineNexusTests.cs` | 486 | Nexus işlemleri: komut, sonuç, yeniden deneme, süreler, iptal, duraklatma, gözlem. |
| `Nexus/NexusFailuresTests.cs` | 172 | Worker cevabının sınıflandırılması, hata ve link çevirisi. |
| `Nexus/NexusEndpointRegistryTests.cs` | 150 | Nexus endpoint önbelleği (FakeTimeProvider, sayan sahte depo). |
| `Schedules/ScheduleSpecTests.cs` | 524 | Temporal'ın `spec_test.go`/`calendar_test.go` vakalarının portu. |
| `Visibility/VisibilityQueryTests.cs` + `TemporalQueryVectors.cs` | 172 + 196 | Sorgu dili; Temporal sunucusunun paylaşılan sorgu çevirici vakalarından türetilmiş `TheoryData` (MIT). |
| `Visibility/SearchAttributeRegistryTests.cs`, `SearchAttributeSchemaTests.cs` | 169 / 257 | Şema önbelleği, doğrulama mesajları. |
| `Workers/WorkerRegistryTests.cs` | 148 | Worker heartbeat kaydı. |

### 2.4 `tests/Seyir.Engine.Tests` (motor + gerçek SQLite)

| Dosya | Satır | Kapsam |
| --- | ---: | --- |
| `FlowEngineTests.cs` | 1 940 | Yazma yolu uçtan uca: durum makinesi + journal + flow store + cell context; önbelleğin sayı ve bayt sınırı; sahipsiz journal düğümleri, saklama süresi, journal temizliği, fence; silinmemiş ya da silmesi kaybolmuş (eşzamansız commit) task'ların sonraki sahipçe yeniden işlenmesi. |
| `FlowRelayTests.cs` | 743 | Dış signal/iptal relay kuyruğu ve teslim. |
| `NexusOutboundHandlerTests.cs` | 279 | Nexus çağrısının yürütülmesi: sahte hedef, sonucun yazılması, erteleme. |
| `CellHostTests.cs` | 100 | Cell'in düğümdeki yaşamı: sahiplik sürerken biten işleyici cell'i yeniden aldırır. |
| `NexusCallbackTests.cs` | 433 | Tamamlanma geri çağrıları: sonucun çağırana ulaşması, zincir, reset, yeniden deneme, silmenin beklemesi. |
| `LaneTests.cs` | 579 | Eşleşme: motor → dispatch → lane (senkron eşleşme ya da backlog) → poll → başlatma; sticky lane'ler; query ve Nexus görevleri. |
| `FlowResetTests.cs`, `FlowUpdateTests.cs`, `FlowQueryTests.cs` | 356 / 346 / 244 | Reset, update yaşamı, query kararı. |
| `LaneBacklogWriteTests.cs`, `LaneRoutingTests.cs`, `LaneDescribeTests.cs` | 388 / 180 / 92 | Backlog yazı yolu, öncelik sırası ve seviye başına gözlem, fairness (ağırlıklar, okuma konumunun altına yazma, yeni sahipte sıra), ulaşılamayan öncelikli işin bekletilmesi ve bekletilenlerin arkasındaki işlerin okunması, lane yönlendirmesi, DescribeTaskQueue ve teşhis gözlemi (bekleyen poll, son poll, reddedilen iş). |
| `LanePollerScalingTests.cs` | 154 | Poller ölçekleme kararları: backlog yaşı, boşta bekleme, karar başına token kovası, ekleme/dağıtım oranı (az örnekte karar yok). |
| `DispatchConcurrencyTests.cs`, `RelayConcurrencyTests.cs` | 372 / 213 | Pencereli kuyruk işleme: aynı flow'un task'ları sırayla, farklı flow'larınki eşzamanlı; yalnızca önek silinir; zehirli task'ın park edilmesi (kanıtla) ve sistemik hatada park edilmemesi; ulaşılamayan task queue sayacı; cell kaybında uçuştaki işin beklenmesi. |
| `MembershipAgentTests.cs` | 238 | Üyelik ajanı: halka, TTL (store saatiyle), ayrılma, oturum. |
| `NamespacePurgerTests.cs` | 198 | İki düğüm, iki cell, silinen namespace temizliği. |
| `WorkflowRuleTests.cs` | 451 | Workflow kurallarının koşul dili, düğümdeki görüntü ve bitiş, saklama ve yarış, düğümlere yayılma; çözülemeyen kural girdisi, `request_id`, namespace denetimi ([18](18-workflow-kurallari.md)). |
| `OutboundProcessorTests.cs` | 404 | Giden çağrı kuyruğunun kayan penceresi, sahte hedeflerle: yalıtım, kota, kesici, erteleme, park, açıklık sınırı, sahiplik değişimi. |
| `WorkflowHoldTests.cs` | 541 | Durdurma ve yeni başlatmayı engelleme uçtan uca: kayıt bilgisi, ertelenen turn, update/query reddi, heartbeat'te `Paused`, iptalin delmesi, alarm erteleme, lane'de park ve yeniden okuma, bilgisiz kayıtlar, zincir başlangıcı, kuyruk süresinin uzaması. |
| `ClusterNodeTests.cs` | 129 | İki `SeyirNode` aynı veritabanında: cell bölüşme ve devralma (gerçek zaman). |
| `FlowObserverTests.cs`, `FlowInlineTurnTests.cs`, `FlowDescriptionTests.cs` | 106 / 179 / 95 | Gözlemlerin yalnızca commit'te bildirilmesi, inline turn, turn başladıktan sonra gelen query ve update'in sonraki turn'e kalması, Describe üretimi. |
| `CellRingTests.cs`, `SqliteDatabaseTests.cs` | 45 / 52 | Halka; SQLite yazı bağlantısının hata sonrası yeniden açılması. |

### 2.5 `tests/Seyir.Persistence.Conformance`

| Dosya | Satır | Kapsam |
| --- | ---: | --- |
| `StoreSetContract.cs` | 862 | Soyut: flow + journal + kuyruk store'ları aynı veritabanında (tek transaction, epoch fence, flow yazısıyla journal düğümleri, gelen kutusu, aralık silme, commit edilmiş başlatma ve continue-as-new'in tekrarı). Alt sınıf yalnızca `CreateStoresAsync`'i uygular. |
| `CatalogStoreContract.cs` | 372 | Soyut: görünürlük deposu (sürüm korumalı upsert ve toplu upsert, Temporal SQL sırası, sayfalama, realm ayrımı). |
| `PostgresCatalogPlanTests.cs`, `SqliteCatalogPlanTests.cs` | 113 / 86 | Görünürlük sorgusunun store'un ürettiği SQL'i üzerinde `EXPLAIN` / `EXPLAIN QUERY PLAN`: search attribute filtreleri kısmi indeksleri (`WHERE sütun IS NOT NULL`) kullanır, `IS NULL` kullanamaz; değeri olmayan satır indekste yoktur. |
| `MembershipStoreContract.cs` | 145 | Soyut: üyelik (store saati; PostgreSQL `clock_timestamp`) ve `ClusterSettingsStoreContract`. |
| `NexusEndpointStoreContract.cs` | 105 | Soyut: Nexus endpoint deposu (ad tekilliği, satır ve tablo sürümü, eşzamanlı yazılar). |
| `CellLeaseStoreContract.cs`, `LaneStoreContract.cs` | 129 / 267 | Soyut: kira ve lane store sözleşmeleri. Lane sözleşmesi (subqueue, pass, task_no) okuma sırasını ve okumanın sonraki seviyelere geçişini, (pass, task_no) konumunu, tam anahtarla silmeyi, varsayılan seviyede pass'siz ve pass'li işlerin sırasını ve şema 4'ten önce yazılmış işlerin orta seviyeden okunmasını da sınar (`CreateStoreWithLegacyTasksAsync`: SQLite ve Postgres eski şemaya taşıyıp satır ekler, Mongo eski biçimli belge yazar). |
| `SqliteContracts.cs` | 241 | Bellek içi SQLite (her sınıf kendi `Mode=Memory;Cache=Shared` veritabanı) + dosya tabanlı SQLite (yalnızca kira sözleşmesi, WAL ve dosya kilitleri) + SQLite migration testleri. |
| `PostgresContracts.cs` | 337 | `PostgresFixture` (tek `postgres:17-alpine` konteyneri, her test kendi `CREATE DATABASE`'i), `[Collection("postgres")]`; Postgres migration, commit sonucu, eşzamansız commit ayarının transaction'a yerel kalması ve hata eşlemesi testleri. Konteyner hız için `synchronous_commit=off` ile koşar (Testcontainers varsayılanı): dayanıklılık burada sınanmaz. |
| `MongoContracts.cs` | — | `MongoFixture` (tek `mongo:8.0` konteyneri, tek düğümlü replica set, her test kendi veritabanı), `[Collection("mongo")]`; sürücü varsayım, migration, fence ve Mongo'ya özgü flow testleri; ortak sözleşmelerden kira, `StoreSetContract`, lane, üyelik, küme ayarları ve katalog; katalog indeks planı testleri. Ayrıntı [17](17-mongodb.md). |
| `InMemoryContracts.cs`, `InMemoryIsolationTests.cs` | 54 / 35 | `InMemoryCellLeaseStore` kira sözleşmesinden; `bench/Seyir.MemoryStore` adapter'ları (store kümesi, lane, catalog, üyelik, küme ayarları) kendi sözleşmelerinden geçer. Ayrıca veri kopyalama ve eşzamanlı ilk yazı testleri. |
| `MigrationRunnerTests.cs` | 178 | Veritabanından bağımsız migration korumaları. |

### 2.6 `tests/Seyir.Sdk.Tests` (resmî .NET SDK ↔ gerçek sunucu)

| Dosya | Satır | Kapsam |
| --- | ---: | --- |
| `DotnetSdkTests.cs` | 1 195 | Start/activity/signal/timer/retry/hata/continue-as-new/patch… ve **`TestServer`** sınıfı ([L698](../../tests/Seyir.Sdk.Tests/DotnetSdkTests.cs#L698)). |
| `WorkflowPauseApiTests.cs` | 497 | `PauseWorkflowExecution`/`UnpauseWorkflowExecution` (cause 39, `TemporalPauseInfo` sorgusu, türe göre toplu unpause daraltması) ve Temporal workflow rule RPC'leri SDK worker'ı ve ham gRPC ile (eager açık ve kapalıyken kuralın activity'yi duraklatması dahil). |
| `EagerActivityTests.cs` | 82 | Eager activity SDK ile: varsayılan açık (`ActivityTaskStarted.RequestId` = `eager-from-RespondWorkflowTaskCompleted`), `--Seyir:EagerActivityExecution=false` ya da worker'da `DisableEagerActivityExecution` ile normal kuyruk. `TaskQueueTests`'teki istatistik testi eager'ı kapatır: eager activity task queue'ya girmez. |
| `MultiNodeTests.cs` | 1 042 | Soyut iki düğüm senaryoları; `SqliteMultiNodeTests`, `PostgresMultiNodeTests` (+ `SdkPostgresFixture`) ve `MongoMultiNodeTests` (+ `SdkMongoFixture`). |
| `UiApiTests.cs`, `UiResetTests.cs`, `UiViewTests.cs`, `UiHistoryTests.cs`, `UiScreensTests.cs` | 371 / 73 / 101 / 169 / 80 | Arayüzün servis katmanı ([Host/UI](12-host-gozlem-ui.md)): gRPC çağrıları gerçek sunucuya karşı, filtreden sorgu, zaman metinleri, geçmişin gruplanması ve canlı izleme (long poll), schedule/task queue ekranları. |
| `UiInteractTests.cs` | 135 | Sorgu sekmesi gerçek sunucu ve .NET worker'ına karşı: tanımlar (metadata), query (argümanlı), yığın izi açık/kapalı ve açıklaması, Update (aynı kimlik tekrar uygulanmaz, validator reddi), salt okunurda Update reddi, JSON argümanlar. |
| `UiRelationsTests.cs` | 122 | İlişki ağacı: kök → child → torun gerçek sunucuya karşı (görünürlük sorgusu, ağaç, durum sayıları, torunun `RootExecution`'ı), sıralama, yinelenen ve ebeveyni olmayan satırlar, sorgu tırnaklama (saf). |
| `UiStartTests.cs` | 142 | Workflow başlatma gerçek sunucuya karşı (çok argümanlı girdi, aynı istek kimliği, çakışmada hata ve `UseExisting`, kapanmıştan sonra `RejectDuplicate`, "benzerini başlat" dolgusu, öneriler, salt okunurda red); süre biçimi, payload → JSON, CLI satırı (saf). |
| `UiStartWithTests.cs` | 221 | Arayüzden signal-with-start ve update-with-start gerçek bir worker'la (aynı istek kimliği, çalışan run'a iletme, validator reddi, başlatma ve update hatasının ayrılması), reset'te signal ve update'lerin seçilerek taşınması (tek ve toplu), CLI satırı, salt okunurda red. |
| `UiResetNexusTests.cs` | 171 | Arayüzün reset'inde Nexus sonuçlarının taşınması ve taşınmaması gerçek Nexus işlemleriyle ([19 §6.2](19-nexus.md)). |
| `UiActivityOpsTests.cs` | 215 | Arayüzden activity işlemleri: workflow'un bekleyen activity'si (duraklat, sıfırla, ayar değiştir ve geri al, elle tamamla; çalışan denemeyi başarısız say), standalone yaşam döngüsü (başlat, duraklat, iptal, sonlandır, sil), yalnızca değişen ayarların gitmesi, form denetimleri, salt okunurda red. |
| `UiNamespaceOpsTests.cs` | 83 | Arayüzden namespace oluşturma, düzenleme (yalnızca değişen alanın gitmesi) ve silme; her tipte search attribute ekleme ve kaldırma; saklama süresi denetimi; salt okunurda red. |
| `UiScheduleOpsTests.cs` | 103 | Schedule işlemleri gerçek sunucuya karşı (duraklat notu ve varsayılan not, şimdi çalıştır, aralıktaki anlar, `AllowAll` backfill, silme ve sonraki işlemde "bulunamadı"), salt okunurda red, CLI menüsü, form saatinin saat dilimi (saf). |
| `UiScheduleEditTests.cs` | 141 | Schedule formu gerçek sunucuya karşı: önizleme kaydedilince Describe'ın gelecek anlarıyla aynı (jitter dahil), oluşturma (aynı istek kimliği, `AlreadyExists`), okunan schedule'dan form, düzenleme ve eski token'la `FailedPrecondition`, geçersiz takvim ve bilinmeyen namespace; cron → takvim → cron gidiş-dönüşü sunucunun normalleştirmesiyle (adımlı aralık, liste, yıl, saniye, ad, kısaltma, açıklama, 7 = pazar); formda olmayan alanların korunması, CLI satırı (saf). |
| `UiRulesTests.cs` | 117 | Workflow kuralı arayüzü gerçek sunucuya karşı (askıya al ve engelle, düğümlere yayılma, uyan sayı, reddedilen başlatma, toplu sonlandırma, uzatma, kaldırma), salt okunurda red, `RuleText` tahmin ve metinleri (saf). |
| `UiPaletteTests.cs` | 75 | Komut paletinin araması ve son açılanlar, CLI komutları ve kabuk tırnaklaması (saf). |
| `UiTimelineTests.cs` | 116 | Zaman çizelgesinin yerleşimi (çubuk, nokta, açık iş, en az genişlik, ölçek) ve run karşılaştırmasının ilk ayrışması (saf). |
| `TaskQueueDiagnosticsTests.cs`, `WorkflowDiagnosticsTests.cs` | 108 / 163 | Task queue ve workflow teşhis kuralları, yönetim servisinin `DiagnoseTaskQueue` ve `DiagnoseWorkflow`'u ([API](11-api.md)). |
| `ClusterDiagnosticsTests.cs` | 276 | Yük örnekleyicisi, küme darboğaz kuralları, teşhis RPC'lerinin sınırı ve paylaşılan cevap önbelleği (`DiagnosticsLimits`, `ResultCache`), yönetim servisinin `AnalyzeCluster`'ı ([API](11-api.md)). |
| `StartMetadataTests.cs`, `HistoryPagingTests.cs`, `UpdateWithStartTests.cs`, `VisibilityTests.cs` (+ `Operator` yardımcısı) | 245 / 241 / 193 / 181 | Python paketinin yakaladığı tel ayrıntıları, history sayfaları, update-with-start, görünürlük. |
| `MetricsTests.cs`, `TracingTests.cs` (+ `SpanRecorder`) | 217 / 120 | Metrik ve span adları/etiketleri. |
| `NamespaceIsolationTests.cs` | 234 | İki namespace aynı task queue ve workflow id ile: poll/describe/list yalıtımı, başka namespace'in görev jetonu (`EnforceTokenNamespace` açık ve kapalı, `seyir_token_namespace_mismatch`), update-with-start'ta işlem namespace'i. |
| `NamespaceTests.cs`, `DeleteWorkflowTests.cs`, `ScheduleTests.cs`, `BatchTests.cs`, `BatchOperationsTests.cs`, `ActivityOperationsTests.cs`, `StandaloneActivityTests.cs`, `TaskQueueTests.cs`, `PriorityTests.cs` (backlog'un priority_key sırasıyla verilmesi, `stats_by_priority_key`, fairness açıkken küçük anahtarın araya girmesi, activity'nin run'la birleşmiş önceliği), `WorkerHeartbeatTests.cs`, `ResetChildTests.cs`, `ResetUpdateTests.cs` | 50–143 | İlgili RPC'lerin tel davranışı. |
| `ClusterFormatTests.cs`, `ClusterInfoTests.cs`, `AdminServiceTests.cs`, `PostgresConnectionDefaultsTests.cs` | 174 / 71 / 54 / 28 | Kademeli yükseltme, GetClusterInfo, yönetim servisi, Postgres bağlantı varsayılanları. |
| `WorkflowRuleApiTests.cs` | 298 | Workflow kuralı RPC'leri ve hataları, namespace denetimi, yinelenen oluşturma, bozuk kural; SDK'yla engellenen başlatma; SDK worker'ıyla durdurma: signal bekler, update/query `FailedPrecondition`, kural kalkınca biter ([18](18-workflow-kurallari.md)). |
| `NexusEndpointApiTests.cs` | 188 | `OperatorService` Nexus endpoint RPC'leri: yaşam döngüsü, doğrulama mesajları, sayfalama, hedef namespace'in silinememesi; arayüzün oluşturma, düzenleme ve silme çağrıları. |
| `NexusOperationTests.cs` | 73 | Workflow'dan Nexus işlemi: sonuç, yeniden deneme, hata, süre aşımı. |
| `NexusAsyncOperationTests.cs` | 282 | Arkasında workflow olan Nexus işlemi, iki namespace: sonuç, zincir, hata, paylaşılan ve reset edilen workflow, dört iptal türü, describe ve metrikler. |
| `NexusTaskTests.cs` | 167 | Düğümün iç yoluyla verilen Nexus isteği gerçek SDK worker'ından döner; jeton, doğrulama, eski hata biçimi, `DescribeTaskQueue`. |

### 2.7 `bench/` ve `eng/`

| Yol | Satır | Sorumluluk |
| --- | ---: | --- |
| `bench/Seyir.Benchmarks/Program.cs` | 6 | `BenchmarkSwitcher`; herhangi bir benchmark başarısızsa çıkış kodu 1 (CI sessizce geçmesin). |
| `bench/Seyir.Benchmarks/BenchData.cs`, `NoopStores.cs` | 140 / 58 | Ortak veri (sabit saat `T0`, realm, komutlar, 7 yazılık `EngineLifecycleAsync`, `WriteEncoder`); hiçbir şey saklamayan store'lar. |
| `bench/Seyir.Benchmarks/CellRouterBenchmarks.cs`, `CellContextBenchmarks.cs`, `Core/*.cs` | 21–113 | `Core` kategorisi (aşağıda 3.7). |
| `bench/Seyir.Benchmarks/Store/BenchStore.cs`, `FlowEngineStoreBenchmarks.cs` | 99 / 140 | `Store` kategorisi: SQLite geçici dosya (WAL) ya da PostgreSQL (Testcontainers). |
| `bench/Seyir.LoadGen/*.cs` | 92–334 | `Program`, `LoadOptions`, `LoadRunner`, `Scenarios`, `Workflows`, `NexusLoad`, `LatencyRecorder`, `Verifier` (geçmiş doğrulaması). |
| `bench/Seyir.MemoryStore/*.cs` | 33–560 | Yalnızca test: bellek içi `InMemoryStoreSet` (kira, flow, journal, cell kuyruğu; her cell'in verisi kendi kilidi olan ayrı bir parçada, farklı cell'ler birbirini beklemez), `InMemoryLaneStore` (lane başına kilit; realm silme tek seferde bir tane çalışır ve o realm'in lane kilitlerini birlikte alır), `InMemoryCatalogStore` (görünürlük satırları kilitsiz sözlükte satır başına atomik; alias, scrub ve namespace tek kilitte), `InMemoryMembershipStore`, `InMemoryClusterSettingsStore`. Veriler süreç bitince kaybolur. |
| `bench/Seyir.MemoryServer/Program.cs` | 27 | Bellek içi depolu tek düğümlü sunucu: depoyu `SeyirHost.BuildAsync`'e `StoreRegistration` ile verir, şema sürümü PostgreSQL şemasının son sürümü. |
| `eng/allocation-budget.json`, `eng/check-allocation-budget.sh` | 22 / 41 | Core benchmark'larının bayt/işlem bütçeleri ve denetimi. |
| `eng/compare-benchmarks.sh` | 65 | İki sonuç klasörünü karşılaştırma. |
| `eng/features/{run.sh,Dockerfile,py.txt,cs.txt,go.txt}` | 22/12/20/8/10 | `temporalio/features` koşucusu. |
| `eng/python-sdk/{run.sh,tests.txt,deselect.txt,serial.txt}` | 66/25/62/8 | Python SDK test paketi koşucusu. |
| `eng/load/{compose.yaml,Dockerfile,run.sh,omes.sh,pgstat.sh,pgwait.sh,temporal-dynamicconfig*.yaml}` | 267/20/52/36/16/30/3+3 | Yük testi ortamı. `pgwait.sh`: koşu sırasında PostgreSQL'in etkin oturumlarının bekleme olayı dağılımı. |
| `eng/load/{chaos2.sh,compose.chaos.yaml}` | — | İki düğümlü çökme testi (§4.5). |
| `eng/load/{chaos3.sh,compose.chaos3.yaml,toxiproxy/proxies.json}` | — | Üç düğümlü ağ kaos testi (§4.6). |
| `eng/load/{chaos4.sh,compose.chaos4.mongodb.yaml}` | — | MongoDB birincil geçişi testi, üç üyeli replica set (§4.6). |
| `eng/load/{chaos5.sh,compose.rolling.yaml,envoy/rolling*.yaml,analyze-rolling.py}` | — | Yük altında kesintisiz deploy ölçümü: üç düğüm Envoy arkasında, sırayla yeniden başlatma / öldürme / yerine koyma (§4.6a). |
| `eng/load/{namespaces.sh,compose.namespaces.yaml}` | — | Karışık namespace yük testi: üç düğüm Envoy arkasında, beş senaryo aynı task queue ve workflow ID'leriyle birden çok namespace'te; yalıtım kapıları (§4.6b). |
| `eng/load/chaos-lib.sh` | — | Çökme ve kaos testlerinin ortak parçaları: ortamı kaldırma, yük, kapılar (§4.5). |
| `eng/sync-temporal-api.sh` | 17 | Temporal API proto'larını sabit etikette `protos/temporal` altına kopyalar. |

## 3. Temel tipler ve sorumlulukları

### 3.1 Test projelerinin kuruluşu

Bütün test projeleri **xunit v3** (`xunit.v3` + `xunit.runner.visualstudio` + `Microsoft.NET.Test.Sdk`) kullanır ve `Directory.Build.targets` sayesinde **çalıştırılabilir uygulamadır** (`OutputType=Exe`); `global.json` test koşucusunu Microsoft.Testing.Platform'a (MTP) çevirir. Test sınıflarında `[Trait]` ya da `Skip` kullanılmıyor (kodda görülmedi); PostgreSQL testleri Docker yoksa **atlanmaz, başarısız olur** ([PostgresContracts.cs:9–11](../../tests/Seyir.Persistence.Conformance/PostgresContracts.cs#L9)) — CI'da her PR'da koşsun diye bilinçli.

Bağımlılıklar:

```mermaid
flowchart LR
    T[Seyir.Testing] --> Core[Seyir.Core]
    CT[Seyir.Core.Tests] --> Core
    CT --> T
    ET[Seyir.Engine.Tests] --> Core
    ET --> Cl[Seyir.Cluster]
    ET --> F[Seyir.Features]
    ET --> SQ[Seyir.Persistence.Sqlite]
    ET --> T
    PC[Seyir.Persistence.Conformance] --> SQ
    PC --> PG[Seyir.Persistence.Postgres]
    PC --> MG[Seyir.Persistence.Mongo]
    PC --> MS[Seyir.MemoryStore]
    PC --> T
    PC -. Testcontainers .-> D[(Docker)]
    ST[Seyir.Sdk.Tests] --> S[Seyir.Server]
    ST --> UI[Seyir.Ui]
    ST --> P["Seyir.Protocol (alias: global, protocol)"]
    ST -. Temporalio SDK .-> S
    ST -. Testcontainers .-> D
    AT[Seyir.Architecture.Tests] --> S
```

`Core.Tests`, `Engine.Tests` ve `Conformance` ayrıca `Microsoft.Extensions.TimeProvider.Testing` (FakeTimeProvider) kullanır.

### 3.2 `Seyir.Architecture.Tests` — denetlenen kurallar

[LayerRulesTests.cs](../../tests/Seyir.Architecture.Tests/LayerRulesTests.cs) assembly referans metadata'sına bakar (`Assembly.GetReferencedAssemblies()`; derleyici kullanılmayan referansı metadata'ya yazmaz, bu yüzden denetim "kullanılan" referanslar üzerindedir). Altyapı önekleri: `Npgsql`, `Microsoft.Data.Sqlite`, `Microsoft.AspNetCore`, `Grpc`, `Microsoft.Extensions.Hosting`, `Microsoft.Extensions.Logging`, `OpenTelemetry`.

| Test | Kural |
| --- | --- |
| `Core_has_no_infrastructure_dependencies` | `Seyir.Core` hiçbir altyapı önekine bağlı değil ve Seyir assembly'lerinden **en fazla** `Seyir.Protocol`'e bağlı. |
| `Persistence_abstractions_do_not_know_a_database` | `Seyir.Persistence` (migration çatısı) altyapı bilmez. |
| `Cluster_does_not_know_a_database_or_host` | `Seyir.Cluster` altyapı bilmez. |
| `Features_reach_storage_only_through_core_ports` | `Seyir.Features` → `Npgsql`, `Microsoft.Data.Sqlite`, `MongoDB`, `Seyir.Persistence*`, `OpenTelemetry`, `Seyir.Observability`, `Seyir.Server` yasak (adapter seçimi composition root'un işi). |
| `Node_types_do_not_depend_on_the_transport` | `Seyir.Features.Node` isim alanındaki tiplerin alan tipleri, metot parametre ve dönüş tipleri `Grpc*` isim alanından olamaz (taşıma hataları uç noktada çevrilir: `NodeUnavailableException` → `Unavailable`). |
| `Observability_does_not_know_storage_or_transport` | `Seyir.Observability` → veritabanı, `Seyir.Persistence*`, `Grpc`, `Seyir.Features` yasak. |
| `Persistence_adapters_do_not_know_features_or_transport` | SQLite, Postgres ve Mongo adapter'ları → `Grpc`, `Microsoft.AspNetCore`, `Seyir.Features`, `Seyir.Server` yasak. |
| `Server_does_not_ship_test_stores` | `Seyir.Server` → `Seyir.MemoryStore`, `Seyir.MemoryServer`, `Seyir.Testing` yok: test depoları üretim ikilisine girmez, `StoreRegistration` ile dışarıdan verilir. |

[RecordFormatTests.cs](../../tests/Seyir.Architecture.Tests/RecordFormatTests.cs): alarm, dispatch ve `Delivery` oneof dallarının ve `LinkKind` değerlerinin hepsi `RecordFormats` tablosunda (eksik ya da fazla yok) ve düzeyler negatif değil; flow türleri de (`RecordFormats.FlowKinds`) düzey taşır ve kapılı her düzey iki depoda da bir contract adımıdır. Yeni kayıt türü eklenince gereken küme biçim düzeyinin bilinçli seçilmesini zorlar ([04](04-cell-kuyruklar.md) §9).

[ApiMetadataTests.cs](../../tests/Seyir.Architecture.Tests/ApiMetadataTests.cs): WorkflowService, OperatorService, AdminService ve NodeService descriptor'larındaki her RPC `ApiMetadata` tablosunda (tablo fazlası da yok); bilinmeyen metot reddedilir; yalnız sağlık `Check` ve `GetSystemInfo` her zaman serbest; namespace kapsamlı her isteğin `namespace` dize alanı var ya da çözümleyicisi bildirilmiş; küme kapsamlıların `namespace` alanı yok; `task_token` alanı olan istekler tam olarak `TaskTokenMethods`. Yeni RPC'nin yetkilendirme bilgisinin bilinçli seçilmesini zorlar ([11](11-api.md)).

[SourceRulesTests.cs](../../tests/Seyir.Architecture.Tests/SourceRulesTests.cs): `src` altındaki kaynak dosyalarda `Guid.NewGuid(` geçmez; sistem kimlikleri zamana göre sıralı UUIDv7'dir (`Guid.CreateVersion7()`, [05](05-flow-cekirdek.md)). Testler ve bench bu kurala tabi değildir.

Kapsam dışında kalanlar: `Seyir.Ui`, `Seyir.Server`, `Seyir.Protocol` için kural yok; `Node_types` kuralı yalnızca imzalara bakar, metot gövdesindeki kullanım yakalanmaz.

### 3.3 `Seyir.Core.Tests` — saf testlerin deseni

`FlowMachine` saf bir durum makinesidir; zaman her işleme parametre olarak verilir (`T0 = 2026-11-28 09:00 UTC`). Tipik test ([FlowMachineTests.cs:17–80](../../tests/Seyir.Core.Tests/FlowMachineTests.cs#L17)): `FlowMachine.Start(request, runId, treeId, T0)` → `TakeChanges()` (başlangıç değişikliklerini at) → `RecordTurnStarted(...)` → `CompleteTurn(started, new TurnCompletion(commands, "worker"), now)` → `TakeChanges()` ile üretilen olay tiplerini, kuyruk görevlerini (dispatch/alarm/relay/catalog) ve durumu doğrula. Komut kurucuları (`ScheduleActivity`, `StartTimer`, `Complete` …) her dosyada küçük statik yardımcılardır.

`CellContextTests` ise async ama deterministiktir: `InMemoryCellLeaseStore` ve `FaultInjectingCellLeaseStore` ile kira devri, belirsiz commit ve okuma sınırları (bekleyen yazının küçük ID'si dispatch okuma sınırını tutar) sınanır; küçük task ID blokları (`TaskIdBlockBits = 2`) blok tükenmesini birkaç yazıda tetikler.

### 3.4 `Seyir.Engine.Tests` — kurulum ve zaman/saat sahteleme

**Kurulum** (her sınıf `IAsyncLifetime`; örnek [FlowEngineTests.cs:23–59](../../tests/Seyir.Engine.Tests/FlowEngineTests.cs#L23)):
1. `new SqliteDatabase($"Data Source=engine-{Guid.NewGuid():N};Mode=Memory;Cache=Shared")` — her test örneği kendi adlandırılmış bellek içi veritabanı (paylaşımlı önbellek, aynı süreçteki bağlantılar aynı veritabanını görür).
2. `MigrationRunner(SqliteSchema.Steps, TimeProvider.System).MigrateAsync(session, LatestVersion, contractGateOpen: true, Ct)` — şema.
3. Somut SQLite store'ları (`SqliteFlowStore`, `SqliteJournalStore`, `SqliteCellQueueStore`, `SqliteLaneStore` …) — ölçüm sarmalayıcısı yok.
4. `CellContext.AcquireAsync(cell, leases, () => FlowCodec.Encode(new CellState()), null, Ct)` — tek cell'in kirası.
5. `new FlowEngine(cell, flows, journal, new FlowEngineOptions { Time = _time })`.

**Zaman sahteleme.** Çekirdek ve Features'ta saat okuyan her bileşen bir `TimeProvider` alır; testler `FakeTimeProvider`'ı (sabit başlangıç, ör. `2026-11-28 09:00 UTC`) şu noktalardan verir:

| Enjeksiyon noktası | Ne sahtelenir | Örnek |
| --- | --- | --- |
| `FlowEngineOptions.Time` | Motorun "şimdi"si: olay zamanları, alarm `FireAtTicks`, bellekteki zamanlayıcılar (spekülatif turn başlama süresi) | `FlowEngineTests`, `FlowUpdateTests.cs:333` (`_time.Advance(FlowMachine.SpeculativeScheduleToStart)`) |
| `QueueProcessorOptions.Time` | Gerçek kuyruk işleyicisinin bekleme ve erteleme süreleri | [FlowEngineTests.cs:894](../../tests/Seyir.Engine.Tests/FlowEngineTests.cs#L989): `AlarmProcessor` gerçek döngüde koşar, test 20 ms'de bir `_time.Advance(500 ms)` yapar |
| `LaneOptions.Time` | Lane'lerin long poll süresi, sticky poller penceresi ve boşta kalma süresi | [LaneTests.cs:527–559](../../tests/Seyir.Engine.Tests/LaneTests.cs#L527): `time.Advance(TimeSpan.FromSeconds(55))` 55 sn'lik poll'u boş döndürür |
| `MembershipOptions.Time` (düğüm saati) ve `new SqliteMembershipStore(db, dbTime)` (**veritabanı saati**) | Canlılığın store saatiyle hesaplanması | [MembershipAgentTests.cs:18–45](../../tests/Seyir.Engine.Tests/MembershipAgentTests.cs#L18): iki düğümün saati bir saat farklıyken halka bölünmez; `_dbTime.Advance(11 sn)` TTL'i doldurur |
| `NamespaceRegistry`, `SearchAttributeRegistry`, `WorkerRegistry` kurucuları | Önbellek tazeleme, silme bekleme süresi, heartbeat süresi | `NamespacePurgerTests` (`_time.Advance(registry.DeleteGrace)`), Core testleri |

İki desen var:
- **Doğrudan çağırma:** zamanı ilerlet, kuyruktan kaydı oku, işleyiciyi elle çağır. Ör. saklama süresi testi ([FlowEngineTests.cs:327–355](../../tests/Seyir.Engine.Tests/FlowEngineTests.cs#L406)): alarmın `FireAtTicks`'i `now + 1 sa` mı, `_time.Advance(1 sa)`, sonra `new FlowAlarmHandler(engine).HandleAsync(alarm.Record, Ct)`. Deterministik; arka plan döngüsü yok.
- **Gerçek döngü + sahte saat:** işleyici döngüsü `Task.Run` ile koşar, test hem gerçek zamanda kısa beklemeler yapar hem sahte saati ilerletir; sonuç bir üst sınırla (`DateTime.UtcNow.AddSeconds(10)`) beklenir.

Sahte saat **kullanılmayan** yerler: migration (`TimeProvider.System`), `ClusterNodeTests` (iki gerçek `SeyirNode`, `HeartbeatInterval = 100 ms`, `MembershipTtl = 6 sn`, gerçek zamanlı `WaitUntilAsync` yoklaması ve teşhis için `INodeEvents` kaydedici `Diag`), `MembershipStoreContract` (PostgreSQL `clock_timestamp` kullandığı için gerçek saat).

### 3.5 `Seyir.Persistence.Conformance` — sözleşme deseni

Soyut sınıf testleri tanımlar, alt sınıf yalnızca store'u kurar:

```mermaid
classDiagram
    class CellLeaseStoreContract {
        <<abstract>>
        #CreateStoreAsync() Task~ICellLeaseStore~
        +New_cell_starts_at_epoch_zero()
        +Concurrent_updates_with_same_expected_epoch_have_exactly_one_winner()
    }
    class StoreSetContract {
        <<abstract>>
        #CreateStoresAsync() Task~StoreSet~
        +InitializeAsync()
    }
    class LaneStoreContract {
        <<abstract>>
    }
    class MembershipStoreContract {
        <<abstract>>
    }
    class ClusterSettingsStoreContract {
        <<abstract>>
    }
    class CatalogStoreContract {
        <<abstract>>
    }
    CellLeaseStoreContract <|-- InMemoryCellLeaseStoreTests
    CellLeaseStoreContract <|-- SqliteCellLeaseStoreTests
    CellLeaseStoreContract <|-- SqliteFileCellLeaseStoreTests
    CellLeaseStoreContract <|-- PostgresCellLeaseStoreTests
    StoreSetContract <|-- SqliteStoreSetTests
    StoreSetContract <|-- PostgresStoreSetTests
    LaneStoreContract <|-- SqliteLaneStoreTests
    LaneStoreContract <|-- PostgresLaneStoreTests
    MembershipStoreContract <|-- SqliteMembershipStoreTests
    MembershipStoreContract <|-- PostgresMembershipStoreTests
    ClusterSettingsStoreContract <|-- SqliteClusterSettingsStoreTests
    ClusterSettingsStoreContract <|-- PostgresClusterSettingsStoreTests
    CatalogStoreContract <|-- SqliteCatalogStoreTests
    CatalogStoreContract <|-- PostgresCatalogStoreTests
    PostgresCellLeaseStoreTests ..> PostgresFixture : collection fixture
```

`PostgresFixture.CreateMigratedDatabaseAsync()` her test için yeni bir veritabanı yaratıp migration'ı uygular ([PostgresContracts.cs:22](../../tests/Seyir.Persistence.Conformance/PostgresContracts.cs#L22)); konteyner tüm koleksiyon için bir kez açılır. Aynı xunit koleksiyonundaki sınıflar sırayla koşar.

### 3.6 `Seyir.Sdk.Tests` — gerçek Temporal .NET SDK ile gerçek sunucu

**`TestServer`** ([DotnetSdkTests.cs:698–793](../../tests/Seyir.Sdk.Tests/DotnetSdkTests.cs#L698)):
- `StartAsync()` = geçici SQLite dosyası (`%TEMP%/seyir-sdk-<guid>.db`) + `FreePort()` ile boş port. Asıl kurulum `SeyirHost.BuildAsync(["--Seyir:Port=…", "--Seyir:InternalPort=<boş port>", "--Seyir:Bind=loopback", "--Seyir:Sqlite:ConnectionString=Data Source=…", ..extra], schemaSteps)` ve `app.StartAsync(Ct)` — yani **üretimdeki composition root'un aynısı**, aynı süreçte.
- Aşırı yüklemeler ek komut satırı argümanı (`extra`) ve sahte şema adımları (`schemaSteps`) alır: ör. `NamespaceTests` `--Seyir:Testing:NamespaceDeleteGrace=1 --Seyir:Namespaces:PurgeInterval=0.2`; `MetricsTests` `--Seyir:Otlp:Endpoint=http://localhost:1`; `ClusterFormatTests` contract adımı ekler.
- `ConnectAsync()` → `TemporalClient.ConnectAsync(new TemporalClientConnectOptions($"localhost:{Port}"))` (namespace `default`; sunucu açılışta kaydeder).
- `OpenChannel()` → ham `GrpcChannel`; düğüm cell'lerini henüz almamışken dönen `Unavailable`'ı 5 kez yeniden dener (SDK istemcisi de böyle yapar).
- `Services` → testler `SeyirNode`, `SeyirMetrics` gibi singleton'lara erişir.
- `DisposeAsync` tekrarlanabilir; `SchemaIncompatibleException`'ı yutar (kendini kapatmış düğüm), SQLite havuzlarını temizler ve `-wal`/`-shm` dahil dosyaları siler.

Tipik test:

```mermaid
sequenceDiagram
    autonumber
    participant T as xunit testi
    participant TS as TestServer
    participant H as SeyirHost.BuildAsync
    participant C as TemporalClient (Temporalio)
    participant W as TemporalWorker
    T->>TS: await using server = TestServer.StartAsync()
    TS->>H: BuildAsync(--Seyir:Port=boş, --Seyir:Bind=loopback, SQLite geçici dosya)
    H-->>TS: WebApplication, StartAsync
    T->>C: server.ConnectAsync() → localhost:port (h2c)
    T->>W: new TemporalWorker(client, options(TaskQueue).AddWorkflow(...))
    T->>W: worker.ExecuteAsync(Within(gövde))
    W->>TS: PollWorkflowTaskQueue / PollActivityTaskQueue (long poll)
    T->>C: StartWorkflowAsync(RunAsync, WorkflowOptions(id-guid, TaskQueue))
    C->>TS: StartWorkflowExecution
    TS-->>W: workflow task
    W->>TS: RespondWorkflowTaskCompleted (commands)
    T->>C: handle.SignalAsync / GetResultAsync().WaitAsync(60 sn, Ct)
    C-->>T: sonuç
    T->>TS: DisposeAsync (StopAsync, dosyaları sil)
```

Diğer önemli yardımcılar:
- **Tip çakışması ve `extern alias protocol`:** `Temporalio` paketi ve `Seyir.Protocol` aynı `Temporalio.Api.*` tiplerini içerir (CS0433). Csproj `Seyir.Protocol`'ü `Aliases="global,protocol"` ile ekler; ham RPC gereken dosyalar `extern alias protocol;` ve `using protocol::Temporalio.Api…` kullanır (ör. `UiApiTests`, `MultiNodeTests`). Alternatif: `Operator` yardımcısı ([VisibilityTests.cs:156](../../tests/Seyir.Sdk.Tests/VisibilityTests.cs#L156)) isteği JSON'dan kurar ve SDK istemcisinin `Connection.WorkflowService`/`OperatorService`'ine reflection ile gönderir; yanıtı JSON döner. `RegisterNamespaceAsync(client, ns)` bunu kullanır.
- **`MultiNodeTests`** soyut: `StartNodeAsync(nodeId, extra)`'yı alt sınıf verir; `SqliteMultiNodeTests` iki düğümü **aynı SQLite dosyasına**, `PostgresMultiNodeTests` aynı Postgres veritabanına (`SdkPostgresFixture`, migration'ı sunucu yapar), `MongoMultiNodeTests` aynı MongoDB veritabanına (`SdkMongoFixture`, tek düğümlü replica set) bağlar. `NodeArgs` `--Seyir:NodeId` ve `--Seyir:CellCount=8` verir; `SplitAsync` iki düğüm 8 cell'i ayrık bölüşene kadar bekler. Bir senaryoya eklenen `[Fact]` üç veritabanında da koşar.
- **Süreç geneli dinleyiciler:** `MetricsTests.Recorder` (`MeterListener`, yalnızca kendi sunucusunun `SeyirMetrics.Meter`'ı) ve `SpanRecorder` (`ActivityListener`, testler kendi workflow kimliğiyle süzer). Testler paralel koştuğu için süzme zorunludur.
- Benzersizlik: workflow ID'leri `$"{prefix}-{Guid.NewGuid():N}"`, namespace'ler `metrics-<guid>` gibi.

### 3.7 `bench/Seyir.Benchmarks`

Bütün sınıflar `[MemoryDiagnoser]` ve `[InProcess]` (kod yorumu: BenchmarkDotNet'in ürettiği ara proje kökteki derleme kurallarını — `TreatWarningsAsErrors` vb. — devralıp kırılmasın).

| Kategori | Sınıf | Ne ölçer |
| --- | --- | --- |
| Core | `CellRouterBenchmarks.Route` (2 `FlowId` param) | flow → cell yönlendirmesi (bütçe 0 B) |
| Core | `CellContextBenchmarks.BeginAndCompleteWrite` | task ID ayırma + bekleyen yazı kaydı + tamamlama |
| Core | `FlowStateBenchmarks.Load(PendingSteps=1/100)` | önbellekte olmayan flow'un kayıttan kurulması |
| Core | `FlowLifecycleBenchmarks.Lifecycle` | tek activity'li workflow'un 7 yazısının saf işi (journal bölme, task anahtarı, durum kodlama), store'suz |
| Core | `JournalCodecBenchmarks.Encode/Decode/Split(EventCount=4/100, PayloadBytes=256)` | journal kodlama |
| Core | `VisibilityQueryBenchmarks.Parse(Simple/Complex)` | sorgu dili çevirisi |
| Core | `LaneMatchBenchmarks.SyncMatchAsync/BacklogMatchAsync` | bekleyen poll'a ve backlog'dan eşleşme (bellek içi store) |
| Core | `MetricsBenchmarks.Rpc/Persistence` | dinleyici bağlıyken metrik maliyeti (0 B) |
| Core | `FlowEngineBenchmarks.StartAsync/LifecycleAsync` | motorun kendi maliyeti (`NoopStores`) |
| Store | `FlowEngineStoreWriteBenchmarks.StartWorkflowAsync/LifecycleAsync(Store=Sqlite/Postgres)` | gerçek veritabanıyla yazma yolu; sabit `InvocationCount(1024)`, her iterasyon sonrası dispatch boşaltılır |
| Store | `FlowEngineStoreReadBenchmarks.ReadHistoryAsync/ReadHistoryColdAsync/ReadDispatchPageAsync` | 500 signal'lık geçmiş okuma (sıcak/soğuk), dispatch sayfası |

"Store" ayrımı **isim alanına** göredir: bütçe ve karşılaştırma betikleri `Namespace` `.Store` ile bitiyorsa Store sayar. `CellRouterBenchmarks` ve `CellContextBenchmarks` `Seyir.Benchmarks` isim alanında ama `Core` kategorisinde.

### 3.8 `bench/Seyir.LoadGen`

Resmî Temporal .NET SDK'sıyla **açık döngü** yük: i'inci workflow `t0 + i / rate` anında başlatılır, öncekilerin bitmesi beklenmez; uçtan uca gecikme planlanan andan ölçülür (coordinated omission yok) ([LoadRunner.cs:9–15](../../bench/Seyir.LoadGen/LoadRunner.cs#L9)). `schedule_lag` yük üreticisinin kendi gecikmesidir. Uçuştaki iş `MaxInFlight`'a ulaşırsa başlatma atlanır ve sayılır; ısınmada planlanan işler rapora girmez.

Ayarlar `--Anahtar=değer` ya da `LOADGEN_Anahtar` ortam değişkeni ([LoadOptions.cs](../../bench/Seyir.LoadGen/LoadOptions.cs)):

| Ayar | Varsayılan | Not |
| --- | --- | --- |
| `Scenario` | `activity` | `activity`, `timer`, `signal`, `child`, `history`, `heartbeat`, `update`, `standalone` (workflow'suz activity: ham `StartActivityExecution` + `PollActivityExecution`; `verify` modu desteklemez), `nexus` (workflow'dan hemen dönen tek Nexus işlemi), `nexusasync` (işlemin arkasında workflow çalışır). Nexus senaryolarında LoadGen kendi task queue'suna giden endpoint'i namespace başına kaydeder ([NexusLoad.cs](../../bench/Seyir.LoadGen/NexusLoad.cs)) |
| `Mode` | `both` | `both` / `worker` / `load` (doyma ölçümünde ayrı süreç önerilir) / `verify` (geçmiş doğrulaması, §4.5) |
| `Address` / `Namespace` / `TaskQueue` | `localhost:7233` / `default` / `loadgen-<senaryo>` | |
| `Namespaces` | — | Karışık namespace (ör. `default,tenant-a,tenant-b`): verilirse `Namespace` yerine geçer. Namespace'ler kayıtlı değilse kaydedilir (saklama `Retention`, varsayılan 1 gün, en az 1 sa); aynı bağlantı üzerinde namespace başına bir istemci ve aynı task queue'da bir worker koşar. i'inci başlatma `i mod n`'inci namespace'e, `i / n` sıralı ID'yle gider: aynı workflow ID'leri her namespace'te bulunur. Payload `ns:<ad>\n` ile, workflow girdisi `LoadInput.Namespace` ile işaretlenir ([NamespaceMarker](../../bench/Seyir.LoadGen/Workflows.cs)); worker işi aldığı namespace'le işaret farklıysa yeniden denenmeyen `NamespaceLeak` hatası atar (raporda `Errors.NamespaceLeak`). Rapor `Namespaces` alanında namespace başına `Attempted`/`Completed`/`Failed` verir. |
| `Rate` / `Rates` | 50 / — | `Rates=50,100,200` doyma taraması; bir basamakta bitmeyen iş kalırsa tarama durur |
| `Duration` / `Warmup` / `Drain` | 60 sn / 10 sn / 60 sn | `Warmup < Duration` zorunlu |
| `MaxInFlight`, `PayloadBytes` | 10 000, 256 | |
| `Timer`, `Signals`, `Children`, `Activities`, `ContinueAsNewEvery`, `Heartbeats`, `HeartbeatInterval`, `Updates` | 1 sn, 5, 5, 50, 20, 10, 100 ms, 3 | senaryo parametreleri |
| `WorkflowPollers`, `ActivityPollers`, `MaxConcurrentWorkflowTasks`, `MaxConcurrentActivities` | SDK varsayılanı | worker ayarları |
| `PollerAutoscaling` | `false` | worker poller'larını sunucunun önerileriyle ölçekler (`PollerBehavior.Autoscaling`; en çok `WorkflowPollers`/`ActivityPollers`) |
| `StickyPollRatio` | SDK varsayılanı (0,2) | sticky açıkken workflow poller'larının normal kuyruğa ayrılan oranı (`NonStickyToStickyPollRatio`); her yeni workflow'un ilk task'ı normal kuyruktan alınır |
| `Output`, `OtlpEndpoint`, `RunId`, `Label` | — | JSON rapor dosyası; istemci + SDK metrikleri OTLP'ye |
| `NexusCross` | `false` | Nexus senaryolarında çağrı, çağıranın namespace'i yerine `Namespaces` listesinde ondan sonra gelen namespace'in endpoint'ine gider (sonuncusu ilkine; en az iki namespace ister). Girdi ve payload hedef namespace'le yeniden işaretlenir: arkadaki workflow ve dönen sonuç onunla denetlenir. Kendine giden koşuyla aynı anda çalışacaksa ayrı `TaskQueue` verin. Doğrulama aynı ayarla koşmalıdır |
| `RetryFor` | 0 (kapalı) | Geçici istemci hatalarında (`Unavailable`, `Unknown`, `DeadlineExceeded`, `ResourceExhausted`; bağlı düğüm ölünce SDK'nın kapanan bağlantı için bildirdiği `Cancelled`) saniyede bir yeniden deneme süresi. Açıkken başlatma `RejectDuplicate` politikasıyla gider (tekrar "zaten başladı" alır ve var olana bağlanır, ikinci run doğmaz); signal'lar sabit istek kimliğiyle ham `SignalWorkflowExecution` çağrısıyla gider (tekrarını sunucu tekilleştirir). Çökme testi içindir, ölçümde kapalı. 30 sn'den uzun süren bir çağrı (sonuç beklemesi) koparsa süre o andan yeniden başlar |
| `RetryPercent` / `FailPercent` | 0 / 0 | Hata enjeksiyonu ([FailureInjection](../../bench/Seyir.LoadGen/Workflows.cs)); kararı workflow ID'sinin FNV özeti verir (doğrulayıcı yeniden hesaplar). `RetryPercent`: activity'nin ilk 1–2 denemesi `InjectedFailure` hatası verir, sonra tamamlanır (activity, child, history). `FailPercent`: 3 denemenin hepsi hata verir, workflow başarısız olur (yalnızca activity ve child; history'de run sayısı kapısını bozardı). Enjeksiyonlu workflow'larda activity en çok 3 kez, 1 sn'den iki katına çıkan beklemeyle denenir; diğerleri varsayılan politikada. Kalıcı hatalar raporda `Errors.InjectedFailure` olarak sayılır, çıkış kodunu ve `chaos_gates`'in başarısızlık kapısını etkilemez. |
| `VerifyCount` | 0 | `Mode=verify`: doğrulanacak iterasyon sayısı (raporun `Attempted` değeri) |

Çıkış kodu: tek hızda bitmeyen/atlanan/hatalı iş varsa 1; taramada yalnızca hata 1; worker durursa 2. Rapor: işlem başına (`start`, `signal`, `query`, `update`, uçtan uca `workflow`, `schedule_lag`, `activity_schedule_to_start`) p50/p90/p95/p99/p99.9/max; eksik iş varsa yüzdelikler alt sınırdır (`LatencyIsLowerBound`).

## 4. Akışlar

### 4.1 CI (`.github/workflows/ci.yml`)

```mermaid
flowchart TD
    E{Tetik} -->|push main, pull_request| BT["build-test (20 dk sınır)"]
    E -->|schedule 02:17 UTC, workflow_dispatch| BT
    E -->|schedule, workflow_dispatch| BM["benchmarks (90 dk sınır)"]
    BT --> R1[dotnet restore Seyir.slnx]
    R1 --> B1[dotnet build -c Release]
    B1 --> T1["dotnet test --solution Seyir.slnx -c Release --no-build --report-xunit-trx<br/>(SQLite + PostgreSQL, runner Docker'ı Testcontainers'a verir)"]
    T1 --> A1[test-results artifact]
    BM --> BL["Önceki gece: gh run list/download -n benchmarks → baseline/ (son 10 gece koşusundan ilki)"]
    BL --> RB["dotnet run -c Release --project bench/Seyir.Benchmarks -- --filter '*' --exporters json"]
    RB --> CB["eng/check-allocation-budget.sh: bütçe aşımı ya da bütçesiz Core benchmark'ı kırar"]
    CB --> CMP["eng/compare-benchmarks.sh: Core allocation artışı kırar, süre ve Store uyarı"]
    CMP --> A2[benchmarks artifact]
```

- Karşılaştırma tabanı main'deki son **gece** koşusunun sonucudur, o koşu başarısız olsa bile: bir gerileme bir kez kırmızı yanar, sonraki gece yeni değer taban olur (kalıcı kırmızı olmaz); bütçe ise her gece zorlanır (yorum, [ci.yml:42–44](../../.github/workflows/ci.yml#L42)).
- `benchmarks` işi `build-test`'e bağlı değil; gece tetiğinde ikisi birlikte koşar.

### 4.2 Allocation bütçesi ve karşılaştırma

- [check-allocation-budget.sh](../../eng/check-allocation-budget.sh): `*-report-full(-compressed).json` dosyalarını okur; anahtar önce `Tip.Metot(Parametreler)`, yoksa `Tip.Metot`. `Dry` işler atlanır. Store dışında bütçesi olmayan benchmark → **hata** ("BÜTÇE YOK"); bütçede olup sonuçta olmayan → **hata** ("EKSİK"); bellek ölçümü yoksa (`[MemoryDiagnoser]` eksik) hata; `BytesAllocatedPerOperation > bütçe` → hata. Bütçeler 1 Aralık 2026 ölçümünün ~%10 üstü.
- [compare-benchmarks.sh](../../eng/compare-benchmarks.sh): allocation hem %5'ten hem 64 bayttan fazla artarsa Core'da `::error::` (build kırılır), Store'da `::warning::`; ortalama süre %25'ten fazla artarsa yalnızca uyarı (paylaşımlı CI makinesi gürültülü). Tabloyu `$GITHUB_STEP_SUMMARY`'ye de yazar.

### 4.3 Dış davranış paketleri

```mermaid
sequenceDiagram
    autonumber
    participant Dev as Geliştirici
    participant S as Seyir (host, 7233, --Seyir:Bind=any)
    participant F as eng/features/run.sh
    participant C as seyir-features konteyneri (Go + uv + .NET 8)
    Dev->>S: dotnet run --project src/Seyir.Server -- --Seyir:Bind=any --Seyir:Sqlite:ConnectionString=...
    Dev->>F: eng/features/run.sh py [feature...]
    F->>F: docker build eng/features (Dockerfile)
    F->>C: docker run -v $FEATURES_DIR:/features --add-host host.docker.internal:host-gateway
    C->>S: go run . run --lang py --server host.docker.internal:7233 --namespace default (feature listesi)
    S-->>C: workflow'lar koşar, geçmişler referansla karşılaştırılır
```

- `eng/features/run.sh <py|cs|go> [feature...]`: feature verilmezse `<dil>.txt` listesi (yorum satırları dışarıda). Ortam: `FEATURES_DIR` (varsayılan `~/repos/temporal-features`), `SEYIR_ADDR` (varsayılan `host.docker.internal:7233`). Listeler `temporalio/features` `c11cd88`'e göre; dışarıda kalanlar ve nedenleri dosyalarda (`system_nexus`, dynamic config isteyen varyantlar). Go listesi schedule ve Nexus senaryoları (Nexus'un Python ve .NET karşılığı yok). README "geçmiş karşılaştırması açık" der; betikte ayrı bir bayrak **görülmedi** (features koşucusunun varsayılanı olduğu varsayılıyor, doğrulanmadı).
- `eng/python-sdk/run.sh [pytest argümanları]`: `PYSDK_VERSION` (1.37.0) etiketini `PYSDK_DIR`'e (varsayılan `~/repos/temporal-sdk-python-run`) klonlar, `tests/`'i kopyalar, `uv` ile PyPI tekerleğini ve test bağımlılıklarını kurar (SDK kaynaktan derlenmez: Rust köprüsü), kaynak `pyproject.toml`'un pytest bloğunu `-m 'not requires_local_server'` ile yazar ve `pytest -E $SEYIR_ADDR` koşar. Argümansız: `tests.txt` dosyaları, `deselect.txt` hariç, `PYTEST_WORKERS` (4) paralel; ardından `serial.txt` tek işçide, en son `tests/nexus` (`requires_local_server` süzgeci kapalı: uçtan uca Nexus testlerinin hepsi bu işareti taşır, yoksa hiç koşmazlardı). README: 678 + 292 (Nexus) test geçiyor.

### 4.4 Yük testi ortamı

`eng/load/compose.yaml` servisleri: `postgres` (17-alpine, `pg_stat_statements`, `max_connections=200`, host'ta 55432), `seyir` (Dockerfile'dan, PostgreSQL, 7233, OTLP → Aspire; loglar `OTEL_EXPORTER_OTLP_LOGS_ENDPOINT` ile yalnızca Warning ve üstü, trace örnekleme `SEYIR_TRACE_RATIO` varsayılan %1; eager activity `SEYIR_EAGER_ACTIVITY` varsayılan `true`, A/B ölçümü için), `seyir-sqlite` (profil `sqlite`, 7243, `seyir-sqlite` birimi), `mongo` + `seyir-mongo` (profil `mongodb`, 7273; `mongo:8.0` tek düğümlü replica set, sağlık denetimi `rs.initiate` eder ve birincili bekler, oplog 2 GB, WiredTiger önbelleği `MONGO_CACHE_GB` 1.5, kaynaklar `PG_CPUS`/`PG_MEMORY`, host'ta 57017; şerit `SEYIR_MONGO_STRIPES` 64, havuz `SEYIR_MONGO_POOL` 100), `seyir-memory` (profil `memory`, 7263; `bench/Seyir.MemoryServer`, yalnızca test, PostgreSQL'siz), `temporal-schema` + `temporal` + `temporal-namespace` (profil `temporal`, 7253, `TEMPORAL_VERSION` varsayılan 1.32.2, 16 shard, 100 bağlantı, dinamik ayar boş), `aspire` (Dashboard http://localhost:18888, OTLP host'ta 4317), `omes-worker` (profil `omes`) ve `omes` CLI (profil `omes-cli`). Kaynak sınırları `SEYIR_CPUS`/`SEYIR_MEMORY`/`PG_CPUS`/`PG_MEMORY` (4 / 4g). `eng/load/Dockerfile` sunucuyu `dotnet publish` eder ve `Seyir__Bind=any` verir; yayımlanan proje ve başlatılan derleme `SEYIR_PROJECT`/`SEYIR_APP` build argümanlarıyla seçilir (varsayılan `Seyir.Server`, `seyir-memory` için `Seyir.MemoryServer`).

`eng/load/run.sh [postgres|sqlite|mongodb|memory] [LoadGen ayarları]`: `SEYIR_ADDR` verilmemişse ortamı `up -d --build --wait` ile kaldırır (`FRESH=1` önce verisiyle siler; `mongodb`'de yalnızca `mongo`, `seyir-mongo` ve `aspire` kalkar, `FRESH=1` yalnızca MongoDB servislerini siler ve etikete şerit ve havuz eklenir; `memory`'de yalnızca `seyir-memory` ve `aspire` kalkar, `FRESH=1` bellek sunucusunu yeniden yaratır, PostgreSQL'e dokunmaz), sonra host'ta `dotnet run -c Release --project bench/Seyir.LoadGen -- --Address=… --OtlpEndpoint=http://localhost:4317 --RunId=… --Label="<depo> seyir=<commit> …" --Output=eng/load/results/<run>-<depo>.json`. Etiket için `git rev-parse` çağırır: depo git deposu değilse betik durmaz (atamadaki son komut ikamesi `git diff … || echo "+kirli"` başarılı döndüğü için `set -e` tetiklenmez); git hata mesajı basılır ve etiket `seyir=+kirli` olur. `memory` sonuçları motor kapasitesinin **alt sınırıdır** (depo yazılarda kayıtları kopyalar; kilit cell, lane ya da satır başınadır); veri koşular arasında birikir, ayrı ölçümler için `FRESH=1` verin.

Ham örnek dökümü (teşhis): LoadGen'e `SEYIR_LOADGEN_RAW=<yol>` ortam değişkeni verilirse `LatencyRecorder` her örneği (ısınma dahil) bellekte biriktirir ve her `TakeSummaries` çağrısında `start_unix_ms,op,ms,measured` sütunlarıyla CSV'ye ekler (dosya yoksa başlık yazar). Yavaş işlemlerin zamana dağılımını (toplu takılma mı, tek tek mi, periyot) görmek içindir; değişken verilmezse davranış değişmez.

Küme analizinin kuralları hata oluşturularak doğrulanır: `eng/load/diagnose/run.sh <senaryo>` (baseline, pool, pause, sqlite, cache) ayrı bir docker projesinde (`seyir-diag`, port 7333/7343) Seyir'i senaryonun ayarıyla kaldırır, yük verir ve `eng/load/diagnose/watch.cs` ile `AnalyzeCluster`'ı 5 sn'de bir okur; çıktı `eng/load/results/diagnose-*.log`. Beklenen bulgular betiğin başında yazılı.

### 4.5 Çökme testi (`eng/load/chaos2.sh`)

`eng/load/compose.chaos.yaml`, `compose.yaml`'ın üstüne ikinci bir Seyir düğümü (`seyir2`, host'ta 7235) ekler; iki düğüm
`Seyir:NodeId`/`Seyir:Address` ile küme olur, düğüm başına bağlantı havuzu 80 (`max_connections=200` aşılmasın). İstemci ve
worker'lar `seyir`'e (7233) bağlanır; `seyir2` cell'lerin yaklaşık yarısının sahibidir.

Ortamı kaldırma (`chaos_up`), yedi senaryolu yük (`chaos_load <süre>`; senaryonun adresi `addr_<senaryo>`, yoksa `localhost:7233`) ve kapılar (`chaos_gates`) `eng/load/chaos-lib.sh`'tedir; `chaos2.sh` ve `chaos3.sh` onu source eder.

`chaos2.sh [etiket]` LoadGen'i derleyip yedi senaryoyu paralel 2 dk koşturur (activity 40/sn, signal 15/sn, child 5/sn × 5,
history 5/sn × 20 activity / 5'te continue-as-new, timer 20/sn, nexus 10/sn, nexusasync 5/sn; hepsi `--RetryFor=00:03:00`) ve şu hataları enjekte eder:

| An (sn) | Hata | Ne sınar |
| --- | --- | --- |
| 25 | `seyir2` 25 sn `docker pause` | Üyelik süresi (10 sn) dolar, cell'ler `seyir`'e geçer; çözülünce kira kaybını henüz bilmeyen zombi sahip |
| 65 | Seyir'in PostgreSQL bağlantıları 10 sn boyunca saniyede bir `pg_terminate_backend` | Kopan bağlantı, yarım transaction'lar. Commit'in kendisini pratikte yakalamaz: "commit oldu, yanıt kayboldu" durumunu üretmez |
| 90 | `seyir2` SIGKILL, 5 sn sonra başlar | Düğüm çökmesi, devralma |
| 110 | PostgreSQL SIGKILL, hemen başlar | Çökme kurtarması (sayfa önbelleği kalır; fsync dayanıklılığını sınamaz) |
| 140 | `seyir2` 20 sn `docker pause` | İkinci zombi penceresi |

Yük bitince 30 sn beklenir, sonra **kapılar** denetlenir; betik yalnızca hepsi geçerse 0 ile çıkar (`chaos-result=0`):
bütün iterasyonlar tamamlandı (`Failed + Incomplete = 0`), açık run yok, zamanı 10 sn'den uzun süre önce gelmiş kuyruk
görevi yok (yeni zamanı gelen görev, ör. biten activity'nin bayat zaman aşımı alarmı, bir sonraki okumayı bekleyebilir; varsa
cell, tür ve en eski gecikme basılır ve görevler en çok 2 dk izlenir: yavaşlık mı takılma mı ayırt edilir), `lane_task` boş, `flow_run` sayısı beklenene eşit (activity + signal + child × 6 +
history × 4 + timer, varsa nexus + nexusasync × 2: yinelenen run yok; `runs_per`) ve geçmiş doğrulaması temiz. Ayrıca iki düğümün kuyruk işleyici hataları
istisna türü ve SQLSTATE'e göre sayılır (bilgi amaçlı).

**Geçmiş doğrulaması** (`--Mode=verify`, [Verifier.cs](../../bench/Seyir.LoadGen/Verifier.cs)): her `{RunId}-0-{Scenario}-{i}`
için zincir son run'dan `ContinuedExecutionRunId` ile geriye okunur (child senaryosunda child'ların zinciri de) ve:
olay kimlikleri 1'den kesintisiz; son run `WorkflowExecutionCompleted`, öncekiler `ContinuedAsNew` ile kapanmış; her
activity ve child için en çok bir başlama ve tam bir sonuç, her timer için tam bir `TimerFired`/`TimerCanceled`, her
workflow task için en çok bir başlama ve bir sonuç (sonuç zorunlu değil); signal senaryosunda zincir boyunca signal sayısı
tam `--Signals`; Nexus senaryolarında her işlem için en çok bir başlama, tam bir sonuç ve toplam bir `NexusOperationCompleted`; `nexusasync`'te ayrıca tam bir `NexusOperationStarted` ve handler'ın workflow'unun (`<kimlik>-h`; `NexusCross`'ta hedef namespace'te) temiz geçmişi; bütün geçmişler SDK `WorkflowReplayer`'dan determinizm hatasız geçer. `RetryFor` ile koşulduysa
bulunamayan ID ve zincirin ortasında bulunamayan run sorundur. `--Namespaces` verilirse her namespace kendi payıyla (`VerifyCount` toplamdır; j'inci namespace'e `i mod n = j` olanlar
düşer) ayrı doğrulanır (`verify-ns` satırı); ayrıca her run'ın başlama girdisindeki ve her activity girdisindeki işaret okunan
namespace olmalı ve bir run kimliği yalnızca bir namespace'te görünmelidir. Hata enjeksiyonunda doğrulayıcı aynı `RetryPercent`/`FailPercent` ile çağrılmalıdır: enjeksiyonlu
workflow'un her `ActivityTaskStarted` olayının denemesi `min(hata + 1, 3)` olmalı, kalıcı hatalıların zinciri
`WorkflowExecutionFailed` ile bitmeli. Replay namespace başına, o namespace'in adıyla yapılır (`WorkflowReplayerOptions.Namespace`; işaret denetimi `Workflow.Info.Namespace`'e bakar).

Kör noktalar (Fable incelemesi, düzeltilmedi): ileri zincir bağı (`NewExecutionRunId`) ve aynı ID'de ikinci bağımsız zincir
denetlenmez (run sayısı kapısı bunu toplamda yakalar); history senaryosunda run ve activity sayısı tek tek denetlenmez;
child geçmişi başlatma olayındaki run kimliğiyle değil ID ile okunur; timer'ın erken ateşlenmesi ve workflow sonucu
denetlenmez; zombinin reddedilen yazısı sayılmaz (zombi penceresinin gerçekten yazı denediği kanıtlanmaz); istemciler
yalnızca `seyir`'e bağlıdır, giriş düğümü çökmez.

Ölçülen (`chaos2c`/`chaos2d`, 2026-12-03, o zamanki heartbeat 2 sn / TTL 10 sn): 10.200 workflow, 15.000 run, sorun 0. Donan düğümün cell'leri 11-12 sn'de
devralınır; bu pencerede SDK'nın varsayılan 10 sn yeniden denemesi bazı istemci çağrılarını düşürür (`RetryFor` olmadan
koşuda iterasyonların yaklaşık %10'u).

### 4.6 Ağ kaos testi (`eng/load/chaos3.sh`, Faz 7)

`eng/load/compose.chaos3.yaml`, `compose.yaml`'ın üstüne üç düğüm (`seyir` n1 7233, `seyir2` n2 7235, `seyir3` n3 7236;
düğüm başına havuz 55) ve Toxiproxy (`ghcr.io/shopify/toxiproxy:2.12.0`, API host'ta 8474) ekler. Proxy'ler
`eng/load/toxiproxy/proxies.json`'da: `pg-nX` düğüm X'in PostgreSQL bağlantısı, `in-nX` diğer düğümlerden X'in iç portuna
(7234) gelen trafik. Her düğüm `Seyir:Address` olarak kendi `in-nX` proxy'sini yayımlar; bu yüzden bir düğüme gelen iç
trafik tek proxy'den kesilir, düğüm çifti başına (n1→n2 kesik, n3→n2 açık) bölünme kurulamaz. İstemci ve worker'lar
düğümlere doğrudan bağlanır: activity ve history n1'e, signal, timer ve nexus n2'ye, child ve nexusasync n3'e.

Düğümler `Seyir:Chaos:Enabled=true` ile açılır: duvar saati `POST /seyir/chaos/clock?offsetMs=N` ile kaydırılabilir
([Host](12-host-gozlem-ui.md) §7.1). Yük 5 dk (senaryo hızları §4.5 ile aynı, `--RetryFor=00:03:00`); hata takvimi:

| An (sn) | Hata | Ne sınar |
| --- | --- | --- |
| 20 | `pg-n2` 20 sn kapalı | Veritabanından kopan düğüm: üyelik ve kira yenilenemez, cell'ler devredilir; bağlantı dönünce eski sahip yazamaz |
| 55 | `in-n3` 20 sn kapalı | Düğüme iletim ulaşmaz ama veritabanını görür: sahte devralma olmamalı, istemci yeniden denemeyle tamamlanır |
| 90 | `pg-n1` yanıtlarına 300 ± 200 ms gecikme, 25 sn | Yavaş veritabanı |
| 125 | `seyir` SIGKILL, 5 sn sonra başlar | Giriş düğümü çökmesi (iki senaryonun istemcisi ve worker'ı ona bağlı) |
| 150 | `pg-n2` ve `in-n2` iki yönde `timeout=0`, 25 sn | Tam bölünme, kara delik (bağlantı kapanmaz, veri iletilmez). İyileşince proxy kapatılıp açılır: askıdaki bağlantılar kesilir |
| 190 | `in-n3` downstream `timeout=0`, 20 sn | İstek ulaşır, yanıt kaybolur: iletilen istek yürütülür, çağıran sonucu bilmez |
| 225 | `seyir3`'ün duvar saati 90 sn ileri, 20 sn | Saat kayması: üyelik ve kira veritabanı saatiyle hesaplanır; kayan düğümün yazdığı zaman damgaları ve alarm zamanları etkilenir |
| 260 | `seyir2`'nin duvar saati 90 sn geri, 20 sn | Geri sıçrayan saat |

Kapılar §4.5 ile aynıdır (`chaos_gates`); kuyruk işleyici hataları üç düğüm için sayılır, sonda Toxiproxy'nin durumu
basılır. Kara delikte veri düşürüldüğü için iyileşmede proxy'nin yeniden açılması gerçek ağdaki TCP keepalive'ın
bağlantıyı düşürmesinin kısaltılmış hâlidir. Saat kayması yalnızca Seyir'in `TimeProvider`'ını etkiler; gRPC deadline
hesapları ve SQLite catalog zaman damgaları (`DateTimeOffset.UtcNow`) gerçek saatte kalır.

İlk koşu (`chaos3a`, saat kayması olmadan, 4 dk): 15.000 workflow, 30.000 run, geçmiş doğrulaması temiz, yinelenen run
yok. Bulunanlar: veritabanından kopan düğümün iç servisi (`StartTask`, `Deliver`) Npgsql istisnasını `Unknown` olarak
dönüyordu (artık `Unavailable`, [Host](12-host-gozlem-ui.md) §3.2); giriş düğümü ölünce SDK kapanan bağlantıyı
`Cancelled` bildirdi ve LoadGen bunu yeniden denemiyordu (9 iterasyon; artık deniyor); yük bittikten 30 sn sonra 85-90
zamanı gelmiş alarm vardı, kısa süre sonra işlendi (kapı yukarıdaki gibi değişti).

Düzeltmelerden sonra (`chaos3b`, saat kayması dahil, 5 dk, 2026-12-03): 25.500 workflow, 37.500 run, başarısız iterasyon
0, geride kalan kuyruk görevi 0, geçmiş doğrulaması temiz; istemcilere `Unknown` dönmedi (712 kez "Persistence is temporarily
unavailable"). Saat kaymasının asıl etkisi (kayan düğümde timer'ın erken ya da geç ateşlenmesi) hiçbir kapıya yansımaz:
doğrulama timer zamanını denetlemiyor (yukarıdaki kör noktalar).

#### MongoDB ile kaos testleri

`CHAOS_STORE=mongodb` her iki betiği MongoDB'yle koşar: `compose.chaos.mongodb.yaml` / `compose.chaos3.mongodb.yaml` üstte,
ayrı docker projesi `seyir-chaos-mongo` (PostgreSQL'inki `seyir-chaos-pg`; `down -v` yük ortamının verisine dokunmaz,
portlar ortak olduğundan ikisi aynı anda koşamaz), imaj `seyir-server:chaos-mongo`. Kapılar aynıdır, sorgular `db_gate` ile MongoDB'den okunur. Farklar:

- 65. sn (`chaos_break_commits`): 10 sn boyunca saniyede bir `killAllSessions`; `failCommand` hata noktasıyla commit'lerin
  %30'unda ilk 5 sn bağlantı commit'ten önce kapanır, sonraki 5 sn commit uygulanır ama yanıt write concern hatasıdır.
  82. sn'de birincil görevi 5 sn bırakır (`replSetStepDown`). PostgreSQL'dekinden ağır bir takvimdir: `chaos2` gecikmeleri
  iki depo arasında karşılaştırılamaz.
- `chaos3`: `pg-nX` proxy'leri MongoDB'ye gider (`toxiproxy/proxies-mongodb.json`); düğümler `directConnection=true` ile
  bağlanır, yoksa replica set keşfi sürücüyü proxy'nin arkasındaki adrese götürürdü.

Ölçülen (2026-12-09, `e80423a`): `chaos2-mongo` 10.200 workflow / 15.000 run, `chaos3-mongo` 25.500 workflow / 37.500 run;
ikisinde de bütün kapılar geçti, geçmiş doğrulaması sorun 0. `chaos2` kuyruk işleyicileri 9 kez
`CommitOutcomeUnknownException` gördü. Kesintilerde sürücünün bekleme sırası dolar (`MongoWaitQueueFullException`); yeniden
denemeyle toparlandı. Sınanmayan: sayfa önbelleği kaldığı için fsync dayanıklılığı. Birincil devri `chaos4.sh`'tedir:

Aynı kodla PostgreSQL (`chaos2-pg`, `chaos3-pg`, 2026-12-09): aynı workflow ve run sayıları, bütün kapılar geçti, sorun 0.
Aynı hata takvimli `chaos3`'te workflow p50 (sn), PostgreSQL / MongoDB: activity 0,20 / 0,58, child 0,49 / 3,35, diğerleri
yakın; p99 31–85 / 49–87.

**Birincil geçişi** (`eng/load/chaos4.sh`, `compose.chaos4.mongodb.yaml`; yalnızca MongoDB): iki Seyir düğümü, üç üyeli
replica set, 4 dk yük. İkincillerde `stopReplProducer` hata noktası 3 sn açılır; birincil bu sürede `w:1` commit'leri kabul
eder ama ikinciller almaz. Hemen ardından birincil düşürülür (sırayla `docker pause`, SIGKILL, ağdan koparma): yeni
birincilde o yazılar yoktur, eskisi dönünce geri alır (rollback). Ayrıca `stepDown`, birincil ile `seyir2`'nin aynı anda
SIGKILL'i ve `chaos_break_commits`. Kapılar aynıdır; ek olarak en az bir geri alma görülmelidir.

Ölçülen (2026-12-09, `d2292bf`): 20.400 workflow / 30.000 run, bütün veri kapıları geçti, geçmiş doğrulaması sorun 0.
Üç geçişte de geri alma oldu (geri alınan silme 215, 871, 308; koleksiyonlar arasında `cell_queue` ve `lane_task`, yani
eşzamansız silmeler dahil): geri gelen görevler zararsız işlendi, kuyrukta ve lane'de artık kalmadı. Geri alınan
ekleme/güncellemeler çoğunluğa ulaşmadığı için onaylanmamış yazılardır.

### 4.6a Kesintisiz deploy ölçümü (`eng/load/chaos5.sh`)

`chaos5.sh <rolling|kill|replace> [etiket]`, `compose.yaml` + `compose.rolling.yaml` ile üç düğümü (`seyir`, `seyir2`,
`seyir3`; yedek `seyir4` "spare" profilinde, `NodeId` n4) Envoy'un (`localhost:7300`) arkasında kaldırır. Yük gerçek bir
istemci gibi yalnızca Envoy'a gider ve `--RetryFor` verilmez (SDK'nın varsayılan ~10 sn yeniden denemesi); ham örnekler
`SEYIR_LOADGEN_RAW` ile dökülür, LoadGen hataları da `error.<tür>` satırı olarak bu dökümde yer alır
(`LatencyRecorder.RecordEvent`). Signal senaryosunun sabit istek kimlikli ham `SignalWorkflowExecution` çağrısı SDK yeniden denemesi açık (`RpcOptions.Retry`) gider; ham servis çağrıları SDK'da varsayılan olarak yeniden denenmez ve bu, gerçek istemcide olmayan hatalar gösterirdi. Yük sırasında: `rolling` her düğümü sırayla `docker compose stop` (SIGTERM) + `start`,
`kill` birini SIGKILL'ler, `replace` bir düğümü durdurup yerine yeni `NodeId`'li `seyir4`'ü başlatır. `pgpause` arıza yapmaz, PostgreSQL'i her 60 sn'de 2 sn dondurur (`docker pause`): kısa TTL'nin yanlış "öldü" kararı vermediği denetlenir (süre `SEYIR_CHAOS_DURATION`, ölçüt koşusu 30 dk). Analiz yük sırasındaki üyelik değişimi, cell kaybı ve heartbeat hatası loglarını sayar. Sonda veri kapıları
ve geçmiş doğrulaması çalışır, `analyze-rolling.py` olay zamanlarını, 5 sn'lik hata ve gecikme kovalarını, cell devirlerini
ve **cell başına sahipsiz kalma** sürelerini (`Cell N released` → yeni sahipte `acquired`, log 1006/1001) çıkarır; istemci
loglarındaki `Connection refused` iletimlerini sayar.

Envoy: gRPC health denetimi 1 sn'de bir, tek başarısızlıkta düğüm çıkar (`envoy/rolling.yaml`); `SEYIR_ENVOY_CONFIG=rolling-lag`
eşiği 5'e çıkarır (Kubernetes endpoint güncellemesi gibi ~5 sn gecikmeli yük dengeleyici). Envoy'un varsayılan devre kesicisi
(1024 eşzamanlı istek) yük altında taştığı için eşikler yükseltilmiştir.

### 4.6b Karışık namespace yük testi (`eng/load/namespaces.sh`)

`namespaces.sh [etiket]`, `compose.yaml` + `compose.rolling.yaml` + `compose.namespaces.yaml` ile üç düğümü Envoy'un
arkasında `seyir-ns` projesinde kaldırır. Portlar ayrıdır (Envoy 27300, düğümler 27233/27235/27236, PostgreSQL 25432,
Aspire 28888): host'ta 7233'ü tutan başka bir sunucu varken de koşar. Düğümlerde
`Seyir:Namespaces:EnforceTokenNamespace=true`. PostgreSQL yalnızca bu testte dayanıksız ayarlarla koşar (fsync,
`synchronous_commit`, `full_page_writes` kapalı, `max_wal_size=16GB`); ürün varsayılanı değildir. §4.5'teki beş senaryo ile `nexus` (10/sn) ve `nexusasync` (5/sn), `--RetryFor=00:03:00` ve `--Namespaces=$SEYIR_NAMESPACES` (varsayılan `default,tenant-a,tenant-b`) ile
`SEYIR_NS_DURATION` (varsayılan 1 sa) koşar; senaryo hızları `SEYIR_NS_RATE_X` (varsayılan 4) ile çarpılır, toplamdır ve namespace'lere eşit bölünür. Hata enjeksiyonu açıktır:
`SEYIR_NS_RETRY_PERCENT` (varsayılan 10, yeniden denemede tamamlanan) ve `SEYIR_NS_FAIL_PERCENT` (varsayılan 2, 3 denemeden
sonra başarısız olan workflow).

Kapılar: `chaos_gates`'in hepsi (doğrulama her namespace için, §4.5), namespace başına `flow_run` sayısı raporların
namespace payından beklenenle aynı, düğüm loglarında görev jetonu namespace uyuşmazlığı (log 1501) yok, raporlarda
`NamespaceLeak` yok. Her namespace'te bulunan workflow ID sayısı bilgi olarak basılır. `SEYIR_NS_KEEP=1` kümeyi koşudan
sonra bırakır (arayüzle incelemek için). İzlemek için arayüz host'ta:
`Seyir__Ui__Endpoint=http://localhost:27300 Seyir__Ui__ReadOnly=false dotnet run --project src/Seyir.Ui`.

### 4.7 Seyir–Temporal karşılaştırması (`eng/load/compare.sh`)

`bash eng/load/compare.sh [etiket] [sunucular]` sunucuları (`seyir`, `temporal`, `seyir-sqlite`, `seyir-ra`) sırayla,
her birini temiz ortamda ve diğeri kapalıyken koşturur; ikisi aynı PostgreSQL konteynerini ve aynı kaynak sınırlarını
kullanır. Temporal 1.32.2 varsayılan dinamik ayarlarla (16 shard). Worker her senaryoda 20 workflow ve 20 activity
poller'ı: SDK varsayılanları activity senaryosunda ~180/sn'de worker'ı darboğaz yapar (eski "150/sn tavanı" buydu).
Senaryolar: activity doyma taraması (50–400/sn, basamak başına 60 sn), timer 100/sn, signal 50/sn, child 20/sn, history
10/sn, update 50/sn. `COMPARE_CASES="timer signal"` seçer. Koşu sırasında `docker stats` sunucu ve PostgreSQL
konteynerinin işlemci ve belleğini örnekler; `eng/load/compare-report.py` her basamak için ölçüm penceresinin
(ısınmadan sonra) ortalama/tepe işlemcisini (çekirdek) ve tepe belleğini rapora ekler (`eng/load/results/<etiket>/report.md`).
`seyir-ra` imajı `SEYIR_RUNTIME_ASYNC=true` ile (runtime async) derler. Bir sunucunun aşırı yükünden kalan birikim sonraki
senaryoları etkiler: tarama ve diğer senaryolar ayrı koşularda karşılaştırılmalı.

Ölçülen (2026-12-03, Mac, 4 CPU / 4 GB sunucu): Seyir activity'de 300/sn'yi p99 204 ms ile karşılıyor, ~380/sn'de doyuyor
(PostgreSQL ~3 çekirdek); Temporal ~170/sn'de doyuyor, 300/sn'de "namespace concurrent poller limit exceeded" ile istek
reddediyor. Aynı yükte Seyir'in sunucu işlemcisi ~%30, PostgreSQL işlemcisi ~%45 ve belleği 2–4 kat daha az; activity
schedule-to-start'ta Temporal önde (eager activity, 0 ms; Seyir 3–10 ms; bu ölçüm Seyir'de eager activity eklenmeden önceydi), timer'da başlatma p99'u Temporal'da daha düşük.
Runtime async belirgin fark yaratmadı (yüksek yükte işlemci ~%5 az, tek koşu). Ayrıntı: Faz Planı dokümanı.

## 5. Durum, invariant'lar ve eşzamanlılık

- **Paralellik:** xunit v3 varsayılanıyla farklı test sınıfları paralel, aynı sınıfın testleri ve aynı koleksiyondaki sınıflar sırayla koşar. Repoda `assembly:` düzeyinde paralellik ayarı yok (görülmedi). Bu yüzden: her test kendi veritabanını (benzersiz bellek içi ad, geçici dosya ya da Postgres `CREATE DATABASE`) ve kendi portunu kullanır; süreç geneli dinleyiciler kendi meter'ı/workflow kimliğiyle süzer.
- **`FreePort()`** portu dinleyip bırakır; aralıkta başka bir süreç kapabilir (yarış penceresi küçük ama var).
- **Test belirteci:** `Ct` testin iptalinde bekleyen işleri durdurur; SDK çağrıları belirteç almadığından `Within` (120 sn) ve `GetResultAsync().WaitAsync(60 sn, Ct)` desenleri kullanılır. CI işinin kendi 20 dk sınırı var.
- **Sahte saat ile gerçek döngü** karıştırılınca (ör. `AlarmProcessor` testi) test hem gerçek `Task.Delay` hem `Advance` yapar ve sonucu gerçek zamanlı bir üst sınırla bekler; yalnızca `Advance` yetmez çünkü döngü kendi iş parçacığında koşar.
- **SQLite bellek içi veritabanı** en az bir bağlantı açık kaldıkça yaşar; `SqliteDatabase` tek, açık tutulan bir yazı bağlantısı tutar (`SqliteDatabaseTests`), `DisposeAsync` ile kapanır. Dosya tabanlı testler `SqliteConnection.ClearAllPools()` sonrası `""`, `-wal`, `-shm` dosyalarını siler.

## 6. Kalıcılık / diğer alanlarla sınırlar

- Engine ve Conformance testleri adapter store'larını **doğrudan** kurar (ölçüm sarmalayıcısı yok); SDK testleri `SeyirHost` üzerinden kurduğu için Metered sarmalayıcılar, interceptor'lar ve OTel kurulumu da sınanır ([Host/UI](12-host-gozlem-ui.md)).
- Migration her test kurulumunda `contractGateOpen: true` ile uygulanır (küme kapısı yok); kapı davranışı yalnızca `ClusterFormatTests` ve `MigrationRunnerTests`'te sınanır ([Persistence](10-persistence.md)).
- `Seyir.Sdk.Tests` arayüz projesine (`Seyir.Ui`) referans verir: arayüzün servis katmanı (`SeyirApi`, `ClusterApi`, `PayloadText` …) gerçek sunucuya karşı burada sınanır.
- `eng/sync-temporal-api.sh <etiket>` Temporal'ın public API proto'larını (`temporal/`, `nexusannotations/`, `google/api/*.proto`, LICENSE) `protos/temporal` altına kopyalar ve etiketi `protos/TEMPORAL_API_VERSION`'a yazar; proto'lar depoya alınır ki build çevrimdışı tekrarlanabilsin. `Seyir.Protocol.csproj` bunları `protos/temporal/**` (ve `protos/googlerpc/**`) altından derler. Bugün sabitlenen sürüm `v1.64.3`'tür (`protos/TEMPORAL_API_VERSION`; bkz. [Proje yapısı](02-proje-yapisi.md)).

## 7. Yapılandırma ve sınırlar — "nasıl çalıştırırım"

Bu ortamda `dotnet` yüklü değildi; aşağıdaki komutlar README, CI ve betiklerden alınmıştır. xunit v3/MTP süzme seçenekleri repoda örneklenmemiştir, **çalıştırılarak doğrulanmadı**.

```bash
# Derleme (uyarılar hata; NuGet güvenlik uyarıları da derlemeyi kırar)
dotnet build Seyir.slnx

# Bütün testler (README). PostgreSQL ve MongoDB'li sınıflar (Conformance Postgres*/Mongo*, PostgresMultiNodeTests, MongoMultiNodeTests) Docker ister;
# Docker yoksa atlanmaz, başarısız olur.
dotnet test --solution Seyir.slnx

# Tek proje
dotnet test --project tests/Seyir.Core.Tests
dotnet test --project tests/Seyir.Engine.Tests
dotnet test --project tests/Seyir.Persistence.Conformance
dotnet test --project tests/Seyir.Sdk.Tests
dotnet test --project tests/Seyir.Architecture.Tests

# Tek sınıf / metot (xunit v3 MTP seçenekleri; doğrulanmadı)
dotnet test --project tests/Seyir.Core.Tests --filter-class Seyir.Core.Tests.FlowMachineTests
dotnet test --project tests/Seyir.Sdk.Tests --filter-method "*Workflow_with_an_activity_and_a_signal_completes"
# Docker'sız: Postgres sınıflarını dışarıda bırak (joker desteği varsayılıyor; doğrulanmadı)
dotnet test --solution Seyir.slnx --filter-not-class "*Postgres*"

# xunit v3 test projeleri çalıştırılabilir olduğundan doğrudan da koşulabilir (aynı seçenekler)
dotnet run --project tests/Seyir.Core.Tests

# Benchmark'lar (Release şart)
dotnet run -c Release --project bench/Seyir.Benchmarks -- --anyCategories Core          # Docker gerekmez
dotnet run -c Release --project bench/Seyir.Benchmarks -- --anyCategories Store         # Docker gerekir (Postgres)
dotnet run -c Release --project bench/Seyir.Benchmarks -- --filter '*JournalCodec*'
dotnet run -c Release --project bench/Seyir.Benchmarks -- --filter '*' --exporters json  # CI'daki koşu
bash eng/check-allocation-budget.sh BenchmarkDotNet.Artifacts/results
bash eng/compare-benchmarks.sh <önceki>/results BenchmarkDotNet.Artifacts/results

# Yük üreticisi (çalışan bir sunucuya)
dotnet run -c Release --project bench/Seyir.LoadGen -- --Scenario=activity --Rate=200 --Duration=00:02:00
dotnet run -c Release --project bench/Seyir.LoadGen -- --Mode=worker --Scenario=signal   # ayrı süreçte worker
dotnet run -c Release --project bench/Seyir.LoadGen -- --Mode=load --Scenario=signal --Rates=50,100,200

# Yük ortamı (Docker)
eng/load/run.sh postgres --Scenario=activity --Rate=200 --Duration=00:02:00   # rapor: eng/load/results/
eng/load/run.sh sqlite --Scenario=timer --Rate=100
FRESH=1 eng/load/run.sh postgres --Scenario=history
SEYIR_ADDR=localhost:7253 eng/load/run.sh postgres --Scenario=activity        # Temporal'a (profil temporal)
SEYIR_MONGO_STRIPES=64 eng/load/run.sh mongodb --Scenario=activity --Rate=200   # MongoDB'li Seyir (profil mongodb)
eng/load/omes.sh workflow_with_single_noop_activity --duration 2m --max-iterations-per-second 100 --max-concurrent 1000
eng/load/pgstat.sh reset && eng/load/pgstat.sh 20                              # pg_stat_statements
eng/load/pgwait.sh 60 > eng/load/results/pgwait.txt &                         # bekleme olayları (yük sürerken)
docker compose -f eng/load/compose.yaml --profile sqlite down -v
eng/load/chaos2.sh chaos1                                                         # çökme testi (§4.5); çıkış 0 = kapılar geçti

# Dış davranış paketleri (önce sunucu)
dotnet run --project src/Seyir.Server -- --Seyir:Bind=any --Seyir:Sqlite:ConnectionString='Data Source=/tmp/seyir-features.db'
FEATURES_DIR=~/repos/temporal-features eng/features/run.sh py
eng/features/run.sh cs update/basic signal/basic
dotnet run --project src/Seyir.Server -- --Seyir:Sqlite:ConnectionString='Data Source=/tmp/seyir-pysdk.db'
eng/python-sdk/run.sh                                   # varsayılan paket
eng/python-sdk/run.sh tests/worker/test_workflow.py -k signal

# Temporal API proto'larını yükseltme
eng/sync-temporal-api.sh v1.x.y
```

Derleme kuralları testleri de bağlar: `TreatWarningsAsErrors` + `AnalysisLevel=latest-recommended` + `EnforceCodeStyleInBuild` → test kodunda da analizör uyarısı derlemeyi kırar (kodda bu yüzden `CultureInfo.InvariantCulture`, `ArgumentNullException.ThrowIfNull`, gerekçeli `#pragma warning disable CA…` yaygın). `InvariantGlobalization=true` → kültüre bağlı biçimleme yok.

## 8. Testler — yeni test nereye ve nasıl yazılır

| Değişiklik | Nereye | Nasıl |
| --- | --- | --- |
| `FlowMachine` davranışı (yeni komut, olay, zaman aşımı) | `tests/Seyir.Core.Tests/FlowMachine<Konu>Tests.cs` | `FlowMachine.Start(…, T0)`, `TakeChanges()`, işlem, `TakeChanges()` ile olay/görev doğrula. Zaman parametre; I/O yok. |
| Cell context, kira, okuma sınırları | `CellContextTests.cs` | `InMemoryCellLeaseStore` / `FaultInjectingCellLeaseStore` (`InjectNext`, `BeforeProbe`, `ForceTakeover`). |
| Motorun store'la etkileşimi, kuyruk işleyicisi, lane | `tests/Seyir.Engine.Tests` | `IAsyncLifetime`'ta bellek içi SQLite + migration + `CellContext.AcquireAsync` + `FlowEngine(..., new FlowEngineOptions { Time = _time })`; zaman için `FakeTimeProvider.Advance`; alarmları kuyruktan okuyup işleyiciyi elle çağır ya da işleyici döngüsünü `QueueProcessorOptions { Time = _time }` ile koştur. |
| Yeni port metodu ya da yeni adapter | `tests/Seyir.Persistence.Conformance/*Contract.cs` | Testi **soyut sözleşme sınıfına** ekle: SQLite ve Postgres alt sınıfları otomatik koşar. Yeni adapter için her sözleşmeden bir alt sınıf yaz, yalnızca `CreateStore(s)Async`'i uygula. Yeni bir `ICellLeaseStore` sahtesi de sözleşmeden geçmeli (`InMemoryContracts.cs` deseni). |
| Tel davranışı (yeni RPC, SDK ile uyum) | `tests/Seyir.Sdk.Tests` | `await using var server = await TestServer.StartAsync();`, `server.ConnectAsync()`, gerekirse `TemporalWorker`, gövde `Within(...)`. Benzersiz workflow ID/task queue/namespace. SDK'nın sarmadığı RPC için `extern alias protocol` ya da `Operator.CallWorkflowServiceAsync`. Kayıtlı olmayan namespace kullanacaksan `Operator.RegisterNamespaceAsync`. Ek sunucu ayarı `TestServer.StartAsync(db, port, deleteOnDispose, "--Seyir:…")`. |
| Küme davranışı (iletim, devralma) | `MultiNodeTests` (soyut) | `[Fact]`'i soyut sınıfa ekle; `StartNodeAsync("node-a")`, `SplitAsync`. SQLite ve Postgres'te koşar. |
| Metrik/span | `MetricsTests` / `TracingTests` | `Recorder(server.Services.GetRequiredService<SeyirMetrics>().Meter)` / `SpanRecorder`; kendi kimliğinle süz. |
| Katman kuralı | `LayerRulesTests` | `AssertNoReference(assembly, önekler)`. |
| Sıcak yol performansı | `bench/Seyir.Benchmarks/Core/` | `[MemoryDiagnoser][InProcess][BenchmarkCategory("Core")]`, isim alanı `Seyir.Benchmarks.Core`; **`eng/allocation-budget.json`'a anahtar ekle** (yoksa gece CI'ı "BÜTÇE YOK" ile kırılır). Store benchmark'ı için isim alanı `Seyir.Benchmarks.Store` (bütçe gerekmez). |
| Python/features kapsamı | `eng/python-sdk/*.txt`, `eng/features/<dil>.txt` | Dosya ekle ya da nedeniyle `deselect.txt`'e yaz; paralelde çakışanı `serial.txt`'e. |

## 9. Değişiklik yaparken dikkat

- **`SeyirHost.BuildAsync` imzası testlerin kurulumudur:** `TestServer` ona komut satırı argümanı ve `schemaSteps` verir. Yeni zorunlu ayar eklersen `TestServer`'ı da güncelle; açılışta ağır iş eklersen bütün SDK testleri (her test kendi sunucusunu açar) yavaşlar.
- **Port ayrıntısı:** `TestServer` iç portu da `FreePort()` ile seçer ve `--Seyir:Bind=loopback` verir; `Seyir:Address` vermediği için iç adres `localhost:<iç port>` olur (çok düğümlü testlerde aynı makinede geçerli).
- **CI test komutu MTP sözdizimi kullanır:** `global.json` Microsoft.Testing.Platform'u seçtiği için çözüm `--solution` ile verilir ve VSTest'in `--logger`'ı çalışmaz ("Zero tests ran", çıkış 5). trx dosyasını xunit.v3'ün kendi seçeneği `--report-xunit-trx` üretir, ek paket gerekmez.
- **Bütçe anahtarları:** benchmark sınıfını/metodunu yeniden adlandırmak ya da `[Params]` değeri eklemek bütçe anahtarını değiştirir: eski anahtar "EKSİK", yeni "BÜTÇE YOK" olur, gece CI'ı kırılır. `Tip.Metot` (parametresiz) anahtarı bütün parametre değerlerini kapsar.
- **Karşılaştırma tabanı** artifact adına (`benchmarks`) ve klasör yapısına (`baseline/results`) bağlıdır; `BenchmarkDotNet.Artifacts` yükleme yolunu değiştirmek karşılaştırmayı sessizce "önceki sonuç yok"a düşürür.
- **Sahte saat sızıntısı:** yeni bir bileşen `TimeProvider.System`'ı doğrudan kullanırsa motor testlerinde sahtelenemez; seçenek sınıfına `Time` ekleyip oradan okuyun (mevcut desen: `FlowEngineOptions.Time`, `QueueProcessorOptions.Time`, `LaneOptions.Time`, `MembershipOptions.Time`, `SeyirNodeOptions.Time`).
- **Docker gereksinimi:** `Seyir.Persistence.Conformance` ve `Seyir.Sdk.Tests`'teki Postgres sınıfları ile Store benchmark'ları Docker'sız başarısız olur; yerelde Docker yoksa süzerek koşun (7. bölüm).
- **`Seyir.Testing.csproj` yorumu** "sahte saat" der ama projede saat yardımcısı yok; yeni paylaşılan yardımcı buraya eklenmeli (yalnızca `Seyir.Core`'a bağlı kalmalı).
- **`eng/load/run.sh`** git deposu dışında da çalışır ama commit etiketi boş kalır (`seyir=+kirli`; `git rev-parse` hatası yutulur); `eng/features/Dockerfile` .NET 8 SDK'sı kurar (C# harness'ı için), Seyir'in .NET 11'i değil.

## 10. Bilinen eksikler

- Mimari testleri `Seyir.Ui`, `Seyir.Server` ve `Seyir.Protocol`'ü kapsamıyor; `Node_types` kuralı yalnızca imzalara bakıyor.
- Arayüz Razor bileşenleri için bileşen testi yok (yalnızca servis katmanı).
- Testlerde `[Trait]` yok: Docker gerektiren testleri kategoriyle ayırmak mümkün değil, sınıf adına göre süzmek gerekiyor.
- Features paketinde dışarıda kalanlar (`eng/features/*.txt`): `system_nexus` ve standalone Nexus işlemleri ([19](19-nexus.md) §9), dynamic config isteyen `worker_shutdown/poll_complete_on_shutdown` varyantları; Go'da yalnızca schedule'lar ve Nexus.
- Python SDK paketinde dışarıda kalanlar (`eng/python-sdk/deselect.txt`): worker deployment/versioning, Nexus'un yapılmayan bölümleri (standalone işlemler, update geri çağrıları, `__temporal_system` endpoint'i; [19](19-nexus.md) §9), zamanlamaya ve ortama bağlı birkaç test; `nexus/` dışında `requires_local_server` testleri; `contrib/`, `testing/` (zaman atlatmalı test sunucusu), `api/`, `bridge/` klasörleri ve birkaç dosya.
- omes `workflow_with_many_actions` yalnızca `--max-concurrent 1` ile geçiyor (child ID'leri koşuya bağlı; `eng/load/omes.sh` yorumu).
- README'ye göre Temporal UI'ın batch sayfası ve toplu işlemleri çalışır (plan-batch B4: UI sunucusunun batch API'si ve Temporal CLI ile doğrulandı).
