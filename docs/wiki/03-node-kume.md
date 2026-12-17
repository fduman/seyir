# 03 — Düğüm ve küme: SeyirNode, cell sahipliği, halka, yönlendirme

> **Önce bilinmesi gerekenler (Temporal sunucusu, kısaca)**
>
> - **Namespace**: Temporal'da kiracı/izolasyon birimi; her workflow bir namespace'e aittir. Seyir'de **Realm** (`RealmId`, addan SHA-256 ile türetilen GUID).
> - **Workflow execution / run**: bir workflow'un tek çalıştırması (WorkflowId + RunId). Seyir'de **Flow** (`FlowRef`).
> - **History (olay geçmişi)**: workflow'un başına gelen her şeyin sıralı olay listesi; SDK workflow kodunu bu geçmişi yeniden oynatarak ilerletir. Seyir'de **Journal**.
> - **Task queue ve poll**: worker'lar (SDK'nın iş yapan süreçleri) bir task queue adını *long poll* ile (≈1 dk açık kalan istek) dinler; sunucu iş çıkınca poll'a cevap verir. Seyir'de task queue'nun bir bölümü **Lane**'dir.
> - **Workflow task** (Seyir: **Turn**): "workflow kodunu bir adım ilerlet" işi; worker geçmişi alır, kodu oynatır, komutlar (timer kur, activity planla…) döner. **Activity task** (Seyir: **Step**): yan etkili gerçek iş.
> - **Sticky queue**: worker'ın kendi sürecine özel kuyruk; aynı workflow'un sonraki turn'ü önbelleği sıcak olan worker'a gider, bütün geçmiş yeniden gönderilmez.
> - **Signal**: çalışan workflow'a dışarıdan asenkron mesaj. **Query**: workflow durumunu yan etkisiz okuma (worker'a sorulur).
> - **Temporal sunucusunun servisleri**: *frontend* (SDK'nın konuştuğu durumsuz gRPC kapısı), *history* (workflow durumunun sahibi; **shard**'lara bölünür), *matching* (task queue'ları tutar, poll ile işi eşleştirir), *worker* (sistem workflow'ları). Her servis kendi düğüm kümesinde çalışabilir; üyelik *ringpop* (gossip) ile, shard sahipliği ise veritabanındaki **RangeID** ile fence'lenir.
> - **Shard**: history verisinin sabit sayıda mantıksal bölümü. Bir workflow her zaman aynı shard'a düşer; shard'ı o an tek bir history düğümü "sahiplenir". Seyir'de **Cell** (`CellId`, 1'den başlar). RangeID'nin karşılığı **epoch**'tur.
>
> Genel Temporal anlatımı için: [Genel bakış](01-genel-bakis.md). Cell'in kendi içi (epoch fencing, okuma sınırları, kuyruklar) için: [Cell ve kuyruklar](04-cell-kuyruklar.md).

## 1. Özet

Seyir'de her düğüm aynı rolü üstlenir: Temporal'ın frontend, history ve matching servislerinin üçü birden tek süreçte çalışır. `SeyirNode` ([SeyirNode.cs](../../src/Seyir.Features/Node/SeyirNode.cs#L162)) kümeye veritabanı tabanlı üyelikle (`MembershipAgent`) katılır, cell sayısını küme ayarlarından okur ve bir consistent hashing halkasıyla (`CellRing`) kendine düşen **cell**'leri (`CellController` → `CellHost`) ve **lane**'leri (`LaneController`) çalıştırır. Ayrı bir koordinasyon servisi yoktur; bütün düğümler aynı veritabanını paylaşır. Halka yalnızca *tavsiyedir*: iki düğüm bir an aynı cell'i sahiplendiğini sansa bile doğruluk, veritabanındaki **epoch fence**'tedir (bkz. [04](04-cell-kuyruklar.md)). Yanlış düğüme gelen SDK isteği sahibine iletilir (`PeerClients.ForwardAsync`); düğümler arası iş teslimi iç gRPC servisiyle (`NodeServiceEndpoint`) yapılır. Kapanışta önce cell'ler bırakılır, sonra üyelikten çıkılır.

## 2. Dosya haritası

| Dosya | Satır | Sorumluluk |
| --- | --- | --- |
| `src/Seyir.Features/Node/SeyirNode.cs` | 575 | Düğüm (`BackgroundService`): açılış, bileşenlerin kurulması, `EngineForAsync`/`RouteLaneAsync`, kapanış sırası, journal scavenger, seçenekler (`SeyirNodeOptions`) |
| `src/Seyir.Features/Node/CellHost.cs` | 262 | Bir cell'in bu düğümdeki yaşamı: devralma döngüsü, motor + 5 kuyruk işleyicisinin kurulması, kayıpta motoru geri çekme |
| `src/Seyir.Features/Node/CellController.cs` | 92 | Üyelik görüntüsüne göre `CellHost` başlatıp durdurma (Temporal: shard controller) |
| `src/Seyir.Features/Node/ClusterFormat.cs` | 59 | Küme biçim düzeyi (uygulanmış en yüksek contract migration adımı); özellik kapısı |
| `src/Seyir.Features/Node/LaneRouting.cs` | 178 | `IPeerNodes` portu, `LaneRoute`, `RoutedDispatchSink`, `LaneController`, `MembershipWatch`, `RelayTransport` |
| `src/Seyir.Features/Node/NamespacePurger.cs` | 207 | Silinen namespace'lerin kayıtlarının cell cell temizlenmesi |
| `src/Seyir.Cluster/Membership/CellRing.cs` | 105 | Cell'leri ve lane'leri düğümlere dağıtan değişmez consistent hashing halkası |
| `src/Seyir.Cluster/Membership/MembershipAgent.cs` | 206 | Heartbeat döngüsü, canlı üyeleri okuma, `MembershipView` yayımlama, tazelik (`IsFresh`) |
| `src/Seyir.Core/Ports/MembershipStore.cs` | 51 | `IMembershipStore` (heartbeat tablosu) ve `IClusterSettingsStore` (küme ayarları) portları |
| `src/Seyir.Core/Ports/NodeEvents.cs` | 97 | `INodeEvents`: log/metrik için işletim olayları portu |
| `src/Seyir.Features/WorkflowApi/PeerClients.cs` | 408 | Düğümler arası gRPC kanalları; SDK isteği iletimi ve `IPeerNodes` uygulaması |
| `src/Seyir.Features/WorkflowApi/NodeServiceEndpoint.cs` | 344 | İç servis (`OfferTask`, `StartTask`, `Deliver`, `OfferQuery`, `OfferNexus`, `ReadQueryHistory`, `DescribeNode`, `DescribeLane`, `DescribeLoad`) |

## 3. Temel tipler ve sorumlulukları

```mermaid
classDiagram
    class SeyirNode {
      +EngineForAsync(realm, flowId)
      +RouteLaneAsync(lane)
      +BeginDrain()
      +Snapshot()
      -ExecuteAsync()
    }
    class MembershipAgent {
      +View : MembershipView
      +IsFresh : bool
      +RunAsync()
      +LeaveAsync()
      +WaitForChangeAsync(version)
    }
    class MembershipView {
      Ring : CellRing
      Version : long
      SelfLive : bool
    }
    class CellRing {
      +OwnerOf(CellId)
      +OwnerOf(LaneKey)
      Members
    }
    class CellRouter {
      +Route(realm, flowId) CellId
    }
    class CellController {
      +Reconcile(view, fresh)
      +HostOf(cell)
    }
    class CellHost {
      +EngineAsync()
      +EngineIfRunning
      +StopAsync()
      -RunAsync()
      -RunOwnedAsync()
    }
    class CellContext
    class FlowEngine
    class LaneRegistry
    class LaneController {
      +Reconcile(view, fresh)
    }
    class RoutedDispatchSink
    class IPeerNodes {
      <<interface>>
      OfferAsync
      StartAsync
      DeliverAsync
    }
    class PeerClients {
      +ForwardAsync()
    }
    class NodeServiceEndpoint
    class IMembershipStore {
      <<interface>>
    }
    SeyirNode --> MembershipAgent
    SeyirNode --> CellRouter
    SeyirNode --> CellController
    SeyirNode --> LaneRegistry
    SeyirNode --> LaneController
    SeyirNode --> RoutedDispatchSink
    SeyirNode --> IPeerNodes
    MembershipAgent --> IMembershipStore
    MembershipAgent --> MembershipView
    MembershipView --> CellRing
    CellController "1" --> "*" CellHost
    CellHost --> CellContext : devralır
    CellHost --> FlowEngine : kurar
    RoutedDispatchSink --> LaneRegistry
    RoutedDispatchSink --> IPeerNodes
    PeerClients ..|> IPeerNodes
    NodeServiceEndpoint --> SeyirNode
```

### `SeyirNode` ([SeyirNode.cs:131](../../src/Seyir.Features/Node/SeyirNode.cs#L162))

ASP.NET `BackgroundService` ve `IHostedLifecycleService` (düzgün kapanışı `StoppingAsync`'te, uygulama sunucusu durmadan önce yapmak için). Kurucu yalnızca portları alır (`ICellLeaseStore`, `IFlowStore`, `IJournalStore`, `ICellQueueStore`, `ILaneStore`, `IMembershipStore`, `IClusterSettingsStore`, isteğe bağlı `INodeEvents`, `IPeerNodes`, `ICatalogStore`). `peers` verilmezse (testler, tek düğüm) yalnızca yerel cell ve lane'ler kullanılır; `catalog` verilmezse görünürlük yazılmaz ve namespace temizleyici kurulmaz.

Tuttuğu durum:
- `_runtime` / `_lastRuntime`: çalışan bileşenler (`Runtime(CellRouter, LaneRegistry, CellController, MembershipAgent)`, [SeyirNode.cs:194](../../src/Seyir.Features/Node/SeyirNode.cs#L253)). `_lastRuntime` kapanırken de yönetim görüntüsünün bırakılmakta olan cell'leri gösterebilmesi için tutulur.
- `_ready` (TCS): bileşenler kurulana kadar gelen istekler `ReadyAsync` ile bekler ([SeyirNode.cs:197](../../src/Seyir.Features/Node/SeyirNode.cs#L256)); düğüm durduysa `NodeUnavailableException`.
- `_draining` (CTS): `BeginDrain` ile iptal edilir; long poll'lar, iletilmiş poll'lar ve history long poll'u (`IsDraining`) buna bağlıdır.
- `_release` (`Lazy<Task>`) / `_released`: cell'leri bırakıp üyelikten çıkan adım; bir kez çalışır, ya `HandOffAsync` ya da kapanışın kendisi tetikler (Akış 4.5). Heartbeat, denetim ve diğer döngü görevleri atandıktan sonra yayımlanır; yoksa `HandOffAsync` onların bitmesini beklemeden üyelikten çıkabilirdi.
- Düğüm geneli bellek içi kayıtlar: `Namespaces` (`NamespaceRegistry`), `SearchAttributes`, `Workers` (worker heartbeat'leri; bir namespace'inki `WorkerRegistryLane` anahtarının halkadaki sahibinde tutulur, [SeyirNode.cs:191](../../src/Seyir.Features/Node/SeyirNode.cs#L250)).

Önemli üyeler:
- `EngineForAsync(realm, flowId)` ([SeyirNode.cs:303](../../src/Seyir.Features/Node/SeyirNode.cs#L597)): flow → cell (`CellRouter`), cell'in host'u bu düğümdeyse motoru döner (cell çalışıyorsa hemen, istek başına zamanlayıcı kurmadan; devralma sürüyorsa en çok `HostWaitTimeout` = 5 sn bekler, sonra `NodeUnavailableException` → istemci yeniden dener). Host yoksa `CellNotOwnedException(cell, ownerAddress)`; halka cell'i bu düğüme veriyor ama host henüz yoksa adres **null**'dur (kendine iletme döngüsü olmasın).
- `RouteLaneAsync(lane)` / `RouteLane` ([SeyirNode.cs:255](../../src/Seyir.Features/Node/SeyirNode.cs#L512)): halkadaki sahip başka düğümse `LaneRoute.Remote(adres)`; bu düğümse yalnızca üyelik tazeyse ve düğüm canlı üyeler arasındaysa `Local`, değilse `Unknown` (lane'i yeni sahibinin elinden kapmamak için).
- `BeginDrain()` ([SeyirNode.cs:225](../../src/Seyir.Features/Node/SeyirNode.cs#L272)): kapanışın ilk adımı; bkz. Akış 4.5.
- `HandOffAsync(ct)` ([SeyirNode.cs:278](../../src/Seyir.Features/Node/SeyirNode.cs#L471)) / `StoppingAsync`: düzgün kapanış; boşalt, cell'leri bırak, üyelikten çık, diğerlerine haber ver, `ShutdownLameDuck` kadar iletmeye devam et.
- `RefreshMembership()`: kapanan ya da katılan bir düğümün iç RPC'si üzerine `MembershipAgent.Nudge()` çağırır ve workflow kurallarını yeniden okutur.
- `Rules` / `RuleStore` / `RulesChangedAsync`: yürürlükteki ve kayıtlı workflow kuralları, değişikliğin diğer düğümlere bildirilmesi ([18](18-workflow-kurallari.md)). `WatchRulesAsync` kuralları her `RulePollInterval`'de ve dürtüldükçe okur. `Rules`, motorlara (`FlowMachineLimits.Rules`, `EngineOptions()`) ve lane'lere (`LaneOptions.Rules`) verilir: durdurma oralarda uygulanır.
- `HeldWorkflows` / `ParkedTasks` / `CountRunningAsync`: durdurma gözlemi (`CountRunningAsync` açık, yani çalışan ya da
  duraklatılmış workflow'ları sayar). İlk cell'in (`CellId(1)`) sahibi `CountHeldWorkflowsAsync` ile dakikada bir görünürlük deposunda sayar; diğer düğümlerde `HeldWorkflows` null'dır.
- `AnnounceJoinAsync` ([SeyirNode.cs:615](../../src/Seyir.Features/Node/SeyirNode.cs#L828)): düğüm ilk kez canlı görülünce diğerlerine `RefreshMembership` gönderir; halkada bu düğüme düşen cell'leri bir sonraki heartbeat'i beklemeden bırakırlar (aynı adla yeniden başlayan düğüm cell'leri geri alırken sahipsiz kalma kısalır).
- `ClusterIdAsync`: `cluster_id` küme ayarı (ilk soran yazar).
- `Snapshot()` / `HostedCells` / `LiveAddresses`: yönetim servisi ve `PeerClients` için salt okunur görüntüler.
- `MaxCellCount = 16_384` ([SeyirNode.cs:339](../../src/Seyir.Features/Node/SeyirNode.cs#L636)).

### `CellController` ([CellController.cs:13](../../src/Seyir.Features/Node/CellController.cs#L13))

Temporal'ın shard controller'ı. `Dictionary<CellId, CellHost>` ve durdurulmakta olanların listesini bir `Lock` altında tutar. `Reconcile(view, fresh)` ([CellController.cs:55](../../src/Seyir.Features/Node/CellController.cs#L55)) 1..cellCount için `mine = fresh && view.SelfLive && ring.OwnerOf(cell) == bu düğüm` hesaplar; benimse ve host yoksa `hostFactory(cell)` ile yeni `CellHost`, benim değilse host'u sözlükten çıkarıp `DisposeAsync`'i **arka planda** başlatır (asılı bir veritabanında host'un durması — işleyicilerin son silmeleri, uçuştaki yazılar — uzun sürebilir; sonraki kararları bekletmesin. Kod yorumu bunu "kira yazısı" diye anar, ama aşağıdaki nota bakın: bırakmada kiraya yazılmaz). `view.Version == 0` (henüz başarılı heartbeat yok) ise hiçbir şey yapmaz. Üyelik bayatsa (`fresh == false`) bütün cell'leri bırakır: diğer düğümler bu düğümün kaydının süresi dolunca devralacaktır.

### `CellHost` ([CellHost.cs:47](../../src/Seyir.Features/Node/CellHost.cs#L49))

Tek bir cell'in bu düğümdeki yaşamı (Temporal: shard context + shard'ın kuyruk işleyicileri). Kurucu hemen `Task.Run(RunAsync)` başlatır. Durum: `_engine`, `_context` (volatile), `_ready` (motoru bekleyen istekler için TCS, her kayıpta yenisiyle değiştirilir), `_stop` CTS.

- `RunAsync` ([CellHost.cs:94](../../src/Seyir.Features/Node/CellHost.cs#L100)): sonsuz döngü. `ShouldOwn(cell)` değilse `EligibilityPoll` = 100 ms (en çok `RetryDelay`) bekleyip yeniden bak (koşul bellekte okunur; katılan düğüm şemayı doğrular doğrulamaz cell'leri alsın, eski sahibi bıraktıktan sonra cell `RetryDelay` kadar sahipsiz kalmasın); değilse `AcquireAsync`. Devralma null dönerse (yarış kaybı ya da veritabanı hatası) üstel geri çekilme (`RetryDelay`'den başlayıp ikiye katlanır, en çok `MaxBackoff` = 30 sn). Başarılıysa `CellAcquired` olayı ve `RunOwnedAsync`. Kira kaybıyla dönerse önce `RetryDelay` kadar bekler: *diğer düğümlerin görüntüsü yakınsasın, cell yeni sahibinin elinden geri kapılmasın* ([CellHost.cs:120](../../src/Seyir.Features/Node/CellHost.cs#L129)). Beklenmeyen istisna host'u öldürmez (ölü host cell'i sahiplenip hiçbir şey çalıştırmazdı).
- `AcquireAsync` ([CellHost.cs:151](../../src/Seyir.Features/Node/CellHost.cs#L159)): düğüm geneli `AcquireGate` semaforunu (en çok 4 eşzamanlı devralma, Temporal: `AcquireShardConcurrency`) alır, **kapı alındıktan sonra** `ShouldOwn`'u yeniden sorar (beklerken görüntü değişmiş olabilir), sonra `CellContext.AcquireAsync` (epoch'u bir artırır; ayrıntı [04](04-cell-kuyruklar.md)).
- `RunOwnedAsync` ([CellHost.cs:176](../../src/Seyir.Features/Node/CellHost.cs#L184)): her devralmada **yeni** bir `FlowEngine` (boş önbellekle) ve beş işleyici kurar: `DispatchProcessor` (erteleyicisi `engine.DeferDispatchAsync`), `AlarmProcessor` (`FlowAlarmHandler`; batch işinin güncel uyanmasında `CellHostServices.BatchWakes.Wake(engine, flow, owned)` çağrılır, yürütücü cell bırakılınca `owned` ile iptal edilir, [16](16-batch.md)), `RelayProcessor` (`FlowRelayHandler` + düğümün relay taşıyıcısı), `CatalogProcessor` (`FlowCatalogHandler` ya da katalog yoksa `DiscardCatalogHandler`), `OutboundProcessor` (`NexusOutboundHandler`; yalnızca düğümde Nexus endpoint kaydı varsa, devre kesiciler düğümün bütün cell'lerinde ortak, [19](19-nexus.md) §4). `engine.DirectDispatch` spekülatif turn için dispatch sink'ine bağlanır; `engine.AfterWrite` işleyicilerin `Notify()`'ını çağırır (giden kuyruğunkini yalnızca cell'e en az bir giden çağrı yazılmışsa). Workflow kuralı kalkınca (`WorkflowRuleBook.Released`) alarm işleyicisi dürtülür: ertelediği alarmları beklemeden yeniden okusun ([18](18-workflow-kurallari.md)). Sonra motor yayımlanır (`_ready.TrySetResult`). `Task.WhenAny(her işleyici, cell.Released)` ile cell bırakılana ya da herhangi bir işleyici bitene kadar bekler; ardından **önce** `Unpublish()` (kaybedilmiş motor kimseye verilmesin), bellekteki query ve update bekleyenleri serbest bırakılır (`ReleaseQueries`/`ReleaseUpdates`: yeni sahipte yeniden denensinler), sonra işleyiciler iptal edilip beklenir. `await using (cell)` çıkışında `CellContext.DisposeAsync` çağrılır. Sahiplik sürerken biten işleyici hatadır (kuyruğunu bir daha kimse okumazdı): cell bırakılır, `CellAcquireFailed` olayı yazılır ve üstel geri çekilmeyle yeniden alınır. Geri çekilme ancak olağan bir dönüşten ya da `MaxBackoff`'tan uzun çalışmadan sonra başa döner: hemen yeniden düşen cell sıkı döngüye girmez.
- `EngineAsync` / `EngineIfRunning` / `RunningEpoch` / `IsRunning`: istek yolları ve yönetim görüntüsü için.
- `StopAsync` / `DisposeAsync`: `_stop` iptal, `_run` beklenir; istisna fırlatmaz.

> Not: Kod yorumları "DisposeAsync kirayı bırakır" der; `CellContext.DisposeAsync` ([CellContext.cs:570](../../src/Seyir.Core/Cells/CellContext.cs#L613)) aslında yalnızca bellekte `IsOwned = false` yapar, veritabanına bir "bırakma" yazmaz. Yeni sahip devralırken epoch'u zaten artırır. Devrin çabukluğu, kapanışta üyelik kaydının silinmesinden (`LeaveAsync`) ya da halka değişikliğinden gelir.

### `CellRing` ([CellRing.cs:24](../../src/Seyir.Cluster/Membership/CellRing.cs#L24))

Değişmez consistent hashing halkası; üyelik değişince yenisi kurulur, okuyucular kilitsizdir. Her üye `"{NodeId}#{v}"` (v = 0..127, `VirtualNodesPerMember = 128`) noktalarıyla XxHash64 üzerinden halkaya girer. Halkadaki yer yalnızca `NodeId`'ye bağlıdır (`SessionId`'ye değil): yeniden başlayan düğüm aynı cell'leri geri alır.
- `OwnerOf(CellId)` ([CellRing.cs:51](../../src/Seyir.Cluster/Membership/CellRing.cs#L51)): cell numarasının little-endian 4 baytının XxHash64'ü; ilk büyük-eşit noktanın sahibi (sarmalı).
- `OwnerOf(LaneKey)` ([CellRing.cs:63](../../src/Seyir.Cluster/Membership/CellRing.cs#L63)): `'L' | realm (16 bayt) | tür (1) | ad (UTF-8)` anahtarının hash'i. Lane'ler cell'lerden **bağımsız** dağılır (Temporal'da matching'in ayrı halkası gibi). Bayt sırası sabittir çünkü halka düğümler arası bir sözleşmedir.

İki aşamalı eşleme olduğuna dikkat: *flow → cell* sabit (`CellRouter`, `hash % cellCount`, [04](04-cell-kuyruklar.md)); *cell → düğüm* consistent hashing. Yeniden dengelemede flow'lar cell değiştirmez, yalnızca cell'ler düğüm değiştirir.

### `MembershipAgent` ([MembershipAgent.cs:49](../../src/Seyir.Cluster/Membership/MembershipAgent.cs#L49))

Ringpop'un veritabanı tabanlı karşılığı. Durum: süreç başına yeni `SessionId` (UUIDv7; sistemin bütün kimlikleri gibi, [05](05-flow-cekirdek.md)), `_sessionStart` (UTC tick), yayımlanan değişmez `State(View, Next TCS)`, `_lastSuccess` (son başarılı turun *başlangıç* monoton zaman damgası).
- `BeatAsync` ([MembershipAgent.cs:124](../../src/Seyir.Cluster/Membership/MembershipAgent.cs#L150)): `Ttl/3` süre sınırıyla (asılı çağrı kaydın süresini doldurmadan fark edilsin) `HeartbeatAsync` yazar; `false` dönerse aynı adla daha yeni bir oturum vardır → `MembershipSupersededException` olayı, `SelfLive = false` yayımlanır, döngü durur. Başarılıysa `ListLiveAsync` ile canlı üyeler okunur, `_lastSuccess = started` olur; üyeler son halkadakilerle aynıysa o halka kullanılır, değiştiyse yenisi kurulup yayımlanır (halka her heartbeat'te yeniden kurulmaz). Hata olayı bildirilir, son görüntü korunur. Her 30 turda bir (düğüme göre rastgele kaydırılmış) `PruneAsync` ile 1 saatten eski kayıtlar silinir.
- Heartbeat iş yükünün PostgreSQL havuzunu paylaşmaz (`SeyirHost.MembershipDataSource`, [12](12-host-gozlem-ui.md)): dolu bir iş havuzu sağlıklı düğümü ölü göstermesin. Test: `PostgresMultiNodeTests.A_node_stays_a_member_while_its_workload_connection_pool_is_exhausted`.
- `IsFresh` ([MembershipAgent.cs:84](../../src/Seyir.Cluster/Membership/MembershipAgent.cs#L84)): son başarılı turun başlangıcından beri geçen süre < `Ttl`. Başlangıç zaman damgası yazıdan *önce* alındığı için tutucudur: yerel tazelik, veritabanındaki kaydın süresinden önce biter (veritabanı saati ile monoton saat farkı ihmal edilirse).
- `Publish` ([MembershipAgent.cs:182](../../src/Seyir.Cluster/Membership/MembershipAgent.cs#L211)): üye kümesi (NodeId+Address+SessionId) ya da `SelfLive` değişmediyse yayımlamaz; değiştiyse `Version + 1` ve bekleyenleri uyandırır.
- `LeaveAsync` ([MembershipAgent.cs:168](../../src/Seyir.Cluster/Membership/MembershipAgent.cs#L197)): kaydı yalnızca oturum hâlâ bizimse siler (5 sn sınır) ve kendini içermeyen son görüntüyü yayımlar.
- `Nudge()` ([MembershipAgent.cs:138](../../src/Seyir.Cluster/Membership/MembershipAgent.cs#L138)): bekleyen heartbeat beklemesini hemen bitirir (her turdan önce yeni bir `_wake` TCS kurulur); ardışık dürtüler arasında en az `MinNudgeGap` = 100 ms beklenir (veritabanı sıcak döngüye girmesin). Kapanan düğümün `RefreshMembership` RPC'si bunu çağırır; böylece diğerleri halkayı 2 sn'lik heartbeat'i beklemeden günceller.
- Kurucu `Ttl >= 3 × HeartbeatInterval` şartını zorlar (tek kaçan heartbeat üyeliği oynatmasın).

### `MembershipWatch`, `LaneController`, `RoutedDispatchSink` ([LaneRouting.cs](../../src/Seyir.Features/Node/LaneRouting.cs))

- `MembershipWatch.RunAsync` ([LaneRouting.cs:157](../../src/Seyir.Features/Node/LaneRouting.cs#L163)): görüntü değiştikçe **ve** her `HeartbeatInterval`'da (tazelik görüntüyü değiştirmez, zamanla anlaşılır) uzlaştırma çağırır. `SeyirNode` bununla `cells.Reconcile` ve `laneController.Reconcile`'ı birlikte çalıştırır.
- `LaneController.Reconcile` ([LaneRouting.cs:120](../../src/Seyir.Features/Node/LaneRouting.cs#L126)): artık yerel olmayan lane'leri kapatır (bekleyen poll'lar boş döner, yeniden poll yeni sahibe gider); görüntü değiştiyse kalanlara `Lane.Refresh()` (sahipliği epoch'la yeniden doğrula), değişmediyse `LaneRecheckInterval` (10 sn) aralığında `Lane.Recheck()` (store'u yeniden oku; bayat halkalı bir düğümün o arada yazdığı iş boşta beklemesin). Ayrıca boştaki sticky lane'leri temizler. Lane'in kendi epoch fence'i [Lane'ler](07-lanes-workers.md) sayfasındadır.
- `RoutedDispatchSink` ([LaneRouting.cs:62](../../src/Seyir.Features/Node/LaneRouting.cs#L68)): dispatch kuyruğunun çıkışı. Lane yerelse `lane.OfferAsync`, uzaksa `peers.OfferAsync`, sahip bilinmiyorsa `LaneUnavailableException`. Sticky kayıtta önce sticky lane denenir; `StickyUnavailableException`/`LaneLostException` olursa kayıt "unstick" edilip normal kuyruğa verilir (Temporal: `StickyWorkerUnavailable`). Sticky sahibine *ulaşılamaması* ise işleyiciye bırakılır (bkz. [04](04-cell-kuyruklar.md) `DispatchProcessor`).

### `IPeerNodes` ve `PeerClients` ([LaneRouting.cs:17](../../src/Seyir.Features/Node/LaneRouting.cs#L17), [PeerClients.cs:32](../../src/Seyir.Features/WorkflowApi/PeerClients.cs#L32))

`IPeerNodes` düğümün taşıma bilmeden kullandığı porttur (mimari testle zorlanır): `OfferAsync` (dispatch kaydını lane sahibine), `StartAsync` (işi flow sahibinde başlat), `DeliverAsync` (relay teslimi), varsayılan gövdeli `RefreshMembershipAsync` (kapanan düğüm ayrıldıktan sonra diğerlerine üyeliği yeniden okumalarını söyler). `PeerClients` bunu Grpc.Net.Client ile uygular ve ek olarak SDK isteklerini iletir (`ForwardAsync`), query'leri taşır (`QueryAsync`, `ReadQueryHistoryAsync`) ve yönetim görüntüsü ister (`DescribeNodeAsync`).

- Kanal adres başına bir kez kurulur (`Lazy<Peer>`, `GetOrAdd` yarışında fazladan kanal sızmasın). `SocketsHttpHandler`: `EnableMultipleHttp2Connections`, 5 dk boşta bağlantı, 30 sn keep-alive ping, 5 sn bağlantı süresi; mesaj sınırı 64 MB (tam history yanıtları için) ([PeerClients.cs:102](../../src/Seyir.Features/WorkflowApi/PeerClients.cs#L102)). Düz metin HTTP/2 (TLS yok).
- Yeni bir adres görüldüğünde `Retain(liveAddresses())` üye olmayan adreslerin kanallarını havuzdan çıkarır; kanal hemen değil `RetiredChannelGrace` = 2 dk sonra kapatılır (uçuştaki long poll `Cancelled` ile kesilmesin).
- İç işaret başlıkları: `seyir-forwarded-by` (ileten düğüm adı; iletilmiş istek bir daha iletilmez) ve `seyir-partition` (poll bölümünü ilk düğüm seçer). `IsInternal` bağlantının **gerçek yerel portuna** bakar (istemcinin yazdığı Host'a değil); `IsForwarded` = iç port + başlık. SDK portundan gelen `seyir-*` başlıkları etkisizdir ve iletimde kopyalanmaz (`IsApplicationHeader`).
- Süre sınırları: `OfferTimeout` 30 sn (senkron eşleşmede teslimin içinden başlatma çağrılır), `StartTimeout` 10 sn (poll'un kalan süresi − 2 sn güvenlik payıyla kısaltılır; sığmıyorsa hiç denenmez), `DeliverTimeout` 10 sn, istemci süre sınırı vermediyse iletimde 2 dk.
- Hata çevirisi: `IsUnreachable` ([PeerClients.cs:412](../../src/Seyir.Features/WorkflowApi/PeerClients.cs#L442)) `Unavailable`, `DeadlineExceeded`, `Unimplemented` (karışık sürüm), `ResourceExhausted`, `Aborted`, istemci iptal etmediği hâlde `Cancelled`, `HttpRequestException`, `ObjectDisposedException`'ı **geçici** sayar → `LaneUnavailableException` / `TaskStartUnavailableException` / `RelayUnavailableException`. `OfferAsync`'te `ResourceExhausted` → `LaneBusyException`, sticky'de `FailedPrecondition` → `StickyUnavailableException`. Kalıcı hatalar (InvalidArgument, Internal…) olduğu gibi yükselir ve park kararına girebilir.
- `ForwardAsync` ([PeerClients.cs:153](../../src/Seyir.Features/WorkflowApi/PeerClients.cs#L153)): süre sınırı, iptal ve uygulama başlıklarını korur; karşı düğümün `RpcException`'ını durum kodu, mesajı ve uygulama/binary trailer'larıyla (ör. `grpc-status-details-bin` içindeki `WorkflowExecutionAlreadyStarted`) aynen yeniden atar; bağlantı sorunu ya da istemci kaynaklı olmayan `Cancelled` → `Unavailable`.
- `RefreshMembershipAsync` ([PeerClients.cs:387](../../src/Seyir.Features/WorkflowApi/PeerClients.cs#L397)): en iyi çaba, 1 sn süre sınırı; ulaşılamama ve iptal hataları yutulur (karşı taraf zaten bir sonraki heartbeat'te görür).
- `StartAsync` poller'ın iptalini **geçirmez** ([PeerClients.cs:245](../../src/Seyir.Features/WorkflowApi/PeerClients.cs#L248)): sahipte başlamış bir iş yarıda kesilirse kimseye verilmeden zaman aşımına düşerdi.

### `NodeServiceEndpoint` ([NodeServiceEndpoint.cs:19](../../src/Seyir.Features/WorkflowApi/NodeServiceEndpoint.cs#L19))

Temporal'daki matching `AddTask` ve history `RecordTaskStarted`'ın karşılığı olan iç servis. Her RPC önce `RequireInternal` (iç port değilse `PermissionDenied`). İlke: bu düğüm istenen lane'in ya da cell'in sahibi değilse istek **yerine getirilmez ve iletilmez**, `Unavailable` döner; çağıran işi kuyrukta tutup yeniden dener.
- `OfferTask` ([:24](../../src/Seyir.Features/WorkflowApi/NodeServiceEndpoint.cs#L24)): tanınmayan iş türü (daha yeni bir gönderen) → `Unimplemented`; gönderenin `PeerClients.OfferAsync`'i bunu `LaneBusyException`'a çevirir: yalnızca o iş ertelenir, task queue bekleme süresine alınmaz (park yok). `RouteLaneAsync(key).IsLocal` değilse `Unavailable` (lane'i burada açmak doğru sahibin epoch'unu fence'lerdi). Sticky lane işi alamıyorsa `FailedPrecondition`, `LaneBusyException` → `ResourceExhausted`.
- `StartTask` ([:68](../../src/Seyir.Features/WorkflowApi/NodeServiceEndpoint.cs#L68)): `EngineForAsync` (sahip değilse `CellNotOwnedException` → `Unavailable`), sonra `FlowTaskStarter.StartAsync` çağıranın iptaline bağlı olmadan, `StartLimit` = 10 sn ile. Aynı poll istek kimliğiyle tekrar idempotenttir (README). Run bir workflow kuralıyla durduruluyorsa (`TaskHeldException`) `Unavailable` ile `seyir-held` trailer'ı döner; `PeerClients.StartAsync` onu yeniden `TaskHeldException`'a çevirir ve lane işi park eder. Eski sürüm gönderen bunu sıradan `Unavailable` sayar.
- `Deliver` ([:105](../../src/Seyir.Features/WorkflowApi/NodeServiceEndpoint.cs#L111)): relay işini hedef cell'in motorunda uygular (`RelayTarget.ApplyAsync`). Tanınmayan teslim türü → `Unimplemented` (gönderen `RelayUnavailableException` → `DeferLink`).
- `OfferQuery` ([:132](../../src/Seyir.Features/WorkflowApi/NodeServiceEndpoint.cs#L138)), `ReadQueryHistory` ([:179](../../src/Seyir.Features/WorkflowApi/NodeServiceEndpoint.cs#L223)): kalıcı olmayan query görevleri.
- `DescribeNode`: `SeyirNode.Snapshot()`'ın tel biçimi.
- [`OfferNexus`](../../src/Seyir.Features/WorkflowApi/NodeServiceEndpoint.cs#L185): Nexus görevini yerel lane'e verip worker'ın cevabını bekler. Lane burada değilse `Unavailable`, sınır doluysa `ResourceExhausted`; süre aşımı hata değil `timeout` sonucudur ([19](19-nexus.md) §3).
- `RefreshMembership` ([:279](../../src/Seyir.Features/WorkflowApi/NodeServiceEndpoint.cs#L285)): `SeyirNode.RefreshMembership()` (üyeliği hemen yeniden oku). Eski sürüm düğüm `Unimplemented` döner; gönderen bunu yutar.
- `IsTransient` ([:314](../../src/Seyir.Features/WorkflowApi/NodeServiceEndpoint.cs#L341)): `CellNotOwnedException`, `NodeUnavailableException`, `CellLostException`, `LaneLostException`, `LaneUnavailableException`, `TaskStartUnavailableException`, `TimeoutException`, `CommitOutcomeUnknownException`, `OperationCanceledException`, `RelayUnavailableException` → `Unavailable`. Bu küme yerel dispatch'in geçici saydıklarıyla aynı tutulmalıdır (yoksa uzaktaki geçici bir hata sağlıklı işi park ettirirdi).

### `ClusterFormat` ([ClusterFormat.cs:12](../../src/Seyir.Features/Node/ClusterFormat.cs#L12))

Veritabanına uygulanmış en yüksek şema adımını (`AppliedVersion`) ve bundan türeyen **biçim düzeyini** (`Level` = uygulanmış en yüksek *contract* adımı) tutar. `Observe` yalnızca yükseltir (CAS döngüsü). `Supports(level)`: kalıcı verisini eski düğümlerin yanlış okuyacağı özellikler düzey gelene kadar `WorkflowServiceEndpoint.RequireFormat` ile `FailedPrecondition` döner (Temporal'daki "bütün host'lar yükseltilince açın" bayraklarının kendiliğinden işleyen karşılığı). Kod yorumuna göre şu an kapılı bir özellik yok ([WorkflowServiceEndpoint.cs:579](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L585)). `Observe`'u `Seyir.Server` açılışta ve şema izleyicisinde çağırır ([SeyirHost.cs:595](../../src/Seyir.Server/SeyirHost.cs#L699)); migration ayrıntısı [Persistence](10-persistence.md) ve [Host](12-host-gozlem-ui.md) sayfalarında.

### `NamespacePurger` ([NamespacePurger.cs:26](../../src/Seyir.Features/Node/NamespacePurger.cs#L26))

Silinen namespace'lerin kayıtlarını temizler (Temporal: reclaim resources). Düğüm başına bir döngü (`RunAsync`, `interval` ya da `Wake()` ile). Bir tur (`TickAsync`, [:80](../../src/Seyir.Features/Node/NamespacePurger.cs#L80)):
1. Bütün bekleyen namespace'ler için bu düğümdeki lane'ler kapatılır (`lanes.RemoveRealm`) ve bu düğümün cell'lerinde realm kalıcı olarak kapatılır (`engine.CloseRealmAsync` → cell kira durumuna yazılır, sonraki sahipler devralır; [04](04-cell-kuyruklar.md)).
2. Kapatılan her (realm, cell) için `PurgeRealmStepAsync(ns, StepBatches = 20)`; `Done` olunca `catalog.MarkCellPurgedAsync`; iş kaldıysa tur sonunda `Wake()`.
3. Yalnızca **cell 1'in sahibi** son adımı yapar (`FinalStepCell`): bekleme süresi dolmuş ve bütün cell'ler bitmişse görünürlük kayıtları ve lane işleri `VisibilityBatch` = 2000'lik partilerle silinir, namespace temizlendi işaretlenir. Tek düğüm yapsın diye: Postgres'te kilit beklemesi ve deadlock olmasın. Aynı düğüm kaldırılmış search attribute sütunlarını da temizler (`ScrubAsync`, `ScrubSettle` süresinden sonra).
Her adım `IsolatedAsync` ile sarılır: bir namespace'in/cell'in hatası `NamespacePurgeFailed` olayı olur, diğerlerini durdurmaz. Namespace yaşam döngüsü: [Görünürlük ve namespace](08-gorunurluk-namespace.md).

### `IMembershipStore`, `IClusterSettingsStore` ([MembershipStore.cs](../../src/Seyir.Core/Ports/MembershipStore.cs))

- `HeartbeatAsync(MemberHeartbeat)` ([:31](../../src/Seyir.Core/Ports/MembershipStore.cs#L31)): kaydı ekler/tazeler; canlılık **yalnızca veritabanının saatiyle** hesaplanır (`expires_at = db_now + ttl`), düğüm saat kayması halkaları ayırmasın. Aynı adla daha yeni başlamış (`SessionStartTicks` büyük) bir oturum kayıtlıysa yazmaz, `false` döner. SQLite uygulamasında süresi dolmuş kayıt oturum önceliğine bakılmadan alınır (düğüm saati geri gitmiş olabilir) ([SqliteMembershipStore.cs:28](../../src/Seyir.Persistence.Sqlite/SqliteMembershipStore.cs#L28)).
- `ListLiveAsync`: süresi dolmamış kayıtlar, `NodeId` ordinal sırasıyla. `LeaveAsync(nodeId, sessionId)`: yalnızca oturum eşleşirse siler. `PruneAsync`.
- `IClusterSettingsStore.GetOrInitAsync(name, proposed)`: yarışta ilk yazan kazanır. Kullanılan anahtarlar: `cell_count`, `cluster_id`. `GetAsync` ve `CompareAndSetAsync(name, expected, value)` çalışırken değişen tek ayar olan `workflow_rules` içindir ([18](18-workflow-kurallari.md)).
- Nexus endpoint'leri ayrı porttadır (`INexusEndpointStore`, isteğe bağlı kurucu parametresi; verilmezse `SeyirNode.NexusEndpoints` null). Düğüm listeyi yalnızca kullanınca okur; `RefreshMembership` haberi onu da geçersiz kılar ([19](19-nexus.md)).

### `INodeEvents` ([NodeEvents.cs:10](../../src/Seyir.Core/Ports/NodeEvents.cs#L10))

Çekirdeğin loglama/metrik kitaplığı bilmeden bildirdiği olaylar: `CellAcquired`, `CellLost`, `LeaseRenewalFailed`, `CellAcquireFailed`, `QueueProcessorFailed`, `TaskParked`, `MembershipChanged`, `MembershipFailed` ve varsayılan gövdeli `CellReleased` (cell düzgün kapanışla bırakıldı; sahipsiz kalma süresini ölçmek için), `NamespacePurgeFailed`, `JournalTreesScavenged`, `JournalScavengeFailed`, `NamespacePurged`, `TaskTokenNamespaceMismatch` (görev jetonlu RPC'de istekteki namespace jetonunki değil; API katmanı `SeyirNode.Events` üzerinden bildirir, [11](11-api.md)). Uygulamalar hızlı olmalı ve istisna atmamalı (sıcak yoldadır). Sunucuda `LoggingNodeEvents` bağlanır ([SeyirHost.cs](../../src/Seyir.Server/SeyirHost.cs)); ayrıntı [12](12-host-gozlem-ui.md).

## 4. Akışlar

### 4.1 Düğüm açılışı

`ExecuteAsync` ([SeyirNode.cs:341](../../src/Seyir.Features/Node/SeyirNode.cs#L638)):

```mermaid
sequenceDiagram
    participant Host as ASP.NET host
    participant N as SeyirNode
    participant S as IClusterSettingsStore
    participant M as MembershipAgent
    participant DB as IMembershipStore
    participant W as MembershipWatch
    participant C as CellController
    participant H as CellHost
    Host->>N: StartAsync, ExecuteAsync
    N->>S: GetOrInitAsync cell_count
    S-->>N: kayıtlı ya da önerilen değer
    Note over N: CellRouter, MembershipAgent, LaneRegistry,<br/>LaneController, RoutedDispatchSink,<br/>CellHostServices, CellController kurulur
    N->>N: _ready.TrySetResult, bekleyen istekler açılır
    par heartbeat döngüsü
        loop her HeartbeatInterval
            M->>DB: HeartbeatAsync
            M->>DB: ListLiveAsync
            M-->>W: yeni MembershipView, Version+1
        end
    and uzlaştırma
        loop görüntü değişince ya da her HeartbeatInterval
            W->>C: Reconcile view, fresh
            C->>H: new CellHost, bana düşen cell
            W->>W: LaneController.Reconcile
        end
    and şema yeniden denetimi
        N->>N: VerifySchemaAfterJoinAsync
    end
    H->>H: ShouldOwn, AcquireGate, CellContext.AcquireAsync
    H->>H: FlowEngine ve işleyiciler, motor yayımlanır
```

Ayrıntılar:
- `ReadCellCountAsync` ([:592](../../src/Seyir.Features/Node/SeyirNode.cs#L949)): seçenek 1..16384 dışındaysa yazmadan `ClusterConfigurationException` (geçersiz değer küme ayarına yazılsaydı bütün düğümler kalıcı olarak başlamazdı). Veritabanı hatasında 1 sn'den 30 sn'ye geri çekilir. Kayıtlı değer bozuksa düğüm başlamaz. **Mevcut kümede kayıtlı değer geçerlidir**, seçenek yok sayılır.
- `ShouldOwn(cell)` ([:358](../../src/Seyir.Features/Node/SeyirNode.cs#L655)) = şema doğrulandı ∧ workflow kuralları okundu ∧ `agent.IsFresh` ∧ `View.SelfLive` ∧ halka sahibi bu düğüm. `CellHost` her devralma denemesinden önce bunu sorar.
- Lane'ler cell host'larından önce kurulur; `controller` bir `StrongBox` içinde, denetleyici kurulana kadar hiçbir host çalışmaz.
- `VerifySchemaAfterJoinAsync` ([:554](../../src/Seyir.Features/Node/SeyirNode.cs#L911)): üyelik kaydı tazelenince şemayı migration kilidi altında yeniden denetler; geçerse `schemaVerified = true`. Tazelik kaybolursa bayrak `false` olur ve tazelik dönünce yeniden denetlenir: o arada başka bir düğüm bu düğümü canlı görmeyip contract adımı uygulamış olabilir. Uyumsuzlukta istisna düğümü durdurur.
- İlk başarılı heartbeat'e kadar `View.Version == 0`: `CellController` hiçbir şey yapmaz, `RouteLane` `Unknown` döner (halka boş).
- Heartbeat döngüsü kendiliğinden biterse (aynı adla daha yeni süreç) `MembershipSupersededException` atılır; `BackgroundService` hatası uygulamayı durdurur ([:440](../../src/Seyir.Features/Node/SeyirNode.cs#L792)).
- Ayrıca: `NamespacePurger` (katalog varsa) ve journal scavenger (`JournalScavengeInterval`, varsayılan 6 sa, %10 rastgele kayma; sahip olunan her motorda `ScavengeJournalAsync`) başlatılır.

### 4.2 Cell sahipliğinin edinilmesi ve devri (yeniden dengeleme)

Yeni bir düğüm (C) katıldığında ya da biri ayrıldığında halka değişir. Her düğüm değişikliği **kendi** heartbeat'inde (en geç `HeartbeatInterval` = 1 sn sonra; ayrılan ya da katılan düğüm `RefreshMembership` ile haber verdiyse hemen) görür; bu yüzden kısa bir süre görüntüler ayrışır.

```mermaid
sequenceDiagram
    participant C as Yeni düğüm C
    participant DB as Veritabanı
    participant A as Eski sahip A
    participant SDK as İstemci
    C->>DB: HeartbeatAsync, ListLiveAsync
    Note over C: Görüntü: cell 5 artık C'nin
    C->>DB: CellContext.AcquireAsync, epoch 7 -> 8
    Note over A: A henüz eski görüntüde, cell 5 motoru açık
    SDK->>A: StartWorkflow, flow cell 5'te
    A->>DB: flow yazısı, koşul epoch 7
    DB-->>A: LeaseLost
    A->>A: MarkLostAsync, IsOwned=false, işleyiciler durur
    A-->>SDK: Unavailable, yeniden dene
    A->>DB: HeartbeatAsync, ListLiveAsync
    Note over A: Görüntü değişti, Reconcile cell 5 host'unu durdurur
    SDK->>A: StartWorkflow yeniden
    A->>A: EngineForAsync, CellNotOwnedException owner=C
    A->>C: ForwardAsync, seyir-forwarded-by=A
    C-->>A: yanıt
    A-->>SDK: yanıt
```

Önemli noktalar:
- **Devralma "kapma"dır**: `CellContext.AcquireAsync` kayıttaki epoch'u okuyup bir artırır; eski sahibin rızası gerekmez. Cell kirasının süresi yoktur ve periyodik olarak yenilenmez; düğümün canlılığı üyelik TTL'iyle anlaşılır. Eski sahibin bundan sonraki her fence'li yazısı (flow, kuyruk silme, park, realm kapatma) reddedilir ve eski sahip cell'i bırakır. Ayrıntı [04](04-cell-kuyruklar.md).
- Eski sahip **yeniden kapmasın** diye üç önlem vardır: (1) kira yenilemesi beklenen epoch olarak her zaman *bellekteki* değeri kullanır, kayıttakini değil (yenileme yeni sahipten çalamaz); (2) kayıptan sonra `CellHost` `RetryDelay` = max(2×heartbeat, 500 ms) = varsayılan 4 sn bekler; (3) `ShouldOwn` her denemede ve devralma kapısı alındıktan sonra yeniden sorulur. (2) bir zamanlama sezgisidir: görüntüsü bu sürede yakınsamayan bir düğüm cell'i geri kapabilir; doğruluk yine epoch fence'le korunur, yalnızca boşa yazı reddi olur.
- Eski sahipte bu pencerede yapılan istekler: yazılar `CellLost`/`CellLostException` döner, uç nokta `Unavailable` çevirir ([WorkflowServiceEndpoint.cs:1540](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L1584)), SDK yeniden dener. Bellekte bekleyen query ve kabul edilmemiş update'ler serbest bırakılır; istemci `Unavailable` alır (README "Bilinen eksikler").
- Kuyruklar: yeni sahibin işleyicileri `QueueKey.Min`'den, zorunlu okumayla başlar; eski sahibin silemediği her şey yeniden işlenir (en az bir kez; işleyiciler tekrara dayanıklıdır).
- Lane'ler ayrı halka anahtarlarıyla ayrı el değiştirir; `LaneController` yerel olmayanları kapatır, kalanları `Refresh` eder.

### 4.3 İstek yönlendirme: hangi düğüm neye bakar?

| İstek türü | Anahtar | Sahip | Yanlış düğüme gelirse |
| --- | --- | --- | --- |
| Flow'a bağlı SDK RPC'leri (Start, Signal, Describe, Respond*, History…) | `CellRouter.Route(realm, flowId)` → cell | `CellController`'da host'u olan düğüm (halkaya göre) | `EngineForAsync` → `CellNotOwnedException(owner)` → `ForwardToOwnerException` → `PeerClients.ForwardAsync` ([WorkflowServiceEndpoint.cs:1504](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L1548)). Adres yoksa ya da istek zaten iletilmişse `Unavailable` (iç adres istemciye sızmaz). |
| Poll (workflow/activity) | `LanePartitions.KeyOf(realm, taskQueue, kind, partition)` | `CellRing.OwnerOf(LaneKey)` | Bölüm ilk düğümde seçilir, `seyir-partition` başlığıyla sahibe iletilir ([WorkflowServiceEndpoint.cs:1341](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L1365)). Sahip bilinmiyorsa ya da istek zaten iletilmişse 1 sn bekleyip **boş** yanıt (SDK yeniden poll eder). Düğüm drain'deyse hemen boş. |
| Dispatch (cell → lane) | dispatch kaydından `LaneRegistry.KeyOf` | lane sahibi | `RoutedDispatchSink` → `peers.OfferAsync` → `NodeServiceEndpoint.OfferTask`; alıcı sahip değilse `Unavailable` → `LaneUnavailableException` → task queue bekleme süresine, iş alarmla ertelenir ([04](04-cell-kuyruklar.md)). |
| İş başlatma (lane → flow) | kayıttan `FlowRef` → cell | cell sahibi | `FlowTaskStarter` yerel motoru (`EngineIfRunning`) dener; yoksa `StartRemoteAsync` ([SeyirNode.cs:366](../../src/Seyir.Features/Node/SeyirNode.cs#L663)) → `peers.StartAsync` → `NodeServiceEndpoint.StartTask`. Sahip bilinmiyor ya da cell burada devralınıyorsa `TaskStartUnavailableException`: iş lane backlog'unda kalır. |
| Relay (dış signal/iptal, child başlatma, kapanış bildirimi) | `Delivery.RealmId` + `FlowId` → cell | hedef cell sahibi | Düğümdeki `DeliverAsync` ([SeyirNode.cs:385](../../src/Seyir.Features/Node/SeyirNode.cs#L682)): yerel host varsa motorda uygula (devralınıyorsa `RelayUnavailableException`), yoksa `peers.DeliverAsync`. Geçici hatada kaynak run'da `DeferLink` (geri çekilmeli yeniden deneme). |
| Worker heartbeat / worker kaydı | `SeyirNode.WorkerRegistryLane(realm)` (lane açılmaz) | o anahtarın halka sahibi | İletilir. |
| Nexus görevi | lane anahtarı (`LaneKind.Nexus`) | lane sahibi | [`SeyirNode.OfferNexusAsync`](../../src/Seyir.Features/Node/SeyirNode.cs#L523) → `PeerClients.OfferNexusAsync` → `OfferNexus`; cevap jetondaki lane'in sahibine iletilir ([19](19-nexus.md)). |
| Query | lane anahtarı (sticky ya da normal) | lane sahibi | `PeerClients.QueryAsync` → `OfferQuery`; history flow sahibinden `ReadQueryHistory` ile. Ayrıntı [06](06-flow-ozellikler.md), [11](11-api.md). |

İletim kuralları ([src/Seyir.Features/README.md](../../src/Seyir.Features/README.md)): yönlendirme her handler'da yerel yan etkiden önce yapılır; iletilen istek bir daha iletilmez (döngü yok); süre sınırı, iptal ve uygulama başlıkları korunur.

```mermaid
sequenceDiagram
    participant SDK as SDK
    participant B as Düğüm B, SDK'nın bağlandığı
    participant A as Düğüm A, cell sahibi
    SDK->>B: SignalWorkflowExecution
    B->>B: EngineForAsync, cell 3 host'u yok
    B->>B: CellNotOwnedException owner=A
    B->>A: ForwardAsync, iç port, seyir-forwarded-by=B
    alt A sahip
        A->>A: EngineForAsync, motor
        A-->>B: yanıt ya da hata ve trailer'lar
    else A artık sahip değil
        A->>A: CellNotOwnedException ve IsForwarded
        A-->>B: Unavailable
    end
    B-->>SDK: aynen döner
```

### 4.4 Düğüm düşmesi (çökme ya da ağ bölünmesi)

**Çökme** (B süreci aniden ölür, kaydını silemez):

1. B'nin son heartbeat'i `expires_at = db_now + Ttl` (5 sn) yazmıştı. Kayıt bu süre dolana kadar canlı görünür.
2. Bu sürede B'ye iletilen istekler bağlantı kuramaz: `ForwardAsync` → `Unavailable`; dispatch → `LaneUnavailableException` (task queue bekleme süresine, iş alarmla ertelenir); `StartAsync` → `TaskStartUnavailableException` (iş backlog'da kalır); relay → `RelayUnavailableException` (`DeferLink`). Hiçbir iş kaybolmaz; kuyruk kayıtları ancak teslim kabul edilince silinir.
3. Kayıt süresi dolunca diğer düğümlerin bir sonraki `ListLiveAsync`'i B'yi göstermez (≤ `Ttl` + `HeartbeatInterval` ≈ 6 sn). Görüntü değişir, `Reconcile` yeni sahip düğümlerde `CellHost` başlatır; en çok 4'er eşzamanlı devralma (`AcquireConcurrency`).
4. Yeni sahip epoch'u artırır, yeni `FlowEngine` önbelleği boş başlar, işleyiciler kuyruğu baştan okur. B'nin lane'leri halkada başka düğümlere düşer; kalıcı backlog store'dan yüklenir. Sticky kuyruklar bellekteydi: içindeki işler sticky süresi dolunca (ScheduleToStart alarmı) normal kuyruğa geçer (README).

**Bölünme/donma** (B yaşıyor ama veritabanına ulaşamıyor ya da duraklamış):

- B'nin heartbeat'leri başarısız olur; `IsFresh` son başarılı turun başlangıcından `Ttl` sonra `false` olur. `MembershipWatch` her heartbeat aralığında (1 sn) `Reconcile(view, fresh: false)` çağırır → `CellController` **bütün** cell'leri bırakır, `LaneController` bütün lane'leri kapatır, `RouteLane` `Unknown` döner.
- `_lastSuccess` yazıdan önceki zamanı tuttuğu için B'nin kendi tazeliği genellikle veritabanındaki kaydından önce biter. Yine de saatler/duraklamalar yüzünden çakışma olursa yazıları epoch fence ayırır.
- Kodda görülen sınır: salt okumalar (`FlowEngine.ReadAsync`) yalnızca bellekteki `IsOwned`'a bakar; B devredildiğini henüz fark etmediyse bu pencerede önbellekten bayat okuma yapabilir. Bazı olumsuz cevaplar (ör. "bayat", "kapalı") vermeden önce motor `AssertOwnedAsync` ile store'u yoklar ([FlowEngine.cs:920](../../src/Seyir.Core/Flows/FlowEngine.cs#L998)); genel okumalar için böyle bir yoklama görülmedi. Alarmlar bu yoklamayı yapmaz (`FireAlarmAsync`): olumsuz cevapla alarm silinir ve silme epoch'la korunur.
- B yeniden ulaşınca heartbeat yazar; aynı oturum olduğu için kabul edilir, tazelik döner, `VerifySchemaAfterJoin` yeniden çalışır, cell'ler halkaya göre yeniden alınır.
- Aynı `NodeId` ile yeni bir süreç başlatıldıysa eski sürecin heartbeat'i `false` döner → eski süreç `MembershipSupersededException` ile kapanır.

Bu senaryonun düzgün kapanış hâli `MultiNodeTests.Running_workflow_continues_on_the_surviving_node_after_its_owner_leaves` ve `ClusterNodeTests.Cells_are_split_between_nodes_and_taken_over_when_one_stops` ile sınanır; **ani çökme (kayıt silinmeden TTL ile düşme) için düğüm düzeyinde bir test görülmedi** (`MembershipAgentTests.Member_without_heartbeats_drops_out_after_the_ttl` yalnızca üyelik katmanını sınar).

### 4.5 Düzgün kapanış

```mermaid
sequenceDiagram
    participant Life as Host
    participant N as SeyirNode
    participant C as CellController
    participant M as MembershipAgent
    participant P as Diğer düğümler
    participant K as Kestrel
    Life->>N: ApplicationStopping, BeginDrain
    N->>N: _draining.Cancel, poll'lar ve history long poll'u boş döner, health NOT_SERVING
    Life->>N: StoppingAsync, HandOffAsync
    N->>N: heartbeat, watch, verify, purger, scavenger durur
    N->>N: sticky işler normal kuyruğa
    N->>C: DisposeAsync, her CellHost durur, CellReleased
    N->>M: LeaveAsync, üyelik kaydı silinir
    N->>P: RefreshMembership, halkayı hemen yeniden okurlar ve devralırlar
    N->>N: ShutdownLameDuck (2 sn), gelen istekler yeni sahiplere iletilir
    Life->>K: StopAsync, bağlantı kabulü biter
    Life->>N: StopAsync, _stopped=true, _runtime=null
```

Sıra bilinçlidir ([SeyirNode.cs:508](../../src/Seyir.Features/Node/SeyirNode.cs#L735)):
- Önce cell'ler bırakılır, **sonra** üyelikten çıkılır; aksi hâlde diğerleri boşaltma bitmeden cell'leri devralırdı.
- Bütün bunlar `IHostedLifecycleService.StoppingAsync`'te, yani host'un hiçbir `StopAsync`'i (uygulama sunucusununki dahil) çalışmadan yapılır. Eskiden önce Kestrel duruyor, açık history long poll'ları (20 sn) beklenirken düğüm cell'lerin sahibi ama ulaşılamaz kalıyordu (R0 ölçümü: kapanış başına ~20 sn kesinti).
- Ayrıldıktan sonra diğer düğümlere `RefreshMembership` gönderilir; devir bir sonraki heartbeat'i beklemez.
- Boşaltma, bu düğümün başka düğümlere *ilettiği* uzun beklemeleri de bitirir (`RoutedLongPollAsync`, [11](11-api.md)); yoksa Kestrel'in durması sahibi başka düğümde olan history beklemelerini beklerdi.
- `ShutdownLameDuck` boyunca iki port da açıktır; bırakılmış cell'e gelen istek `CellNotOwnedException` ile halkadaki yeni sahibe iletilir, yük dengeleyici de health'in NOT_SERVING olduğunu görüp düğümü çıkarır. Bu sürede `ExecuteAsync` heartbeat döngüsünün bitmesini `MembershipSuperseded` saymaz.
- Host'un kapanış süresi (`Seyir:ShutdownTimeout`, varsayılan 25 sn) dolarsa ya da `HandOffAsync` hiç çalışmadıysa (testler, hata) eski sıra uygulanır: önce `_stopped`, sonra aynı ayrılma adımı.

`BeginDrain` `ApplicationStopping`'e bağlıdır ([SeyirHost.cs:453](../../src/Seyir.Server/SeyirHost.cs#L538)). `Respond*` çağrıları `_stopped` olana kadar kabul edilir.

### 4.6 CellHost durum makinesi

```mermaid
stateDiagram-v2
    [*] --> Bekliyor
    Bekliyor --> Bekliyor : ShouldOwn false, EligibilityPoll
    Bekliyor --> Devraliyor : ShouldOwn true
    Devraliyor --> GeriCekilme : null ya da hata
    GeriCekilme --> Bekliyor : backoff x2, en çok 30 sn
    Devraliyor --> Calisiyor : CellContext alındı, motor yayımlandı
    Calisiyor --> KayipBekleme : cell.Released
    Calisiyor --> GeriCekilme : sahiplik sürerken bir işleyici bitti
    KayipBekleme --> Bekliyor : RetryDelay
    Calisiyor --> Durdu : StopAsync
    Bekliyor --> Durdu : StopAsync
    Durdu --> [*]
```

## 5. Durum, invariant'lar ve eşzamanlılık

- **Halka tavsiyedir, epoch kesindir.** Hiçbir bileşen "halka bana veriyor" diye yazmaz; her kalıcı yazı epoch koşulu taşır.
- **Bayat üyelikle yeni sahiplik kararı verilmez**: `ShouldOwn`, `CellController.Reconcile` ve `RouteLane` hepsi `IsFresh ∧ SelfLive` ister.
- `MembershipAgent.BeatAsync` eşzamanlı çağrılmamalıdır (tek yazar: `RunAsync`). `View` tek yazarla yayımlanan değişmez bir nesnedir; okuyucular kilitsiz.
- `CellController` sözlüğü `Lock` altında; `Reconcile` yalnızca `MembershipWatch` döngüsünden çağrılır. Durdurma arka planda sürer; `Hosts()` durdurulmakta olanları da `Stopping: true` ile gösterir.
- `CellHost`'ta motor yayımı: `_context` ve `_engine` volatile; `Unpublish` her ikisini null yapıp `_ready`'yi yenisiyle değiştirir, öncekini `NodeUnavailableException` ile bitirir. Kayıpta motor, işleyiciler durmadan **önce** geri çekilir.
- Devralma eşzamanlılığı `AcquireGate` (4) ile sınırlı: açılışta veritabanına yığılma olmasın.
- Bir flow'a giden iki istek farklı düğümlere gelse bile ikisi de sahibe iletilir; iletilen istek bir daha iletilmez.
- `PeerClients` kanal sözlüğü `ConcurrentDictionary<string, Lazy<Peer>>`; `Retain` girdiyi *değeriyle birlikte* siler (yarışta yeni eklenen kanal silinmesin).

## 6. Kalıcılık / diğer alanlarla sınırlar

| Bileşen | Port / tablo | Ne zaman yazar |
| --- | --- | --- |
| `MembershipAgent` | `IMembershipStore` (`cluster_member`) | Her heartbeat (1 sn), kapanışta silme, 30 turda bir budama |
| `SeyirNode` | `IClusterSettingsStore` | Açılışta `cell_count`, ilk soruda `cluster_id`, düzenli `workflow_rules` |
| `NexusEndpointRegistry` | `INexusEndpointStore` (`nexus_endpoints`) | Yönetim RPC'lerinde; okuma yalnızca kullanılınca ([19](19-nexus.md)) |
| `CellHost` → `CellContext` | `ICellLeaseStore` (`cell_lease`) | Devralmada epoch+1 (ayrıntı [04](04-cell-kuyruklar.md)) |
| `CellHost` → `FlowEngine` ve işleyiciler | `IFlowStore`, `IJournalStore`, `ICellQueueStore`, `ICatalogStore` | [04](04-cell-kuyruklar.md), [05](05-flow-cekirdek.md) |
| `LaneRegistry` | `ILaneStore` | [07](07-lanes-workers.md) |
| `NamespacePurger` | `ICatalogStore`, `ILaneStore`, motor üzerinden `IFlowStore` | Temizlik turlarında |

Kim çağırır:
- `Seyir.Server/SeyirHost.cs` düğümü, `PeerClients`'ı ve `ClusterFormat`'ı DI'a kaydeder; `PeerClients`'a canlı adresleri `SeyirNode.LiveAddresses`'tan verir ([SeyirHost.cs:378](../../src/Seyir.Server/SeyirHost.cs#L464)).
- `WorkflowServiceEndpoint` (ve partial'ları) `EngineForAsync`, `RouteLaneAsync`, `LanesAsync`, `IsDraining`, `Draining`, `Namespaces`, `Workers`'ı kullanır; `AdminServiceEndpoint`/`ClusterDescriber` `Snapshot()` ve `DescribeNodeAsync`'i.
- Mimari kural: `Node/` taşıma katmanını bilmez; gRPC'ye çeviri uç noktalardadır (`tests/Seyir.Architecture.Tests/LayerRulesTests.cs`).

## 7. Yapılandırma ve sınırlar

`SeyirNodeOptions` ([SeyirNode.cs:19](../../src/Seyir.Features/Node/SeyirNode.cs#L20)) — düğüm/küme ile ilgili olanlar:

| Seçenek | Varsayılan | Not |
| --- | --- | --- |
| `NodeId` | makine adı | Kalıcı olmalı; halkadaki yer buna bağlı (`Seyir:NodeId`) |
| `Address` | `localhost:7233` (sunucu `localhost:{InternalPort}` verir) | Üyelikte yayımlanan **iç port** adresi (`Seyir:Address`); çok makinede zorunlu |
| `CellCount` | 16 | Yalnızca yeni kümede; sonra kayıtlı değer geçerli (`Seyir:CellCount`, 1–16384) |
| `HeartbeatInterval` | 1 sn | Uzlaştırma aralığı da budur (`Seyir:HeartbeatInterval`) |
| `MembershipTtl` | 5 sn | ≥ 3 × heartbeat (`Seyir:MembershipTtl`; Temporal ~20 sn). Çöken düğümün cell'leri ~TTL + heartbeat sonra devralınır. Bedeli: veritabanı TTL'den uzun durursa düğüm üyeliğini bayat sayar ve cell'lerini bırakır. Kayıt süresi her düğümün kendi TTL'iyle hesaplandığından farklı değerli düğümler (ör. eski sürüm, 10 sn) aynı kümede çalışır |
| `LongPollTimeout` | 55 sn | SDK istemci süresinden (≈70 sn) kısa |
| `Queues` | `IdleDelay = 10 sn`, `CatalogLinger = 150 ms` | Çekirdek varsayılanı 1 sn ve 0'dır; düğüm çok cell'de boş sorgu yükü düşük kalsın diye boşta beklemeyi uzatır, catalog okumasını kısa ömürlü run'ların başlangıç ve kapanışı tek görünürlük yazısına insin diye geciktirir |
| `VerifySchemaAfterJoin` | null | Sunucu migration denetimini bağlar |
| `NamespacePurgeInterval` | 5 sn | |
| `EnforceTokenNamespace` | `false` | Başka namespace'in görev jetonu reddedilir (`Seyir:Namespaces:EnforceTokenNamespace`; Temporal: `frontend.enableTokenNamespaceEnforcement`); kapalıyken yalnızca sayılır ([11](11-api.md)) |
| `RulePollInterval` | 5 sn | Workflow kurallarının yeniden okunması (dürtü kaçarsa) |
| `JournalScavengeInterval` | 6 sa | ≤ 0: kapalı |
| `ShutdownLameDuck` | 2 sn | Ayrıldıktan sonra sunucu kapanmadan önce iletmeye devam edilen süre (`Seyir:ShutdownLameDuck`, 0–30 sn) |

Kodda sabit olanlar: `HostWaitTimeout` 5 sn, `CellHost.EligibilityPoll` 100 ms, `LaneRecheckInterval` 10 sn, `AcquireConcurrency` 4, `RetryDelay` = max(2×heartbeat, 500 ms), `CellHost.MaxBackoff` 30 sn, `CellRing.VirtualNodesPerMember` 128, `MembershipAgent.PruneEvery` 30 tur / `PruneAfter` 1 sa, `PeerClients` süreleri (Offer 30 sn, Start 10 sn, Deliver 10 sn, iletim 2 dk, kanal emekliliği 2 dk), `NodeServiceEndpoint.StartLimit` 10 sn, poll'da sahip bilinmiyorsa 1 sn bekleme. Sunucu ayarları (`Seyir:Port`, `Seyir:InternalPort`, `Seyir:Bind`) README "Küme (Faz 2)" tablosundadır.

## 8. Testler

| Test | Kapsam |
| --- | --- |
| `tests/Seyir.Engine.Tests/MembershipAgentTests.cs` | Aynı halka her üyede, saat kayması halkayı bölmez, TTL ile düşme, `WaitForChangeAsync`, `Leave` anında siler, yeniden başlayan süreç eskiyi geçersiz kılar, store hatasında görüntü korunur ama bayatlar |
| `tests/Seyir.Engine.Tests/CellRingTests.cs` | Lane'lerin dağılımı ve halka örnekleri arasında tutarlılık, realm/tür/ada bağlılık, boş halka |
| `tests/Seyir.Engine.Tests/ClusterNodeTests.cs` | İki düğümün cell'leri bölüşmesi, biri durunca devralma, geçersiz cell sayısının yazılmadan reddi |
| `tests/Seyir.Engine.Tests/LaneRoutingTests.cs` | Uzak sahibe seçilen bölümle dispatch, sahip bilinmiyorsa geçici hata, `LaneController`'ın kapatma/refresh/recheck davranışı |
| `tests/Seyir.Engine.Tests/NamespacePurgerTests.cs` | Düğümlerin kendi cell'lerini temizlemesi, hata yalıtımı, son adımın bekleme süresinden sonra |
| `tests/Seyir.Sdk.Tests/MultiNodeTests.cs` (SQLite + `PostgresMultiNodeTests`) | Gerçek iki sunucu süreciyle: iletim, task queue ve flow farklı düğümlerde, query, dış signal, reset, sahibi ayrılınca devam, sticky işin devri, update'in sahip ayrılınca korunması, Faz 4 RPC'lerinin sahip olmayan düğümden çalışması, yönetim servisi |
| `tests/Seyir.Sdk.Tests/ClusterFormatTests.cs` | Biçim yalnızca yükselir, contract adımı eski düğüm ayrılınca, bilinmeyen biçimde düğüm durur |
| `tests/Seyir.Architecture.Tests/LayerRulesTests.cs` | Düğüm taşıma bilmez |

Çalıştırma (Microsoft.Testing.Platform, `global.json`):

```bash
dotnet test --solution Seyir.slnx                          # hepsi (SQLite; Postgres testleri Docker ister)
dotnet test --project tests/Seyir.Engine.Tests             # yalnızca motor/küme testleri
```

Tek sınıf filtrelemek için xUnit v3 seçenekleri (ör. `--filter-class`) MTP üzerinden geçirilebilir; repoda örnek komut görülmedi.

## 9. Değişiklik yaparken dikkat

- **`CellRouter` ya da `CellRing` hash'ine dokunmak** bütün kümede uyumlu olmalıdır: `CellRouter` değişirse mevcut flow'lar bulunamaz (kalıcı veri kaybı gibi görünür); `CellRing` değişirse karışık sürümlü kümede düğümler aynı cell için farklı sahip hesaplar (epoch fence korur ama cell'ler sürekli el değiştirir). Bayt sırası bilerek sabittir.
- **`cell_count` değişmez.** Seçeneği değiştirmek mevcut kümede etkisizdir; elle veritabanında değiştirmek flow'ları yanlış cell'lere yönlendirir.
- **Kapanış sırası** (`cells.DisposeAsync` → `agent.LeaveAsync`) ve `BeginDrain`'in `ApplicationStopping`'e bağlı olması korunmalıdır.
- **`IsTransient` kümeleri** üç yerde paralel tutulur: `NodeServiceEndpoint.IsTransient`, `PeerClients.IsUnreachable` ve `PageProcessor.IsTransient` ([04](04-cell-kuyruklar.md)). Yeni bir "sahip değilim / şu an yapamıyorum" istisnası eklersen üçüne de ekle; yoksa uzak tarafta geçici bir durum yerelde kalıcı sayılıp task park edilir.
- **İletim döngüsü**: yeni bir flow/lane'e bağlı RPC eklerken yönlendirmeyi yerel yan etkiden önce yap, `peers.IsForwarded(context)` ise bir daha iletme (`RoutedAsync`/`EngineAsync` kalıbını kullan).
- **Yeni bir iç RPC** eklemek: `protos/` altındaki node proto'su, `NodeServiceEndpoint` (önce `RequireInternal`, sonra sahiplik denetimi), `PeerClients` (süre sınırı + hata çevirisi), gerekirse `IPeerNodes`. Karışık sürümde eski düğüm `Unimplemented` döner; bu geçici sayılır.
- **Yeni bir kuyruk işleyicisi** eklemek: `CellHost.RunOwnedAsync`'te kurulmalı, `AfterWrite`'a `Notify` eklenmeli ve `running` listesine girmeli (sahiplik sürerken bitmesi cell'i yeniden aldırır); ayrıntı [04](04-cell-kuyruklar.md).
- **Zamanlamalar birbirine bağlıdır**: `Ttl ≥ 3 × HeartbeatInterval`, `RetryDelay ≥ 2 × HeartbeatInterval`, `LongPollTimeout` < SDK süresi, `StartTimeout` < `OfferTimeout`. Birini değiştirirken diğerlerini gözden geçir.
- `CellController.Reconcile` her çağrıda 1..cellCount'u dolaşır (16 384 cell'de her 2 sn'de 16 384 halka sorgusu); büyük cell sayılarında maliyeti ölçülmedi.

## 10. Bilinen eksikler

- **Güvenlik**: düğümler arası trafik düz metin HTTP/2, iç port kimlik doğrulamasız; mTLS sonra gelecek (README "Bilinen eksikler", [PeerClients.cs:63](../../src/Seyir.Features/WorkflowApi/PeerClients.cs#L63)). İç portu güvenlik duvarıyla küme ağına kapatın. Yönetim servisi SDK portunda kimlik doğrulamasız, düğüm adlarını ve iç adresleri gösterir.
- **Task queue tek bölüm**: `LanePartitions.Count = 1`; yapı çok bölüme hazır.
- **Cell sayısı** küme kurulurken sabitlenir; sonradan bölme/birleştirme yok.
- Cell kaybında bellekteki query'ler ve kabul edilmemiş update'ler istemciye `Unavailable` döner (yeniden denenir); run yazıldıktan sonra ilk turn'den önce cell kaybedilirse update-with-start'ın update'i kaybolabilir (README).
- `ClusterFormat` ile kapılanmış bir özellik şu an yok.
- Ani çökme senaryosu için düğüm düzeyinde otomatik test görülmedi (bkz. 4.4).
