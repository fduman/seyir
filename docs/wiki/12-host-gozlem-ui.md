# 12 — Host, gözlemlenebilirlik ve arayüz

> **Önce bilinmesi gerekenler** (Temporal'ı az bilen okur için; ayrıntı: [Genel bakış](01-genel-bakis.md))
>
> - **SDK / worker / istemci:** Temporal'da iş mantığı sunucuda değil, uygulamanın kendi sürecinde koşar. Uygulama resmî bir *SDK* kullanır; SDK'nın *istemcisi* (client) workflow başlatır, signal gönderir, sonuç bekler; *worker* ise sunucuya sürekli "bana iş var mı?" diye sorar (**poll**; cevap gelene kadar ~1 dk açık kalan *long poll*). Bu sayfadaki her şey bu konuşmanın sunucu ucudur: tel protokolü Temporal'ın `WorkflowService` gRPC API'si.
> - **Namespace:** workflow'ların yalıtıldığı ad alanı (çok kiracılık birimi). Temporal'da kayıt zorunludur; `default` hazır gelir. Seyir'de kodda **Realm** (`RealmId`, `RealmNames`).
> - **Task queue:** worker'ların poll ettiği adlandırılmış kuyruk. Seyir'de **Lane**.
> - **Workflow task / activity task:** worker'a verilen iki iş türü. Workflow task'ta worker workflow kodunu geçmişe göre ilerletip *command*'lar (timer kur, activity planla, bitir…) döner; Seyir'de **Turn**. Activity task, yan etkili tek bir işin denemesidir; Seyir'de **Step**.
> - **History / event:** bir workflow çalıştırmasının (run) değişmez olay günlüğü; worker bunu *replay* ederek durumu kurar. Seyir'de **Journal**. Bir çalıştırmanın kendisi Seyir'de **Flow**.
> - **Signal, cancel, terminate, reset, delete:** dışarıdan workflow'a yapılan işlemler: signal veri gönderir; cancel iptal *ister* (workflow kendi kapanır); terminate zorla bitirir; reset geçmişin bir noktasından yeni run açar; delete run'ı ve geçmişini siler.
> - **Continue-as-new / child workflow:** run'ın kendini yeni bir run'la (aynı workflow ID, yeni run ID) sürdürmesi; bir workflow'un başka bir workflow başlatması.
> - **Search attribute / görünürlük (visibility):** workflow listesinde sorgulanabilen alanlar ve onları tutan liste deposu. Seyir'de görünürlük deposu **Catalog**.
> - **Temporal'ın servisleri:** Temporal sunucusu `frontend` (istemci RPC'leri), `history` (workflow durumu; durum **shard**'lara bölünür) ve `matching` (task queue eşleştirme) servislerinden oluşur. Seyir tek süreçtir ama metriklerde bu ayrımı taklit eder. Temporal'daki shard Seyir'de **Cell**; sahipliği koruyan sayaç **epoch**.

## 1. Özet

Bu alan Seyir'in **dış kabuğudur**. `Seyir.Server` composition root'tur: depo adapter'ını (SQLite, PostgreSQL ya da MongoDB; test ve yük sunucuları `StoreRegistration` ile dışarıdan da verebilir) seçer, store'ları ölçüm sarmalayıcılarıyla DI'a kaydeder, kendi depolarında açılışta şema migration'ını çalıştırır, Kestrel'i iki h2c portunda (SDK portu 7233 ve iç port) açar, gRPC servislerini, health check'i ve telemetri interceptor'larını bağlar, çekirdeğin işletim olaylarını (`INodeEvents`) ILogger'a ve metriklere çevirir. `Seyir.Observability` Temporal sunucusunun metrik adlarını ve etiketlerini birebir taklit eden `SeyirMetrics`'i ve store çağrılarını ölçen `Metered*Store` sarmalayıcılarını içerir. `Seyir.Core/SeyirTracing.cs` çekirdeğin OTel bilmeden span açmasını sağlayan `ActivitySource`'tur; `TracingClientInterceptor` düğümler arası iletilen isteklere trace bağlamını taşır. `Seyir.Ui` ise motordan tamamen ayrı, Seyir'e yalnızca Temporal gRPC API'si (ve Seyir'in salt-okunur `AdminService`'i) üzerinden bağlanan bir Blazor Server uygulamasıdır.

## 2. Dosya haritası

| Dosya | Satır | Sorumluluk |
| --- | ---: | --- |
| [src/Seyir.Server/Program.cs](../../src/Seyir.Server/Program.cs) | 4 | `SeyirHost.BuildAsync(args)` + `RunAsync`. |
| [src/Seyir.Server/SeyirHost.cs](../../src/Seyir.Server/SeyirHost.cs) | 733 | Composition root: yapılandırma, DI, Kestrel, OTel, migration (açılış + izleyici), servis eşlemeleri, `ClusterLog`/`MigrationLog`. |
| [src/Seyir.Server/StoreRegistration.cs](../../src/Seyir.Server/StoreRegistration.cs) | 50 | Dışarıdan verilen depo kaydı (test ve yük sunucuları): somut store tipleri, şema sürümü, tek düğüm kısıtı. |
| [src/Seyir.Server/TelemetryInterceptor.cs](../../src/Seyir.Server/TelemetryInterceptor.cs) | 272 | Sunucu tarafı gRPC interceptor'ı: `service_*` metrikleri, RPC sunucu span'ı, Temporal hata türü eşlemesi. |
| [src/Seyir.Server/ChaosTimeProvider.cs](../../src/Seyir.Server/ChaosTimeProvider.cs) | 45 | Kaos testinin kaydırılabilir duvar saati (`Seyir:Chaos:Enabled`); yalnızca `GetUtcNow` kayar, zamanlayıcı ve monoton saat gerçek. Testler: `ChaosClockTests`, `TransientStoreErrorTests`. |
| [src/Seyir.Server/TracingClientInterceptor.cs](../../src/Seyir.Server/TracingClientInterceptor.cs) | 124 | Düğümler arası istemci span'ı ve W3C `traceparent` taşıma; `RpcName` (span adı/öznitelik önbelleği). |
| [src/Seyir.Server/LoggingNodeEvents.cs](../../src/Seyir.Server/LoggingNodeEvents.cs) | 143 | `INodeEvents` → kaynak üretilmiş log + metrik. |
| [src/Seyir.Server/DiagnosticsLog.cs](../../src/Seyir.Server/DiagnosticsLog.cs) | 205 | Ayrıntılı teşhis logu (`Seyir:Diagnostics:Log`): yük, en pahalı store işlemleri, hata toplamı, yavaş store çağrıları. |
| [src/Seyir.Server/NodeHealthCheck.cs](../../src/Seyir.Server/NodeHealthCheck.cs) | 22 | gRPC health: düğüm hazır ve drain etmiyorsa sağlıklı. |
| [src/Seyir.Server/Seyir.Server.csproj](../../src/Seyir.Server/Seyir.Server.csproj) | 13 | Web SDK, Features + Observability + iki adapter + HealthChecks + OTel paketleri. |
| [src/Seyir.Observability/SeyirMetrics.cs](../../src/Seyir.Observability/SeyirMetrics.cs) | 428 | Bütün metrik enstrümanları, etiket sınırlama (kardinalite), `IFlowObserver` uygulaması. |
| [src/Seyir.Observability/MeteredStores.cs](../../src/Seyir.Observability/MeteredStores.cs) | 360 | Her store portu için ölçen + span açan sarmalayıcı; Temporal persistence işlem adları. |
| [src/Seyir.Core/SeyirTracing.cs](../../src/Seyir.Core/SeyirTracing.cs) | 107 | `ActivitySource("Seyir")`, yaprak span, ayrık (kök) kuyruk görevi span'ı, hata yazımı. |
| [src/Seyir.Ui/Program.cs](../../src/Seyir.Ui/Program.cs) | 78 | Arayüz host'u: adres/AllowedHosts varsayılanları, gRPC kanalı, servisler (devre başına `UiClock`, `UiBrowser`), uyarı logu. |
| [src/Seyir.Ui/Services/SeyirApi.cs](../../src/Seyir.Ui/Services/SeyirApi.cs) | 295 | Temporal `WorkflowService`/`OperatorService` üstünde arayüz işlemleri; salt-okunur koruması, 15 sn süre sınırı, duruma göre sayım, geçmiş long poll'u. |
| [src/Seyir.Ui/Services/SeyirApi.Extra.cs](../../src/Seyir.Ui/Services/SeyirApi.Extra.cs) | 91 | Schedule, standalone activity, worker (heartbeat'in tamamı `workers_info`'dan) ve task queue çağrıları. |
| [src/Seyir.Ui/Services/EntityText.cs](../../src/Seyir.Ui/Services/EntityText.cs) | 178 | Schedule takvim özeti ve politikaları (`ScheduleText`), standalone activity durumu (`ActivityText`), worker durumu, slotları ve anlık poller sayıları (`WorkerText`). |
| [src/Seyir.Ui/Services/HistoryView.cs](../../src/Seyir.Ui/Services/HistoryView.cs) | 522 | Geçmişin gruplanması (`HistoryGroups.Build`), olay tiplerinin Türkçe adları, reset noktası etiketleri, geçmişin JSON'u. |
| [src/Seyir.Ui/Services/WorkflowFilter.cs](../../src/Seyir.Ui/Services/WorkflowFilter.cs) | 106 | Liste filtresi alanlarından görünürlük sorgusu; durumların Türkçe adı ve rengi (`StatusText`; `Paused` "Duraklatıldı"); `StatusText.IsOpen` çalışan ya da duraklatılmış run'ı açık sayar. |
| [src/Seyir.Ui/Services/UiClock.cs](../../src/Seyir.Ui/Services/UiClock.cs) | 123 | Devre başına saat gösterimi: tarayıcının saat dilimi, UTC/yerel seçimi, göreli zaman ve kısa süre metni; form saatinin (`datetime-local`) seçili saat dilimiyle mutlak zamana çevrilmesi. |
| [src/Seyir.Ui/Services/UiBrowser.cs](../../src/Seyir.Ui/Services/UiBrowser.cs) | 169 | `wwwroot/seyir.js` modülüne JS interop: açılış ayarları, tema, saat tercihi, panoya kopyalama, dosya indirme, kutuyu kaydırma, komut paletinin kısayolu, son açılan workflow'lar, kalıcı diyalog (`<dialog>.showModal`, Esc bileşene iletilir). |
| [src/Seyir.Ui/Services/Palette.cs](../../src/Seyir.Ui/Services/Palette.cs) | 108 | Komut paletinin içeriği ve araması (saf): sayfalar, durum filtreleri, namespace'ler, son açılanlar, tema/saat; yazılanı workflow, task queue ya da schedule olarak açma; Türkçe harfleri sadeleştiren arama. |
| [src/Seyir.Ui/Services/CliCommands.cs](../../src/Seyir.Ui/Services/CliCommands.cs) | 174 | Görülen şeyin Temporal CLI komutları (workflow; çalışan run'da query ve Update dahil, `workflow pause`/`unpause`, başlatma, liste, task queue, schedule); adres ve namespace taşır, POSIX kabuğu için tırnaklar. |
| [src/Seyir.Ui/Services/SeyirApi.Interact.cs](../../src/Seyir.Ui/Services/SeyirApi.Interact.cs), [InteractText.cs](../../src/Seyir.Ui/Services/InteractText.cs) | 143/30 | Sorgu sekmesinin çağrıları: `QueryWorkflow` (yığın izi `__stack_trace`, tanımlar `__temporal_workflow_metadata`, serbest query), `UpdateWorkflowExecution` (Completed aşamasına kadar bekler, salt okunurda reddedilir), JSON argümanların payload'a çevrilmesi; gRPC hatalarının açıklaması (worker yok, query reddedildi, .NET'te yığın izi kapalı). |
| [src/Seyir.Ui/Services/SeyirApi.Relations.cs](../../src/Seyir.Ui/Services/SeyirApi.Relations.cs), [RelationTree.cs](../../src/Seyir.Ui/Services/RelationTree.cs) | 50/68 | İlişki ağacı: kökün altındaki run'lar tek görünürlük sorgusuyla (`RootWorkflowId` + `RootRunId`, sayfalı, en çok 1000); ağacın kurulması (saf): ebeveyne (workflow ID, run ID) göre bağlama, kardeşler başlangıca göre, ebeveyni listede olmayanlar ayrı, durum sayıları, bu run'a giden yol. |
| [src/Seyir.Ui/Services/ClusterApi.cs](../../src/Seyir.Ui/Services/ClusterApi.cs) | 111 | `seyir.admin.v1.AdminService`: `DescribeCluster` (cell ve üye durumunun arayüz metni), `DiagnoseTaskQueue`, `DiagnoseWorkflow`, `AnalyzeCluster`, `PreviewSchedule`. |
| [src/Seyir.Ui/Services/PayloadText.cs](../../src/Seyir.Ui/Services/PayloadText.cs) | 157 | Payload'ları okunur metne çevirme, olay özniteliklerini JSON'a dökme, signal girdisini payload'a çevirme. |
| [src/Seyir.Ui/Services/WorkflowOutcome.cs](../../src/Seyir.Ui/Services/WorkflowOutcome.cs) | 56 | Kapanış olayından sonuç/hata zinciri ve sonraki run. |
| [src/Seyir.Ui/Services/WaitPoint.cs](../../src/Seyir.Ui/Services/WaitPoint.cs) | 89 | Yığın izinde kodun koşul beklemesi (`WaitPoint.Find`: .NET `Workflow.WaitConditionAsync`, Java `Workflow.await`, Go `workflow.Await`, TypeScript `condition`) ve onu çağıran kullanıcı çerçevesi; bekleme sorgusunun durumu (`WaitProbe`). |
| [src/Seyir.Ui/Services/WorkflowQueries.cs](../../src/Seyir.Ui/Services/WorkflowQueries.cs) | 51 | Durum filtresi ↔ sorgu dili. |
| [src/Seyir.Ui/Services/EventSummary.cs](../../src/Seyir.Ui/Services/EventSummary.cs) | 32 | Geçmiş tablosunda olay başına tek satırlık özet. |
| [src/Seyir.Ui/Services/SeyirApi.Start.cs](../../src/Seyir.Ui/Services/SeyirApi.Start.cs), [StartForm.cs](../../src/Seyir.Ui/Services/StartForm.cs) | 68/252 | Başlatma: `StartWorkflowExecution` (istek kimliği, ID yeniden kullanım ve çakışma politikası, salt okunurda reddedilir), "benzerini başlat" için başlangıç olayının okunması, son 200 workflow'dan tip ve task queue önerileri; formun saf kısmı (CLI biçiminde süreler `90s`/`1h30m`/`2d`, önerilen ID (taban ad + UUIDv7'nin rastgele son 8 hanesi; baştaki haneler zaman damgasıdır), payload'lardan JSON girdi, `temporal workflow start` satırı, hataların açıklaması). |
| [src/Seyir.Ui/Services/SeyirApi.StartWith.cs](../../src/Seyir.Ui/Services/SeyirApi.StartWith.cs) | 194 | Başlatmayla birlikte mesaj: signal-with-start (`SignalWithStartWorkflowExecution`) ve update-with-start (`ExecuteMultiOperation`, update bitene kadar bekler). Workflow çalışmıyorsa başlatılır, çalışıyorsa mesaj seçilen politikaya göre ona gider. `StartWithText`: türe göre politika seçenekleri (signal'da "hata ver" yok: sunucu reddeder; update'te seçim açıktır), `MultiOperationExecutionFailure` ayrıntısından hangi işlemin başarısız olduğunu ayıran açıklama ve CLI karşılığı. |
| [src/Seyir.Ui/Services/ResetReapply.cs](../../src/Seyir.Ui/Services/ResetReapply.cs), [Components/ReapplyFields.razor](../../src/Seyir.Ui/Components/ReapplyFields.razor) | 32/20 | Reset'te noktadan sonraki signal, update ve Nexus sonuçlarından hangilerinin yeni run'a taşınacağı (`reset_reapply_exclude_types`; varsayılan hepsi). Tek workflow'un reset'i ve toplu reset aynı seçimi kullanır. Temporal CLI Nexus'u tek başına seçemez (`--reapply-exclude` yalnızca `All`, `Signal`, `Update`); toplu işlem diyaloğu bunu söyler. Nexus seçimi kaldırılınca yeni run'ın bekleyebileceği yazılır ([19 §6.2](19-nexus.md)). |
| [src/Seyir.Ui/Services/ScheduleDraft.cs](../../src/Seyir.Ui/Services/ScheduleDraft.cs), [SeyirApi.ScheduleEdit.cs](../../src/Seyir.Ui/Services/SeyirApi.ScheduleEdit.cs) | 259/40 | Schedule formu (saf): yapılandırılmış takvim → cron (`ScheduleCron`, 5 ya da 7 alan, aralık/adım/liste, açıklama; kayıpsız, sunucu üzerinden gidiş-dönüşle sınanır), form alanları ↔ `Schedule` (formda olmayan alanlar okunan schedule'dan korunur; JSON olmayan girdi boş bırakılırsa eskisi kalır), eksik alan denetimi, `temporal schedule create`/`update` satırı; `CreateSchedule` (istek kimliği) ve `UpdateSchedule` (conflict token). |
| `Services/Links.cs`, `UiOptions.cs`, `UiErrors.cs`, `Times.cs`, `Durations.cs`, `NamespaceText.cs` | 103/20/19/10/19/24 | Adresler (filtreli liste dahil), `Seyir:Ui:ReadOnly`, hata metni, UTC zaman (MudBlazor sayfaları), kısa süre, namespace durum metni. |
| [src/Seyir.Ui/Components/App.razor](../../src/Seyir.Ui/Components/App.razor) | 25 | HTML iskeleti; temayı ilk çizimden önce seçen satır içi betik; `InteractiveServerRenderMode(prerender: false)`. |
| [Components/Layout/MainLayout.razor](../../src/Seyir.Ui/Components/Layout/MainLayout.razor) | 302 | Yan menü: komut paleti düğmesi, namespace seçici, bölümler (başlatma ve karşılaştırma sayfaları workflow sayılır; workflow, activity, schedule, task queue, worker, namespace, küme), saat (yerel/UTC) ve tema seçimi; MudBlazor sağlayıcıları ve Seyir tokenlarına yakın MudBlazor teması. Namespace seçicisinin listesi açılışta ve namespace sayfalarına her gidişte okunur (oluşturma ve silme bu sayfalara götürür). |
| `Components/Routes.razor`, `_Imports.razor` | 5/14 | Router (eşleşmeyen adreste `NotFoundPage` = `Pages/NotFound.razor`), ortak `using`'ler. |
| [Components/HistoryPanel.razor](../../src/Seyir.Ui/Components/HistoryPanel.razor) | 377 | Geçmiş sekmesi: Gruplu / Tümü (sanallaştırılmış, seçili olay paneli) / JSON görünümleri, arama, JSON indirme. |
| [Components/Pages/Schedules.razor](../../src/Seyir.Ui/Components/Pages/Schedules.razor), [ScheduleDetail.razor](../../src/Seyir.Ui/Components/Pages/ScheduleDetail.razor) | 122/215 | `/namespaces/{ns}/schedules`, `/namespaces/{ns}/schedule?id=`: liste ("Oluştur" bağlantısıyla; durum, takvim özeti, sonraki ve son çalıştırma); ayrıntı (takvim, başlatılan workflow, politikalar, atlanan çalıştırmalar, son ve sonraki çalıştırmalar; "Düzenle", "Benzerini oluştur", işlemler açıksa `ScheduleActions`). |
| [Components/Pages/TaskQueues.razor](../../src/Seyir.Ui/Components/Pages/TaskQueues.razor), [TaskQueueDetail.razor](../../src/Seyir.Ui/Components/Pages/TaskQueueDetail.razor) | 130/204 | `/namespaces/{ns}/task-queues`, `/namespaces/{ns}/task-queue?name=`: bilinen task queue'lar; ayrıntı (workflow ve activity türü için backlog, hızlar, poller'lar; heartbeat gönderen worker'lar; 5 sn'de bir yenileme varsayılan açık). |
| [Components/Pages/Workers.razor](../../src/Seyir.Ui/Components/Pages/Workers.razor), [WorkersTable.razor](../../src/Seyir.Ui/Components/WorkersTable.razor) | 66/54 | `/namespaces/{ns}/workers`: heartbeat gönderen worker'lar (durum, host, SDK, slot kullanımı, anlık poller sayısı workflow / sticky / activity ve otomatik ölçekleme açıksa "oto" rozeti, sticky önbellek, son heartbeat). Poller sayısı heartbeat'teki `WorkerPollerInfo.CurrentPollers`'tan gelir; heartbeat aralığı kadar gecikmelidir. |
| [Components/Pages/Activities.razor](../../src/Seyir.Ui/Components/Pages/Activities.razor), [ActivityDetail.razor](../../src/Seyir.Ui/Components/Pages/ActivityDetail.razor) | 134/191 | `/namespaces/{ns}/activities?status=`, `/namespaces/{ns}/activity?id=&run=`: standalone activity listesi ve ayrıntısı (girdi, sonuç/hata, deneme, zaman aşımları, yeniden deneme politikası, heartbeat). İşlemler açıksa listede "Başlat", ayrıntıda `ActivityButtons`. Duraklatılmış activity çalışıyor sayılır ("Duraklatıldı" rozeti). |
| [Components/Pages/StartActivity.razor](../../src/Seyir.Ui/Components/Pages/StartActivity.razor), [Services/SeyirApi.ActivityStart.cs](../../src/Seyir.Ui/Services/SeyirApi.ActivityStart.cs) | 132/102 | `/namespaces/{ns}/activity/start`: standalone activity başlatma formu (ID ve öneri, tip, task queue, JSON girdi, zaman aşımları, yeniden deneme, başlangıç gecikmesi, ID politikaları). Aynı değerlerle yeniden gönderme aynı istek kimliğini taşır. |
| [Components/ActivityDialog.razor](../../src/Seyir.Ui/Components/ActivityDialog.razor), [ActivityButtons.razor](../../src/Seyir.Ui/Components/ActivityButtons.razor), [ActivityOptionsFields.razor](../../src/Seyir.Ui/Components/ActivityOptionsFields.razor), [Services/SeyirApi.ActivityOps.cs](../../src/Seyir.Ui/Services/SeyirApi.ActivityOps.cs), [ActivityOptionsDraft.cs](../../src/Seyir.Ui/Services/ActivityOptionsDraft.cs) | 209/42/41/157/95 | Activity işlemleri (yalnızca `ReadOnly=false`): duraklat/devam, sıfırla, ayar değiştir, elle tamamla, başarısız say; standalone'da ayrıca iptal, sonlandır, sil. Workflow'un bekleyen activity'si ile standalone activity aynı `ActivityTarget` ve aynı RPC'lerle işlenir (`WorkflowId` boşsa standalone). Diyalog sayfada bir tanedir, düğmeler activity başınadır. Ayarlarda yalnızca değişen alanlar maskeye girer. |
| [Components/CommandPalette.razor](../../src/Seyir.Ui/Components/CommandPalette.razor) | 146 | Komut paleti (Ctrl+K / ⌘K, ya da yan menüdeki arama düğmesi): ok tuşları, Enter, Esc; tema ve saat işlerini yerleşime verir. |
| [Components/CliMenu.razor](../../src/Seyir.Ui/Components/CliMenu.razor) | 22 | "CLI" açılır menüsü: komutlar ve kopyalama düğmeleri (workflow ayrıntısı, workflow listesi, task queue, schedule). |
| [Components/Pages/Batches.razor](../../src/Seyir.Ui/Components/Pages/Batches.razor), [BatchDetail.razor](../../src/Seyir.Ui/Components/Pages/BatchDetail.razor), [Components/BatchStart.razor](../../src/Seyir.Ui/Components/BatchStart.razor), [Services/SeyirApi.Batch.cs](../../src/Seyir.Ui/Services/SeyirApi.Batch.cs) | 147/245/173/193 | Toplu işlemler ([16](16-batch.md)): `/namespaces/{ns}/batches` liste (durum, iş kimliği, işlem, zamanlar; çalışan iş varken 3 sn'de bir yenilenir), `/namespaces/{ns}/batch?id=` ayrıntı (ilerleme yüzdesi ve çubuğu, başarılı/hatalı sayaçlar, süre, neden, başlatan, sorgu ve "Hedef workflow'lar" bağlantısı, açık hedef listesi; çalışırken 2 sn'de bir yenilenir; işlemler açıksa "Durdur"). Workflow listesinde "Toplu işlem" (yalnızca `ReadOnly=false`, filtre yoksa kapalı): listenin uygulanmış sorgusuna (durum dahil) uyan workflow'lara sonlandırma, iptal, signal, reset (son ya da ilk workflow task; taşınacak olaylar `ReapplyFields` ile seçilir) ya da silme; diyalog uyan workflow sayısını, açıklamayı ve CLI karşılığını gösterir, diyalog başına bir iş kimliği (yeniden deneme `AlreadyExists` → aynı işe gider), başlayınca işin sayfasına gider. `BatchText`: Türkçe metinler (eski ve yeni işlem türü değerleri), yüzde, hata açıklamaları. |
| [Components/HoldWizard.razor](../../src/Seyir.Ui/Components/HoldWizard.razor), [Pages/WorkflowRules.razor](../../src/Seyir.Ui/Components/Pages/WorkflowRules.razor), [Services/RulesApi.cs](../../src/Seyir.Ui/Services/RulesApi.cs) | 277/319/192 | Workflow kuralları ([18](18-workflow-kurallari.md)). Workflow listesinde "Askıya al" (yalnızca `ReadOnly=false`, filtre yoksa kapalı): listenin durum hariç filtresiyle kural koyar (askıya al ve/veya yeni başlatmayı engelle, süre 1 sa–7 gün, `onayla` yazılarak), sonra yayılmayı ve uyan çalışan sayısını saniyede bir izler; bütün düğümler uygulayınca "Hepsini sonlandır" terminate batch'i başlatır. Sihirbaz sorguyu diyalog açılırken sabitler (liste göreli zaman filtresiyle yenilense de gösterilen, sayılan ve kurala yazılan aynıdır); eksi hız reddedilir. `/namespaces/{ns}/rules`: etkin kurallar kart olarak (eylemler, sorgu, uyan çalışan sayısı, kalan süre, koyan, neden), 5 sn'de bir yenilenir; "Hepsini sonlandır" (sihirbazdaki gibi bütün düğümler kuralları uygulayana kadar kapalı; hata alınırsa diyalog açık kalır ve yeniden deneme aynı iş kimliğini kullanır, ikinci batch başlamaz), "+1 saat", "Kaldır" (onaylı). `RuleText`: eylem adları, kalan süre, sonlandırma tahmini (tavansız ≈5.500/sn ölçümü ve önerilen 2.500/sn tavanla; sihirbazda sonlandırmanın hız alanı, boş: sınırsız), "N/M düğüm uyguladı". `MainLayout` etkin kural varken her sayfanın üstünde uyarı, okunamayan (`broken`) kural varken kurallar sayfası dahil her sayfada kalıcı hata şeridi gösterir (10 sn'de bir `ListWorkflowRules`); kurallar sayfasında bozuk kural "bozuk" rozetli, yalnızca "Kaldır" düğmeli karttır. `Describe`/`Extend`/`Delete` sayfanın namespace'iyle gider; `CreateAsync` kural kimliğini `request_id` olarak da gönderir; `WorkflowDetail` teşhisteki `workflow.held` bulgusundan "Askıda (kural …)" rozeti çizer. Temporal API'siyle konmuş
activity duraklatma kuralları da kurallar sayfasında görünür: eylem "Activity'leri duraklat", sorgu boşsa "(bütün
workflow'lar)", activity koşulu ayrı satırda; uyan sayısı yerine açıklama gösterilir. Süresiz kuralda kalan süre
"süresiz" yazar ve "+1 saat" çıkmaz (`RuleText.RemainingText`). |
| [Services/SeyirApi.Nexus.cs](../../src/Seyir.Ui/Services/SeyirApi.Nexus.cs) | 125 | Nexus endpoint formunun değerleri (`NexusEndpointDraft`), hata metinleri ve değiştiren çağrılar (yalnızca `ReadOnly=false`). |
| [Components/ScheduleActions.razor](../../src/Seyir.Ui/Components/ScheduleActions.razor), [OverlapSelect.razor](../../src/Seyir.Ui/Components/OverlapSelect.razor), [Services/SeyirApi.ScheduleOps.cs](../../src/Seyir.Ui/Services/SeyirApi.ScheduleOps.cs), [ScheduleOpText.cs](../../src/Seyir.Ui/Services/ScheduleOpText.cs) | 222/26/81/19 | Schedule işlemleri (yalnızca `ReadOnly=false`): duraklat/devam (not; boşsa varsayılan not, çünkü Temporal'da boş not işlem yok demektir), şimdi çalıştır ve backfill (çakışma politikası seçimi, varsayılan schedule'ınki; diyalog başına bir istek kimliği), backfill aralığına düşen anların önceden sayılması (`ListScheduleMatchingTimes`, en çok 1000) ve "Atla" politikasında atlanacaklar uyarısı, silme (onay; başlattığı workflow'lar kalır, liste sayfasına döner); hataların açıklaması. |
| [Components/Modal.razor](../../src/Seyir.Ui/Components/Modal.razor) | 75 | MudBlazor'suz kalıcı diyalog: tarayıcının `<dialog>`'u (`showModal`: odak içeride, arka plan etkileşimsiz), açılınca odak ilk alana, Esc ve kapat düğmesi işlem sürerken devre dışı, Enter formu gönderir. |
| [Components/Findings.razor](../../src/Seyir.Ui/Components/Findings.razor) | 97 | Sunucunun teşhis bulguları: önem rengi, açıklama, öneri, kanıt rozetleri, bulgu kodu ve bağlantılar (task queue, activity, olay, düğüm); bulgu yoksa "sorun bulunmadı". Sayfa bir bulgunun altına içerik ekleyebilir (`Extra`). |
| [Components/WaitDetails.razor](../../src/Seyir.Ui/Components/WaitDetails.razor) | 82 | Bekleme bulgusunun altında worker'dan alınanlar: kodun beklediği satır, workflow'un notu (`current_details`), kabul ettiği signal'lar (tıklayınca signal diyaloğu o adla açılır) ve update'ler (Sorgu sekmesine). |
| `Components/Icon.razor`, `CopyButton.razor`, `StatusPill.razor`, `Time.razor`, `Banner.razor`, `CodeBlock.razor` | 44/45/5/30/25/24 | Tasarım sisteminin bileşenleri: çizgi ikonlar, kopyala düğmesi, durum rozeti, göreli/mutlak zaman, uyarı bandı, kopyalanabilir kod kutusu. |
| [Components/Pages/Home.razor](../../src/Seyir.Ui/Components/Pages/Home.razor) | 37 | `/`: `default`'a ya da ilk namespace'e yönlendirir. |
| [Components/NamespaceActions.razor](../../src/Seyir.Ui/Components/NamespaceActions.razor), [SearchAttributeActions.razor](../../src/Seyir.Ui/Components/SearchAttributeActions.razor), [Services/SeyirApi.Namespaces.cs](../../src/Seyir.Ui/Services/SeyirApi.Namespaces.cs) | 159/105/132 | Namespace oluşturma, düzenleme (saklama süresi, açıklama, sahip e-postası) ve silme (adı yazarak onaylanır), search attribute ekleme ve kaldırma; form değerleri (`NamespaceDraft`) ve hata metinleri (`NamespaceOpText`). Yalnızca `ReadOnly=false`. |
| [Components/Pages/Namespaces.razor](../../src/Seyir.Ui/Components/Pages/Namespaces.razor) | 81 | `/namespaces`: namespace listesi; işlemler açıksa "Oluştur". |
| [Components/Pages/NexusEndpoints.razor](../../src/Seyir.Ui/Components/Pages/NexusEndpoints.razor) | 101 | `/nexus`: küme geneli Nexus endpoint listesi; işlemler açıksa oluştur, düzenle, sil ([19](19-nexus.md)). |
| [Components/Pages/NamespaceDetail.razor](../../src/Seyir.Ui/Components/Pages/NamespaceDetail.razor) | 227 | `/namespaces/{ns}`: bilgi, workflow sayısı, search attribute'lar; işlemler açıksa düzenle, sil, search attribute ekle ve kaldır. |
| [Components/Pages/Workflows.razor](../../src/Seyir.Ui/Components/Pages/Workflows.razor) | 431 | `/namespaces/{ns}/workflows`: başlatma bağlantısı, filtre formu, kurulan sorgu, sayılı durum çipleri, `QuickGrid` liste, sayfalama, otomatik yenileme. |
| [Components/Pages/WorkflowDetail.razor](../../src/Seyir.Ui/Components/Pages/WorkflowDetail.razor) | 974 | `/namespaces/{ns}/workflow?id=&run=&tab=&view=&event=&wft=`: başlık ve meta (duraklatılmış run'da "Duraklatıldı" rozeti; ipucunda kim, ne zaman, neden), sorun bantları, Özet (girdi/sonuç, çalıştırma, zaman aşımları, search attribute, memo), Geçmiş (`HistoryPanel`), Zaman çizelgesi (`Timeline`), Bekleyenler (workflow task, activity kartları ve işlemler açıksa `ActivityButtons`, child'lar), İlişkiler (`RelationsPanel`), Sorgu (`QueryPanel`), child workflow'lar, run karşılaştırma bağlantıları, canlı izleme. |
| [Components/Pages/ScheduleEdit.razor](../../src/Seyir.Ui/Components/Pages/ScheduleEdit.razor) | 547 | `/namespaces/{ns}/schedule/edit?id=&like=`: schedule oluşturma ve düzenleme. Form (ID, cron ve aralık satırları, hariç tutulanlar salt okunur, saat dilimi, başlangıç/bitiş, jitter; başlatılan workflow `WorkflowFields` ile; çakışma, telafi penceresi, hatada duraklat, sınırlı çalıştırma, duraklatılmış) ya da gelişmiş JSON (Temporal JSON'u, tanımın tamamı); sonraki 10 anın canlı önizlemesi; conflict token; CLI karşılığı. |
| [Components/WorkflowFields.razor](../../src/Seyir.Ui/Components/WorkflowFields.razor) | 79 | Başlatılacak workflow'un alanları (başlatma ve schedule formu ortak): ID (ya da önek), tip ve task queue (öneri listesiyle), girdi, zaman aşımları; görülmemiş task queue ve kopyalanamayan girdi uyarıları. |
| [Components/Pages/StartWorkflow.razor](../../src/Seyir.Ui/Components/Pages/StartWorkflow.razor) | 312 | `/namespaces/{ns}/start?like=&run=`: workflow başlatma formu (ID ve öneri, tip ve task queue öneri listesiyle, JSON girdi, zaman aşımları, "Birlikte gönder" ile bir signal ya da update, ID politikaları), canlı CLI karşılığı; `like` ile kaynak run'dan dolar. Salt okunurda form ve CLI görünür, Başlat düğmesi yoktur. |
| [Components/Timeline.razor](../../src/Seyir.Ui/Components/Timeline.razor), [Services/TimelineLayout.cs](../../src/Seyir.Ui/Services/TimelineLayout.cs) | 96/86 | Zaman çizelgesi: activity, timer, child, signal (ve istenirse workflow task) satırları run'ın süresi ölçeğinde çubuk ya da nokta; sürenler şimdiye uzanır (çizgili); satır geçmişteki ilk olaya bağlanır; en çok 400 satır. Yerleşim saf. |
| [Components/Pages/CompareRuns.razor](../../src/Seyir.Ui/Components/Pages/CompareRuns.razor), [Services/RunDiff.cs](../../src/Seyir.Ui/Services/RunDiff.cs) | 274/195 | `/namespaces/{ns}/compare?id=&a=&bid=&b=`: iki run'ın karşılaştırması (özet alanları, adım dizisinin ilk ayrıştığı yer, activity tipleri, sayısı farklı olay tipleri); B verilmezse aynı ID'nin run'larından seçtirir. Karşılaştırma saf. |
| [Components/QueryPanel.razor](../../src/Seyir.Ui/Components/QueryPanel.razor), [ArgsInput.razor](../../src/Seyir.Ui/Components/ArgsInput.razor) | 315/24 | Sorgu sekmesi: yığın izi kartı, workflow'un tanımladığı query/signal/update listesi (tıklayınca formu doldurur; `__` ile başlayan iç query'ler gizli, signal'ler İşlemler'den), query formu, Update formu (yalnızca çalışan run ve `ReadOnly=false`; deneme başına yeni Update kimliği), JSON argüman alanı ("dizinin elemanlarını ayrı argüman gönder"). |
| [Components/RelationsPanel.razor](../../src/Seyir.Ui/Components/RelationsPanel.razor) | 185 | İlişkiler sekmesi: durum sayıları (listeye filtre bağlantısı), katlanabilir ağaç (`<details>`; 50'den büyük alt ağaçlar bu run'a giden yolda değilse kapalı), bu run vurgulu, kesilme ve kökü bulunamama uyarıları. |
| [Components/WorkflowActions.razor](../../src/Seyir.Ui/Components/WorkflowActions.razor) | 261 | Signal/iptal/sonlandırma/reset (taşınacak olaylar `ReapplyFields` ile)/silme ve duraklatma/devam ettirme (`PauseWorkflowExecution`/`UnpauseWorkflowExecution`, gerekçeli) diyaloğu (yalnızca `ReadOnly=false`); `OpenSignal(ad)` signal diyaloğunu verilen adla açar. |
| [Components/Pages/Cluster.razor](../../src/Seyir.Ui/Components/Pages/Cluster.razor) | 361 | `/cluster`: küme analizi bulguları, düğüm kartları (durum, adres, cell, son 10 dk'nın trend kutucukları), cell haritası ve yerinde olmayan cell'ler; 5 sn otomatik yenileme varsayılan açık. |
| [Components/Sparkline.razor](../../src/Seyir.Ui/Components/Sparkline.razor) | 76 | Satır içi SVG trend çizgisi (eksensiz; boş değerler boşluk; ton normal/uyarı/hata). |
| `Pages/Error.razor`, `Pages/NotFound.razor`, `wwwroot/app.css` | 4/5/8 | Hata sayfası, "Sayfa bulunamadı" sayfası (`/not-found`), MudBlazor sayfalarının eski stilleri. |
| [wwwroot/seyir.css](../../src/Seyir.Ui/wwwroot/seyir.css), [wwwroot/seyir.js](../../src/Seyir.Ui/wwwroot/seyir.js) | 396/118 | Tasarım sistemi (renk/aralık tokenları, açık/koyu tema, bileşen sınıfları); tarayıcı tarafı (tema, saat dilimi, pano, indirme, kaydırma, palet kısayolu, son açılanlar, açılır menüler). |

## 3. Temel tipler ve sorumlulukları

### 3.1 `SeyirHost` (composition root)

`public static class SeyirHost` ([SeyirHost.cs:24](../../src/Seyir.Server/SeyirHost.cs#L25)). Program ve **uçtan uca SDK testleri aynı kurulumu** kullanır (`TestServer`, bkz. [Test altyapısı](13-test-altyapi.md)); bu yüzden bütün kurulum `BuildAsync` içinde toplanmıştır ve `WebApplication` döner, çalıştırmaz.

- `BuildAsync(string[] args, IReadOnlyList<ISchemaStep>? schemaSteps, StoreRegistration? stores)` ([L209](../../src/Seyir.Server/SeyirHost.cs#L230)): kurulumun tek gövdesi; kısa overload'lar buna yönlendirir. `schemaSteps` testlerin sahte bir contract adımı vererek kademeli yükseltmeyi denemesi içindir (`ClusterFormatTests`). `stores` dışarıdan verilen depodur (aşağıda `StoreRegistration`); verilince `Seyir:Store` seçimi ve migration çalışmaz, `Seyir:Store` ya da `schemaSteps` da verilmişse açılış durur (çelişen girdi sessiz geçmez). Üretim `Program.cs` yalnızca `args` verir.
- `AddStores<TLease,…,TNexus>` ([L29](../../src/Seyir.Server/SeyirHost.cs#L30), `internal`): somut store tiplerini singleton kaydeder, **port arayüzlerini** (`IFlowStore`, `ICellLeaseStore`, …) ise `Metered*Store` sarmalayıcısıyla verir. Çekirdek ve Features yalnızca arayüzleri istediği için bütün kalıcılık çağrıları ölçülür; somut tipi doğrudan çözen biri ölçümü atlar. Üyelik store'u bir fabrika delegesiyle verilir (`SqliteMembershipStore`/`PostgresMembershipStore` generic listede yok).
- `AddTelemetryExport` ([L72](../../src/Seyir.Server/SeyirHost.cs#L76)): OTLP adresi verilmiş sinyal için OTel kurar (aşağıda 7. bölüm).
- `PostgresConnectionString` ([L167](../../src/Seyir.Server/SeyirHost.cs#L171)): bağlantı dizesinde yoksa `No Reset On Close=true` ve `Max Auto Prepare=64` ekler; `Options` verilmemişse `-c idle_in_transaction_session_timeout=10s` de ekler (transaction ortasında donan ya da ağdan kopan düğümün oturumu sunucuda sonlandırılır, cell kirasındaki `FOR SHARE` kilidi devralmayı süresiz bekletmez; PgBouncer başlangıç seçeneklerini reddettiği için `Options=` boş verilince eklenmez, boş değerli anahtar ham metinden de tanınır). Gerekçe kod yorumunda: Seyir oturum durumu kullanmaz (tek istisna migration advisory lock'u, onu `PostgresSchemaSession` koşulsuz bırakır), her havuz dönüşündeki `DISCARD ALL` gereksiz; sık ifadeler sunucuda hazırlanır. Hazırlanmış ifadeler şema değişince bayatlayabileceği için şema izleyicisi sürüm değişince havuzu boşaltır ([L626](../../src/Seyir.Server/SeyirHost.cs#L735)).
- `MembershipDataSource` ([L204](../../src/Seyir.Server/SeyirHost.cs#L204)): üyeliğin (heartbeat) **ayrı** PostgreSQL havuzu, en çok `MembershipPoolSize` = 2 bağlantı; ayarlar iş havuzunun bağlantı dizesindendir, yalnızca havuz sınırları değişir. DI'da `NodeLoadMonitor.MembershipPool` anahtarıyla kayıtlıdır ve yalnızca `PostgresMembershipStore` kullanır. Ortak havuzda yük altında heartbeat bağlantı sırasında bekliyor, üyeler birbirini ölü sayıyor ve cell'ler sürekli el değiştiriyordu. Şema sürümü değişince iki havuz da boşaltılır. PostgreSQL'in `max_connections`'ı düğüm başına `Maximum Pool Size` + 2'yi karşılamalıdır. MongoDB adaptöründe üyelik hâlâ ortak istemci havuzunu kullanır (aynı yük altında denenmedi).
- `StoreRegistration` ([StoreRegistration.cs](../../src/Seyir.Server/StoreRegistration.cs)): dışarıdan verilen depo kaydı. `Create<TLease,…,TNexus>(name, schemaVersion, singleNode, membership)` somut tipleri alır ve `AddStores`'a verir; böylece dış depo da ölçüm sarmalayıcılarıyla kaydedilir. Migration çalışmadığı için şema sürümünü kayıt bildirir: düğüm bu sürümü ilan eder, `ClusterFormat` adım listesiz kurulur (her sürüm bir biçim düzeyi) ve `Observe(schemaVersion)` ile bütün özellikler açılır (0 verilseydi biçim düzeyine bağlı özellikler kapanırdı). `singleNode` ise `Seyir:Address` verilince açılışı durdurur. Tek kullanıcı `bench/Seyir.MemoryServer`'dır (bellek içi depo, yalnızca yük testi; [Test altyapısı](13-test-altyapi.md)); `LayerRulesTests.Server_does_not_ship_test_stores` sunucunun test depolarına referans vermediğini denetler.
- `StartMigrationAsync` ([L551](../../src/Seyir.Server/SeyirHost.cs#L660)): açılış migration'ı, `verifySchema` temsilcisi ve şema izleyicisinin kaydı; `BuildAsync` bunu `builder.Build()` sonrasında çağırır.
- `MigrateAsync` ([L638](../../src/Seyir.Server/SeyirHost.cs#L753)) ve `WatchSchemaAsync` ([L697](../../src/Seyir.Server/SeyirHost.cs#L812)): iki geçişli migration ve düzenli şema/küme biçimi denetimi (5. bölüm). Migration çatısının kendisi [Persistence](10-persistence.md) sayfasında.
- `IntervalOf` / `WatchIntervalOf` ([L523](../../src/Seyir.Server/SeyirHost.cs#L632), [L535](../../src/Seyir.Server/SeyirHost.cs#L644)): "saniye ya da `hh:mm:ss`" ayrıştırma; sınır dışı değer **açılışı durdurur**.
- `ClusterLog` (EventId 1101–1102) ve `MigrationLog` (1001–1007) ([L773](../../src/Seyir.Server/SeyirHost.cs#L888), [L794](../../src/Seyir.Server/SeyirHost.cs#L909)): `app.Logger` üzerinden kaynak üretilmiş log mesajları.

Genel ilke (kodun her yerinde yorumlarda tekrarlanır): **yanlış yazılmış ayar sessizce varsayılana düşmez**; `bool`, port, cell sayısı, aralık, URI hatalıysa `InvalidOperationException` ile açılış durur. `GetValue<T>` trim uyarısı (IL2026) verdiği için ayarlar elle ayrıştırılır ([L410](../../src/Seyir.Server/SeyirHost.cs#L510)); proje AOT uyumlu derlenir (`Directory.Build.targets`).

### 3.2 `TelemetryInterceptor`

`public sealed class TelemetryInterceptor(SeyirMetrics metrics, PeerClients peers, ILogger<TelemetryInterceptor> log) : Interceptor` ([TelemetryInterceptor.cs:26](../../src/Seyir.Server/TelemetryInterceptor.cs#L26)). `AddGrpc(o => o.Interceptors.Add<TelemetryInterceptor>())` ile **bütün servislere** (WorkflowService, OperatorService, AdminService, NodeService, health) uygulanır. Yalnızca `UnaryServerHandler` ezilir; Seyir'in bütün RPC'leri unary'dir (proto'larda `stream` yok).

Her çağrıda:
1. `service_name`: istek iç porta geldiyse (`peers.IsInternal(context)`, yerel port karşılaştırması: [PeerClients.cs:67](../../src/Seyir.Features/WorkflowApi/PeerClients.cs#L67)) `history`, değilse `frontend`. Böylece bir düğümün başka düğüme ilettiği istek **bir kez** `frontend` sayılır.
2. `operation`: gRPC metot adının son parçası; `OperatorService` için `Operator` öneki, `AdminService` için `Admin` öneki ([L113](../../src/Seyir.Server/TelemetryInterceptor.cs#L113)); `WaitNewEvent=true` olan `GetWorkflowExecutionHistory` ise Temporal gibi `PollWorkflowExecutionHistory` ([L37](../../src/Seyir.Server/TelemetryInterceptor.cs#L37)). Sonuç statik bir sözlükte önbelleklenir.
3. `namespace`: mesajın `namespace` alanı protobuf reflection ile **tip başına bir kez** bulunur (`NamespaceField<TRequest>`, [L195](../../src/Seyir.Server/TelemetryInterceptor.cs#L198)). Boşsa `default`; ama kimlikle adreslenen namespace isteğinde (`id`/`namespace_id` dolu) ad yoktur → `_unknown_`. Ad `SeyirMetrics.BoundNamespace` ile süzülür (kayıtlı değilse `_unknown_`).
4. **Yeniden bakma (recheck):** ad var ama henüz bilinmiyorsa (bu düğüm namespace listesini tazelememiş, ör. az önce kaydedilmiş namespace), `service_requests` hemen yazılmaz; istek bitince ad yeniden çözülür ve sayaç o zaman yazılır ([L45–L56](../../src/Seyir.Server/TelemetryInterceptor.cs#L45), `Recheck` [L101](../../src/Seyir.Server/TelemetryInterceptor.cs#L101)). `RegisterNamespace` isteğinin kendisi böylece yeni adla sayılabilir.
5. Dinleyici varsa sunucu span'ı açılır (`StartSpan`, [L86](../../src/Seyir.Server/TelemetryInterceptor.cs#L86)): ebeveyn gelen `traceparent`/`tracestate`; yoksa kök. `Activity.Current` doluysa `null` yapılır ki ASP.NET Core'un (dışa aktarılmayan) istek activity'si ebeveyn olmasın; varsayılan log ayarıyla (`Microsoft.AspNetCore.Hosting.Diagnostics` = `None`) o activity hiç açılmaz. Örneklenmemiş span'a etiket yazılmaz (`IsAllDataRequested`).
6. İstek/yanıttan `temporalWorkflowID`/`temporalRunID` etiketleri (`WorkflowTags<T>`, [L137](../../src/Seyir.Server/TelemetryInterceptor.cs#L140)): `workflow_execution`/`execution` mesajı, `workflow_id`/`run_id` alanları ya da `task_token` (Seyir'in `TaskToken` proto'su; `FlowId`, `RunId`) sırasıyla.
7. Hata: `ErrorTypeOf` ([L228](../../src/Seyir.Server/TelemetryInterceptor.cs#L231)) Temporal'ın Go hata tipi adlarını üretir (`serviceerror.NotFound`, `serviceerror.WorkflowExecutionAlreadyStarted` — `grpc-status-details-bin` içindeki failure detayına bakarak —, `context.DeadlineExceeded`, `context.Canceled`, …) ve "beklenen" (istemci kaynaklı) olup olmadığını söyler. `InvalidArgument`, `NotFound`, `AlreadyExists`, `FailedPrecondition`, `ResourceExhausted`, `Cancelled` … beklenen; `OperationCanceledException` istemcinin süresi dolduğu için olduysa (`context.Deadline <= now`) **beklenmeyen** `context.DeadlineExceeded`. Span durumu OTel RPC kuralıyla yalnızca sunucu kaynaklı kodlarda Error (`IsServerError`, [L129](../../src/Seyir.Server/TelemetryInterceptor.cs#L132)).
8. Geçici veritabanı hatası (istisna ya da iç istisnalarından biri `DbException { IsTransient: true }`, araya `RpcException` girmeden; `TransientStoreError`, [L89](../../src/Seyir.Server/TelemetryInterceptor.cs#L89)) metrik ve span'dan önce `Unavailable` ("Persistence is temporarily unavailable; retry.", özgün istisna `Status.DebugException`'da) yapılır ve uyarı loglanır (`StoreLog` 1903). Yoksa Grpc.AspNetCore `Unknown` ("Exception was thrown by handler") dönerdi: düğüm veritabanından koptuğunda iletilen istekler ve iç çağrılar (`StartTask`, `Deliver`) çağırana böyle yansıyordu (kaos testi `chaos3a`). Ağ bölünmesinde commit'i belirsiz kalan yazı da `Unavailable` alır; istemci tekrarı istek kimliğiyle tekilleşir.

### 3.3 `TracingClientInterceptor` ve `RpcName`

`PeerClients`'a verilir ([SeyirHost.cs:378](../../src/Seyir.Server/SeyirHost.cs#L464)); düğümler arası her unary çağrıda ([TracingClientInterceptor.cs:16](../../src/Seyir.Server/TracingClientInterceptor.cs#L16)):
- Dinleyici yoksa çağrıya dokunmaz.
- `SeyirTracing.StartLeaf(..., ActivityKind.Client)` ile **yaprak** istemci span'ı açar, `traceparent`/`tracestate` başlıklarını mevcut başlıklara ekler; yanıt bitince durum kodunu yazar ve span'ı durdurur (istemci span'ı OK dışındaki her kodda hatalı).
- Span örneklenmediyse (null) ama `Activity.Current` Seyir kaynağından ve canlıysa, bağlam yine taşınır: karşı düğüm yeni kök trace açıp örneklemeyi bozmasın ([L26–L31](../../src/Seyir.Server/TracingClientInterceptor.cs#L26)).
- `RpcName` ([L98](../../src/Seyir.Server/TracingClientInterceptor.cs#L98)): `/paket.Servis/Metot` → span adı `paket.Servis/Metot`, `rpc.system=grpc`, `rpc.service`, `rpc.method`; metot başına bir kez hesaplanır, sunucu interceptor'ı da kullanır.

### 3.4 `LoggingNodeEvents`

`INodeEvents` uygulaması ([LoggingNodeEvents.cs:9](../../src/Seyir.Server/LoggingNodeEvents.cs#L9)); çekirdek (`Seyir.Core.Ports.INodeEvents`) logger bilmediği için olaylar bu sınıfta hem `[LoggerMessage]` kaynak üretimli log'a hem metriğe çevrilir:

| Olay | Metrik | Log (EventId, düzey) |
| --- | --- | --- |
| `CellAcquired` | `sharditem_created_count` | 1001 Information |
| `CellLost` | `sharditem_removed_count` | 1002 Warning |
| `CellReleased` (düzgün kapanışta bırakıldı) | — | 1006 Information (`eng/load/analyze-rolling.py` cell başına sahipsiz kalma süresini bununla ölçer) |
| `CellAcquireFailed` | `seyir_cell_lease_errors{event=acquire_failed}` | 1003 Warning |
| `LeaseRenewalFailed` (hata yok = başkası devraldı) | `seyir_cell_lease_errors{event=renewal_fenced}` | 1004 Warning |
| `LeaseRenewalFailed` (sonucu belirsiz hata) | `seyir_cell_lease_errors{event=renewal_failed}` | 1005 Error |
| `QueueProcessorFailed` | `task_errors{task_category}` | 1101 Warning |
| `TaskParked` | `task_terminal_failures{task_category}` | 1102 Error |
| `QueuePrepareFailed` | `seyir_queue_prepare_failures{task_category}` | 1103 Warning (toplu sayfa hazırlığı başarısız, sayfa task başına işlendi) |
| `MembershipChanged` | `membership_changed_count` + `seyir_cluster_live_members` gauge'u | 1201 Information |
| `MembershipFailed` | `seyir_membership_heartbeat_failures` | 1202 Warning |
| `NamespacePurgeFailed` / `NamespacePurged` | — | 1301 Warning / 1302 Information |
| `JournalScavengeFailed` / `JournalTreesScavenged` | — | 1303 Warning / 1304 Information |
| `TaskTokenNamespaceMismatch` | `seyir_token_namespace_mismatch{operation,enforced}` (frontend) | 1501 Warning, örneklenmiş: 10 sn'de en çok bir satır, aradaki atlananların sayısıyla (istemci her istekte tetikleyebilir; [11](11-api.md)) |
| `BatchRunnerFailed` | — | 1401 Warning (batch yürütücüsü beklenmedik hatayla durdu; işin sonraki uyanması yeniden başlatır, [16](16-batch.md)) |

Kuyruk türü → Temporal kategori adı: Dispatch → `transfer`, Alarm → `timer`, Relay → `outbound`, Catalog → `visibility`, Outbound (Nexus çağrıları) → `nexus` ([L87](../../src/Seyir.Server/LoggingNodeEvents.cs#L93)). Cell kimliği metrik etiketi değildir (16 384'e kadar seri olurdu), yalnızca log satırında.

#### Ayrıntılı teşhis logu (`DiagnosticsLog`)

`Seyir:Diagnostics:Log=true` ile eklenen hosted service ([DiagnosticsLog](../../src/Seyir.Server/DiagnosticsLog.cs#L26)); varsayılan kapalıdır ve kapalıyken hiçbir maliyeti yoktur. `NodeLoadMonitor`'ın her örneğinde (5 sn, [`Sampled`](../../src/Seyir.Features/Diagnostics/NodeLoad.cs#L205) olayı, örnekleyicinin kendi thread'i) şunları yazar:

| EventId | Düzey | İçerik |
| --- | --- | --- |
| 1601 | Information | Düğümün yükü: CPU, bellek, GC, thread pool gecikmesi; cell ve canlı üye sayısı, en geride kuyruk, yazı bileti beklemesi, flow önbelleği (isabet, ıska, atılan); bağlantı havuzu (kullanılan/en çok, bekleyen, zaman aşımı), store ve RPC hızı ile p95'i |
| 1602 | Information | Aralıkta toplam süresi en uzun 6 store işlemi (sayı, ortalama, en uzun) ve yavaş çağrı sayısı |
| 1603 | Information | Aralıktaki RPC ve store hataları, `kaynak/işlem/tür=sayı` biçiminde en sık 8 tür (hata yoksa satır yok) |
| 1604 | Warning | `Seyir:Diagnostics:SlowStoreCall`'dan uzun tek store çağrısı; aralık başına en çok `MaxSlowPerInterval` (10) satır |

- Satır sayısı yükle büyümez. Ölçümler `MeteredStores` ve `TelemetryInterceptor`'ın yazdığı metriklerden bir `MeterListener` ile okunur; istek yoluna yeni kod girmez.
- Özet thread pool'da değil örnekleyicinin thread'inde yazılır: thread pool ya da bağlantı havuzu tıkandığında da log akar.
- Seçenek açıkken log varsayılanları da değişir: konsol satırları tek satır ve UTC zaman damgalıdır, `Grpc` kategorisi `Warning`'dir (gRPC'nin hata başına yazdığı bilgi satırı işlem adı taşımaz ve hata selinde logu doldurur; 1603 onun yerini tutar). Açıkça verilen `Logging:*` ayarı bunları ezer.

### 3.5 `NodeHealthCheck`

`node.Snapshot()` hazır ve drain etmiyorsa Healthy ([NodeHealthCheck.cs:15](../../src/Seyir.Server/NodeHealthCheck.cs#L15)). Üyelik bayatsa da sağlıklı sayılır (istekler kısa süre sonra yeniden denenir); kapanırken sağlıksızdır ki yük dengeleyici yeni istek göndermesin. `grpc.health.v1` servisinde tanınan adlar boş ad ve `temporal.api.workflowservice.v1.WorkflowService` (Temporal'ın bildirdiği ad); diğerleri `NOT_FOUND` ([SeyirHost.cs:403](../../src/Seyir.Server/SeyirHost.cs#L488)).

### 3.6 `SeyirMetrics`

`public sealed class SeyirMetrics : IFlowObserver, IDisposable` ([SeyirMetrics.cs:18](../../src/Seyir.Observability/SeyirMetrics.cs#L18)). Meter adı `"Seyir"`. `IMeterFactory`'den oluşturulur; testler `Meter` özelliğiyle kendi sunucularının meter'ını süzer ([L324](../../src/Seyir.Observability/SeyirMetrics.cs#L396)). Üç görevi var:

1. **RPC metrikleri** — `RecordRequestStarted`/`RecordRequestFinished` ([L329](../../src/Seyir.Observability/SeyirMetrics.cs#L455), [L338](../../src/Seyir.Observability/SeyirMetrics.cs#L464)); `service_requests` Temporal gibi **isteğin başında** sayılır (bekleyen long poll'lar da görünür).
2. **Kalıcılık metrikleri** — `RecordPersistence` ([L367](../../src/Seyir.Observability/SeyirMetrics.cs#L493)); store çağrıları namespace bilmez, etiket her zaman `_unknown_`.
3. **Motor gözlemleri** — `IFlowObserver.Observed(ns, workflowType, taskQueue, observations)` ([L197](../../src/Seyir.Observability/SeyirMetrics.cs#L266)): motor yalnızca **commit edilmiş** yazıların gözlemlerini verir (bkz. `FlowObserverTests`); kapanış sayaçları, activity sonuçları, `task_schedule_to_start_latency`, spekülatif turn sayaçları. Bağlantı noktası: `nodeOptions.Engine with { Observer = SeyirMetrics }` ([SeyirHost.cs:301–293](../../src/Seyir.Server/SeyirHost.cs#L417)). Gözlem türleri [Flow çekirdeği](05-flow-cekirdek.md) sayfasında (`FlowObservation`).

**Kardinalite koruması:** istemcinin uydurduğu adlar seri sınırını doldurmasın diye:
- `NamespaceKnown` (`node.Namespaces.IsKnown`, [SeyirHost.cs:444](../../src/Seyir.Server/SeyirHost.cs#L539)): yalnızca kayıtlı namespace'ler etiket olur. Atanmamışsa (testler, benchmark) her ad kabul edilir.
- `Bound` ([L172](../../src/Seyir.Observability/SeyirMetrics.cs#L227)): namespace için 1000 (`MaxNamespaces`), task queue / workflow tipi / activity tipi için ayrı ayrı 1000 (`MaxTagValues`) ayrı değer; sonrası `_unknown_`. Eşzamanlı eklemede sınır az aşılabilir (kod yorumu).
- `BreakdownByTaskQueue=false` → `taskqueue="__omitted__"`.
- OTel tarafında seri sınırı (cardinality limit): istemcinin verdiği değerlerle (namespace, task queue, workflow/activity tipi)
  etiketlenen metriklerde (`service_*`, `workflow_*`, `activity_*`, `task_schedule_to_start_latency`, spekülatif turn
  metrikleri; [SeyirMetrics.IsHighCardinality](../../src/Seyir.Observability/SeyirMetrics.cs#L51)) 20 000
  (`MetricCardinalityLimit`, [SeyirHost.cs:56](../../src/Seyir.Server/SeyirHost.cs#L57)), öbürlerinde 2000
  (`LowMetricCardinalityLimit`); aşılırsa OTel'in taşma serisi. OTel her metriğin noktalarını sınır kadar baştan ayırır
  (20 000'lik sınır metrik başına ≈ 1,8 MB); yüksek sınırı herkese vermek boşta ~35 MB fazladan bellek tutuyordu.

Sıcak yolda allocation yok: etiketler stack'teki `TagList` ile verilir; `MetricsBenchmarks` bunu 0 B bütçeyle zorlar (`eng/allocation-budget.json`).

### 3.7 `MeteredStores`, `StoreOp`, `StoreCall`

- `MeteredStores.Track` ([MeteredStores.cs:16](../../src/Seyir.Observability/MeteredStores.cs#L16)): iç çağrının `ValueTask`'ı **eşzamanlı başarıyla tamamlandıysa** ölçüm hemen yazılır ve aynı task döner (allocation yok); değilse havuzlanmış async durum makinesiyle (`PoolingAsyncValueTaskMethodBuilder`) beklenir.
- `StoreOp(store, operation, visibility)` ([L80](../../src/Seyir.Observability/MeteredStores.cs#L80)): statik alanlarda tutulan işlem tanımı; span adı `persistence.<Store>/<Operation>` önceden hesaplanır.
- `StoreOp.Begin()` ([L96](../../src/Seyir.Observability/MeteredStores.cs#L96)): `Activity.Current` yoksa **span açmaz** — üyelik heartbeat'i, liste tazeleme gibi arka plan döngüleri ve RPC dışından gelen diğer çağrılar (ör. kira yazısı) boşta duran düğümde tek span'lık trace yağdırmasın. (Kod yorumu "kira yenileme"yi de bu döngüler arasında sayar; ancak cell kirasının süresi yoktur ve periyodik yenilenmez — "yenileme" yalnızca gerektiğinde epoch'u artıran kira yazısıdır, bkz. [Cell ve kuyruklar](04-cell-kuyruklar.md).) Span yapraktır (`StartLeaf`): Current olmaz. `Begin()` argüman sırası sayesinde iç çağrıdan önce değerlendirilir.
- `StoreCall.Failed` ([L116](../../src/Seyir.Observability/MeteredStores.cs#L116)): `OperationCanceledException` ve `JournalConflictException` "beklenen"dir (`persistence_errors`'a girmez, span Error olmaz). `error_type` etiketi **istisna tipinin .NET adı**dır (ör. `JournalConflictException`), Temporal'ın `serviceerror.*` adları değil.

Sarmalayıcılar ve işlem adları (Temporal'ın persistence işlem adları; karşılığı olmayanlar `Seyir` önekli):

| Sarmalayıcı (port) | Span store adı | `service_name` | İşlemler |
| --- | --- | --- | --- |
| `MeteredFlowStore` (`IFlowStore`) | ExecutionStore | history | `CreateWorkflowExecution`, `UpdateWorkflowExecution`, `GetWorkflowExecution`, `GetCurrentExecution`, `ListConcreteExecutions`, `DeleteWorkflowExecution`, `SeyirDeleteRealmExecutions`, `DeleteHistoryBranch`, `GetAllHistoryTreeBranches`, `SeyirEnqueueTasks`, `SeyirFindStoredExecutions` |
| `MeteredJournalStore` (`IJournalStore`) | ExecutionStore | history | `AppendHistoryNodes` (yalnızca tek başına journal yazısı; motorun düğümleri `UpdateWorkflowExecution`/`CreateWorkflowExecution` içinde), `ReadHistoryBranch` |
| `MeteredCellQueueStore` (`ICellQueueStore`) | ExecutionStore | history | `Get{Transfer,Timer,Outbound,Visibility,Nexus}Tasks`, `RangeComplete{…}Tasks`, `EnqueueMessageToDLQ` (park) |
| `MeteredLaneStore` (`ILaneStore`) | TaskStore | **matching** | `UpdateTaskQueue` (acquire), `CreateTasks`, `GetTasks`, `CompleteTasksLessThan`, `SeyirCountTasks` (toplam ve seviye başına), `SeyirGetMaxPass`, `SeyirDeleteRealmTaskQueues` |
| `MeteredMembershipStore` (`IMembershipStore`) | ClusterMetadataStore | history | `UpsertClusterMembership`, `GetClusterMembers`, `SeyirLeaveClusterMembership`, `PruneClusterMembership` |
| `MeteredClusterSettingsStore` | ClusterMetadataStore | history | `SeyirGetOrInitClusterSetting`, `SeyirGetClusterSetting`, `SeyirCompareAndSetClusterSetting` |
| `MeteredNexusEndpointStore` (`INexusEndpointStore`) | NexusEndpointStore | matching | `SeyirGetNexusEndpointsVersion`, `ListNexusEndpoints`, `CreateOrUpdateNexusEndpoint`, `DeleteNexusEndpoint` |
| `MeteredCellLeaseStore` (`ICellLeaseStore`) | ShardStore | history | `GetOrCreateShard`, `UpdateShard`, `AssertShardOwnership` |
| `MeteredCatalogStore` (`ICatalogStore`) | VisibilityStore / MetadataStore | frontend (liste, sayım, namespace ve search attribute kaydı) / history (upsert, silme, temizlik) | Görünürlük (`visibility_persistence_*`): `UpsertWorkflowExecution`, `SeyirUpsertWorkflowExecutions` (toplu yazı, tek çağrı), `DeleteWorkflowExecution`, `ListWorkflowExecutions`, `CountWorkflowExecutions`, `SeyirDeleteRealmWorkflowExecutions`. Diğerleri `persistence_*`: `SeyirListSearchAttributes`, `SeyirAddSearchAttributes`, `SeyirRemoveSearchAttributes`, `SeyirListSearchAttributeScrubs`, `SeyirScrubSearchAttributeColumn`, `ListNamespaces`, `CreateNamespace`, `UpdateNamespace`, `SeyirMarkNamespaceCellPurged`, `SeyirCountNamespaceCellsPurged` |

Port arayüzlerinin anlamı: [Persistence](10-persistence.md).

### 3.8 `SeyirTracing` (çekirdekte)

`public static class SeyirTracing` ([SeyirTracing.cs:11](../../src/Seyir.Core/SeyirTracing.cs#L11)). Çekirdek OTel paketine bağlı değildir (mimari testi `OpenTelemetry` referansını yasaklar); `System.Diagnostics.ActivitySource("Seyir")` yeterlidir, dışa aktarıcıyı Server bağlar (`AddSource(SeyirTracing.Name)`, [SeyirHost.cs:107](../../src/Seyir.Server/SeyirHost.cs#L108)). Dinleyici yoksa her span çağrısının maliyeti tek bir `HasListeners()`.

- `StartLeaf(name, kind)` ([L25](../../src/Seyir.Core/SeyirTracing.cs#L25)): span başlatır ama `Activity.Current`'ı **eski değerine geri koyar**. Önceki Current durmuşsa (RPC'den kopmuş bir zamanlayıcı gibi) durmuş span Current yapılamayacağından (atama sessizce yok sayılır, yaprak Current kalırdı) `null` yapar. Store ve düğümler arası çağrılar bunu kullanır: iç çağrı senkron istisna fırlatsa bile çağıranın bağlamı bozulmaz.
- `StartDetachedTask(taskType, flowId, runId, taskId?)` ([L47](../../src/Seyir.Core/SeyirTracing.cs#L47)): önce `Activity.Current = null`, sonra `queue.Execute/<TaskType>` adlı **kök** consumer span'ı; `temporalWorkflowID`, `temporalRunID`, `queue.task.type`, `queue.task.id`. "Yalnızca async metodun başında çağrılmalı" kuralı vardır: Current değişikliği o async metodun yürütme bağlamında kalır. Kullanım yerleri: spekülatif turn'ün teslimi ve zaman aşımı ([FlowEngine.cs:1056](../../src/Seyir.Core/Flows/FlowEngine.cs#L1134), [FlowEngine.cs:1088](../../src/Seyir.Core/Flows/FlowEngine.cs#L1166)).
- `TraceQueueTaskAsync` ([L93](../../src/Seyir.Core/SeyirTracing.cs#L93), `internal`): kuyruk işleyicisinin bir görevini kök span'a sarar; işleyicinin store ve düğümler arası çağrıları onun altında görünür. Geçici hatalar (`PageProcessor.IsTransient`: iptal, cell/lane kaybı, erişilemeyen düğüm) span'ı Error yapmaz. Durum `TState` ile geçirilir; çağıranlar statik lambda verir, dinleyici yokken closure ayrılmaz ([QueueProcessors.cs:190](../../src/Seyir.Core/Queues/QueueProcessors.cs#L222), [L272](../../src/Seyir.Core/Queues/QueueProcessors.cs#L365), [L299](../../src/Seyir.Core/Queues/QueueProcessors.cs#L402), [L480](../../src/Seyir.Core/Queues/QueueProcessors.cs#L840)). Alarm türü → span adı eşlemesi `QueueProcessors.TaskTypeOf` ([L487](../../src/Seyir.Core/Queues/QueueProcessors.cs#L847)).
- `Fail(span, error, expected)` ([L72](../../src/Seyir.Core/SeyirTracing.cs#L72)): istisnayı olay olarak yazar; beklenmeyense durum Error (açıklama: istisna tipi adı).

### 3.9 Arayüz (`Seyir.Ui`)

Ayrı bir Blazor Web App (interactive server). Arayüz Seyir'in kendi küçük tasarım sistemine ([seyir.css](../../src/Seyir.Ui/wwwroot/seyir.css)) ve .NET'in `QuickGrid`'ine taşınıyor (kullanıcı kararı, Aralık 2026); yan menü, workflow listesi ve ayrıntı sayfasının tamamı (işlem diyalogları hariç) taşındı. Namespace ve küme sayfaları ve işlem diyalogları (`WorkflowActions`) hâlâ MudBlazor 9.14 kullanır; MudBlazor teması Seyir tokenlarına yakın tutulur, taşıma bitince paket kalkar. Csproj yalnızca `Seyir.Protocol`'e bağlıdır ([Seyir.Ui.csproj](../../src/Seyir.Ui/Seyir.Ui.csproj)): motorun, store'ların ya da Features'ın koduna erişemez; Temporal Web UI gibi gRPC istemcisidir, bu yüzden sunucudan ayrı çalışır ve ölçeklenir.

- **`Program.cs`**: `GrpcChannel` singleton (`MaxReceiveMessageSize` 64 MB — büyük geçmiş sayfaları ve 2 MB'lık payload'lar 4 MB'a sığmayabilir), `WorkflowServiceClient`, `OperatorServiceClient`, `ClusterApi(AdminServiceClient)`, `UiOptions`, `SeyirApi` singleton'ları ([Program.cs:31–43](../../src/Seyir.Ui/Program.cs#L31)). SignalR hub mesaj sınırı 2 MB (büyük signal girdisi bağlantıyı açıklamasız koparmasın, [L46](../../src/Seyir.Ui/Program.cs#L47)). `UseStaticWebAssets()` Development dışında build çıktısından çalışırken de `_framework/blazor.web.js` ve MudBlazor dosyaları bulunsun diye ([L13](../../src/Seyir.Ui/Program.cs#L13)).
- **`SeyirApi`**: her çağrı `deadline = now + 15 sn` (`DefaultTimeout`, [SeyirApi.cs:55](../../src/Seyir.Ui/Services/SeyirApi.cs#L55)) taşır; hata `RpcException` olarak sayfaya geçer, sayfa `UiErrors.Of` ile metne çevirir. Değiştiren her işlem önce `RequireWritable()` çağırır ([L46](../../src/Seyir.Ui/Services/SeyirApi.cs#L46)): **düğmeyi gizlemek tek koruma olmasın** diye salt-okunur ayarda istek sunucuya hiç gitmez. İşlemlerde `Identity = "seyir-ui"`.
- **Komut paleti ve CLI**: Ctrl+K (⌘K) her sayfada paleti açar (`seyir.js` belge düzeyinde dinler, bileşen kendini kaydeder). Eşleşen sayfa yoksa yazılan metin bir kimlik sayılır ve "Workflow aç", "ID'si ile başlayanlar", "Task queue aç", "Schedule aç" önerilir. Son açılan 8 workflow tarayıcıda (`localStorage` `seyir.recent`) saklanır; ayrıntı sayfası her yüklemede ekler. "CLI" menüsü değiştiren komutları (signal, iptal, sonlandırma, reset) yalnızca kopyalar; tırnaklama POSIX kabukları içindir (PowerShell değil), kimlikte kontrol ya da yön değiştiren karakter varsa uyarı gösterir; arayüz salt okunurken de görünür (komut kullanıcının kendi yetkisiyle çalışır). Açılır menüler `details.sy-menu`: dışarı tıklayınca ya da Esc ile kapanır.
- **Tasarım sistemi**: renkler, aralıklar ve yazı boyları `seyir.css`'te CSS değişkenleri (`--sy-*`); tema `<html data-theme>` ile seçilir. Tercih (`system`/`light`/`dark`) tarayıcıda `localStorage`'da (`seyir.theme`) saklanır; `App.razor`'daki satır içi betik temayı Blazor bağlanmadan önce uygular (açılışta yanıp sönme olmasın). Durum renkleri yalnızca durum için kullanılır (`StatusText.Tone`). Satırlar gerçek link'tir: `.sy-rowlink::after` satırın tamamını kaplar, orta tık ve yeni sekmede açma çalışır; kopyala düğmesi ve filtre linkleri `.sy-above` ile üstte kalır. `QuickGrid` ve MudBlazor'un ikisi de `TemplateColumn` tanımladığı için listede `QuickGrid` kolonu tam adla yazılır.
- **`UiClock` / `UiBrowser`** (devre başına, scoped): sunucu tarayıcının saat dilimini bilmez; `MainLayout` ilk çizimden sonra `seyir.js`'in `init`'ini çağırır, gelen IANA saat dilimi ve kayıtlı UTC/yerel seçimi `UiClock.Configure` ile yazılır ve `Changed` olayıyla `Time` bileşenleri yeniden çizilir. O ana kadar ve saat dilimi tanınmazsa UTC kullanılır (`InvariantGlobalization` açık; macOS/Linux'ta IANA adları sistemin tz verisinden okunur, Windows'ta dönüşüm ICU gerektirdiğinden UTC'ye düşebilir, doğrulanmadı). Göreli zaman çizim anında hesaplanır, kendiliğinden ilerlemez. Panoya kopyalama güvenli olmayan bağlamda (`http` + uzak adres) `execCommand("copy")`'ye düşer. JS çağrıları devre koptuysa sessizce başarısız sayılır.
- **`WorkflowFilter`**: liste formu (Workflow ID başı → `WorkflowId STARTS_WITH`, tip, task queue, başlangıç aralığı → `StartTime > '…Z'`, ek sorgu parantez içinde) `AND` ile birleştirilir; dizgilerde tek tırnak ikilenir. Aralık her aramada şimdiye göre yeniden hesaplanır. Kurulan sorgu (durum dahil) sayfada gösterilir ve kopyalanabilir. Durum sayıları aynı filtreyle `CountWorkflowExecutions` + `GROUP BY ExecutionStatus` (`SeyirApi.CountByStatusAsync`) sorgusundan gelir ve listeyle paralel okunur; okunamazsa çiplerde sayı gösterilmez.
- **Geçmiş görünümü** (`HistoryGroups`, `HistoryPanel`): Gruplu görünümde her activity, timer, child, Nexus işlemi, dışarıya signal/iptal isteği ve update tek satırdır (Nexus işleminin iptal isteği de kendi satırında; işlem bittikten sonra gelen iptal cevabı onu yeniden açmaz); olaylar başlatan olayın kimliğiyle eşlenir (`ScheduledEventId`, `StartedEventId`, `InitiatedEventId`, `AcceptedEventId`). Başarılı workflow task'ları (her adımın planlandı/başladı/tamamlandı üçlüsü) gizlenir (`wft=1` gösterir); hata ya da zaman aşımıyla biten workflow task'ı her zaman satırdır (nondeterminism gibi neden Türkçe). Başlatanı geçmişte olmayan olay (kesilmiş geçmiş) kendi satırında kalır. Activity yeniden denemeleri geçmişe yazılmaz (Temporal yalnızca son denemenin başlangıcını yazar): açık activity satırının durumu, denemesi ve son hatası `DescribeWorkflowExecution`'ın bekleyen activity bilgisinden gelir. Tümü görünümü `Virtualize` ile çizilir (satır 34 px); seçili olay bağlantıda (`event=`), bağlantıyla açılınca kutu o satıra kaydırılır. JSON görünümü ilk 2000 olayı gösterir; "JSON indir" bütün gösterilen olayları indirir (okunur payload'lı olay dizisi, Temporal'ın ham proto JSON'u değil). Reset noktaları (tamamlanan workflow task'lar) hemen öncesindeki olayla etiketlenir (`HistoryGroups.ResetPoints`).
- **Bekleyenler sekmesi**: bekleyen activity'lerin yanında bekleyen Nexus işlemleri (endpoint, deneme, son hata, sonraki deneme, kesici bekleniyorsa nedeni, iptal durumu) ve tamamlanma geri çağrıları; hepsi `DescribeWorkflowExecution`'dan okunur ([19](19-nexus.md) §6.1). Sekmenin sayısı Nexus işlemlerini de içerir.
- **Schedule formu**: sunucu cron'u yapılandırılmış takvime çevirip saklar, Describe kullanıcının yazdığını değil bunu döner; form takvimi `ScheduleCron` ile yeniden cron yazar (gün ve hafta günü Seyir'de de VE'lenir, saniye ve yıl 7 alanla taşınır; çeviri kayıpsızdır). Hariç tutulan takvimler cron'la yazılamaz: formda salt okunur gösterilir, kaydederken korunur, JSON'da düzenlenir. `UpdateSchedule` tanımın tamamını (duraklatma durumu ve kalan çalıştırma dahil) değiştirdiğinden form bunları mevcut değerleriyle gönderir; memo ve search attribute gönderilmez (sunucuda korunur). Önizleme için Temporal API'sinde kaydedilmemiş takvimi hesaplayan çağrı olmadığından yönetim servisine `PreviewSchedule` eklendi ([11](11-api.md)). Form ↔ JSON geçişinde formun geçersiz alanı ya da geçersiz JSON geçişi durdurur (veri kaybolmaz).
- **Workflow başlatma** (liste sayfasında "Başlat", ayrıntı sayfasında "Benzerini başlat"): MudBlazor'suz yeni form. "Benzerini başlat" tip, task queue, girdi ve run/execution zaman aşımlarını kaynak run'ın başlangıç olayından alır; ID yeni önerilir (kaynak ID + kısa ek), politikalar varsayılana döner, workflow task zaman aşımı 10 sn değilse kopyalanır. Girdi `json/plain` (ya da `binary/null`) değilse kopyalanmaz ve uyarılır. Task queue son workflow'larda görülmediyse "worker dinlemiyor olabilir" uyarısı çıkar. Hatalar: ID kullanılamıyor (çakışma ya da yeniden kullanım politikası; çalışan run'a bağlantı), geçersiz süre ya da JSON (gönderilmeden).
- **İlişkiler sekmesi** (yalnızca ebeveyni ya da child'ı olan run'da): kök `DescribeWorkflowExecution`'ın `RootExecution`'ından alınır (kök run kendi köküdür); sekme açılınca `RootWorkflowId = … AND RootRunId = …` ile kökün ve bütün torunlarının listesi okunur (sayfalı, en çok 1000; fazlası "listede aç" ile görünür) ve `ParentExecution` ile ağaç kurulur. Görünürlük namespace'e bağlı olduğundan başka namespace'teki child'lar ağaçta yoktur (Özet'teki child listesinde bağlantıları var). Ebeveyni listede olmayan run'lar (ebeveyn silinmiş ya da sınır dışında) ayrı gösterilir. Görünürlük sonradan yazıldığından yeni başlayan bir child bir an görünmeyebilir: "Yenile".
- **Sorgu sekmesi**: arayüz worker'a sunucu üzerinden `QueryWorkflow` gönderir; cevabı worker verir (kapanmış run'da da: worker geçmişi yeniden oynatır), çalışan worker yoksa sunucu süre aşımıyla döner ("Worker cevap vermedi"). Tanımlar sekme açılınca bir kez `__temporal_workflow_metadata` ile okunur (payload `json/protobuf` ya da `binary/protobuf` `WorkflowMetadata`); SDK bu query'yi bilmiyorsa hata gösterilmez, serbest ad yazılır. Yığın izi isteğe bağlıdır (düğmeyle): .NET SDK'da `TemporalWorkerOptions.WorkflowStackTrace` varsayılan kapalıdır ve worker query'yi reddeder; arayüz bunu açıklar ve ayarı yazar. Argüman alanı tek JSON değeri ya da (kutu işaretliyse) dizinin elemanları ayrı `json/plain` payload'lar olarak gider. Update `WaitPolicy=Completed` ile gönderilir; validator reddi ve handler hatası başarısız sonuç olarak gösterilir. Aynı formda yeniden gönderme yeni Update kimliği alır.
- **Bekleme ayrıntısı** (ayrıntı sayfası, `WorkflowDetail.ProbeWaitAsync`): run çalışıyor ve hiçbir iş beklemiyorsa (workflow task, activity, child, Nexus) ilerlemesi bir timer'a ya da dışarıdan gelecek signal/update'e bağlıdır; sunucunun teşhisi bunu söyler ama kodun neyi beklediğini bilemez. Arayüz bu durumda worker'a paralel iki yerleşik query gönderir: `__stack_trace` ve `__temporal_workflow_metadata`. Sonuç `workflow.waiting_external` ya da `workflow.waiting_timer` bulgusunun altında gösterilir (`WaitDetails`). Yalnızca ayrıntı sayfası açıkken sorulur, her bekleme için bir kez (anahtar: run + geçmiş uzunluğu; canlı izlemede yeni olaylardan sonra run yeniden boşta kalırsa bir kez daha); listelerde ya da sayfa kapalıyken sorulmaz. Python SDK'nın yığın izi askıdaki coroutine'in yalnızca en üst çerçevesini verir (asyncio sınırı): `wait_condition` satırı görünmez, yalnızca signal/update adları ve not gösterilir (temporalio 1.38, LangGraph human-in-the-loop örneğiyle denendi). .NET'te yığın izi kapalıysa (varsayılan) tanımlar yine gösterilir. İki query de alınamazsa (worker yok: 15 sn sonra) kısa bir not çıkar, sunucunun teşhisi tek başına kalır.
- **Canlı izleme** (ayrıntı sayfası, run çalışıyorsa ve geçmiş kesilmediyse varsayılan açık): sayfa jetonu opak olduğundan istemci devam noktasını kendisi kuramaz; `SeyirApi.ReadHistoryAsync` son sayfanın jetonunu da döner, `WaitHistoryAsync` (`WaitNewEvent=true`, istemci süresi 25 sn, sunucu en çok 20 sn bekler) bu jetonla son sayfayı yeniden okur ve devam jetonunu alır; sonraki çağrılar yeni olay gelene ya da süre dolana kadar bekler (süre dolarsa boş sayfa ve aynı jeton). Yeni olaylar kimliğe göre tekilleştirilip eklenir ve ayrıntı yeniden okunur. Bekleyen işler olay üretmeden değiştiği için ikinci bir döngü ayrıntıyı 4 sn'de bir okur. Jeton boşalınca (run kapandı) ya da sayfa yeniden yüklenince döngüler durur; 10 000 olay sınırına varılırsa geçmiş kesilmiş sayılır ve izleme biter.
- **`ClusterApi`**: `DescribeCluster` cevabından cell durumu (`HealthOf`, [ClusterApi.cs:35](../../src/Seyir.Ui/Services/ClusterApi.cs#L46): birden çok durdurulmayan tutan → Contested; halkadaki sahip bilinmiyor → Unknown; tek tutan halkadaki sahipse ve bırakmıyorsa → Settled; diğer → Moving) ve üye durumu metni (`StateOf`/`DetailOf`).
- **`PayloadText`**: arayüz **data converter/codec bilmez**: `json/plain` ve `json/protobuf` ham JSON, `binary/null` "null", ≤64 baytlık `binary/plain` base64, diğerleri `<kodlama, N bayt>` ([PayloadText.cs:26](../../src/Seyir.Ui/Services/PayloadText.cs#L26)). JSON metninde `\u00FC` gibi kaçışlar varsa (SDK'lar ü, ş ve `<` gibi karakterleri kaçırır) değer `Readable` ile kaçışsız yeniden yazılır; değer değişmez. `AttributesOf` ([L99](../../src/Seyir.Ui/Services/PayloadText.cs#L99)) olay özniteliklerinin bir kopyasında her payload verisini ve metadata değerini benzersiz bir yer tutucuyla değiştirir, `JsonFormatter` ile JSON'a döker, sonra yer tutucuları okunur metinle değiştirir (başka alanlarda geçen aynı metne dokunmaz; protobuf JSON'unda bytes alanları base64 olduğu için yer tutucunun base64'ü aranır). `JsonPayloads` ([L76](../../src/Seyir.Ui/Services/PayloadText.cs#L76)) kullanıcının yazdığı JSON'u doğrular ve tek bir `json/plain` payload yapar (SDK'ların varsayılan dönüştürücüsünün biçimi).

Sayfalar ve çağırdıkları API'ler:

| Sayfa / bileşen | Rota | Çağrılan RPC'ler (servis) |
| --- | --- | --- |
| `Home.razor` | `/` | `ListNamespaces` (WorkflowService) → `default` varsa ona, yoksa ilk namespace'e yönlendirir; hata olursa `default`. |
| `Namespaces.razor` | `/namespaces` | `ListNamespaces` (100'lük sayfalar, hepsi okunur, ada göre sıralanır). `ReadOnly=false` iken oluşturma `RegisterNamespace` çağırır ve yeni namespace'in sayfasına gider. |
| `NexusEndpoints.razor` | `/nexus` | `OperatorService.ListNexusEndpoints` (100'lük sayfalar, ada göre sıralanır); `ReadOnly=false` iken diyaloglar `CreateNexusEndpoint`, `UpdateNexusEndpoint` (okunan sürümle: arada değiştiyse reddedilir), `DeleteNexusEndpoint` ve hedef seçimi için `ListNamespaces`. Form yalnızca worker hedefi yazar: dış adresli hedef ve değişmeyen açıklama düzenlemede aynen korunur (`NexusEndpointDraft.ToSpec`). |
| `NamespaceDetail.razor` | `/namespaces/{Namespace}` | `DescribeNamespace`; namespace silinmemişse paralel olarak `ListSearchAttributes` (OperatorService) ve `CountWorkflowExecutions` (boş sorgu). Biri hata verirse yalnızca kendi alanı hata gösterir. `ReadOnly=false` iken düzenleme `UpdateNamespace` (yalnızca değişen alanlar; sunucu boş açıklama ve e-postayı "değiştirme" saydığı için bu alanlar boşaltılamaz), silme `OperatorService.DeleteNamespace` (kimlikle: ad başka bir namespace'e geçtiyse ona dokunulmaz), search attribute'lar için `AddSearchAttributes` ve `RemoveSearchAttributes`. |
| `MainLayout.razor` | (her sayfa) | `ListNamespaces` (yan menüdeki seçici; okunamazsa yalnızca adresteki namespace görünür); seçili namespace için 10 sn'de bir `AdminService/ListWorkflowRules` (etkin kural uyarısı ve menüdeki sayı; okunamazsa gösterilmez). |
| `Workflows.razor` | `/namespaces/{Namespace}/workflows?wid=&type=&tq=&range=&query=&status=` | `ListWorkflowExecutions` (50'lik sayfa, `next_page_token`) ve paralel `CountWorkflowExecutions` (`filtre GROUP BY ExecutionStatus`). Otomatik yenileme açıksa 5 sn'de bir, satırlar boşaltılmadan yüklenmiş kadar (en çok 500) satır ve sayılar yeniden okunur. Sorgu `WorkflowFilter.Build` + `WorkflowQueries.Combine` ile `(filtre) AND ExecutionStatus = 'X'`. |
| `WorkflowDetail.razor` | `/namespaces/{Namespace}/workflow?id=&run=&tab=` (`tab`: özet, `history`, `timeline`, `pending`, `relations`, `query`) | Yalnızca `tab` değişince yeniden okunmaz. Run çalışıyorsa `AdminService/DiagnoseWorkflow` (yüklemede, yeni olayda ve canlı izlemede ≈12 sn'de bir; okunamazsa bant gösterilmez): bulgular sayfanın başında, kurallar sunucuda; kapanmış run'da kapanış bandı. `DescribeWorkflowExecution` (run boşsa güncel run; bekleyen workflow task, activity'lerin deneme, son hata, heartbeat ve son worker bilgisi, zaman aşımları, search attribute ve memo bundan gösterilir), sonra o run için `GetWorkflowExecutionHistory` (1000'lik sayfalar, en çok 10 001 olay istenir, 10 000 gösterilir; canlı izlemede `WaitNewEvent` long poll'u ve 4 sn'de bir `DescribeWorkflowExecution`); geçmiş kesildiyse ve run çalışmıyorsa `HistoryEventFilterType=CloseEvent` ile kapanış olayı ayrıca okunur. |
| `ScheduleEdit.razor` | `/namespaces/{Namespace}/schedule/edit?id=&like=` | Açılışta `DescribeSchedule` (düzenleme ve benzerini oluşturma; conflict token saklanır) ve son 200 workflow (öneriler). Her değişiklikten 400 ms sonra `AdminService/PreviewSchedule` (10 an; geçersiz takvimde doğrulama mesajı). Kaydet: `CreateSchedule` (aynı değerlerle yeniden gönderme aynı istek kimliği) ya da `UpdateSchedule` (token uyuşmazsa "arada değişti" ve güncel hali yükleme seçeneği); başarıda ayrıntıya gider. |
| `StartWorkflow.razor` | `/namespaces/{Namespace}/start?like=&run=` | Açılışta son 200 workflow (`ListWorkflowExecutions`, öneri listesi) ve `like` verildiyse kaynak run'ın ilk olayı (`GetWorkflowExecutionHistory`, 1 olay). Başlat: `StartWorkflowExecution`; yeni run başladıysa onun sayfasına gider, `UseExisting` çalışan run'ı döndürdüyse bağlantı gösterir. Aynı değerlerle yeniden gönderme aynı istek kimliğini taşır (ikinci run başlamaz). "Birlikte gönder" seçiliyse `SignalWithStartWorkflowExecution` ya da `ExecuteMultiOperation`: signal yeni run başlattıysa onun sayfasına, çalışan run'a gittiyse bağlantıya; update'in sonucu sayfada gösterilir. Update kimliği istek kimliğidir; mesaj iletildikten sonra yeniden gönderme yeni bir mesajdır, sonuç alınamadıysa (worker yok, süre aşımı) aynı update'in sonucunu bekler. |
| `CompareRuns.razor` | `/namespaces/{Namespace}/compare?id=&a=&bid=&b=` | A ve B'nin ayrıntısı ve geçmişi (en çok 10 000 olay) paralel okunur. Adım dizisi workflow'un komutları ve dışarıdan gelen olaylardır, sonuçlarıyla ("Activity Charge → hata"); workflow task'ları dışarıda: aynı kodun iki run'ı aynı diziyi üretir, ilk farklı adım ayrışmanın yeridir. Girdiler aynıysa ayrışma koddan ya da dış sistemlerden, değilse girdiden. Worker build satırı son tamamlanan workflow task'ının build kimliğidir (sürüm farkı). |
| `Schedules.razor`, `ScheduleDetail.razor` | `/namespaces/{Namespace}/schedules`, `/schedule?id=` | `ListSchedules` (50'lik sayfa), `DescribeSchedule`; başlattığı workflow'lar `TemporalScheduledById` sorgusuyla listeye bağlanır. İşlemler `PatchSchedule` (pause/unpause, trigger_immediately, backfill_request) ve `DeleteSchedule`; backfill diyaloğu aralık değiştikçe `ListScheduleMatchingTimes` okur; işlemden sonra ayrıntı yeniden okunur. |
| `Batches.razor`, `BatchDetail.razor`, `BatchStart.razor` | `/namespaces/{Namespace}/batches`, `/batch?id=`, (workflow listesinde) | `ListBatchOperations` (50'lik sayfa), `DescribeBatchOperation`, `StopBatchOperation`; başlatma `CountWorkflowExecutions` (diyalogdaki sayı) ve `StartBatchOperation` (`visibility_query` = listenin sorgusu, `identity` = `seyir-ui`). |
| `WorkflowRules.razor`, `HoldWizard.razor` | `/namespaces/{Namespace}/rules`, (workflow listesinde) | `AdminService`: `ListWorkflowRules`, `DescribeWorkflowRule` (uyan çalışan sayısı), `CreateWorkflowRule` (`identity` = `seyir-ui`), `ExtendWorkflowRule`, `DeleteWorkflowRule`, `DescribeCluster` (yayılma); sihirbazda `CountWorkflowExecutions`, sonlandırmada `StartBatchOperation`. |
| `TaskQueues.razor` | `/namespaces/{Namespace}/task-queues` | Temporal API'si task queue listelemez: `ListWorkers` (heartbeat'lerin task queue'su) ve son 500 workflow'un (`ListWorkflowExecutions`) task queue'larından derlenir. |
| `TaskQueueDetail.razor` | `/namespaces/{Namespace}/task-queue?name=` | Workflow ve activity türü için ayrı `DescribeTaskQueue` (`ReportStats`), `ListWorkers` (`TaskQueue = '…'`), teşhis için `AdminService/DiagnoseTaskQueue` (sunucu desteklemiyorsa ya da okunamazsa teşhis gösterilmez, gözlem gösterilir). Poller'ın "son poll" zamanı poll'un başladığı andır: sağlıklı bir worker long poll beklerken bir dakikaya yakın eski görünebilir. |
| `Workers.razor` | `/namespaces/{Namespace}/workers` | `ListWorkers` (en çok 1000). .NET SDK 1.22 heartbeat göndermez; o worker'lar yalnızca task queue'nun poller listesinde görünür. |
| `Activities.razor`, `ActivityDetail.razor`, `StartActivity.razor` | `/namespaces/{Namespace}/activities`, `/activity?id=&run=`, `/activity/start` | `ListActivityExecutions` (durum `ExecutionStatus = '…'`), `DescribeActivityExecution` (girdi, sonuç, heartbeat ayrıntısı ve son hata istenir). `ReadOnly=false` iken `StartActivityExecution`, `RequestCancelActivityExecution`, `TerminateActivityExecution`, `DeleteActivityExecution` ve workflow'un Bekleyenler sekmesiyle ortak olan `PauseActivityExecution`, `UnpauseActivityExecution`, `ResetActivityExecution`, `UpdateActivityExecutionOptions`, `RespondActivityTaskCompletedById`, `RespondActivityTaskFailedById`. Sunucu başlamamış denemeyi tamamlar ama başarısız saymaz (`NotFound`); bu yüzden "Başarısız say" yalnızca deneme bir worker'dayken açıktır. |
| `WorkflowActions.razor` | (ayrıntı sayfasında) | `SignalWorkflowExecution`, `RequestCancelWorkflowExecution`, `TerminateWorkflowExecution`, `ResetWorkflowExecution`, `DeleteWorkflowExecution`, `PauseWorkflowExecution`, `UnpauseWorkflowExecution` (çalışan run'da "Duraklat", duraklatılmışta "Devam ettir"; kimlik `seyir-ui`, diyalog başına `request_id`). |
| `Cluster.razor` | `/cluster` | `seyir.admin.v1.AdminService/AnalyzeCluster` (küme görüntüsünü de taşır; veritabanı yanıt vermezken de cevap verir); desteklemeyen ya da hata veren sunucuda `DescribeCluster` (Seyir'e özgü; Unimplemented dönerse "sunucu yönetim servisini desteklemiyor"). Kutucuklar: işlemci, thread pool gecikmesi, RPC/store p95, workflow task ve activity bekleme (schedule-to-start) p95 (ayrı kutular; alt satırda aralığın en geç verilen task queue'su), kuyruk gecikmesi, flow önbelleği, yazı bileti beklemesi, GC, bellek; varsa DB havuzu, HTTP kuyruğu, SQLite yazarı. Kutucuğun rengi sunucunun o düğüm için verdiği bulgudan gelir (ör. `node.thread_pool_starved` → thread pool kutucuğu); arayüz eşik taşımaz. Bulgunun "Düğüm" bağlantısı kartına kaydırır. |

Workflow, schedule ve activity kimlikleri ve task queue adı yol parçası değil **sorgu dizgisinde** taşınır, çünkü `/` içerebilir (`Links`, [Links.cs](../../src/Seyir.Ui/Services/Links.cs)).

## 4. Akışlar

### 4.1 Açılış (`BuildAsync` → `RunAsync`)

```mermaid
sequenceDiagram
    autonumber
    participant P as Program
    participant H as SeyirHost.BuildAsync
    participant DI as ServiceCollection
    participant DB as Veritabanı
    participant App as WebApplication
    participant N as SeyirNode (hosted)
    P->>H: BuildAsync(args)
    H->>H: Log varsayılanları (en alttaki kaynak), Seyir:Store
    H->>DI: AddStores (somut + Metered* arayüzler; ya da StoreRegistration), TimeProvider
    H->>H: Port, InternalPort, Bind → ConfigureKestrel (h2c, 2 port)
    H->>H: SeyirNodeOptions (NodeId, CellCount, Sticky, Namespaces...)
    H->>DI: SeyirMetrics, LoggingNodeEvents, PeerClients(+TracingClientInterceptor), SeyirNode, ClusterDescriber
    H->>DI: AddGrpc(TelemetryInterceptor), health checks, AddTelemetryExport
    H->>App: builder.Build()
    H->>DB: MigrateAsync geçiş 1 (kapı kapalı)
    H->>DB: ListLiveAsync + MigrateAsync geçiş 2 (kapı = diğer üyelerin şema sürümleri, açılışta başka üye varsa kapalı)
    H->>H: format.Observe(uygulanan sürüm), verifySchema kapanışını ata
    H->>App: ApplicationStarted → WatchSchemaAsync, ApplicationStopping → node.BeginDrain
    H->>H: metrics.NamespaceKnown = node.Namespaces.IsKnown
    H->>DB: Namespaces.EnsureDefaultAsync (hata açılışı durdurmaz)
    H->>App: MapGrpcService: WorkflowService, OperatorService, AdminService, Health, NodeService
    H-->>P: app
    P->>App: RunAsync()
    App->>N: StartAsync → üyelik kaydı
    N->>H: VerifySchemaAfterJoin → verifySchema (kapalı kapıyla, geri çekilerek yeniden dener)
    N->>N: cell'leri sahiplen (bkz. 03-node-kume)
```

Dikkat edilecek ayrıntılar:
- Migration **`BuildAsync` içinde**, `app.Run`'dan önce yapılır: veritabanı sunucudan yeniyse ya da uygulanmış bir adımın checksum'ı değiştiyse `BuildAsync` istisnayla biter, sunucu hiç dinlemeye başlamaz.
- `VerifySchemaAfterJoin` DI fabrikasında `verifySchema` değişkenini **çağrı anında** okuyan bir lambda olarak kaydedilir ([L244–L280](../../src/Seyir.Server/SeyirHost.cs#L417)); değişken migration'dan sonra atanır ([L431](../../src/Seyir.Server/SeyirHost.cs#L531)). Düğüm üyeliğe kaydolduktan sonra, cell sahiplenmeden önce şemayı kilit altında yeniden denetler: kilidi beklerken katılan eski sürüm bir düğüm kaçmasın. `SchemaIncompatibleException` → `Environment.ExitCode = 1` ve yeniden fırlatma; diğer hatalar 200 ms'den 10 sn'ye geri çekilerek yeniden denenir, bu sürede cell sahiplenilmez.
- `EnsureDefaultAsync` başarısızsa yalnızca uyarı (`ClusterLog` 1102): `default` ilk kullanımda da kaydedilir.

### 4.2 Bir SDK isteği: interceptor, uç nokta, store

```mermaid
sequenceDiagram
    autonumber
    participant SDK as Temporal SDK
    participant K as Kestrel :7233 (h2c)
    participant TI as TelemetryInterceptor
    participant EP as WorkflowServiceEndpoint
    participant E as FlowEngine
    participant MS as MeteredFlowStore
    participant S as Sqlite/PostgresFlowStore
    SDK->>K: StartWorkflowExecution (traceparent opsiyonel)
    K->>TI: UnaryServerHandler
    TI->>TI: service=frontend, operation, namespace (BoundNamespace)
    TI->>TI: service_requests++ , span "temporal.api.workflowservice.v1.WorkflowService/StartWorkflowExecution" (Current)
    TI->>EP: continuation(request)
    EP->>E: StartAsync
    E->>MS: CreateAsync
    MS->>MS: StoreOp.Begin(): Current var → yaprak span "persistence.ExecutionStore/CreateWorkflowExecution"
    MS->>S: CreateAsync
    S-->>MS: sonuç
    MS->>MS: persistence_requests/latency, span.Stop
    MS-->>E: sonuç
    E-->>EP: run ID
    EP-->>TI: yanıt
    TI->>TI: service_latency, temporalWorkflowID/RunID, rpc.grpc.status_code=0
    TI-->>SDK: yanıt
```

### 4.3 İletilen istek ve trace bağlamı

Flow'un cell'i başka düğümdeyse uç nokta isteği `PeerClients` ile sahibin **iç portuna** iletir (ayrıntı: [Düğüm ve küme](03-node-kume.md), [API](11-api.md)).

```mermaid
sequenceDiagram
    autonumber
    participant SDK
    participant A as Düğüm A (SDK portu)
    participant TCI as TracingClientInterceptor (A)
    participant B as Düğüm B (iç port)
    SDK->>A: SignalWorkflowExecution
    Note over A: TelemetryInterceptor: service_name=frontend, sunucu span'ı S1
    A->>TCI: PeerClients ile iletim
    TCI->>TCI: yaprak istemci span'ı C1 (ebeveyn S1), traceparent=C1
    TCI->>B: SignalWorkflowExecution + traceparent
    Note over B: TelemetryInterceptor: IsInternal → service_name=history, sunucu span'ı S2 (ebeveyn C1)
    B-->>TCI: yanıt
    TCI->>TCI: C1 durum kodu, Stop
    TCI-->>A: yanıt
    A-->>SDK: yanıt
```

### 4.4 Arka plan işleri ve kuyruk span'ları

Kuyruk işleyicileri (dispatch, alarm, relay, catalog; bkz. [Cell ve kuyruklar](04-cell-kuyruklar.md)) her görevi `TraceQueueTaskAsync` ile kök consumer span'ında çalıştırır; içindeki store çağrıları (`Activity.Current` artık dolu olduğu için) span açar. Üyelik heartbeat'i gibi döngülerde ve RPC dışından tetiklenen kira yazılarında Current olmadığı için store span'ı açılmaz, metrik yine yazılır.

### 4.5 Şema izleyicisi (`WatchSchemaAsync`)

```mermaid
stateDiagram-v2
    [*] --> Bekle: PeriodicTimer(WatchInterval, varsayılan 30 sn)
    Bekle --> Denetle: tick
    Denetle --> Bekle: plan.Pending boş (clearTicks=0)
    Denetle --> Say: bekleyen contract adımı var
    Say --> Bekle: 3 temiz turdan az ve kapı operatörce açılmadı
    Say --> Uygula: 3 temiz tur (ya da ContractGateOpen)
    Uygula --> Bekle: format yükseldiyse FormatRaised log + Postgres havuzunu boşalt
    Denetle --> Kapan: SchemaIncompatibleException (bilinmeyen contract adımı)
    Kapan --> [*]: ExitCode=1, StopApplication
```

Her turda ayrıca: diğer canlı üyelerden şema sürümü küme biçim düzeyinin (`format.Level`) altında olan varsa kritik log (`MigrationLog` 1006); başka bir düğüm şemayı yükselttiyse (`plan.CurrentVersion > format.AppliedVersion`) `format.Observe` ve Postgres havuzunun boşaltılması. `PlanAsync` kilitsiz okur; uygulama `MigrateAsync` ile kilit altında olur. `ClearTicksBeforeContract = 3` ([L770](../../src/Seyir.Server/SeyirHost.cs#L885)): duraklamış, kaydı geçici düşmüş eski bir düğüm tek turda biçimi kapatmasın.

### 4.6 Arayüz: ayrıntı sayfası ve işlem

```mermaid
sequenceDiagram
    autonumber
    participant U as Tarayıcı (SignalR devresi)
    participant D as WorkflowDetail.razor
    participant A as WorkflowActions.razor
    participant API as SeyirApi
    participant S as Seyir :7233
    U->>D: /namespaces/default/workflow?id=X&run=R
    D->>API: DescribeAsync (15 sn)
    API->>S: DescribeWorkflowExecution
    D-->>U: özet çizilir (geçmiş beklenmeden)
    loop 1000'lik sayfalar, en çok 10 001 olay
        D->>API: HistoryAsync
        API->>S: GetWorkflowExecutionHistory
    end
    D->>D: Summarize: girdi, sonuç, önceki run, ebeveyn ns, reset noktaları (WorkflowTaskCompleted), child ns
    U->>A: "Reset" (ReadOnly=false)
    A->>A: Open(): yeni requestId (Guid), son reset noktası seçili
    A->>API: ResetAsync(..., requestId, CancellationToken.None)
    API->>API: RequireWritable()
    API->>S: ResetWorkflowExecution
    S-->>A: yeni run ID
    A-->>U: yeni run'ın sayfasına git
```

Önemli davranışlar:
- **Yarış koruması:** her sayfa bir `_generation` sayacı ve bağlantılı `CancellationTokenSource` tutar; yeni yükleme öncekini iptal eder ve yalnızca son nesil durum yazar (`Workflows.SearchAsync` [L179](../../src/Seyir.Ui/Components/Pages/Workflows.razor#L181), `WorkflowDetail.LoadAsync` [L479](../../src/Seyir.Ui/Components/Pages/WorkflowDetail.razor#L532), `NamespaceDetail.LoadAsync` [L114](../../src/Seyir.Ui/Components/Pages/NamespaceDetail.razor#L133), `Cluster.LoadAsync` [L222](../../src/Seyir.Ui/Components/Pages/Cluster.razor#L222)).
- **"Daha fazla"** son aramanın namespace ve sorgusuyla sürer, kutudaki düzenlenmiş metinle değil (`_applied`, [Workflows.razor:226](../../src/Seyir.Ui/Components/Pages/Workflows.razor#L229)); sayfa jetonu o sorguya bağlıdır.
- **İdempotent işlemler:** diyalog her açılışta bir `requestId` üretir ([WorkflowActions.razor:165](../../src/Seyir.Ui/Components/WorkflowActions.razor#L165)); aynı diyaloğun her denemesi (çift tık, süre aşımından sonra yeniden) aynı kimliği taşır, sunucu signal/iptal/reset'i bir kez uygular. Terminate ve delete istek kimliği taşımaz (zaten tekrarlanabilir). İşlem `CancellationToken.None` ile çağrılır: sayfadan çıkılsa da yarıda kesilmez (sunucuda uygulanmış olabilir), yalnızca 15 sn süre sınırı vardır.
- `_busy` bayrağı `RunAsync` başında da denetlenir: devre dışı düğme ancak tarayıcıya ulaşınca etkili olur, hızlı ikinci tık sunucuya gelir ([L179](../../src/Seyir.Ui/Components/WorkflowActions.razor#L183)).
- `App.razor`'da ön çizim (prerender) kapalıdır: açık olsaydı her gRPC çağrısı iki kez yapılırdı.

## 5. Durum, invariant'lar ve eşzamanlılık

- **`SeyirMetrics`** süreç başına bir singleton; ad kümeleri `ConcurrentDictionary`, `_liveMembers` `volatile int`. Enstrümanlar thread-safe. `NamespaceKnown` açılışta bir kez atanır; okuma senkron ve depoya gitmez (`NamespaceRegistry` önbelleği).
- **`TelemetryInterceptor`** durumsuzdur; statik önbellekler (`Operations`, `NamespaceField<T>`, `WorkflowTags<T>`) tip/metot başına ilk kullanımda doldurulur. `_resolved` bayrağı `Volatile` ile yazılır; iki iş parçacığı aynı anda çözerse aynı sonucu iki kez hesaplar (zararsız).
- **Metrik invariant'ı:** workflow ve activity metrikleri yalnızca yazı commit edildikten sonra sayılır; sonucu belirsiz kalan yazı eksik sayılır, iki kez sayılmaz (README "Metrikler"). Bu, motorun gözlemleri commit'ten sonra vermesine dayanır.
- **Span invariant'ı:** yaprak span'lar (store, düğümler arası) asla `Activity.Current` olmaz; yalnızca RPC sunucu span'ı ve kuyruk görevi span'ı Current'tır. Store span'ı ebeveynsiz açılmaz.
- **Şema izleyicisi** tek bir arka plan görevidir (`ApplicationStarted`'da başlatılır, `ApplicationStopping` belirteciyle biter); `clearTicks` yalnızca o görevin yerel değişkenidir.
- **Arayüz:** Blazor Server'da her bileşen kendi devresinin senkronizasyon bağlamında çalışır; arka plan görevleri (namespace listesi, otomatik yenileme) `InvokeAsync(StateHasChanged)` ile çizdirir. `SeyirApi`, `ClusterApi` ve `GrpcChannel` bütün devrelerce paylaşılan singleton'lardır (durumsuz). Bileşenler `IDisposable` ile kendi iptal kaynaklarını kapatır; iptal hata sayılmaz.

## 6. Kalıcılık / diğer alanlarla sınırlar

- `SeyirHost` → **Persistence**: `SqliteDatabase` / `NpgsqlDataSource`, adapter store'ları, `MigrationRunner`, `SqliteSchema.Steps` / `PostgresSchema.Steps`, `*SchemaSession`, `ClusterFormat` ([Persistence](10-persistence.md)).
- `SeyirHost` → **Features**: `SeyirNode`, `SeyirNodeOptions`, `PeerClients`, `ClusterDescriber`, `WorkflowServiceEndpoint`, `OperatorServiceEndpoint`, `AdminServiceEndpoint`, `NodeServiceEndpoint` ([Düğüm ve küme](03-node-kume.md), [API](11-api.md)). `NodeServiceEndpoint` yalnızca iç porttan gelen çağrıyı kabul eder, SDK portunda `PermissionDenied` ([NodeServiceEndpoint.cs:306](../../src/Seyir.Features/WorkflowApi/NodeServiceEndpoint.cs#L333)); bunu bir SDK testi denetler.
- **Çekirdek** → `SeyirTracing` (kendi içinde), `IFlowObserver` (SeyirMetrics uygular), `INodeEvents` (LoggingNodeEvents uygular).
- **Observability** yalnızca `Seyir.Core`'a bağlıdır (csproj); mimari testi Grpc, veritabanı ve Features referansını yasaklar.
- **Arayüz** → yalnızca tel: `temporal.api.workflowservice.v1.WorkflowService`, `temporal.api.operatorservice.v1.OperatorService`, `seyir.admin.v1.AdminService`. Sunucuyla aynı süreçte koşmaz.

## 7. Yapılandırma ve sınırlar

### 7.1 Sunucu (`Seyir.Server`)

Kaynaklar: ASP.NET Core varsayılanları (appsettings — repoda yok —, ortam değişkenleri `Seyir__Store` biçiminde, komut satırı `--Seyir:Store=...`). Log varsayılanları en alttaki kaynak olarak eklenir; her şey onları ezer.

| Anahtar | Varsayılan | Doğrulama / not | Kod |
| --- | --- | --- | --- |
| `Seyir:Store` | `sqlite` | `sqlite`, `postgres` ya da `mongodb`; başka değer `NotSupportedException`. `StoreRegistration` verilmişse ayarlanmamalı | [L240](../../src/Seyir.Server/SeyirHost.cs#L282) |
| `Seyir:Sqlite:ConnectionString` | `Data Source=seyir.db` | **çalışma dizinine göreli** dosya | [L217](../../src/Seyir.Server/SeyirHost.cs#L238) |
| `Seyir:Postgres:ConnectionString` | — | postgres için zorunlu; `No Reset On Close=true`, `Max Auto Prepare=64` ve `Options=-c idle_in_transaction_session_timeout=10s` verilmemişse eklenir. Üyelik bu ayarlarla ayrı, en çok 2 bağlantılık bir havuz açar | [L223](../../src/Seyir.Server/SeyirHost.cs#L248), [L122](../../src/Seyir.Server/SeyirHost.cs#L126) |
| `Seyir:Mongo:ConnectionString` | — | mongodb için zorunlu; sunucu replica set ya da shard'lı küme olmalı (açılışta `hello` ile denetlenir, migration'dan önce). Havuz boyutu bağlantı dizesinde (`maxPoolSize`) | [L265](../../src/Seyir.Server/SeyirHost.cs#L309), [L573](../../src/Seyir.Server/SeyirHost.cs#L682) |
| `Seyir:Mongo:Database` | `seyir` | Seyir koleksiyonlarının veritabanı | [L128](../../src/Seyir.Server/SeyirHost.cs#L132) |
| `Seyir:Mongo:FenceStripes` | `64` | cell başına fence şeridi (pozitif tam sayı; bütün düğümler aynı değer, [17](17-mongodb.md) §3.6) | [L128](../../src/Seyir.Server/SeyirHost.cs#L132) |
| `Seyir:Port` | `7233` | 1–65535, yoksa açılış durur | [L259](../../src/Seyir.Server/SeyirHost.cs#L301) |
| `Seyir:InternalPort` | `Port + 1` | 1–65535, `Port`'tan farklı olmalı | [L261](../../src/Seyir.Server/SeyirHost.cs#L303) |
| `Seyir:Bind` | `Seyir:Address` yoksa `loopback`, varsa `any` | `loopback` / `any` (büyük-küçük harf duyarsız) | [L276](../../src/Seyir.Server/SeyirHost.cs#L320) |
| `Seyir:NodeId` | makine adı | yeniden başlatmada aynı kalmalı | [L308](../../src/Seyir.Server/SeyirHost.cs#L352), [SeyirNode.cs:22](../../src/Seyir.Features/Node/SeyirNode.cs#L23) |
| `Seyir:ClusterName` | `active` | `GetClusterInfo`'da döner | [L309](../../src/Seyir.Server/SeyirHost.cs#L353) |
| `Seyir:Address` | `localhost:{InternalPort}` | diğer düğümlerin bu düğümün iç portuna ulaştığı adres; loopback iken uzak üye görülürse uyarı (`ClusterLog` 1101) | [L312](../../src/Seyir.Server/SeyirHost.cs#L356) |
| `Seyir:Engine:MaxCachedFlows` | `2000` | Cell başına bellekteki en çok flow (10 – 100 000; dışı açılışı durdurur; toplam = değer × cell sayısı; flow başına ≈ 4 KB) | [L337](../../src/Seyir.Server/SeyirHost.cs#L381) |
| `Seyir:Engine:MaxCachedMegabytes` | `16` | Aynı önbelleğin tahmini bellek sınırı, MB (cell başına; 1 – 16 384; dışı açılışı durdurur). Payload'ı büyük flow'larda sayıdan önce dolar ([05 §5.2](05-flow-cekirdek.md)) | [L388](../../src/Seyir.Server/SeyirHost.cs#L388) |
| `Seyir:CellCount` | `16` | Server pozitif tam sayı ister; düğüm 1–16 384 aralığını zorlar; kümeye bir kez yazılır | [L314](../../src/Seyir.Server/SeyirHost.cs#L358), [SeyirNode.cs:594](../../src/Seyir.Features/Node/SeyirNode.cs#L951) |
| `Seyir:StickyExecution` | `true` | bool | [L352](../../src/Seyir.Server/SeyirHost.cs#L410) |
| `Seyir:EagerActivityExecution` | `true` | bool | [L355](../../src/Seyir.Server/SeyirHost.cs#L415) |
| `Seyir:PollerScaling:Enabled` | `true` | bool: poll yanıtlarına poller ölçekleme önerisi ([07 §4.4](07-lanes-workers.md)) | [L345](../../src/Seyir.Server/SeyirHost.cs#L396) |
| `Seyir:Matching:Fairness` | `false` | bool: aynı öncelikte fairness anahtarları arasında ağırlıklı paylaşım ([07](07-lanes-workers.md)) | [L347](../../src/Seyir.Server/SeyirHost.cs#L398) |
| `Seyir:PollerScaling:AutoEnroll` | `true` | bool: namespace yeteneklerinde otomatik katılım; poller ayarı verilmemiş worker'lar ölçeklemeye geçer | [L349](../../src/Seyir.Server/SeyirHost.cs#L400) |
| `Seyir:Batch:MaxConcurrentPerNamespace`, `Seyir:Batch:MaxOperationsPerSecond`, `Seyir:Batch:MaxConcurrentOperations` | `1`, `0`, `32` | pozitif tam sayı (`MaxOperationsPerSecond` için sıfır da: tavan yok, `NonNegativeIntOf`), yoksa açılış durur; batch sınırları ([16](16-batch.md)) | [L346](../../src/Seyir.Server/SeyirHost.cs#L402) |
| `Seyir:Rules:ReleasesPerSecond` | `500` | pozitif tam sayı, yoksa açılış durur; kural kalkınca ertelenen alarmların düğüm başına salınma hızı ([18](18-workflow-kurallari.md)) | [L352](../../src/Seyir.Server/SeyirHost.cs#L410) |
| `Seyir:Namespaces:AutoRegister` | `false` | bool; geliştirme kolaylığı | [L328](../../src/Seyir.Server/SeyirHost.cs#L372) |
| `Seyir:Namespaces:EnforceTokenNamespace` | `false` | bool (`BoolOf`, yanlış değer açılışı durdurur); başka namespace'in görev jetonunu reddet ([11](11-api.md)) | [L369](../../src/Seyir.Server/SeyirHost.cs#L420) |
| `Seyir:Namespaces:Protected` | (yok → `default`, `temporal-system`) | virgüllü liste; boş değer hiçbirini korumaz | [L331](../../src/Seyir.Server/SeyirHost.cs#L375) |
| `Seyir:Namespaces:DeleteGrace` | 90 sn (`NamespaceRegistry.DefaultDeleteGrace`) | `MinimumDeleteGrace` (README: 70 sn) – 1 sa | [L378](../../src/Seyir.Server/SeyirHost.cs#L472) |
| `Seyir:ShutdownTimeout` | 25 sn | 1 sn – 10 dk; `HostOptions.ShutdownTimeout` (.NET varsayılanı 30 sn). Düzgün kapanışın tamamı (`HandOffAsync` + sunucunun durması) buna sığmalı; Kubernetes'te `terminationGracePeriodSeconds`'tan kısa tutulmalı | [L378](../../src/Seyir.Server/SeyirHost.cs#L453) |
| `Seyir:HeartbeatInterval`, `Seyir:MembershipTtl` | `1 sn`, `5 sn` | 100 ms – 30 sn, 300 ms – 5 dk; TTL en az üç heartbeat olmalı, yoksa açılış durur. Çöken düğümün algılanma süresi ≈ TTL + heartbeat ([03 §7](03-node-kume.md)) | [L360](../../src/Seyir.Server/SeyirHost.cs#L435) |
| `Seyir:ShutdownLameDuck` | 2 sn | 0 – 30 sn; düğüm cell'leri bırakıp üyelikten çıktıktan sonra sunucu kapanmadan önce istekleri yeni sahiplere iletmeye devam ettiği süre ([03 §4.5](03-node-kume.md)) | [L372](../../src/Seyir.Server/SeyirHost.cs#L442) |
| `Seyir:Testing:NamespaceDeleteGrace` | — | yalnızca testler; 100 ms – 1 sa; `DeleteGrace`'i ezer | [L334](../../src/Seyir.Server/SeyirHost.cs#L378) |
| `Seyir:Namespaces:PurgeInterval` | 5 sn | 100 ms – 10 dk | [L339](../../src/Seyir.Server/SeyirHost.cs#L383) |
| `Seyir:Diagnostics:Log` | `false` | bool; ayrıntılı teşhis logu (§3.4) | [L229](../../src/Seyir.Server/SeyirHost.cs#L251) |
| `Seyir:Diagnostics:SlowStoreCall` | 0,5 sn | saniye ya da `hh:mm:ss`, 1 ms – 1 dk | [L471](../../src/Seyir.Server/SeyirHost.cs#L503) |
| `Seyir:Metrics:BreakdownByTaskQueue` | `true` | bool | [L364](../../src/Seyir.Server/SeyirHost.cs#L428) |
| `Seyir:Migration:ContractGateOpen` | `false` | bool; contract adımlarını küme kapısını beklemeden uygula | [L557](../../src/Seyir.Server/SeyirHost.cs#L666) |
| `Seyir:Migration:WatchInterval` | 30 sn | saniye ya da `hh:mm:ss`, 100 ms – 1 sa | [L535](../../src/Seyir.Server/SeyirHost.cs#L644) |
| `Seyir:Chaos:Enabled` | `false` | bool; **yalnızca kaos testi** (`eng/load/chaos3.sh`): düğümün `TimeProvider`'ı `ChaosTimeProvider` olur ve `GET`/`POST /seyir/chaos/clock?offsetMs=N` (HTTP/2 h2c, kimlik doğrulamasız, ±1 gün) duvar saatini kaydırır; açılışta uyarı (`ChaosLog` 1901), her değişiklikte uyarı (1902) | [L257](../../src/Seyir.Server/SeyirHost.cs#L299), [MapChaos](../../src/Seyir.Server/SeyirHost.cs#L571) |
| `Seyir:Otlp:Endpoint` | — | mutlak URI; `OTEL_EXPORTER_OTLP_ENDPOINT` boşsa ona kopyalanır | [L71](../../src/Seyir.Server/SeyirHost.cs#L75) |
| `OTEL_EXPORTER_OTLP_ENDPOINT` / `_METRICS_ENDPOINT` / `_TRACES_ENDPOINT` | — | ortak adres metrik ve trace'i, sinyale özgü adres yalnızca kendini açar; hiçbiri (loglarınki dahil) yoksa OTel hiç kurulmaz | [L71–L77](../../src/Seyir.Server/SeyirHost.cs#L86) |
| `OTEL_EXPORTER_OTLP_LOGS_ENDPOINT` | — | yalnızca bu anahtar logları açar (ortak adres açmaz); OTLP'ye yalnızca `Warning` ve üstü gider (`OtlpLogLevel`, sağlayıcıya özgü filtre, koddaki kural yapılandırmadakini ezer), `IncludeFormattedMessage`; konsol logu değişmez. Yük ortamı (`eng/load/compose*.yaml`) Aspire'a verir | [L88](../../src/Seyir.Server/SeyirHost.cs#L92) |
| `OTEL_SERVICE_NAME` | `seyir` | kaynak: `service.version` = assembly sürümü, `service.instance.id` = NodeId | [L91](../../src/Seyir.Server/SeyirHost.cs#L95) |
| `OTEL_TRACES_SAMPLER(_ARG)`, `OTEL_EXPORTER_OTLP_PROTOCOL`, `..._HEADERS` | OTel varsayılanı (her trace örneklenir) | Seyir kodu okumaz, OTel SDK'sı okur | — |
| `Logging:LogLevel:Default` / `:Microsoft.AspNetCore` | `Information` / `Warning` | istek başına "Request starting/finished" satırları yükte konsol kuyruğunu doldurmasın | [L196](../../src/Seyir.Server/SeyirHost.cs#L217) |
| `Logging:LogLevel:Microsoft.AspNetCore.Hosting.Diagnostics` | `None` | bu logger Critical'da açıkken ASP.NET Core her istekte bir (dışa aktarılmayan) `Activity` ve log scope açar; kapatınca yalnızca başlangıç hatası satırı (`ApplicationError`) düşer, istisna yine fırlatılır. Yapılandırma geçersiz kılabilir | [L246](../../src/Seyir.Server/SeyirHost.cs#L246) |

Yapılandırmayla **değiştirilemeyen**, kodda sabit değerler: Kestrel HTTP/2 `MaxStreamsPerConnection = 10 000` (bir worker bütün long poll'larını tek bağlantıdan açar; 100'lük varsayılan yanıtları poll'ların arkasına düşürürdü), `KeepAlivePingDelay = 30 sn`, `KeepAlivePingTimeout = 20 sn` (yarı açık bağlantıdaki poll iş alıp kimseye veremesin) ([L187–L238](../../src/Seyir.Server/SeyirHost.cs#L327)); her iki port **yalnızca HTTP/2** (h2c, TLS yok): HTTP/1.1 istemcisi bağlanamaz. `SeyirNodeOptions`'taki `LongPollTimeout` (55 sn), `HeartbeatInterval` (2 sn), `MembershipTtl` (10 sn), `JournalScavengeInterval` (6 sa) ve `Engine`/`Queues`/`Lanes` seçenekleri yalnızca kodla (testler) değişir ([SeyirNode.cs:19–96](../../src/Seyir.Features/Node/SeyirNode.cs#L20)).

### 7.2 Metrikler (bütün enstrümanlar)

Süreler milisaniye, tam sayı histogram; kova sınırları Temporal'ınkiler: 1, 2, 5, 10, 20, 50, 100, 200, 500, 1 000 … 1 000 000 ms ([SeyirMetrics.cs:71](../../src/Seyir.Observability/SeyirMetrics.cs#L71)). `seyir_cluster_live_members`, `seyir_held_workflows` ve `seyir_held_tasks` gauge'ları dışında her serinin `service_name` etiketi var (aşağıda tekrarlanmadı, değeri parantezde).

| Metrik | Tür | Etiketler | Yazan |
| --- | --- | --- | --- |
| `service_requests` | Counter | `operation`, `namespace` (frontend/history) | TelemetryInterceptor, istek başında |
| `service_latency` | Histogram ms | `operation`, `namespace` | TelemetryInterceptor, istek sonunda |
| `service_error_with_type` | Counter | + `error_type` | her hata |
| `service_errors` | Counter | `operation`, `namespace` | yalnızca beklenmeyen hatalar |
| `service_errors_resource_exhausted` | Counter | `operation`, `namespace` | `error_type == serviceerror.ResourceExhausted` |
| `persistence_requests`, `persistence_latency` (ms), `persistence_error_with_type` (+`error_type` = .NET istisna adı), `persistence_errors` | Counter / Histogram | `operation`, `namespace=_unknown_` (history/matching/frontend) | MeteredStores |
| `visibility_persistence_requests`, `_latency`, `_error_with_type`, `_errors` | Counter / Histogram | aynı | MeteredCatalogStore'un görünürlük işlemleri |
| `task_schedule_to_start_latency` | Histogram ms | `operation` (`RecordWorkflowTaskStarted`/`RecordActivityTaskStarted`), `namespace`, `taskqueue`, `task_type`, `partition` (`__normal__`/`__sticky__`) (history) | `Observed`, `TaskStarted` gözlemi; yalnızca poll'la başlayan task'lar |
| `sharditem_created_count`, `sharditem_removed_count` | Counter | — (history) | LoggingNodeEvents |
| `seyir_cell_lease_errors` | Counter | `event` (`acquire_failed`, `renewal_fenced`, `renewal_failed`) (history) | LoggingNodeEvents |
| `task_errors`, `task_terminal_failures`, `seyir_queue_prepare_failures` | Counter | `task_category` (`transfer`, `timer`, `outbound`, `visibility`, `nexus`, `other`) (history) | LoggingNodeEvents |
| `membership_changed_count`, `seyir_membership_heartbeat_failures` | Counter | — (history) | LoggingNodeEvents |
| `seyir_cluster_live_members` | ObservableGauge | — | son `MembershipChanged`'deki üye sayısı |
| `seyir_held_workflows` | ObservableGauge | — | çalışan ve bir `HOLD` kuralına uyan workflow'lar (`SeyirNode.HeldWorkflows`, görünürlük deposundan dakikada bir; yalnızca ilk cell'in sahibi yazar, [18](18-workflow-kurallari.md)) |
| `seyir_held_tasks` | ObservableGauge | — | düğümün lane'lerinde workflow kuralıyla park edilmiş task'lar (`SeyirNode.ParkedTasks`) |
| `seyir_rule_decode_failures` | Counter | — | düğümün çözemeyip atladığı workflow kuralı girdileri; her biri düğüm başına bir kez (`WorkflowRuleUndecodable`, olay 1306 `Error` log) |
| `seyir_token_namespace_mismatch` | Counter | `operation`, `enforced` (frontend) | istekteki namespace'i görev jetonununkiyle uyuşmayan jetonlu RPC'ler; `enforced=true` reddedildi. Namespace etiketi yok (ad istemcinin yazdığıdır) |
| `seyir_queue_reads`, `seyir_queue_reads_empty`, `seyir_queue_read_tasks` | ObservableCounter | `task_category`, `reason` (`notified`, `forced`, `due`, `next_alarm`) (history) | kuyruk işleyicilerinin okuma sayaçları (`NodeCounters.QueueReads`; `SeyirMetrics.QueueReads` composition root'ta bağlanır): okuma sayısı, hiç task döndürmeyen okumalar, dönen task'lar |
| `seyir_alarm_tasks`, `seyir_alarm_task_time` (ms) | ObservableCounter | `task_type` (Temporal timer task adı, ör. `WorkflowTaskTimeout`, `ActivityTimeout`), `outcome` (`handled`, `stale`, `closed`, `not_found`, `other`), `source` (`cache`, `closed_runs`, `store`) (history) | işlenen alarmlar ve işlemede geçen toplam süre (`NodeCounters.AlarmOutcomes`; `SeyirMetrics.AlarmOutcomes` composition root'ta bağlanır). `source=closed_runs`: run'ın kapandığı biliniyordu, yüklenmedi; `source=store`: flow veritabanından yüklendi |
| `workflow_success`, `workflow_failed`, `workflow_cancel`, `workflow_timeout`, `workflow_terminate`, `workflow_continued_as_new` | Counter | `operation=CompletionStats`, `namespace`, `taskqueue`, `workflowType` (history) | `Observed`, `WorkflowClosed` |
| `workflow_schedule_to_close_latency` | Histogram ms | aynı | süre > 0 ise |
| `activity_success`, `activity_fail`, `activity_task_fail`, `activity_cancel` | Counter | `operation` (`RespondActivityTask{Completed,Canceled,Failed}` ya da `TimerActiveTaskActivityTimeout`), `namespace`, `taskqueue` (activity'nin kendi kuyruğu), `workflowType`, `activityType` (history) | `Observed`; `*_task_*` her denemeyi, diğerleri son sonucu sayar |
| `activity_task_timeout`, `activity_timeout` | Counter | + `timeout_type` (`StartToClose`, `ScheduleToStart`, `ScheduleToClose`, `Heartbeat`) | aynı |
| `activity_start_to_close_latency`, `activity_end_to_end_latency` | Histogram ms | activity etiketleri | deneme süresi (ikisi aynı değer; ikincisi Temporal'ın eski adı) |
| `activity_schedule_to_close_latency` | Histogram ms | activity etiketleri | yalnızca kapanışta |
| `nexus_outbound_requests`, `nexus_outbound_latency` | Counter, Histogram ms | `namespace`, `destination` (endpoint), `method` (`StartOperation`, `CancelOperation`), `outcome` (history) | `NexusCalled`: worker'a verilen her çağrı ([19](19-nexus.md) §6.4) |
| `nexus_operation_success`, `nexus_operation_fail` (`reason`), `nexus_operation_cancel`, `nexus_operation_timeout` (`timeout_type`) | Counter | `namespace`, `nexus_endpoint`, `workflowType` (history) | `Observed`, `NexusClosed` |
| `nexus_operation_schedule_to_start_latency` | Histogram ms | aynı | `NexusStarted`; başlamadan biten işlemde bitişte |
| `nexus_operation_start_to_close_latency`, `nexus_operation_schedule_to_close_latency` | Histogram ms | + `outcome` | `NexusClosed`; ilki yalnızca başlamış işlemde |
| `speculative_workflow_task_commits` | Counter | `namespace`, `reason` (history) | spekülatif turn kalıcı yazıldı |
| `speculative_workflow_task_rollbacks` | Counter | `namespace` (history) | hiçbir şey yazılmadan atıldı |
| `seyir_speculative_workflow_task_lost` | Counter | `namespace` (history) | `SpeculativeTurnLost` |

Temporal'dan farklar (README "Metrikler"): yalnızca kayıtlı namespace'ler etiketlenir; `namespace_state` ve `versioning_behavior` etiketleri yok; `service_errors_resource_exhausted` neden/kapsam etiketlerini taşımaz; kaynak özniteliği `service.name=seyir`, collector `resource_to_telemetry_conversion` yapıyorsa metrikteki `service_name` ile çakışır; OTLP→Prometheus'ta sonekleri kapatın (`add_metric_suffixes: false`), panolarda ms/sn birim farkını düzeltin.

### 7.3 Span'lar

| Span adı | Tür | Öznitelikler | Kaynak |
| --- | --- | --- | --- |
| `temporal.api.workflowservice.v1.WorkflowService/<Metot>` (ve `…OperatorService/…`, `seyir.admin.v1.AdminService/…`, `seyir.node.v1.NodeService/…`, health) | Server | `rpc.system`, `rpc.service`, `rpc.method`, `rpc.grpc.status_code`, `temporalWorkflowID`, `temporalRunID` | TelemetryInterceptor |
| aynı adlar, düğümler arası çağrı | Client | `rpc.*`, `rpc.grpc.status_code` | TracingClientInterceptor |
| `persistence.<Store>/<İşlem>` | Internal | `persistence.store`, `persistence.method` | MeteredStores (yalnızca ebeveyn varsa) |
| `queue.Execute/<TaskType>` | Consumer (kök) | `temporalWorkflowID`, `temporalRunID`, `queue.task.type`, `queue.task.id` | `TraceQueueTaskAsync`, `StartDetachedTask` |

`<TaskType>` değerleri: dispatch `TransferWorkflowTask` / `TransferActivityTask`; relay `OutboundTask`; catalog `VisibilityUpsertExecution`; alarm `UserTimer`, `WorkflowTaskTimeout`, `ActivityTimeout`, `WorkflowRunTimeout`, `ActivityRetryTimer`, `WorkflowBackoffTimer`, `SeyirWorkflowTaskRetryTimer`, `SeyirOutboundRetryTimer`, `DeleteHistoryEvent`, `SeyirDeleteHistoryBranch`, `SeyirDispatchRetryTimer`, `NexusOperationTimeout`, `NexusOperationBackoff`; outbound `NexusOperationInvocation`; tanınmayan → `SeyirUnknownTimer`.

### 7.4 Arayüz (`Seyir.Ui`)

| Ayar | Varsayılan | Not |
| --- | --- | --- |
| `Seyir:Ui:Endpoint` | `http://localhost:7233` | mutlak `http`/`https` URI değilse açılış durur ([Program.cs:25](../../src/Seyir.Ui/Program.cs#L25)) |
| `Seyir:Ui:ReadOnly` | `true` | bool değilse açılış durur; `false` işlemleri açar ([UiOptions.cs](../../src/Seyir.Ui/Services/UiOptions.cs)) |
| (türetilir) `UiOptions.CliAddress` / `CliTls` | `Seyir:Ui:Endpoint`'ten | CLI komutlarının `--address host:port`'u; https ise `--tls` | [Program.cs](../../src/Seyir.Ui/Program.cs) |
| `urls` / `http_ports` / `https_ports` (`--urls`, `ASPNETCORE_URLS`, `ASPNETCORE_HTTP_PORTS`) | hiçbiri yoksa `http://localhost:8383` | [Program.cs:15](../../src/Seyir.Ui/Program.cs#L15) |
| `AllowedHosts` | adres varsayılana düştüyse ve verilmemişse `localhost;127.0.0.1;[::1]` | DNS rebinding'e karşı; adres verilmişse otomatik sınır **konmaz** |
| (kodda) gRPC alım sınırı 64 MB, SignalR mesaj sınırı 2 MB, çağrı süresi 15 sn, liste sayfası 50, geçmiş sayfası 1000, gösterilen en çok olay 10 000, otomatik küme yenileme 5 sn, neden metni ≤1000 karakter | | |

İşlemler açıksa ya da `AllowedHosts` `null`/`*` ise açılışta uyarı yazılır ([Program.cs:46–51](../../src/Seyir.Ui/Program.cs#L47)). Resmî aspnet konteyner imajları `ASPNETCORE_HTTP_PORTS=8080` verdiğinden orada arayüz `*:8080`'de dinler ve `AllowedHosts` açıkça verilmelidir.

### 7.5 Sunucuyu yerelde çalıştırma ve bir SDK bağlama

```bash
# Tek düğüm, SQLite (./seyir.db), yalnızca bu makineden: SDK portu 7233, iç port 7234
dotnet run --project src/Seyir.Server

# Konteynerden / başka makineden bağlanılacaksa (kimlik doğrulama yok, portları güvenlik duvarıyla sınırlayın)
dotnet run --project src/Seyir.Server -- --Seyir:Bind=any

# Geçici veritabanı + kayıtsız namespace'leri ilk kullanımda kaydet (yalnızca geliştirme)
dotnet run --project src/Seyir.Server -- --Seyir:Sqlite:ConnectionString="Data Source=/tmp/seyir-dev.db" --Seyir:Namespaces:AutoRegister=true

# PostgreSQL
dotnet run --project src/Seyir.Server -- --Seyir:Store=postgres --Seyir:Postgres:ConnectionString="Host=localhost;Username=postgres;Password=...;Database=seyir"

# Metrik ve trace'leri bir OTLP collector'a (ör. Aspire Dashboard'un OTLP portu)
dotnet run --project src/Seyir.Server -- --Seyir:Otlp:Endpoint=http://localhost:4317

# Aynı makinede iki düğümlü küme (aynı veritabanı; portlar farklı)
dotnet run --project src/Seyir.Server -- --Seyir:NodeId=a --Seyir:Port=7233 --Seyir:Sqlite:ConnectionString="Data Source=/tmp/k.db"
dotnet run --project src/Seyir.Server -- --Seyir:NodeId=b --Seyir:Port=7243 --Seyir:Sqlite:ConnectionString="Data Source=/tmp/k.db"

# Arayüz (ayrı süreç) → http://localhost:8383
dotnet run --project src/Seyir.Ui -- --Seyir:Ui:Endpoint=http://localhost:7233
dotnet run --project src/Seyir.Ui -- --Seyir:Ui:Endpoint=http://localhost:7233 --Seyir:Ui:ReadOnly=false   # işlemler açık
```

Çoklu makinede her düğüme `--Seyir:Address=<host>:<iç port>` verilmelidir (varsayılan `localhost:...` diğer makinelerden ulaşılamaz; uyarı loglanır). İki düğüm örneği `SqliteMultiNodeTests`'in kurduğu düzenin elle karşılığıdır.

**SDK bağlama.** Seyir'e herhangi bir resmî Temporal SDK'sı, Temporal sunucusuna bağlanır gibi bağlanır: adres `localhost:7233`, TLS yok (düz metin), namespace `default` (açılışta kaydedilir). Aşağıdaki parçalar Temporal SDK'larının standart kullanımıdır; Seyir'e özgü bir şey içermez:

```csharp
// .NET (Temporalio paketi; Seyir'in SDK testleri bunu kullanır)
var client = await TemporalClient.ConnectAsync(new TemporalClientConnectOptions("localhost:7233") { Namespace = "default" });
using var worker = new TemporalWorker(client, new TemporalWorkerOptions("my-queue").AddWorkflow<MyWorkflow>().AddAllActivities(new MyActivities()));
await worker.ExecuteAsync(stoppingToken);
```

```python
# Python (temporalio)
client = await Client.connect("localhost:7233", namespace="default")
```

```go
// Go (go.temporal.io/sdk)
c, err := client.Dial(client.Options{HostPort: "localhost:7233", Namespace: "default"})
```

- `default` dışındaki bir namespace Temporal'daki gibi **önce kaydedilmelidir** (`RegisterNamespace` RPC'si; SDK testleri bunu `Operator.RegisterNamespaceAsync` ile yapar) ya da sunucu `--Seyir:Namespaces:AutoRegister=true` ile çalıştırılmalıdır; yoksa istek `NamespaceNotFound` alır.
- Temporal CLI ve Temporal Web UI aynı adresle bağlanır; README Temporal UI 2.58'in çalıştığını belirtir: `docker run -p 8233:8080 -e TEMPORAL_ADDRESS=host.docker.internal:7233 temporalio/ui` (sunucu `--Seyir:Bind=any` ile). Temporal CLI için repoda ayrı bir doğrulama testi **görülmedi**.
- Sağlık: `grpc.health.v1.Health/Check` (boş ad ya da `temporal.api.workflowservice.v1.WorkflowService`). Port yalnızca HTTP/2 konuştuğu için `curl` ile değil gRPC istemcisiyle (ör. `grpcurl -plaintext`) sorulur; `eng/load/compose.yaml` ise TCP bağlantısıyla yetinir.

## 8. Testler

| Test | Ne denetler |
| --- | --- |
| [tests/Seyir.Sdk.Tests/MetricsTests.cs](../../tests/Seyir.Sdk.Tests/MetricsTests.cs) | Gerçek sunucuda RPC/persistence metrik adları, etiketleri, hata türleri; workflow/activity/task metrikleri; `ErrorTypeOf` eşlemesi (Theory); deadline'ın beklenmeyen, düz iptalin beklenen sayılması; store hatalarının yalnızca beklenmeyenlerinin `persistence_errors`'a girmesi; cell sahipliğinin cell etiketi olmadan shard sayaçlarına gitmesi; OTLP adresi yokken `MeterProvider` kurulmaması, geçersiz URI'nin açılışı durdurması. Süreç geneli `MeterListener` kendi sunucusunun `SeyirMetrics.Meter`'ıyla süzülür. |
| [tests/Seyir.Sdk.Tests/DiagnosticsLogTests.cs](../../tests/Seyir.Sdk.Tests/DiagnosticsLogTests.cs) | Ayrıntılı teşhis logu: özet, hata toplamı, yavaş çağrı sınırı; ayarın açtığı log varsayılanları ve geçersiz değer. |
| [tests/Seyir.Sdk.Tests/TracingTests.cs](../../tests/Seyir.Sdk.Tests/TracingTests.cs) | RPC, persistence ve kuyruk span adları/öznitelikleri/ebeveynleri; gelen `traceparent`'ın RPC span'ının ebeveyni olması. `SpanRecorder` süreç geneli `ActivityListener`; testler kendi workflow kimliğiyle süzer. |
| [tests/Seyir.Core.Tests/SeyirTracingTests.cs](../../tests/Seyir.Core.Tests/SeyirTracingTests.cs) | `StartLeaf` durmuş ortam span'ında bile Current olmaz; `StartDetachedTask` kök ve Temporal öznitelikli. |
| `MultiNodeTests.Requests_for_a_flow_owned_by_another_node_are_forwarded_to_it` ([MultiNodeTests.cs](../../tests/Seyir.Sdk.Tests/MultiNodeTests.cs)) | İletimin trace'i (SpanRecorder kullanır). |
| [tests/Seyir.Sdk.Tests/UiApiTests.cs](../../tests/Seyir.Sdk.Tests/UiApiTests.cs), [UiResetTests.cs](../../tests/Seyir.Sdk.Tests/UiResetTests.cs) | Arayüzün **servis katmanı** gerçek sunucuya karşı: liste/sayfalama/durum filtresi, ayrıntı ve geçmiş, payload metni, signal/iptal/sonlandırma/silme, salt-okunur reddi (sunucuya gitmeden), ulaşılamayan sunucuda süre sınırı, namespace ve küme ayrıntısı, `HealthOf`, `Durations`, `Links`; reset'in tek istekle bir kez uygulanması. Razor bileşenleri için (bUnit vb.) test **yok**. |
| [tests/Seyir.Sdk.Tests/DotnetSdkTests.cs](../../tests/Seyir.Sdk.Tests/DotnetSdkTests.cs) | `Node_service_is_refused_on_the_sdk_port`: iç servis SDK portunda `PermissionDenied`. Bütün SDK testleri `SeyirHost.BuildAsync`'i kullanır (`TestServer`). |
| [tests/Seyir.Sdk.Tests/ClusterFormatTests.cs](../../tests/Seyir.Sdk.Tests/ClusterFormatTests.cs) | Açılış migration'ı, kapı, `WatchSchemaAsync` (sahte contract adımı `schemaSteps` ile), yeni biçim gören düğümün kapanması. |
| [tests/Seyir.Sdk.Tests/PostgresConnectionDefaultsTests.cs](../../tests/Seyir.Sdk.Tests/PostgresConnectionDefaultsTests.cs) | `PostgresConnectionString` varsayılanları (zaman aşımı dahil) ve verilen değerin (boş `Options=` dahil) korunması. |
| [tests/Seyir.Sdk.Tests/UiStartWithTests.cs](../../tests/Seyir.Sdk.Tests/UiStartWithTests.cs) | Signal-with-start ve update-with-start (aynı istekle yeniden deneme, çalışan run, validator reddi, hangi işlemin başarısız olduğu), reset'te taşınacak olaylar (tek ve toplu), salt-okunur ret, CLI karşılıkları. |
| [tests/Seyir.Sdk.Tests/UiBatchTests.cs](../../tests/Seyir.Sdk.Tests/UiBatchTests.cs) | Arayüzün toplu işlem çağrıları: başlatma, durdurma, ilerleme, liste, eşzamanlılık hatasının açıklaması, salt-okunur ret, CLI karşılıkları. |
| [tests/Seyir.Sdk.Tests/UiRulesTests.cs](../../tests/Seyir.Sdk.Tests/UiRulesTests.cs) | Arayüzün workflow kuralı akışı: koy, yayılma, sayım, engellenen başlatma, toplu sonlandırma, uzat, kaldır; salt-okunur ret; `RuleText` metinleri. |
| [tests/Seyir.Sdk.Tests/AdminServiceTests.cs](../../tests/Seyir.Sdk.Tests/AdminServiceTests.cs) | Yönetim servisi sorunlu üyelerle (Cluster sayfasının veri kaynağı). |
| [bench/Seyir.Benchmarks/Core/MetricsBenchmarks.cs](../../bench/Seyir.Benchmarks/Core/MetricsBenchmarks.cs) | Dinleyici bağlıyken RPC ve persistence ölçümü: bütçe 0 B. |

```bash
dotnet test --project tests/Seyir.Sdk.Tests                          # SDK testleri (Postgres'li olanlar Docker ister)
dotnet test --project tests/Seyir.Core.Tests
```

Tek sınıf/metot süzme ve Docker'sız koşu için bkz. [Test altyapısı](13-test-altyapi.md).

## 9. Değişiklik yaparken dikkat

- **Yeni yapılandırma anahtarı:** `SeyirHost.BuildAsync` içinde elle ayrıştır (trim/AOT nedeniyle `GetValue<T>` yok), hatalı değerde `InvalidOperationException` fırlat, `SeyirNodeOptions`'a (Features) alan ekle, README'deki ayar tablosunu güncelle. Testte `TestServer.StartAsync(..., "--Seyir:Yeni=...")` ile dene.
- **Yeni metrik:** `SeyirMetrics` kurucusunda enstrüman yarat (Temporal'da karşılığı varsa aynı ad/etiket; yoksa `seyir_` öneki), etiketleri `TagList` ile ver (allocation bütçesi), istemcinin verdiği değerleri `Bound`/`BoundNamespace`'ten geçir. Kaynağı çekirdekteyse `FlowObservation` türü ya da `INodeEvents` üyesi ekle; `INodeEvents`'e üye eklemek `LoggingNodeEvents`'i ve testlerdeki sahte uygulamaları (ör. `ClusterNodeTests.Diag`) etkiler. `MetricsTests`'e ad/etiket doğrulaması ekle.
- **Yeni store metodu:** port arayüzüne eklenen her metot ilgili `Metered*Store`'a da eklenmeli (aksi hâlde derleme kırılır — sarmalayıcılar arayüzü uygular); işlem adını Temporal'ın persistence adlarından seç ya da `Seyir` önekle; görünürlük işlemiyse `visibility: true`. Benchmark'lardaki `NoopStores` ve test sahteleri de güncellenmeli.
- **Yeni gRPC servisi:** `app.MapGrpcService<T>()` ekle; TelemetryInterceptor otomatik uygulanır. Operation öneki Temporal gibi olmalıysa `OperationOf`'u genişlet. Servis yalnızca iç porttan sunulacaksa uç noktada `PeerClients.IsInternal` denetimi yap (bkz. `NodeServiceEndpoint`). Akış (streaming) RPC eklenirse `TelemetryInterceptor` onu ölçmez: yalnızca `UnaryServerHandler` ezilmiş.
- **Yeni alarm/kuyruk görevi türü:** `QueueProcessors.TaskTypeOf` eşlemesine ekle; yoksa span adı `SeyirUnknownTimer` olur. Şu an `AlarmRecord.ScheduleWake` (schedule alarmı, [flow.proto:556](../../protos/seyir/persistence/v1/flow.proto#L598)) eşlemede **yok** → bu span'lar `queue.Execute/SeyirUnknownTimer` adını alır.
- **Span kuralları:** içinde başka span açılmayan çağrılar için `StartLeaf`; ayrı bir işin kökü için `StartDetachedTask` ve yalnızca async metodun başında. `MeteredStores.Begin()` iç çağrıdan önce değerlendirilir; iç store metodu `ValueTask` döndürmeden **senkron istisna** fırlatırsa `Track` hiç çağrılmaz: metrik yazılmaz ve açılmış yaprak span durdurulmaz (kodda bunu yakalayan bir yol görülmedi). Adapter'lar istisnalarını task içinde fırlatmalı.
- **Log EventId'leri çakışıyor** (`DiagnosticsLog`'un 1601–1604'ü hariç)**:** `LoggingNodeEvents` (1001–1006, 1101–1102, 1201–1202, 1301–1304, 1401, 1501) ile `MigrationLog` (1001–1007) ve `ClusterLog` (1101–1102) aynı numaraları farklı kategorilerde kullanır (`LoggingNodeEvents` kategorisi vs `app.Logger`). Log süzgeçleri EventId'yi kategoriyle birlikte kullanmalı.
- **Arayüz:** arayüzde yeni bir değiştiren işlem eklerken `SeyirApi`'de `RequireWritable()` çağır, `WorkflowActions`'ta `Options.ReadOnly`'yi denetle ve idempotentlik için diyalog başına `requestId` kullan. Yeni sayfa `IDisposable` + nesil sayacı desenini izlemeli. Ön çizimi açmak her çağrıyı ikiye katlar. `Seyir.Ui` mimari testlerinin kapsamında **değil** (LayerRulesTests Ui assembly'sini denetlemez); motora referans eklemek bir testle engellenmez, ama arayüzün ayrı ölçeklenme gerekçesini bozar.
- **Razor'da Rider ayrıştırıcısı:** derleyicinin kabul ettiği bazı ifadeler Rider'ın Razor ayrıştırıcısını bozar ve hata dosyanın geri kalanına yayılır (ör. "Cannot resolve symbol", "Tag 'div' is not closed"). Öznitelik içinde tırnaklı interpolasyon (`Label="@($"...")"`), interpolasyon deliğinde `is { } x` kalıbı ve lambda ile yazılmış `$"..."` bunlardandır. Bu tür ifadeleri `@code` içinde küçük bir metoda taşı (bkz. `Cluster.razor`'daki `PeakLabel`, `NodeHref`). Aynı bileşende markup'taki `@foreach (var c ...)` ile bir ifadedeki `is { } c` gibi aynı adlı yereller de Rider'da çakışma hatası verir; farklı ad kullan.
- `SeyirApi.ListNamespacesAsync` belgesinde "silinmemiş namespace'ler" yazar ama kod durum süzmez; süzme sunucunun `ListNamespaces` davranışına bağlıdır (`Namespaces.razor` "Silindi" rozetini çizebilir). Doğrulanmadı.

## 10. Bilinen eksikler

- **Güvenlik (README):** SDK portu, iç port ve arayüzde kimlik doğrulama ve TLS yok (düğümler arası mTLS dahil sonra gelecek). Tek düğüm varsayılan olarak yalnızca loopback'te dinler; arayüz varsayılan olarak localhost'ta ve salt-okunur. Yönetim servisi SDK portunda kimlik doğrulamasız ve düğüm adlarını/iç adreslerini gösterir.
- **Metrik farkları:** yukarıda 7.2; `persistence_error_with_type`'ın `error_type` değerleri Temporal'ın adları değil, .NET istisna tipi adları (koddan).
- **Trace farkları (README):** `TEMPORAL_OTEL_DEBUG` gövde yazımı ve `worker_task.id` yok; persistence span'larında `deadline`/`timeout` öznitelikleri yok; Seyir store/kuyruk span'larına durum koyar (Temporal koymaz); relay görevleri tek adla (`OutboundTask`); iç içe workflow kimlikleri (ör. `update_ref`) etiketlenmez; SDK'ların `_tracer-data` başlığı okunmaz. Schedule alarmının span adı eksik (`SeyirUnknownTimer`, yukarıda).
- **Arayüz (README):** Temporal UI'ın batch sayfası ve toplu işlemleri çalışır ([16](16-batch.md)); arayüz veri dönüştürücüsü/codec bilmez; en çok 10 000 olay gösterir; zamanlar UTC; namespace sayfaları salt-okur; schedule, task queue, worker sayfaları Seyir arayüzünde **yok** (Temporal UI bunları Seyir'e karşı gösterir).
- Arayüzün Razor bileşenleri için otomatik test yok.
