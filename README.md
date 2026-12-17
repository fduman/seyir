# Seyir

.NET 11 ile yazılan, Temporal mimarisini izleyen dayanıklı iş akışı motoru. Resmî Temporal SDK'ları (Go, Java,
.NET, Python, TypeScript) Seyir'e Temporal sunucusuna bağlanır gibi bağlanır: tel protokolü Temporal'ın
`WorkflowService` gRPC API'sidir; iç adlar ve şema Seyir'e aittir.
Ayrıntılı plan: "Seyir — Faz Planı" dokümanı.

## Durum

- Faz 1 (tek düğüm, workflow + activity + timer + signal) kapandı: etiket `faz-1`.
- Faz 2 (küme) kapandı: etiket `faz-2`.
- Faz 3 (Temporal özellik kapsamı: sticky, query, update, child, dış signal/iptal, retry, cron, reset, local activity)
  kapandı: etiket `faz-3`.
- Faz 4 (işletim: features koşusu, metrikler ve trace'ler, görünürlük ve sorgu dili, namespace yönetimi, saklama süresi
  ve silme, Blazor arayüz, yönetim servisi) kapandı: etiket `faz-4`. `temporalio/features` Python ve .NET paketleri
  Seyir'e karşı geçiyor (ayrıntı `eng/features/`); Go'nun Nexus senaryoları da geçiyor.
- Faz 5a (schedule'lar: Temporal'ın takvim motorunun portu, schedule API'si, örtüşme politikaları, backfill) kapandı:
  etiket `faz-5a`. `temporalio/features` `schedule/*` senaryoları (Go, Python, .NET) geçiyor.

## Katmanlar (hafifletilmiş Clean Architecture)

| Proje | Rol |
| --- | --- |
| `Seyir.Protocol` | Temporal'ın public API proto'ları (MIT) ve Seyir'in kalıcı kayıt proto'ları. `eng/sync-temporal-api.sh <etiket>` ile çekilir. |
| `Seyir.Core` | Saf çekirdek: flow durum makinesi (`FlowMachine`), motor (`FlowEngine`), cell context (epoch fencing, okuma sınırları, kira yenileme), dispatch ve alarm kuyruk işleyicileri, lane'ler (eşleşme), store ve işletim olayı portları. Altyapı paketi yok. |
| `Seyir.Persistence` | Adapter'lar arası ortak parçalar: sürüm atlayan, checksum'lı, expand/contract migration çatısı. |
| `Seyir.Persistence.Sqlite` / `.Postgres` | Store adapter'ları ve şemalar. |
| `Seyir.Cluster` | Veritabanı tabanlı üyelik (`MembershipAgent`) ve cell'leri ve lane'leri düğümlere dağıtan consistent hashing halkası (`CellRing`). Orleans yok. |
| `Seyir.Features` | Düğüm (cell denetleyici, lane yönlendirme), Temporal API uç noktaları, düğümler arası iletim ve iç servis ([ayrıntı](src/Seyir.Features/README.md)). |
| `Seyir.Observability` | Metrikler ve trace'ler (allocation'sız TagList), OTLP. |
| `Seyir.Server` | Composition root: adapter seçimi, açılışta migration, gRPC (h2c, 7233), işletim olaylarının ILogger ve metriklere bağlanması. |
| `Seyir.Ui` | Blazor UI (Faz 4). |

## Desteklenen workflow komutları

`ScheduleActivityTask`, `RequestCancelActivityTask`, `StartTimer`, `CancelTimer`, `RecordMarker` (local activity
dahil), `CompleteWorkflowExecution`, `FailWorkflowExecution`, `CancelWorkflowExecution`, `ContinueAsNewWorkflowExecution`,
`SignalExternalWorkflowExecution`, `RequestCancelExternalWorkflowExecution`, `StartChildWorkflowExecution`,
`ProtocolMessage` (update), `UpsertWorkflowSearchAttributes` ve `ModifyWorkflowProperties` (memo; `Workflow.Patched`
bunları kullanır), `ScheduleNexusOperation` (hemen sonuç dönen ve arkasında workflow çalışan işlemler) ve
`RequestCancelNexusOperation`. Search attribute'lar kayda göre doğrulanır (bkz. Görünürlük), run'da saklanır,
Describe'da döner ve görünürlüğe yazılır.
Tanınmayan bir komut turn'ü `FeatureDisabled` nedeniyle ve komut adını içeren bir mesajla başarısız kılar (SDK uyarı
loglar, turn yeniden denenir).

## Sınırlar

Temporal varsayılanlarıyla aynıdır ve `FlowMachineLimits` ile ayarlanır:

| Sınır | Varsayılan | Aşılınca |
| --- | --- | --- |
| Geçmiş olay sayısı / boyutu | 51 200 olay / 50 MB | Çalıştırma sonlandırılır (`WorkflowExecutionTerminated`). |
| Continue-as-new önerisi | 4 096 olay / 4 MB | `WorkflowTaskStarted.suggest_continue_as_new`. |
| Tek payload | 2 MB | Başlatma ve signal: `InvalidArgument`. Komut: çalıştırma sonlandırılır. Activity sonucu: yeniden denenmeyen sunucu hatası. |
| Çalıştırma başına signal | 10 000 | `InvalidArgument` (kalıcı; geçmiş sınırına yaklaşınca da). |
| Bekleyen activity / timer | 2 000 / 2 000 | Turn başarısız. |
| Turn sırasında bekleyen olay | 1 000 | Signal `ResourceExhausted` (geçici; istemci yeniden dener). |
| Journal düğümü | 8 MB | Tek olay sığmazsa yazı reddedilir; payload sınırı bunu önler. |

## Küme (Faz 2)

Her düğüm aynı rolü üstlenir: cell çalıştırır, lane (task queue) tutar, SDK isteklerini kabul eder. Düğümler aynı
veritabanını paylaşır; ayrı bir koordinasyon servisi yoktur.

- **Üyelik:** düğümler veritabanına heartbeat yazar. Canlılık veritabanının saatiyle hesaplanır, düğüm saatleri
  karışmaz. Halka (consistent hashing) her cell'i ve lane'i bir düğüme düşürür.
- **Sahiplik:** epoch ile fence'lenir. Halkalar bir an ayrışsa bile yanlış sahibin yazıları (flow, journal, kuyruk,
  lane) reddedilir.
- **Yönlendirme:** istemci herhangi bir düğüme bağlanabilir. Flow'a bağlı istekler cell'in sahibine, poll'lar lane'in
  sahibine iletilir (Grpc.Net.Client). İş, lane sahibinden flow sahibine iç servisle (`NodeService`) başlatılır.
- **Migration:** contract adımları yalnızca en eski canlı düğümün bildiği şema sürümüne kadar uygulanır; bekleyen
  contract adımı eski düğümler ayrıldıktan sonra çalışan düğümlerce uygulanır (bkz. kademeli yükseltme). Açılışta
  başka canlı üye varken contract adımı uygulanmaz; adım çalışma sırasındaki denetime kalır.

| Ayar | Anlamı |
| --- | --- |
| `Seyir:NodeId` | Düğümün kalıcı adı (yeniden başlatmada aynı kalmalı). Varsayılan: makine adı. |
| `Seyir:Store` | `sqlite` (varsayılan), `postgres` ya da `mongodb`. |
| `Seyir:Mongo:ConnectionString` | `mongodb` için zorunlu. MongoDB 8.0+ replica set (geliştirmede tek düğümlü replica set yeter: `mongod --replSet rs0`, sonra `rs.initiate()`); tek başına sunucuda açılış durur. Havuz boyutu bağlantı dizesinde (`maxPoolSize`). |
| `Seyir:Mongo:Database` | MongoDB veritabanı adı (varsayılan `seyir`). |
| `Seyir:Mongo:FenceStripes` | MongoDB'de cell başına fence şeridi (varsayılan 64). Bütün düğümlerde aynı olmalı; artırılabilir, azaltılmamalı. |
| `Seyir:Port` | SDK'ların bağlandığı port (varsayılan 7233). Geçersiz değer açılışı durdurur (`Seyir:InternalPort` için de). |
| `Seyir:Bind` | `loopback` ya da `any`: portların dinlendiği arayüzler. Verilmezse `Seyir:Address` yoksa (tek düğüm) yalnızca bu makine, varsa bütün arayüzler. Kimlik doğrulama yok: başka makineden ya da konteynerden (ör. konteynerdeki worker'lar, `eng/features` koşusu, `host.docker.internal`) bağlanılacaksa `any` verin ve portları güvenlik duvarıyla sınırlayın. |
| `Seyir:InternalPort` | Düğümler arası trafiğin portu (iç servis, iletilen istekler; varsayılan `Port + 1`). Yalnızca küme ağına açın. |
| `Seyir:Address` | Diğer düğümlerin bu düğümün **iç portuna** ulaştığı `host:port`. Varsayılan `localhost:{InternalPort}`: **çok makinede mutlaka verilmeli**. |
| `Seyir:Engine:MaxCachedFlows` | Cell başına bellekte tutulan en çok flow (varsayılan 2000; 10–100000; düğümdeki toplam = değer × tuttuğu cell sayısı; flow başına ≈ 4 KB, varsayılanla 16 cell'de ≈ 130 MB). Küme sayfası önbellek yetmezse söyler. |
| `Seyir:Engine:MaxCachedMegabytes` | Aynı önbelleğin cell başına bellek sınırı, MB (varsayılan 16; 1–16384; 16 cell'de en çok ≈ 256 MB). Yalnızca bekleyen girdisi, heartbeat ayrıntısı ya da signal'ı büyük workflow'larda dolar; atılan workflow gerektiğinde veritabanından yeniden kurulur. |
| `Seyir:CellCount` | Yeni kümenin cell sayısı (1–16384, varsayılan 16). Küme ayarlarına bir kez yazılır, sonra değişmez; geçersiz değer açılışı durdurur. |
| `Seyir:Metrics:BreakdownByTaskQueue` | `false`: metriklerde task queue adı yerine `__omitted__` (varsayılan `true`, Temporal gibi). |
| `Seyir:Diagnostics:Log` | `true`: ayrıntılı teşhis logu (varsayılan `false`; yük altında yavaşlayan ya da takılan bir kümeyi incelerken açın). Düğüm 5 sn'de bir yükünü (işlemci, thread pool, bağlantı havuzu ve bekleyenleri, kuyruk gecikmesi, flow önbelleği ıska/atma, cell ve canlı üye sayısı), en çok süre alan store işlemlerini ve türlerine göre hata sayılarını yazar; yavaş store çağrılarını ayrıca yazar (aralık başına en çok 10). Konsol satırlarına UTC zaman damgası ekler ve gRPC'nin hata başına yazdığı bilgi satırlarını kapatır (`Logging:*` ayarı verilirse o geçerlidir). Geçersiz değer açılışı durdurur. |
| `Seyir:Diagnostics:SlowStoreCall` | Teşhis logunda tek tek yazılacak store çağrısının alt süresi (saniye ya da `hh:mm:ss`, 1 ms–1 dk; varsayılan 0,5 sn). |
| `Seyir:Otlp:Endpoint` | OTLP collector adresi (ör. `http://localhost:4317`); verilmezse metrik ve trace dışa aktarılmaz. Standart `OTEL_EXPORTER_OTLP_*` ortam değişkenleri de geçerli ve önceliklidir; `..._METRICS_ENDPOINT` ya da `..._TRACES_ENDPOINT` yalnızca kendi sinyalini açar. Namespace, task queue ya da tip etiketli metriklerde en çok 20 000, öbürlerinde 2000 seri. Loglar yalnızca `OTEL_EXPORTER_OTLP_LOGS_ENDPOINT` verilince ve yalnızca Warning ve üstü gider (ortak adres logları açmaz; konsol logu değişmez). |
| `Seyir:StickyExecution` | `false`: sticky yürütmeyi kapat (varsayılan `true`). Geçersiz değer açılışı durdurur. |
| `Seyir:Matching:Fairness` | `true`: fairness'ı aç (varsayılan `false`, Temporal'daki `matching.enableFairness` gibi). Aynı öncelikteki işler `fairness_key`'ler arasında `fairness_weight` ile orantılı paylaştırılır. Geçersiz değer açılışı durdurur. |
| `Seyir:EagerActivityExecution` | `false`: eager activity yürütmeyi kapat (varsayılan `true`, Temporal'daki `system.enableActivityEagerExecution` gibi). Geçersiz değer açılışı durdurur. |
| `Seyir:Migration:WatchInterval` | Şema/küme biçimi denetiminin aralığı (saniye ya da `hh:mm:ss`, 100 ms–1 sa; varsayılan 30 sn). |
| `Seyir:Migration:ContractGateOpen` | `true`: contract adımlarını küme kapısını beklemeden uygula (eski düğümlerin kapandığından eminsen). Geçersiz değer açılışı durdurur. |
| `Seyir:Batch:MaxConcurrentPerNamespace` | Namespace başına aynı anda çalışan en çok batch işi (varsayılan 1, Temporal gibi). |
| `Seyir:Batch:MaxOperationsPerSecond` | Batch başına saniyedeki en çok işlem (küme tavanı); istekteki değer (`--rps`, arayüzde "saniyedeki en çok işlem") bununla tavanlanır. Varsayılan 0: **tavan yok**, hız yalnızca eşzamanlılık penceresiyle (`Seyir:Batch:MaxConcurrentOperations`) sınırlanır (Temporal'ın varsayılanı 50/sn, `worker.BatcherRPS`). Tavansız iş canlı trafiği yavaşlatabilir: tek düğümlü ölçümde tavansız ≈5.500 terminate/sn yaptı ve canlı workflow p99'u %40–80 arttı; 2.500/sn tavanla ≈2.200/sn yaptı ve p99 bozulmadı. Canlı trafiği korumak için tavanı burada ya da istekte ≈2.500'e ayarlayın. Yürütücü bu düğümün `Seyir:Port`'una `localhost` üzerinden bağlanır. |
| `Seyir:Batch:MaxConcurrentOperations` | Batch başına aynı anda süren en çok işlem (varsayılan 32; 1: sırayla). Gerçek eşzamanlılık bunun altında gecikmeye göre uyarlanır: işlemler yavaşlarsa (canlı trafik ağırlaşırsa) azalır. |
| `Seyir:Rules:ReleasesPerSecond` | Bir workflow kuralı (Hold) kalkınca ertelenen işlerin (timer, signal'la açılacak turn, yeniden denemeler) düğüm başına saniyede salınma hızı (varsayılan 500). Hepsi aynı anda salınırsa canlı trafik yavaşlar. |
| `Seyir:Namespaces:AutoRegister` | `true`: kayıtsız namespace ilk kullanımda kaydedilir (geliştirme; varsayılan `false`). |
| `Seyir:Namespaces:EnforceTokenNamespace` | `true`: görev jetonlu bir çağrıda (`RespondWorkflowTaskCompleted`, `RespondActivityTask*`, `RecordActivityTaskHeartbeat`, `RespondQueryTaskCompleted`, `RespondNexusTask*`) istekteki namespace jetonun namespace'i değilse istek `InvalidArgument` ile reddedilir (Temporal: `frontend.enableTokenNamespaceEnforcement`). Varsayılan `false`: uyuşmazlık yalnızca `seyir_token_namespace_mismatch` ile sayılır ve uyarı loglanır; metrik sıfırsa açın. |
| `Seyir:Namespaces:Protected` | Silinemeyen namespace'ler, virgülle ayrılmış (Temporal: `worker.protectedNamespaces`); verilmezse `default` ve `temporal-system`, boş değer hiçbirini korumaz. |
| `Seyir:Namespaces:DeleteGrace` | Silmenin her düğüme yayılma süresi (saniye ya da `hh:mm:ss`; varsayılan 90 sn, en az 70 sn, en çok 1 sa: düğümlerin namespace listesi en çok 65 sn eski kalabilir). |
| `Seyir:Namespaces:PurgeInterval` | Silinen namespace'lerin ve kaldırılan search attribute sütunlarının temizlik turu aralığı (100 ms–10 dk, varsayılan 5 sn). |
| `Seyir:Testing:NamespaceDeleteGrace` | Yalnızca testler: bekleme süresinin alt sınırını aşar (tek düğüm). Üretimde kullanmayın. |

## Metrikler

Adlar, etiketler ve hata türü değerleri Temporal sunucusununkiler; Temporal için kurulmuş panolar ve uyarılar aynı
sorgularla çalışır. Süreler milisaniye, tam sayı histogram; kova sınırları Temporal'ınkiler (1 ms ile 1000 sn arası).
`service_name` etiketi Temporal'ın servis ayrımını taklit eder: istemci RPC'leri `frontend`; iç porttan gelenler
(başka düğümün ilettiği istekler, düğüm servisi) ve kalıcılık `history`; lane'ler `matching`. Böylece iletilen bir
istek bir kez `frontend` sayılır. Namespace'i olmayan istekler, kayıtlı olmayan (ya da silinmiş) namespace'ler ve
kalıcılık çağrıları `namespace="_unknown_"`; boş namespace uç noktalardaki gibi `default`.

| Metrik | Etiketler |
| --- | --- |
| `service_requests` (istek başında), `service_latency` | `operation` (RPC adı; long poll'lu history okuması `PollWorkflowExecutionHistory`; OperatorService ve AdminService Temporal gibi önekli: `OperatorAddSearchAttributes`, `AdminDescribeCluster`), `namespace` |
| `service_error_with_type` | + `error_type` (Temporal değerleri: `serviceerror.NotFound`, `serviceerror.WorkflowExecutionAlreadyStarted`, `serviceerror.NamespaceNotFound`, `context.DeadlineExceeded`, ...) |
| `service_errors` | yalnızca beklenmeyen hatalar; istemci hataları, sınır aşımı (`ResourceExhausted`) ve iptal sayılmaz, süre dolması sayılır (Temporal gibi) |
| `persistence_requests`, `persistence_latency`, `persistence_error_with_type`, `persistence_errors` | `operation` (Temporal'ın işlem adları: `CreateWorkflowExecution`, `UpdateWorkflowExecution`, `GetTransferTasks`, `GetTimerTasks`, ...; journal düğümleri flow yazısının içinde gider, ayrı `AppendHistoryNodes` çağrısı yoktur); iptal ve journal çakışması `persistence_errors`'a girmez |
| `visibility_persistence_requests`, `visibility_persistence_latency`, `visibility_persistence_error_with_type`, `visibility_persistence_errors` | görünürlük deposu: `UpsertWorkflowExecution`, `ListWorkflowExecutions`, `CountWorkflowExecutions` |
| `sharditem_created_count`, `sharditem_removed_count` | cell devralma ve kaybetme (Temporal: shard) |
| `task_errors`, `task_terminal_failures` | `task_category` (`transfer`, `timer`, `outbound`, `visibility`): yeniden denenecek hata, park edilen task |
| `membership_changed_count` | |
| `workflow_success`, `workflow_failed`, `workflow_cancel`, `workflow_timeout`, `workflow_terminate`, `workflow_continued_as_new`, `workflow_schedule_to_close_latency` | `operation=CompletionStats`, `namespace`, `workflowType`, `taskqueue` |
| `activity_success`, `activity_fail`, `activity_task_fail`, `activity_cancel`, `activity_timeout`, `activity_task_timeout` (`timeout_type`: ateşlenen zamanlayıcı), `activity_start_to_close_latency`, `activity_end_to_end_latency`, `activity_schedule_to_close_latency` | + `activityType`, `taskqueue` activity'nin kendi kuyruğu; `*_task_*` yeniden denenen denemeleri de sayar, diğerleri yalnızca son sonucu |
| `task_schedule_to_start_latency` | `operation` (`RecordWorkflowTaskStarted`, `RecordActivityTaskStarted`), `task_type`, `partition` (`__normal__`, `__sticky__`), `namespace`, `taskqueue`; yalnızca poll'la başlayan task'lar (cevapta dönen turn sayılmaz) |
| `nexus_outbound_requests`, `nexus_outbound_latency` | `namespace`, `destination` (endpoint), `method`, `outcome`: worker'a verilen her Nexus çağrısı |
| `nexus_operation_success`, `nexus_operation_fail` (`reason`), `nexus_operation_cancel`, `nexus_operation_timeout` (`timeout_type`), `nexus_operation_schedule_to_start_latency`, `nexus_operation_start_to_close_latency`, `nexus_operation_schedule_to_close_latency` | `namespace`, `nexus_endpoint`, `workflowType`; son iki süre ayrıca `outcome` |
| `speculative_workflow_task_commits` (`reason`: `worker_returned_commands`, `force_create_task`, `interleaved_events`, `too_many_interleaved_events`, `update_accepted`, `close_transaction`), `speculative_workflow_task_rollbacks` | spekülatif turn kalıcı yazıldı ya da hiçbir şey yazılmadan atıldı |

Temporal'da karşılığı olmayanlar `seyir_` önekli: `seyir_cell_lease_errors` (`event`), `seyir_membership_heartbeat_failures`,
`seyir_cluster_live_members`, `seyir_speculative_workflow_task_lost` (spekülatif turn yazılamadan kayboldu; bekleyen
update ve query'ler yeniden denenir), `seyir_held_workflows` (çalışan ve bir durdurma kuralına uyan workflow'lar; ilk
cell'in sahibi dakikada bir sayar), `seyir_held_tasks` (düğümün lane'lerinde durdurulmuş task'lar),
`seyir_rule_decode_failures` (düğümün okuyamayıp atladığı workflow kuralları, her biri bir kez),
`seyir_token_namespace_mismatch` (`operation`, `enforced`: başka namespace'in görev jetonuyla yapılan çağrılar). Workflow ve activity metrikleri yalnızca yazı commit edildikten sonra sayılır; sonucu
belirsiz kalan bir yazının (hata verip yine de işlenmiş olabilecek) sonucu eksik sayılır, iki kez sayılmaz.

Temporal'dan farklar:
- Yalnızca kayıtlı namespace'ler etiketlenir (istemcinin uydurduğu adlar seri sınırını dolduramaz); ayrıca düğüm başına en
  çok 1000 ayrı namespace. `taskqueue`, `workflowType` ve `activityType` için de ayrı ayrı 1000 değer sınırı var; bunların
  çarpımı metrik başına 20 000 seri sınırını (istemci değeri taşımayan metriklerde 2000) aşarsa yeni seriler OTel'in taşma serisine düşer (`otel.metric.overflow`). `taskqueue` Temporal'ın varsayılanı gibi gerçek adı taşır; `Seyir:Metrics:BreakdownByTaskQueue=false`
  ile `__omitted__` yazılır.
- Etiketlerden `namespace_state` ve `versioning_behavior` yok.
- `service_errors_resource_exhausted` Temporal'ın `resource_exhausted_cause` ve `resource_exhausted_scope` etiketlerini
  taşımaz.
- OTLP'den Prometheus'a aktarımda collector varsayılan olarak sonek ekler (`service_requests_total`,
  `service_latency_milliseconds_bucket`). Temporal'ın hazır panoları tally çıktısının adlarını (`service_requests`,
  `service_latency_bucket`) ve saniye cinsinden süreleri bekler. Collector'da sonekleri kapatın
  (Prometheus exporter: `add_metric_suffixes: false`); süre panellerinde birim farkı (ms/sn) panoda düzeltilmeli.
- Kaynak özniteliği `service.name=seyir`dir. Collector kaynak özniteliklerini etikete çeviriyorsa
  (`resource_to_telemetry_conversion`), bu öznitelik metrikteki `service_name` etiketiyle çakışır; çevirmeyin ya da
  yeniden adlandırın.

## Trace'ler

Span adları ve öznitelikleri Temporal sunucusununkiler; trace'ler ortak OTLP adresi ya da
`OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` verildiğinde dışa aktarılır (kaynak adı `Seyir`). Örnekleme OTel'in standart
anahtarlarıyla (`OTEL_TRACES_SAMPLER=parentbased_traceidratio`, `OTEL_TRACES_SAMPLER_ARG=0.1`); varsayılan her trace'i
örnekler, yük altında örnekleme oranı düşürülmeli.

| Span | Tür | Öznitelikler |
| --- | --- | --- |
| `temporal.api.workflowservice.v1.WorkflowService/<Metot>` (her RPC; `OperatorService`, `seyir.admin.v1.AdminService` ve iç servis `seyir.node.v1.NodeService` de) | server | `rpc.system=grpc`, `rpc.service`, `rpc.method`, `rpc.grpc.status_code`; WorkflowService'te `temporalWorkflowID`, `temporalRunID` (istekten, yanıttan ya da görev jetonundan) |
| Aynı ad, iletilen istek ve düğüm servisi çağrısı | client | `rpc.*`; W3C `traceparent` ile karşı düğüme taşınır, karşı düğümün span'ı bunun altındadır |
| `persistence.<Store>/<Metot>` (`ExecutionStore`, `TaskStore`, `ShardStore`, `ClusterMetadataStore`, `MetadataStore`, `Queue`, `VisibilityStore`); yalnızca bir RPC'nin ya da kuyruk görevinin altında (heartbeat, kira yenileme gibi arka plan çağrıları span açmaz) | internal | `persistence.store`, `persistence.method` |
| `queue.Execute/<TaskType>` (`TransferWorkflowTask`, `TransferActivityTask`, `UserTimer`, `ActivityTimeout`, `WorkflowTaskTimeout`, `WorkflowRunTimeout`, `ActivityRetryTimer`, `WorkflowBackoffTimer`, `OutboundTask`, `VisibilityUpsertExecution`, `DeleteHistoryEvent`; Temporal'da karşılığı olmayanlar `Seyir` önekli, ör. `SeyirDeleteHistoryBranch`). Spekülatif turn'ün teslimi ve zaman aşımı da kendi kök span'ını açar | consumer | `temporalWorkflowID`, `temporalRunID`, `queue.task.type`, `queue.task.id` |

İstemcinin gönderdiği `traceparent` RPC span'ının ebeveynidir; göndermezse span kök olur. Hata istisna olayı olarak
yazılır. RPC span'ının durumu yalnızca sunucu kaynaklı hatalarda (Unknown, DeadlineExceeded, Internal, Unavailable, ...)
Error, istemci hatalarında (NotFound, AlreadyExists, ...) değil (OTel RPC kuralları). Store ve kuyruk span'ları beklenmeyen
hatada Error olur; iptal, journal çakışması ve yeniden denenecek geçici hatalar (cell ya da lane kaybı, erişilemeyen düğüm)
yalnızca istisna olayıdır. Örneklenmeyen trace'in bağlamı da düğümler arasında taşınır.

Temporal'dan farklar:
- `TEMPORAL_OTEL_DEBUG` ile istek ve yanıt gövdelerini span'a yazan hata ayıklama kipi ve `worker_task.id` özniteliği yok.
- Persistence span'larında Temporal'ın `deadline` ve `timeout` öznitelikleri yok.
- Temporal store ve kuyruk span'larına durum koymaz, yalnızca istisna olayı yazar.
- Relay görevleri tek adla (`OutboundTask`); Temporal'da `TransferSignalExecution`, `TransferCancelExecution`,
  `TransferStartChildExecution` ve `TransferCloseExecution` ayrıdır.
- İç içe workflow kimlikleri (ör. update isteğinin `update_ref` alanı) etiketlenmez.
- SDK'ların workflow başlığında taşıdığı trace bağlamı (`_tracer-data`) sunucuda okunmaz (Temporal'da da okunmaz).

## Görünürlük

Run'ların görünürlük kayıtları (Temporal: visibility) `executions_visibility` tablosunda durur; sütunlar ve önceden
ayrılmış tipli search attribute sütunları Temporal SQL'inkileri izler (metin uzunlukları henüz sınırsız). Kayıt flow yazısıyla aynı işlemde catalog kuyruğuna düşen görevden eşzamansız yazılır
(Temporal'ın visibility kuyruğu gibi): başlatılan, kapanan ya da search attribute'u veya memo'su değişen bir run
listeye kısa bir gecikmeyle yansır. Görev veri taşımaz, işleyici run'ın o anki durumunu okur; kayıt run'ın durum
sürümüyle yazılır, geç işlenen eski bir görev yeni kaydı ezmez. Geçmiş uzunluğu, boyutu ve süre Temporal gibi
yalnızca kapanışta yazılır. Child'ın kökü (`RootExecution`) zincirin en üst atasıdır.

- `ListWorkflowExecutions` ve `ScanWorkflowExecutions`: Temporal'ın varsayılan sırası (çalışanlar önde, sonra kapanış
  ve başlangıç zamanı azalan), sayfa en çok 1000. `CountWorkflowExecutions`: sorguya uyan run sayısı; `GROUP BY
  ExecutionStatus` (ya da `TemporalNamespaceDivision`) ile gruplar.
- Sorgu dili Temporal'ınki (SQL visibility kuralları; ayrıştırıcı Seyir'in, kütüphanesiz): `AND`, `OR`, `NOT`,
  parantez; `=`, `!=`, `<`, `<=`, `>`, `>=`, `IN`, `NOT IN`, `BETWEEN`, `STARTS_WITH`, `IS [NOT] NULL`; zamanlar
  RFC 3339, nanosaniye ya da `NOW()` / `NOW() - '5m'`; `ExecutionStatus` adı ya da sayısıyla; `ExecutionDuration`
  nanosaniye ya da süre (`'10s'`, `'2d'`, `'00:10:30'`). KeywordList için `=` ve `IN` içerme demektir; Text için `=`
  kelimelerden birinin geçmesi (tam metin: SQLite FTS5, PostgreSQL tsvector). `ORDER BY` ve `LIMIT` desteklenmez.
  Hata mesajları Temporal'ınki gibi (`invalid query: invalid search attribute: Foo`); Temporal'ın paylaşılan sorgu
  test vakaları Seyir'in testlerinde de koşar. Sorgu `TemporalNamespaceDivision`'a değinmiyorsa Temporal gibi yalnızca
  bölümsüz run'lar sayılır. Sınırlar: en çok 32 KB, 500 koşul, 1000 değer, 64 iç içe düzey (aşan sorgu
  `InvalidArgument`).
- Temporal'dan farklar: `RunId` için yalnızca `=`, `!=`, `IN`, `NOT IN` (run kimliği uuid olarak saklanır; geçersiz
  kimlik hiçbir run'a uymaz; `STARTS_WITH` yok); `StateTransitionCount` sorgularda kabul edilir ama Seyir durum
  geçişlerini saymaz, değeri her zaman boştur (`StateTransitionCount > 0` hiçbir run döndürmez); olumsuzlanmış
  KeywordList ve Text koşulları attribute'u olmayan run'ları da kapsar (Temporal SQLite gibi; Temporal PostgreSQL
  dışarıda bırakır). Store'lar arasında: metin araması SQLite'ta unicode61 (aksan duyarsız, her kelime ayrı), PostgreSQL'de
  'simple' yapılandırmasıyla (aksan duyarlı, e-posta ve alan adları tek kelime); `GROUP BY` boş grubu SQLite'ta başta,
  PostgreSQL'de sonda verir. Keyword sütunları iki store'da da bayt sırasıyla karşılaştırılır (PostgreSQL'de
  `COLLATE "C"`) ve `STARTS_WITH` indeks kullanır. Search attribute indeksleri yalnızca değeri olan run'ları tutar:
  olumlu koşullar (`=`, `<`, `IN`, `BETWEEN`, `STARTS_WITH`, KeywordList/Text `=`) indeksten gelir, `IS NULL` ise
  indeks kullanamaz (büyük namespace'te yavaştır). SQLite metin dizini satırlara açık kimlikle bağlıdır (`VACUUM`
  sonrası yeniden kurmak gerekmez).
- Özel search attribute'lar (Temporal SQL kuralları): `OperatorService` `AddSearchAttributes`,
  `RemoveSearchAttributes`, `ListSearchAttributes`. Her takma ad namespace'te tipinin ilk boş ayrılmış sütununa
  eşlenir (Keyword 10, KeywordList, Text, Int, Double, Bool, Datetime 3'er); eşleme `search_attributes` tablosunda,
  düğümler 10 sn önbellekte tutar (kaydı yapan düğüm hemen, öbürleri en çok 10 sn sonra görür; başka düğümün ilettiği
  istekte bilinmeyen ad eşlemeyi hemen yeniden okutur). Aynı ad aynı tiple yeniden eklenince atlanır, başka tiple
  eklenince reddedilir (`InvalidArgument`); ters tırnak ya da kontrol karakterli ad reddedilir (sorgu dilinde yazılamaz). Başlatma
  (signal-with-start dahil), workflow upsert'i, child ve continue-as-new değerleri kayda göre doğrulanır: kayıtsız
  ad, yanlış tip, değer başına 2 KB, toplam 40 KB, 100 anahtar (mesajlar Temporal'ınki; upsert'te
  `BadSearchAttributes`). Değerler olayda ve durumda takma adla durur, görünürlük satırına o anki eşlemeyle sütun adıyla
  yazılır; sorgu takma adı tanır (başka düğümde yeni kaydedilmiş bir ad görülünce eşleme beklemeden yeniden okunur).
  Silmede kayıtlı olmayan ad sessizce geçilir, sistem ve önceden tanımlı adlar reddedilir. Silinen attribute'un
  sütunundaki değerler arka planda partilerle (2000 kayıt) silinir; sütun ancak bu temizlik bitince ve silmeden sonra en
  az 80 sn geçince (eski şemalı düğümler o sütuna yazmış olabilir) yeniden verilir. Temporal SQL'de sütun hemen verilir
  ve eski değerler yeni attribute'un sorgularına karışır. Liste değerleri yalnızca KeywordList'te (tek elemanlı liste değerin kendisi); boş değer (`null`,
  `[]`) alanı siler; NUL karakterli metin reddedilir. Boyut aşımı (değer ya da upsert'in birleşmiş hali) Temporal gibi
  workflow'u sonlandırır. Continue-as-new yeni run'a yalnızca komuttaki search attribute'ları, retry ve cron
  başlangıçtakileri taşır. `GetSearchAttributes` sistem, önceden tanımlı ve ayrılmış sütun adlarını döner.
- Henüz yok: eski `ListOpen/ListClosed` RPC'leri.

## Namespace'ler

Namespace kaydı Temporal gibi zorunludur (yerel namespace'ler; çoğaltma ve arşivleme yok): `RegisterNamespace`,
`DescribeNamespace` (ad ya da kimlikle), `ListNamespaces`, `UpdateNamespace` (açıklama, e-posta, veri birleştirme,
saklama süresi, Deprecated'a geçiş), `DeprecateNamespace`, `DeleteNamespace` (OperatorService; bir Nexus endpoint'inin hedefi olan namespace silinemez). Kayıtsız namespace `NamespaceNotFound` alır; `default`
küme açılışında (hiç kaydedilmemişse) kendiliğinden kaydedilir. `temporal-system` adı ayrılmıştır, kaydedilemez. Deprecated namespace'te yeni iş başlatılamaz (Start, SignalWithStart), var
olan run'lar yönetilir. Saklama süresi en az 1 saat (varsayılan 3 gün). Kayıtlar `namespaces`
tablosunda; her düğüm hepsini 10 sn önbellekte tutar, bilinmeyen adı ilk görüşte tabloyu yeniden okur (başka düğümde
yeni kaydedilen namespace hemen kullanılabilir: bilinmeyen ad tabloyu beklemeden yeniden okutur, ad başına saniyede en çok
bir kez; başka düğümün ilettiği istekte her zaman). Child, dış signal ve dış iptal komutlarının hedef namespace'i de
kayıttan çözülür.

- Kimlik: ilk kayıtta addan türetilir; o kimlik daha önce kullanılmışsa (silinmiş bir namespace'in) rastgeledir.
- `default` açılışta kaydedilemezse ilk kullanımda kaydedilir. `Seyir:Namespaces:AutoRegister=true` geliştirme için
  örtük kaydı açar (bilinmeyen her ad ilk kullanımda kaydedilir).
- Silme (Temporal gibi): namespace `Deleted` olur ve `<ad>-deleted-<kimliğin ilk 5 karakteri>` adını alır (yanıtta
  döner); eski ad `NamespaceNotFound`, yeni adı `NamespaceInvalidState` alır (görev jetonlu çağrılar da). Satır kalıcıdır:
  kimlik bir daha verilmez, `ListNamespaces` silinenleri yalnızca `include_deleted` ile gösterir, `namespace_delete_delay`
  yok sayılır. Her düğüm bir temizlik döngüsü çalıştırır. Her turda önce bütün bekleyen namespace'lerin realm'ini kendi
  cell'lerinde kalıcı olarak kapatır (cell kira durumuna, epoch artırılarak yazılır; sonraki sahipler devralır, kapalı
  realm'e başlatma, yazı, zamanlayıcı, okuma ve child/signal/iptal teslimi yapılmaz): büyük bir namespace'in silinmesi
  diğerlerinin kapanmasını bekletmez. Sonra run'ları journal ağaçlarıyla, namespace ve cell başına sınırlı adımlarla
  siler (namespace'ler sırayla ilerler). Bütün cell'ler bitince ve bekleme süresi (90 sn: her düğümün namespace listesi
  silmeyi görür) dolunca 1. cell'in sahibi görünürlük kayıtlarını, search attribute eşlemesini ve lane işlerini
  partilerle siler. Aynı ad bekleme süresi dolana kadar yeniden kaydedilemez (`Unavailable`). Silinen bir namespace
  (`default` dahil) kendiliğinden yeniden açılmaz; yeniden kaydedilebilir. `Seyir:Namespaces:Protected` (virgülle
  ayrılmış) silinemeyen namespace'leri verir (Temporal: `worker.protectedNamespaces`); verilmezse `default` ve
  `temporal-system`, boş değer hiçbirini korumaz. Korumalı listeyi ve bekleme süresini bütün düğümlerde aynı verin. Sınırlar: zamanı uzak alarm görevleri (ör. uzun
  workflow zaman aşımı) kuyrukta zamanları gelince atılır; eski sürümlerin başarısız yazılarından kalmış sahipsiz journal düğümleri silinmez;
  run'lar sonlandırılmadan silinir: silinen namespace'teki ebeveynin başka namespace'lerdeki child'larına kapanış politikası
  uygulanmaz, başka namespace'teki ebeveyn silinen child'ın kapanışını duymaz (kendi zaman aşımına kadar bekler);
  kapalı realm listesi cell kira durumunda kalır (namespace başına 16 bayt).

## Arayüz

`src/Seyir.Ui` ayrı bir Blazor uygulamasıdır (interactive server; Seyir'in kendi tasarım sistemi ve .NET `QuickGrid`'i, bazı
sayfalarda hâlâ MudBlazor): Seyir'e motorun içinden değil,
Temporal gRPC API'siyle bağlanır (Temporal Web UI gibi), bu yüzden sunucudan ayrı çalışır ve ölçeklenir.

```
dotnet run --project src/Seyir.Ui -- --Seyir:Ui:Endpoint=http://localhost:7233   # http://localhost:8383
```

Arayüz varsayılan olarak `http://localhost:8383`'te dinler ve yalnızca yerel host adlarını kabul eder; `--urls` (ya da
`ASPNETCORE_URLS`, `ASPNETCORE_HTTP_PORTS`) adresi, `AllowedHosts` kabul edilen adları değiştirir. `Seyir:Ui:Endpoint`
geçersizse arayüz açılmaz.

Şimdilik: yan menüde namespace seçimi, açık/koyu tema ve yerel/UTC saat; schedule listesi ve ayrıntısı; task queue ayrıntısı
(workflow ve activity türü için bekleyen görev, hızlar, poller'lar, heartbeat gönderen worker'lar); worker listesi; standalone
activity listesi ve ayrıntısı; workflow listesi (Workflow ID başı, tip, task queue ve
başlangıç aralığı alanlarından kurulan ve kopyalanabilen sorgu, ek Temporal sorgusu, sayılı durum çipleri, sayfa sayfa yükleme),
workflow ayrıntısı (özet, girdi ve sonuç ya da hata zinciri, önceki ve sonraki run, başka namespace'teki ebeveyn ve child
bağlantıları, bekleyen activity ve child'lar) ve olay geçmişi: Gruplu görünümde her activity, timer, child ve update tek
satırda (durum, deneme, süre, hata; yeniden denenen activity'nin anlık denemesi ve son hatası dahil), Tümü görünümünde olay
olay (seçilen olay bağlantıyla paylaşılabilir), JSON görünümü ve indirme. Çalışan workflow'un sayfası canlı güncellenir (yeni
olaylar `WaitNewEvent` long poll'uyla, bekleyen işler birkaç saniyede bir); listede otomatik yenileme açılabilir. Reset
noktaları hemen öncesindeki olayla etiketlenir. Geçmiş 1000 olaylık
sayfalarla okunur (`GetWorkflowExecutionHistory` en çok 1000 olaylık sayfalarla döner, `MaximumPageSize` verilmezse ya da
büyükse 1000; sayfa jetonu run'a bağlıdır; `CloseEvent` yalnızca son olayı okur), en çok 10 000
olay gösterilir. Arayüz veri dönüştürücüsü bilmez: `json/plain` ve `json/protobuf` payload'lar JSON, küçük `binary/plain`
base64, diğerleri kodlama adı ve boyutuyla gösterilir. Zamanlar göreli gösterilir (üzerine gelince mutlak zaman; yerel ya da UTC). Ctrl+K (⌘K) komut paletini açar: sayfalara, durum filtrelerine ve namespace'lere gider, yazılan kimliği workflow, task queue ya da
schedule olarak açar, son açılan workflow'ları listeler. Workflow, liste, task queue ve schedule sayfalarındaki "CLI" menüsü aynı şeyi
Temporal CLI ile yapmanın komutlarını kopyalanabilir verir (`--address`, `--namespace` dahil). Ayrıntı sayfasının zaman çizelgesi
activity, timer, child ve signal'ları run'ın süresi boyunca çubuklarla gösterir; iki run karşılaştırılabilir (özet farkları, adım
dizisinin ilk ayrıştığı yer, activity tipleri). Ayrıntı sayfası sorunu en üstte gösterir: kapanmış run'da kapanış
nedeni, çalışan run'da sunucunun "neden takıldı?" teşhisi (`AdminService/DiagnoseWorkflow`: nondeterminism ya da workflow kodunda
hata, aynı hatayla yeniden denenen activity, worker'ı olmayan ya da iş istemeyen task queue, beklenen timer ya da signal, iptal
isteği, büyüyen geçmiş; her biri kanıtı, önerisi ve ilgili yere bağlantısıyla); Bekleyenler sekmesinde activity'lerin deneme sayısı, son
hatası ve yığın izi, heartbeat ayrıntısı ve son worker kimliği görünür. Sorgu sekmesi worker'dan workflow'un yığın izini
alır (.NET'te `WorkflowStackTrace` açılmalı), workflow'un tanımladığı query/signal/update'leri listeler, query çalıştırır ve
(işlemler açıksa) Update gönderir. İlişkiler sekmesi kökten başlayarak bütün child ve torunları ağaç olarak gösterir. Schedule formu takvimi cron ve aralık
satırlarıyla (ya da JSON olarak) düzenler ve sonraki 10 çalıştırmayı yazdıkça gösterir. İşlemler açıksa liste sayfasından
workflow başlatılır ("Benzerini başlat" mevcut run'ın tip, task queue, girdi ve zaman aşımlarıyla formu doldurur). Filtre, sekme ve workflow kimliği bağlantıda taşınır (paylaşılabilir; yenileme ve geri tuşu korur).
Çok sayıda workflow'u sonlandırmak için (işlemler açıksa) workflow listesinde filtre seçip **Askıya al**: diyalog filtreye
uyan çalışan workflow sayısını ve sonlandırmanın tahmini süresini gösterir; "askıya al" ve "yeni başlatmayı engelle" seçilir,
süre (1 saat–7 gün) ve neden verilir, `onayla` yazılınca bir workflow kuralı konur. Diyalog kuralın düğümlere yayılmasını
("N/N düğüm uyguladı") ve uyan sayıyı izler; hepsi uygulayınca **Hepsini sonlandır** uyan çalışanlar için toplu sonlandırma
başlatır. **Workflow kuralları** sayfası etkin kuralları (eylemler, sorgu, uyan çalışan sayısı, kalan süre, koyan) listeler;
oradan da toplu sonlandırılır, süre bir saat uzatılır ya da kural kaldırılır. Etkin kural varken her sayfanın üstünde bir
uyarı durur; askıdaki workflow'un sayfasında "Askıda (kural …)" rozeti görünür.
Sunucu çağrılarının süre sınırı 15 sn'dir.

İşlemler (başlatma, signal ya da update ile birlikte başlatma, signal, iptal isteği, sonlandırma, reset, silme, Update, duraklatma/devam ettirme; schedule'larda duraklat/devam, şimdi çalıştır,
backfill, silme, oluşturma ve düzenleme; Nexus endpoint'lerinde ve namespace'lerde
oluşturma, düzenleme ve silme; search attribute ekleme ve kaldırma;
workflow'un bekleyen activity'lerinde ve standalone activity'lerde duraklat/devam, sıfırlama, zaman aşımı ve yeniden deneme
ayarlarını değiştirme, elle tamamlama ya da başarısız sayma; standalone activity'lerde ayrıca başlatma, iptal, sonlandırma
ve silme) liste ve ayrıntı sayfalarındadır ve varsayılan olarak kapalıdır: arayüzde
kimlik doğrulama yoktur. `--Seyir:Ui:ReadOnly=false` açar; o zaman arayüz yalnızca güvenilen ağa açılmalı ve `AllowedHosts`
ile host adı sınırlanmalıdır (açılışta uyarı yazılır). Salt-okunur ayarda değiştiren çağrılar arayüzün servis katmanında da
reddedilir. Signal, iptal ve sonlandırma olaylarında kimlik `seyir-ui` görünür (reset olaylarında Temporal'daki gibi
sunucunun `history-resetter` kimliği); signal girdisi JSON olarak tek bir `json/plain` payload'dır. Bir diyalogdan yapılan
denemeler aynı istek kimliğini taşır: çift tıklama ya da süre aşımından sonra yeniden deneme işlemi iki kez uygulamaz
(sonlandırma ve silme zaten tekrarlanabilir). Reset noktaları tamamlanan workflow task'larıdır (kesilmiş geçmişte yalnızca
gösterilen olaylardakiler); noktadan sonraki
signal'lardan, update'lerden ve Nexus sonuçlarından hangilerinin yeni run'a taşınacağı seçilir (toplu reset'te de); workflow'un güncel run'ı çalışıyorsa
sonlandırılır. Silme yalnızca gösterilen run'ı siler.

Namespace sayfaları listeyi ve ayrıntıyı (saklama süresi, sahip, veriler, workflow sayısı, search attribute'lar) gösterir.
Task queue sayfası sunucunun teşhisini gösterir (`seyir.admin.v1.AdminService/DiagnoseTaskQueue`): görevler bekliyor
ama dinleyen worker yok, worker'lar görülüyor ama iş istemiyor (slotlar dolu ya da takılmış), worker'lar yetişemiyor, kuyruğun yazma
sırası doldu gibi bulgular kanıtı ve önerisiyle; kurallar sunucuda çalışır. Küme sayfası darboğazları gösterir
(`AnalyzeCluster`): her düğüm 5 sn'de bir yükünü örnekler (işlemci, thread pool gecikmesi, GC, RPC ve veritabanı p95, Npgsql havuzu,
Kestrel kuyruğu, kuyruk işleyicilerinin gerideliği, cell yazı bileti beklemesi, flow önbelleği, SQLite yazarı; son 10 dk bellekte, dış
bağımlılık yok), sayfa bunları trend kutucuklarıyla ve "thread pool tıkanmış", "veritabanı bağlantı havuzu dolu", "kuyruk işleyicisi
geride", "SQLite yazarı darboğaz", "flow önbelleği yetmiyor", "düğüme ulaşılamıyor" gibi bulgularla gösterir; veritabanı yanıt
vermezken de cevap verir. Kurallar `eng/load/diagnose/run.sh` ile hata oluşturularak doğrulanır. Ayrıca
Seyir yönetim servisini
(`seyir.admin.v1.AdminService/DescribeCluster`, SDK portunda) kullanır: canlı üyeler (iç adres, bildiği şema sürümü, heartbeat, durum), her cell'in halkadaki sahibi ve kirayı
tutan düğüm(ler) ile epoch'u (devirde kirayı bırakmakta olan eski sahip de görünür), uygulanmış şema sürümü ve küme biçim
düzeyi. Cevaplayan düğüm diğer üyelere iç porttan sorar (`NodeService/DescribeNode`, 3 sn, aynı anda en çok 16 üye); cevap
vermeyen üye "ulaşılamadı", eski sürüm "eski sürüm", adreste başka bir süreç (aynı adla yeniden başlamış ya da adres
çakışması) "başka süreç" görünür ve halkada o üyeye düşen cell'lerin durumu bilinmiyor sayılır. Kimlik doğrulamasız
çağrının her seferinde bütün üyelere sorması istenmediğinden görüntü yaklaşık 1 sn paylaşılır. Halka cevaplayan düğümün
üyelik görüntüsüdür; o görüntü bayatsa sayfa uyarır. Başlangıç zamanı düğümün saatiyle, heartbeat veritabanının saatiyle.

## Bilinen eksikler

- **Güvenlik:** düğümler arası trafik düz metin HTTP/2'dir ve iç port kimlik doğrulamasızdır. İç servis
  (`NodeService`) ve iletim işaretleri yalnızca iç porttan kabul edilir; iç portu güvenlik duvarıyla küme ağına
  kapatın. TLS (düğümler arası mTLS dahil) ve kimlik doğrulama daha sonra gelecek. SDK portunda da kimlik doğrulama
  yok (namespace ve workflow silme dahil; başka namespace'in görev jetonu da `Seyir:Namespaces:EnforceTokenNamespace`
  açılmadıkça kabul edilir): `Seyir:Address` verilmemiş tek düğüm varsayılan olarak yalnızca bu makinede
  dinler (`Seyir:Bind`). Arayüzde de kimlik doğrulama yok: arayüze ulaşan herkes sunucunun bütün namespace'lerini görür
  (işlemler açıksa yapabilir); varsayılan olarak yalnızca localhost'ta dinler ve yalnızca yerel host adlarını kabul eder
  (`AllowedHosts`, DNS rebinding'e karşı). Resmî aspnet konteyner imajları `ASPNETCORE_HTTP_PORTS=8080` verir: orada
  arayüz `*:8080`'de dinler ve `AllowedHosts` açıkça verilmelidir (açılışta uyarı yazılır). Yönetim servisi (küme
  durumu) SDK portunda kimlik doğrulamasız ve yalnızca okur; düğüm adlarını ve iç adreslerini gösterir.
- **Task queue:** her task queue tek bölümdür (yapı çok bölüme hazır). Backlog'daki işler önceliğe göre verilir
  (`priority_key` 1 en yüksek, 1..5; verilmemişse 3, 5'ten büyükse 5), aynı öncelikte geliş sırasıyla. Bekleyen worker
  varken gelen iş hemen verilir (Temporal'da da). `DescribeTaskQueue` `stats_by_priority_key` döner. Fairness
  (`Seyir:Matching:Fairness`, varsayılan kapalı) açıkken aynı öncelikte sıra anahtarlar arasında ağırlıklı paylaşımdır
  (stride scheduling; ağırlık verilmemişse 1): az işi olan anahtar, çok işi olanın arkasında beklemez. Anahtar sayaçları
  bellektedir; task queue başka düğüme geçince bilinmeyen anahtarların işleri o andaki backlog'un arkasına girer.
  Ağırlık override'ları (`UpdateTaskQueueConfig`) ve anahtar başına hız sınırları yok. Kademeli yükseltmede öncelik ve
  fairness sıralaması, kümede öncelikten önceki sürümle çalışan düğüm kalmayınca (contract adımı) kendiliğinden açılır;
  o zamana kadar işler geliş sırasıyla verilir.
- **Dispatch sırası:** cell başına dispatch kuyruğu sırayla işlenir. Bir task queue'nun sahibine ulaşılamazsa (sahip
  bilinmiyor ya da yanıt vermiyor) iş run'ın kaydına bir alarmla ertelenir ve geri çekilmeyle (1 sn'den 1 dk'ya) yeniden
  dağıtılır (Temporal: transfer task'ın kendi geri çekilmesi); cell'in öbür task queue'lara giden işleri beklemez. Aynı
  task queue'nun sonraki işleri bir süre denenmeden ertelenir (5 sn'den başlar, her başarısızlıkta iki katı, en çok 5 dk;
  yanıt vermeyen sahipte en az başarısız denemenin iki katı). Yanıt vermeyen sahip yine de denediği her işte döngüyü
  peer zaman aşımı (30 sn) kadar tutar. Sticky kuyruğun sahibine ulaşılamazsa turn normal kuyruğa düşer ve sticky kuyruk
  da aynı biçimde bekleme süresine alınır. Turn ya da step bu arada başladıysa (ya da step duraklatıldıysa) ertelenen iş
  düşer.
- **Cell sayısı:** küme kurulurken sabitlenir.
- **Retry politikası:** activity retry politikası ve dört zaman aşımı (ScheduleToStart, StartToClose, ScheduleToClose,
  Heartbeat) Temporal gibi uygulanır. Workflow retry politikası: başarısız ya da run süresi dolmuş run, politika
  izin veriyorsa aynı zincirde yeni denemeyle sürer (kapanış olayı `RetryState=InProgress` ve yeni run ID'si taşır);
  zincirin süresi (execution timeout) dolduysa yeniden denenmez.
- **Cron:** `CronSchedule` robfig/cron kurallarıyla ([Cronos](https://github.com/HangfireIO/Cronos) üzerinde): beş alan,
  `@hourly` gibi kısaltmalar, `@every 1h30m` ve `CRON_TZ=` öneki; saat dilimi yoksa UTC. İlk run sonraki zamanlamada
  başlar; tamamlanan, başarısız (retry'lar bittikten sonra) ya da süresi dolan run'dan sonra sıradaki zamanlamada yenisi
  doğar. İptal ve sonlandırma cron'u durdurur. `WorkflowStartDelay` ile birlikte kullanılamaz.
  Hiç tetiklenmeyen ifade reddedilir. Farklar: Cronos'un robfig'de olmayan sözdizimi (`L`, `W`, `#`, gün-hafta `7`)
  kabul edilir; `CRON_TZ` ile yaz saati geçişinde atlanan an robfig gibi atlanmaz, sonraki geçerli ana kayar. Sıradaki
  zamanlama zincirin bitişini (execution timeout) aşıyorsa yeni run doğmaz. Continue-as-new komutunda retry politikası
  ya da cron boşsa zincirinkiler sürer. Retry/cron ardılının başlangıç olayı tek journal düğümüne sığmazsa önceki hatanın
  ayrıntısı, gerekirse son tamamlanma sonucu kırpılır.
- **Schedule'lar:** Create, Describe, Update (conflict token), Patch (hemen tetikle, backfill, duraklat/devam), Delete,
  List, Count ve ListScheduleMatchingTimes. Takvim Temporal'ın kodundan taşındı (`Seyir.Core/Schedules`): yapılandırılmış
  takvim, aralık (faz kaydırmalı), cron dizesi (Temporal'ın ayrıştırıcısıyla; Describe yapılandırılmış takvim döner),
  hariç tutulan takvimler, başlangıç/bitiş, jitter (Temporal'ınkiyle aynı değer: FarmHash, tohum
  `<namespace id>-<schedule id>`) ve IANA saat dilimleri (Go'nun yaz saati davranışıyla). Workflow cron'u Cronos'ta kalır.
  Schedule turn'süz özel bir flow'dur ve geçmişine olay yazmaz (Temporal V2 / CHASM gibi): başlatmalar ve
  CancelOther/TerminateOther olaysız relay bağlantılarıyla teslim edilir, başlattığı zincirin kapanışı (continue-as-new
  boyunca) kapanış izleme ile schedule'a bildirilir. Başlatılan workflow `<id>-<RFC3339 an>` kimliğini,
  `TemporalScheduledStartTime` ve `TemporalScheduledById` attribute'larını, son tamamlanma sonucunu ve devreden hatayı
  alır. Örtüşme politikalarının hepsi (AllowAll izlenmez), telafi süresi (varsayılan 1 yıl, en az 10 sn),
  pause_on_failure, kalan çalışma sayısı, son 10 çalışma ve gelecek 10 zaman (listede 5). Görünürlükte
  `TemporalScheduler` bölümündedir; listede yalnızca çalışan schedule'lar, `TemporalSchedulePaused` ile süzülebilir.
  Kümede schedule oluşturmadan önce bütün düğümler bu sürüme yükseltilmiş olmalı (eski düğüm schedule alarmlarını ve
  teslimlerini tanımaz). Eksikler: çalışma hakkı bitmiş ya da gelecek zamanı kalmamış schedule Temporal gibi 7 gün sonra
  kapanmaz; `invalid_schedule_error` yazılmaz; saat dilimleri düğümün tz veritabanından çözülür.
- **Heartbeat yazımı:** step'in zamanlama öznitelikleri (input, header) step kaydından ayrı bir parçada tutulur ve
  yalnızca zamanlamada ya da seçenek güncellemesinde yazılır; heartbeat, başlama ve deneme değişiklikleri input'u
  yeniden yazmaz (Temporal: ActivityInfo input taşımaz). Heartbeat ayrıntısı yine her heartbeat'te yazılır.
- **Başlatma seçenekleri:** `WorkflowStartDelay`, `Memo`, `RetryPolicy`, `CronSchedule`, ayrı
  `WorkflowExecutionTimeout` (zincir boyu), `WorkflowIdReusePolicy` (AllowDuplicate, AllowDuplicateFailedOnly,
  RejectDuplicate, eski TerminateIfRunning) ve `WorkflowIdConflictPolicy` (Fail, UseExisting, TerminateExisting;
  sonlandırma ve yeni run tek transaction'da) ve kayıtlı `SearchAttributes` desteklenir. `OnConflictOptions` ile istek
  kimliği ve linkler UseExisting'in bulduğu çalışan run'a eklenir (`WorkflowExecutionOptionsUpdated`); aynı isteğin tekrarı
  run kapanmış olsa da onu döner. `CompletionCallbacks` (workflow bitince sonucun bildirileceği yerler; run başına en çok 32)
  yalnızca küme içi `temporal://system` adresiyle kabul edilir: eşzamansız Nexus işlemleri bunu kullanır. Geri çağrılar ardıl
  run'lara ve reset'e taşınır; bekleyen geri çağrısı olan run silinmez. Update'in `CompletionCallbacks`'i `Unimplemented` alır.
- **Signal-with-start:** run çalışıyorsa signal ona verilir (varsayılan UseExisting; başlatma gecikmesindeyse ilk turn
  hemen açılır), yoksa yeni run `Started, Signaled, WorkflowTaskScheduled` sırasıyla doğar. Signal'ın istek kimliği
  başlatmanınkidir: yeniden deneme signal'ı ikinci kez yazmaz. Yeni run doğarsa `UserMetadata` ve `Priority` başlangıç
  olayına yazılır (çalışan run'a signal verilince Temporal gibi yok sayılır); `VersioningOverride` yok sayılır.
- **Update-with-start (`ExecuteMultiOperation`):** yalnızca [StartWorkflow, UpdateWorkflow] (Temporal gibi). Run yoksa ya da
  kapanmışsa (ID yeniden kullanım politikası izin veriyorsa) yeni run doğar; update run yazılmadan önce ona kaydedilir ve
  ilk turn'le runner'a gider. Run çalışıyorsa update ona verilir: aynı başlatma isteği, aynı update kimliği ya da çakışma
  politikası `UseExisting` (varsayılan `Fail`: `WorkflowExecutionAlreadyStarted`). Update kayıtlı ve tamamlanmışsa başlatma
  denenmeden sonucu döner. Cron, başlatma gecikmesi, eager başlatma, update'te run ID ya da first execution run ID
  reddedilir. Hatalar `MultiOperationExecutionFailure` ile işlem başına durum taşır (diğer işlem `Aborted`). Update
  bellekte kabul edilir (Temporal gibi): run yazıldıktan sonra ilk turn'den önce cell kaybedilirse update kaybolur,
  istemcinin yeniden denemesi aynı istek kimliğiyle run'ı ikinci kez başlatmaz ve update'i yeniden verir.
  Var olan run update'i görmeden kapanırsa istek bir kez yeniden denenir (yeni run doğabilir); ikincisinde update
  `Aborted` döner. Temporal'dan bilinçli fark: aynı istek kimliğinin tekrarı kapanmış run'a denk gelirse Seyir update'i
  o run'a verir ("workflow execution already completed"), Temporal ise yeniden denenebilir `Unavailable` döner.
- **İptal, sonlandırma, Describe:** `RequestCancelWorkflowExecution` (idempotent), `TerminateWorkflowExecution` ve
  `DescribeWorkflowExecution` (bekleyen activity'ler, Nexus işlemleri, tamamlanma geri çağrıları ve workflow task dahil) Temporal gibi çalışır. İsteklerdeki `links` yok
  sayılır; `reason` 32 KB, `identity` 1000 baytla sınırlıdır (`InvalidArgument`).
- **Continue-as-new:** kapanan run ile ardılı aynı transaction'da yazılır; zincirin ilk run'ı ve bitiş anı korunur.
  İlk turn gecikmesi (başlatma gecikmesi, `BackoffStartInterval`) sırasında gelen signal ve iptal isteği journal'a
  yazılır ama turn'ü erkene almaz (Temporal ile aynı).
  Journal düğümleri (ardılınkiler dahil) flow yazısıyla aynı transaction'da yazılır; yazı düşerse düğüm de kalmaz.
  Eski sürümlerden ya da tek başına journal yazısından kalmış sahipsiz ağaçları düzenli bir temizleyici
  (Temporal: history scavenger; `JournalScavengeInterval`, varsayılan 6 saat) siler: yalnızca hiçbir run'ın
  kullanmadığı ve önceki bir kira döneminde (epoch) yazılmış, yani yazısı artık commit edilemeyecek ağaçlar.
  Sıkı döngüye karşı (Temporal: `ContinueAsNewMinBackoff`, `history.workflowIdReuseMinimalInterval`): run'ın ömrü
  (yürütme zamanından) ile istenen gecikmenin toplamı 1 sn'den kısaysa ardılın (continue-as-new, retry ya da cron) ilk
  turn'ü, ömürden 1 sn'ye kalan süre kadar bekletilir (olaydaki `BackoffStartInterval` komuttaki gibi kalır).
- **Dış signal ve dış iptal:** `SignalExternalWorkflowExecution` ve `RequestCancelExternalWorkflowExecution` komutları
  ayrı bir relay kuyruğuyla hedefe teslim edilir (hedef başka düğümdeyse iç `Deliver` çağrısıyla). Sonuç olayları
  (`ExternalWorkflowExecutionSignaled`, `...CancelRequested`, `...Failed`) Temporal ile aynıdır: kendine gönderilen,
  kapanmış ya da olmayan workflow'a signal "bulunamadı", kapanmış workflow'a iptal isteği başarılıdır; gönderen
  kapandıysa iş atılır. Teslim istek kimliğiyle tekilleştirilir; kimlik hedef run boyunca kalır (Temporal teslimden sonra siler,
  `RemoveSignalMutableState`; Seyir silmez, kira kaybını geç fark eden eski sahibin geç teslimi de tekilleşir). Yeni kuyruk türü (`Relay`) eski
  sürüm düğümlerce işlenmez: karışık sürümlü kümede kullanılmamalı. Hedefe ulaşılamazsa iş geri çekilmeyle (1 sn'den
  1 dk'ya) yeniden kuyruğa alınır; cell'in öbür teslimleri beklemez. Başka realm'i hedefleyen komutlar Temporal'daki gibi
  varsayılan olarak reddedilir (`AllowCrossRealmCommands`). Aynı turn'de signal gönderip kapanan workflow'un signal'ı
  teslim edilmez (Temporal ile aynı; SDK'da signal'ın sonucunu bekleyin). Bu sürümden önce başlamış run'ların olaylarında
  namespace adı boş yazılır.
- **Child workflow:** `StartChildWorkflowExecution` relay kuyruğuyla hedefin cell'inde başlatılır (çakışma politikası
  Fail; aynı ID'yle çalışan workflow varsa `StartChildWorkflowExecutionFailed`). Child zinciri (continue-as-new, retry,
  cron dahil) bitince sonuç ebeveyne bildirilir (`ChildWorkflowExecution{Completed,Failed,Canceled,TimedOut,Terminated}`);
  ebeveyn kapanınca başlamış child'lara `ParentClosePolicy` uygulanır (varsayılan Terminate). Temporal'dan farkı: child'ın
  ilk turn'ü başlatmayla aynı yazıda açılır (Temporal bunu ebeveyn Started'ı yazdıktan sonra ayrı bir çağrıyla yapar).
  Kapanış işleri kapanmış run'da da ertelenip yeniden denenir. Ebeveyn, başlatma sonucu yazılmadan kapanırsa kapanış
  politikası o child'a da uygulanır (child'ın ilk turn'ü başlatmayla açıldığı için).
- **Query:** `QueryWorkflow` Temporal gibi çalışır. Bekleyen ya da çalışan workflow task yoksa query, workflow'un task
  queue'sunda bekleyen bir worker'a kalıcı olmadan verilir (worker bütün geçmişi replay edip cevaplar; cevap
  `RespondQueryTaskCompleted` ile görevi veren düğüme yönlendirilir). Workflow task bekliyor ya da çalışıyorsa query o
  task'la cevaplanır (tutarlı query; run başına en fazla bir bekleyen query, fazlası `ResourceExhausted`).
  `QueryRejectCondition` desteklenir. Bekleyen query'ler bellektedir: cell başka düğüme geçerse istemci `Unavailable`
  alır ve yeniden dener. Geçmiş, görev bir worker'a verilirken okunur. Süresinin bitmesine bir saniye kala hâlâ bir
  worker'a verilmemiş query, task queue'da 20 saniyedir poll görülmediyse Temporal gibi `FailedPrecondition` ("no poller
  seen for task queue recently") ile biter; task queue başına en fazla 1000 query bekler. İstemci süre vermediyse query
  en fazla bir dakika bekler (başka düğüme iletilen istekte iletimin iki dakikalık süresi geçerlidir). Run sticky ise
  query önce worker'ın sticky kuyruğuna geçmişsiz gider; sticky worker süresinde cevaplamazsa sticky kapanır ve query
  normal kuyruğa bütün geçmişle gider.
- **Update:** `UpdateWorkflowExecution` ve `PollWorkflowExecutionUpdate` Temporal gibi çalışır: istek bellekte
  kabul edilir, bir workflow task'la worker'a mesaj olarak gider; kabul (`WorkflowExecutionUpdateAccepted`, istekle
  birlikte) ve sonuç (`WorkflowExecutionUpdateCompleted`) geçmişe yazılır, ret hiçbir olay yazmaz. Aynı update kimliği
  tekilleştirilir; kabul edilmiş update'in sonucu run kapandıktan sonra da sorulabilir. Çağıran istediği aşamayı en fazla
  20 saniye bekler, sonra ulaşılan aşamayla boş yanıt alır (SDK yeniden sorar). Run başına aynı anda en fazla 10, toplamda
  2000 update. Bekleyen workflow task yoksa update Temporal gibi spekülatif bir workflow task'la gider: task yalnızca
  bellektedir, olayları yazılmaz (worker'a sentezlenir), worker yalnızca reddederse geçmişte hiç iz kalmaz. Kabul, komut,
  araya giren signal ya da zaman aşımı olursa task olaylarıyla birlikte normal task'a çevrilir. Spekülatif task'ın zaman
  aşımları (başlama için 5 sn, sticky'de sticky süresi; tamamlama için workflow task süresi) bellektedir; düğüm çökerse
  ya da makine önbellekten düşerse bekleyen update'ler `Unavailable` ile biter ve istemci yeniden dener. İlk workflow task gecikmesindeki
  (başlatma gecikmesi) run'a gelen update o task'la gider. Kabul edilmemiş update'ler bellektedir: cell başka düğüme geçerse istemci `Unavailable` alır ve yeniden dener.
- **History sayfaları:** sayfalar bütün journal düğümlerinden oluşur: en çok `MaximumPageSize` (verilmezse ya da büyükse
  1000) olay; tek bir düğüm daha büyükse o düğüm bütün döner. Workflow task da Temporal gibi en çok 1000 olaylık ilk
  sayfayı ve devam jetonunu taşır (baştan replay'de); SDK gerisini `GetWorkflowExecutionHistory` ile çeker, devam
  sayfaları turn'ün başlatma olayında biter. Sticky kuyruktan gelen kısmi geçmiş sayfalanmaz. Jeton run'a ve journal zincirine bağlıdır: başarısız
  yazıların sahipsiz düğümleri sayfalara karışmaz. `GetWorkflowExecutionHistoryReverse`
  aynı kuralla en yeni olaydan geriye okur.
- **Başlatma ayrıntıları:** run kimlikleri Temporal gibi UUIDv7. Başlatma yanıtları ve "zaten başlamış" hatası zincirin
  ilk run'ını (`first_execution_run_id`) taşır. Başlatmadaki özet/ayrıntı (`user_metadata`) ve öncelik başlangıç olayına
  ve Describe'a yazılır, öncelik zincir boyunca devralınır (child ebeveyninkiyle, activity workflow'unkiyle Temporal'daki
  gibi alan alan birleştirilir; geçersiz öncelik Temporal'ın mesajıyla reddedilir); komutların özeti ve olay grupları (`event_group_markers`)
  yazdıkları olaya geçer; child'ın başlangıç olayı kök çalıştırmayı taşır. Eager başlatmada (`request_eager_execution`)
  ilk workflow task başlatma yazısında başlatılır ve yanıtta döner. `WaitNewEvent` ile tam history okuması sonda yeni
  olayı bekler.
- **Task queue gözlemi:** `DescribeTaskQueue` istenen türün (workflow, activity ya da bir worker'ın sticky kuyruğu) son
  5 dakikada poll eden worker'larını verir. `ReportStats` ile backlog (en çok 100.000'e kadar sayılır; teslim edilip arka
  planda henüz silinmemiş işler düşülür, sayı yaklaşıktır) ve son 30 saniyenin
  eklenen ve verilen iş hızları da gelir. Her bölüm sahibine iletilip sonuçlar birleştirilir. Eski "enhanced" kip
  (Temporal CLI'ın varsayılanı) sürümsüz worker'lar için desteklenir; backlog yaşı ve öncelik dökümü verilmez. `ListTaskQueuePartitions` bölümleri ve sahiplerinin adresini,
  `GetClusterInfo` küme adını (`Seyir:ClusterName`, varsayılan `active`), kalıcı küme kimliğini ve history shard sayısı
  olarak cell sayısını verir.
- **Activity operatör komutları:** `PauseActivity`, `UnpauseActivity`, `ResetActivity` ve `UpdateActivityOptions`
  (activity id, tür ya da hepsi). Olay yazmazlar. Duraklatılmış activity'nin bekleyen denemesi dağıtılmaz; çalışan deneme
  sürer, heartbeat yanıtında `activity_paused` döner, başarısız olursa sonraki deneme duraklatma kalkana kadar bekler
  (ScheduleToClose işlemeye devam eder). Sıfırlama deneme sayısını 1'e döndürür ve bekleyen denemeyi hemen dağıtır;
  çalışan denemeye heartbeat'te `activity_reset` bildirilir, sayaç o deneme başarısız bitince sıfırlanır (görev jetonu
  geçerli kalır). Seçenek değişikliği (zaman aşımları, retry politikası, task queue, öncelik ya da alanları
  `priority.priority_key`, `priority.fairness_key`, `priority.fairness_weight`) süren zaman aşımlarına ve
  sonraki dağıtımlara uygulanır; `restore_original` zamanlamadaki hâle döndürür. Describe `paused`, `pause_info`,
  `PAUSED`/`PAUSE_REQUESTED` durumlarını ve güncel `activity_options`'ı verir.
- **Workflow duraklatma:** `PauseWorkflowExecution`, `UnpauseWorkflowExecution` (Temporal CLI: `temporal workflow
  pause`/`unpause`). Geçmişe `WorkflowExecutionPaused`/`Unpaused` yazılır; durum describe'da, listede ve görünürlükte
  `PAUSED`'dır (`ExecutionStatus = 'Paused'`), `pause_info` kim, ne zaman, neden bilgisini verir. Duraklatılmışken workflow
  task açılmaz, bekleyen activity'ler dağıtılmaz; sürmekte olan workflow task ve activity denemeleri biter. Timer'lar
  ateşlenir, signal ve iptal istekleri geçmişe yazılır ve devam ettirilince işlenir; activity zaman aşımları işlemeye
  devam eder. Turn heartbeat'i (`ForceCreateNewWorkflowTask`) `FailedPrecondition` alır. Update `FailedPrecondition`, query
  `QueryRejected` (`PAUSED`) alır; sonlandırma ve run zaman aşımı çalışır. Aynı `request_id` ile yinelenen duraklatma
  işlemsizdir, başka bir duraklatma ve duraklatılmamış workflow'a devam `FailedPrecondition` döner. Zamanlanmış ama
  başlamamış workflow task Temporal'daki gibi `WorkflowTaskFailed` (neden `WORKFLOW_PAUSE_REQUESTED_BEFORE_TASK_STARTED`)
  ile kapanır; devam ettirilince yeni bir workflow task açılır. `TemporalPauseInfo` arama özniteliği Temporal'daki gibi
  doldurulur (`Workflow:<id>`, `Reason:<gerekçe>`, duraklatılmış her activity türü için `property:activityType=<tür>`) ve
  sorgulanabilir: `temporal workflow list --query "TemporalPauseInfo='Workflow:siparis-1'"`. Temporal'dan farklar:
  duraklatılmışken başarısız olan activity'nin yeniden denemesi devam edince dağıtılır; duraklatılmış activity
  bekleyenlerden çıkınca türü `TemporalPauseInfo`'dan düşer (Temporal'da bayat kalır). Temporal'da toplu duraklatma
  yoktur, Seyir'de de yoktur.
- **Temporal workflow rule'ları:** `CreateWorkflowRule`, `DescribeWorkflowRule`, `DeleteWorkflowRule`, `ListWorkflowRules`,
  `TriggerWorkflowRule` (`WorkflowService`). Kural, görünürlük sorgusuna uyan workflow'larda koşula uyan activity'yi
  başlarken (ilk deneme ya da yeniden deneme) duraklatır; deneme hakkı bitmiş activity'yi de başarısız etmek yerine
  duraklatır; olay yazılmaz, activity `UnpauseActivity` ile sürer (kural durdukça ilk deneme yeniden duraklatılır). Koşul
  alanları `ActivityId`, `ActivityType`, `TaskQueue`, `ActivityState`, `Attempts`, `BackoffInterval`; boş koşul hiçbir
  activity'ye uymaz. Kurallar aşağıdaki Seyir kurallarıyla aynı yerde saklanır; Seyir'in `HOLD`/`BLOCK_START` kuralları
  Temporal listesinde eylemsiz ve `[Seyir workflow rule: …]` açıklamasıyla görünür. Temporal'dan farklar:
  `TriggerWorkflowRule` çalışır (Temporal'da `Unimplemented`); koşul ve sorgu oluştururken denetlenir; `LastFailure` ve
  `StartedTime` alanları yok; `request_id` yinelenen isteği aynı kurala çevirir; eager activity'lerde de değerlendirilir;
  kural sayısı sınırı (100) kümenin bütün kurallarına ortaktır.
- **Worker heartbeat:** `RecordWorkerHeartbeat`, `ListWorkers`, `DescribeWorker`, `CountWorkers` (namespace yeteneği
  `worker_heartbeats` açık; SDK'lar buna bakıp heartbeat gönderir). Kayıt Temporal gibi bellekte ve namespace başına tek
  düğümde (namespace'in ayrılmış worker anahtarının sahibi); diğer düğümler oraya iletir. 5 dakika heartbeat
  göndermeyen worker düşer; sahiplik değişirse kayıt sonraki heartbeat'lerle dolar. `ShutdownWorker`'daki son heartbeat
  de kaydedilir. Sorgu görünürlük dilinin WHERE ifadesi: `WorkerInstanceKey`, `WorkerIdentity`, `HostName`,
  `TaskQueue`, `DeploymentName`, `BuildId`, `SdkName`, `SdkVersion`, `Status`, `StartTime`, `HeartbeatTime`.
- **Standalone activity:** `StartActivityExecution`, `Describe/Poll/List/Count/RequestCancel/Terminate/Delete
  ActivityExecution` ve operatör komutları (`Pause/Unpause/Reset/UpdateActivityExecutionOptions`, `start_delay` dahil).
  Yürütme turn'süz, tek step'li bir flow'dur: dağıtım, denemeler, zaman aşımları, heartbeat ve pause/reset workflow
  activity'siyle aynı kod. Step bitince yürütme o sonuçla kapanır; sonuç ve son step kaydı Describe ve Poll için saklanır.
  Kimlik alanı workflow'lardan ayrı (aynı kimlik ikisinde de kullanılabilir); ID reuse/conflict politikaları Temporal'ınki.
  Görünürlükte ayrı bölümdedir (`TemporalNamespaceDivision`): workflow listesinde çıkmaz; activity sorgusu workflow
  sorgu dilinde, ek olarak `ActivityId` ve `ActivityType`. Workflow RPC'leri ve komutları activity alanına erişemez.
  Eksikler: tamamlanma callback'leri (`completion_callbacks`); listede ve sayımda `PAUSED` durumu (Describe verir,
  liste `RUNNING` gösterir); Describe uzun beklemesi yalnızca seçenek değişikliğinde uyanmaz.
- **Batch işleri (geliştiriliyor):** `StartBatchOperation`, `DescribeBatchOperation`, `StopBatchOperation` ve
  `ListBatchOperations` var; iş turn'süz özel bir flow'dur ve görünürlükte `TemporalBatcher` bölümündedir. Namespace başına
  bir iş (`Seyir:Batch:MaxConcurrentPerNamespace`). İşi, cell'ini taşıyan düğümdeki yürütücü uygular: hedefleri sayfa
  sayfa okur, düğümün kendi SDK portundaki API'yi (istekte ya da `Seyir:Batch:MaxOperationsPerSecond`'ta tavan varsa
  saniyede en çok o kadar; varsayılan tavansız)
  gecikmeye göre uyarlanan eşzamanlılıkla (en çok `Seyir:Batch:MaxConcurrentOperations`) çağırır, geçici hatayı (en çok 50
  deneme) yeniden dener, her sayfadan sonra ilerlemeyi yazar. Sorgulu sonlandırma işi bitmeden sorguyu çalışanlara daraltıp
  yeniden tarar (en çok 3 kez): ilk geçişte kaçanlar (ör. continue-as-new ile yeni run'a geçenler) da sonlanır. Düğüm çökerse ya da cell
  taşınırsa iş en geç 30 sn içinde kaldığı sayfadan sürer (yarım sayfa yeniden işlenir; iptal istekleri tekilleşir,
  zaten kapanmış hedefe sonlandırma hatalı sayılır). İşlemler: workflow sonlandırma, iptal, signal, silme, reset (ilk/son
  workflow task ya da olay kimliği; `build_id` ve `post_reset_operations` yok), workflow activity'lerinde unpause, sıfırlama ve
  seçenek güncelleme, standalone activity iptali, sonlandırması ve silmesi.
  Kümede batch'i tanımayan eski sürüm düğüm varken başlatma `FailedPrecondition` döner (küme biçim düzeyi 2).
- **Workflow kuralları (durdurma):** Seyir'e özgü `seyir.admin.v1.AdminService` RPC'leri (`CreateWorkflowRule`,
  `ListWorkflowRules`, `DescribeWorkflowRule`, `DeleteWorkflowRule`, `ExtendWorkflowRule`; SDK portunda). Bir kural, kısıtlı
  bir görünürlük sorgusuna (`WorkflowType`, `WorkflowId`, `StartTime`, `TaskQueue`, `ExecutionStatus`) uyan çalışan
  workflow'ları **durdurur** (`HOLD`): workflow ve activity task'ları worker'lara verilmez, timer'lar, yeniden denemeler ve
  kuyrukta bekleme süreleri bekler; signal'lar geçmişe yazılır ama işlenmez; update ve query `FailedPrecondition` alır;
  çalışan activity'nin heartbeat'i `activity_paused` döner; durdurulmuşken biten activity denemesi (hata ya da
  `StartToClose`/heartbeat zaman aşımı) deneme hakkı tüketmez, yeniden denemesi kural kalkınca başlar. Terminate, cancel ve delete kuralı deler; run süresi
  (`WorkflowRunTimeout`) işlemeye devam eder. Continue-as-new, retry ve cron ardılları da durur (`StartTime` zincirin ilk
  run'ınınki). Kural workflow'lara hiçbir şey yazmaz (tek bir küme ayarı yazısı), süresi zorunludur (1 sn–30 gün) ve kalkınca
  workflow'lar kaldıkları yerden sürer. Toplu sonlandırmadan önce kümeyi rahatlatmak içindir: önce durdur, sonra batch ile
  sonlandır. `DescribeWorkflowRule` kurala uyan açık (çalışan ya da duraklatılmış) workflow sayısını verir; metrikler `seyir_held_workflows` ve
  `seyir_held_tasks`. İkinci eylem `BLOCK_START`: uyan yeni başlatmalar (`StartWorkflowExecution`, workflow yoksa
  signal-with-start, update-with-start, `TerminateExisting` ile yerine başlatma) `FailedPrecondition` alır, mesajda kural
  kimliği yazar; çalışan workflow'a signal-with-start geçer. Schedule o çalışmayı atlar (kural kalkınca telafi etmez).
  Child, continue-as-new, cron ve retry run'ları reddedilmez, durdurulmuş doğar. Arayüzde workflow listesinin "Askıya al"
  düğmesi ve "Workflow kuralları" sayfası aynı işi yapar (aşağıda). `Describe`/`Delete`/`Extend` isteğin namespace'indeki
  (boşsa `default`) kurala bakar. `CreateWorkflowRule`'a `request_id` verilirse yinelenen istek ikinci kural yaratmaz.
  Okunamayan bir kural kaydı (bozulma ya da daha yeni sürümün kuralı) kümeyi durdurmaz: atlanır, `Error` log ve metrikle
  bildirilir, listede `broken` olarak görünür ve yalnızca silinebilir; arayüz her sayfada uyarı gösterir.
- **Eksik özellikler:** Nexus'ta dış HTTP adresleri ve standalone işlemler; worker deployment ve versioning; batch'te `update_workflow_options`; `UpdateWorkflowExecutionOptions`. Turn tamamlamadaki `BinaryChecksum`, `WorkerVersionStamp`, `DeploymentOptions` ve `VersioningBehavior` yok
  sayılır.
- **Sticky yürütme:** Temporal gibi. Turn'ü tamamlayan worker kendi sticky kuyruğunu bildirirse sonraki turn önce oraya
  gider ve yalnızca son tamamlanan turn'den sonraki olayları taşır. Worker sticky süresinde (SDK'nın bildirdiği
  schedule-to-start, verilmezse 10 sn, en fazla 30 sn) başlatmazsa `WorkflowTaskTimedOut` (ScheduleToStart) yazılır ve turn normal
  kuyruğa deneme sayılmadan geçer. Sticky kuyrukta son 10 saniyede poll görülmediyse turn beklemeden normal kuyruğa
  gider. Turn başarısız olursa, başka worker alırsa ya da `ResetStickyTaskQueue` gelirse sticky kapanır;
  `ShutdownWorker` sticky kuyruğu kapatır. Sticky kuyruklar kalıcı değildir, bellekte tutulur (her worker sürecinin
  kuyruğu veritabanında satır bırakmaz). Kuyruk başka düğüme geçerken ya da düğüm düzgün kapanırken içindeki işler normal
  kuyruğa aktarılır. Düğüm çökerse işler sticky süresi dolunca normal kuyruğa geçer; iş kaybolmaz, yalnızca bir kez tam
  replay olur. `Seyir:StickyExecution=false` ile kapatılabilir.
- **Eager activity:** worker `ScheduleActivityTask`'ta eager yürütme isterse (.NET SDK varsayılan olarak ister) ve
  activity workflow'un kendi task queue'suna gidiyorsa, sunucu activity'yi workflow task'ını tamamlayan yazıda başlatır
  ve `RespondWorkflowTaskCompleted` cevabında worker'a döner. Activity task queue'ya hiç girmez, ayrı bir poll eşleşmesi
  yazısı da olmaz. Workflow aynı task'ta kapanıyorsa uygulanmaz. `Seyir:EagerActivityExecution=false` ile kapatılabilir.
- **Reset:** Temporal gibi `ResetWorkflowExecution`. Yeni run, base run'ın geçmişini bir turn sonu olayında
  (`WorkflowTaskCompleted`, `Failed`, `TimedOut`; ya da hiç tamamlanmamış turn için `WorkflowTaskStarted`) paylaşır: journal dalı o noktada çatallanır, olaylar kopyalanmaz. Durum
  bu geçmişten yeniden kurulur; bekleyen activity'ler ilk denemeden, timer'lar kendi zamanlarıyla yeniden kurulur. O noktadaki
  turn `ResetWorkflow` nedeniyle başarısız yazılır, base'in sonraki signal'ları yeniden uygulanır (`ResetReapplyType`
  `None` ya da `Signal` hariç tutulmadıkça; signal ya da geçmiş sınırını aşacak reset reddedilir) ve yeni turn
  zamanlanır. Güncel run çalışıyorsa sonlandırılır; ebeveyne
  bildirilmez (yeni run aynı child olarak sürer). İkisi tek yazıda olur. Aynı request ID'nin tekrarı aynı run'ı döner.
  Base'den sonraki continue-as-new run'larının signal'ları da (güncel run'a kadar, en çok 100 run) yeniden uygulanır.
  Bekleyen child'lar Temporal'ın varsayılanı gibi (`allowResetWithPendingChildren`) yeni run'a geçer: base'in R'den sonra
  yazdığı child olayları (başlama, başlatılamama, kapanış) yeni run'a da yazılır (signal'lar hariç tutulsa da; Temporal
  bütün türler hariçse bunları da atlar), reset'in tabanı olarak sonlanan run devredilen child'lara kapanış politikası
  uygulamaz, başlamamış child yeniden başlatılırken base'in aynı olayla başlattığı child'a (kapanmış olsa da) bağlanılır,
  başlamış child'ın zinciri bir kez doğrulanır (base kapalıyken kapanış bildirimi düşmüşse kapanışı yeni run'a yazılır).
  Run'lar soylarını (`original_run_id`; reset run'ı base'inkini devralır) taşır; child kapanışı kayıtlı ebeveyn run'ı
  kapanmış ya da yoksa, child reset noktasından önce başlatılmışsa aynı soydan güncel run'a gider (Temporal
  `reset_run_id` zincirini izler, soy karşılaştırmasını kod yorumunda önerir); `reset_run_id` Describe için base güncel
  run'sa yazılır. R'den sonra başlatılmış child'lar (ve güncel run base değilse onun child'ları) Temporal'dan farklı olarak
  yetim kalmaz, sonlanan run'ın kapanış politikasını alır (Temporal bunları sonlandırıp yeniden başlatmayı amaçlar, o
  kayıt doldurulmuyor).
  Reset noktasından sonra gelen Nexus sonuçları yeni run'a taşınır; `ResetReapplyExcludeTypes` `Nexus` ise işlem yeniden çağrılır.
  Update'ler de yeniden uygulanır (`ResetReapplyType` `Signal`/`None` ya da `ResetReapplyExcludeTypes` `Update`
  hariç tutmadıkça): base'in (ve continue-as-new zincirinin) R'den sonra kabul ettiği ya da geçmişe yazdığı istekler
  yeni run'a `WorkflowExecutionUpdateAdmitted` (origin `REAPPLY`) olarak yazılır; runner isteği olaydan okur (mesaj
  gönderilmez), kabul olayı isteği yeniden taşımaz, reddedilirse kaydı kalmaz; istemci aynı kimlikle sonucu bekleyebilir.
  Güncel run'ın kabul edilmemiş (bellekteki) update'leri yeniden uygulanmaz, kapanışla iptal edilir (Temporal ile aynı).
  Yeni run'ın durumu flow'un kilidi dışında kurulur (büyük geçmişte flow'un diğer işlemleri beklemez); kilit altında
  yalnızca reset'in kendi olayları yazılır. Henüz yok: reset sonrası işlemler (`PostResetOperations`; Temporal'ın
  desteklediği tek işlem `UpdateWorkflowOptions`, o da Seyir'de olmayan `UpdateWorkflowExecutionOptions`'a dayanır).
- **Kademeli yükseltme:** şema değişiklikleri expand/contract adımlarıyla gelir. Expand adımları eski düğümler canlıyken
  de uygulanır; contract adımı kümedeki bütün canlı düğümler yeni sürümü bildiğinde uygulanır: eski düğümler ayrılınca
  (düğümler bunu 30 sn'de bir denetler, `Seyir:Migration:WatchInterval`, `hh:mm:ss`; eski üye üst üste üç denetimde
  görülmezse), sonra eski sürüm düğümler açılmayı reddeder; daha yeni bir biçim gören düğüm kendini kapatır (çıkış kodu
  1). Biçimden eski bir canlı üye görülürse kritik kayıt düşülür. Yeni sürüm çalışmaya başladıktan sonra eski sürüm düğüm
  başlatılmamalı (geri dönüş, eski imajla ölçekleme). Kalıcı verisini eski düğümlerin yanlış okuyacağı yeni özellikler
  contract adımı uygulanana kadar `FailedPrecondition` ile reddedilir. Alpha sürümler arasında yükseltme desteklenmez:
  sürüm değiştirirken veritabanı sıfırdan kurulmalı.
- **Signal tekilleştirme:** aynı request ID ile yinelenen signal bir kez kaydedilir (çalıştırma başına kimlik kümesi).
- **Saklama süresi ve silme (Temporal gibi):** run kapanırken aynı yazıda `kapanış + namespace'in o anki saklama süresi`
  zamanlı bir silme alarmı kurulur (sonradan değişen süre kapanmış run'ları etkilemez; düğümün namespace listesi henüz
  yüklenmemişse süre alarm ateşlenince yeniden sorulur, run erken silinmez). `DeleteWorkflowExecution`
  (run ID yoksa güncel run) çalışan run'ı önce sonlandırır (`Delete workflow execution`, `history-service`), sonra
  hemen silme alarmı kurar; RPC beklemeden döner. Silme kapanış işleri (ebeveyne bildirim, child'lara kapanış
  politikası) bitene kadar bekler; sonra durum, current işaretçisi ve görünürlük kaydı silinir. Journal
  ağacı ayrıca, işi sınırlı transaction'larla silinir (alarm başına en çok 5 transaction; büyük ağacın kalanı yeni bir
  alarmla sürer, alarm kuyruğu beklemez); reset run'ları tabanın ağacını paylaştığından ağaç onu kullanan son
  run silinince gider; reset'in yazısı tabanın hâlâ var olmasını koşul koyar (silinmekte olan tabandan reset
  NotFound alır); silme isteği reset'le yeni run'a geçmez. Saklama süresinin kısaltılması kapanmış run'ları etkilemez
  (alarm kapanışta kurulmuştur), uzatılması etkiler. Run ID'siz silmede araya continue-as-new girerse önceki run silinir
  (Temporal'da da benzer yarış var). Sınırlar: arşiv yok; silinen run'ın bekleyen alarmları (ör. uzun timer) kuyrukta
  zamanları gelince atılır; saklama ve journal temizliği zamanlayıcılarla aynı cell kuyruğunda işlenir (aynı anda çok
  sayıda run'ın süresi dolarsa o cell'in zamanlayıcıları gecikebilir).

## Testler

- `Seyir.Core.Tests`: durum makinesi, codec, cell context (okuma sınırları, kira), journal zinciri.
- `Seyir.Engine.Tests`: motor ve eşleşme uçtan uca, gerçek SQLite store'larıyla; üyelik, halka, lane yönlendirme ve
  iki düğümlü cell bölüşme/devralma.
- `Seyir.Persistence.Conformance`: her adapter'ın geçmesi gereken sözleşme ve migration korumaları (SQLite her
  zaman; PostgreSQL Testcontainers ile, Docker gerekir).
- `Seyir.Architecture.Tests`: katman kuralları (çekirdek altyapı bilmez, Features adapter bilmez, düğüm taşıma bilmez).
- `Seyir.Sdk.Tests`: resmî Temporal .NET SDK'sı gerçek bir Seyir sunucusunda workflow çalıştırır (tel uyumunun
  kanıtı); görünürlük, namespace, silme, metrik ve trace testleri; arayüzün servis katmanı ve yönetim servisi. İki
  düğümlü testler (SQLite ve PostgreSQL): iletim, task queue ve flow'lar farklı düğümlerdeyken çalışma, düğüm ayrılınca
  devralma, Faz 4 RPC'lerinin (namespace ve search attribute kaydı, sayfalı history, silme) sahibi olmayan düğümden
  çalışması, yönetim servisi.
- `eng/features/`: Temporal'ın `temporalio/features` davranış testleri (Python ve .NET SDK; Go'da yalnızca schedule'lar ve Nexus) çalışan bir Seyir'e karşı,
  Docker'da. Geçmiş karşılaştırması açık: üretilen olay geçmişi Temporal'ın referans geçmişleriyle eşleşmeli.
- Temporal UI (`temporalio/ui` 2.58) Seyir'e bağlanır, ör.
  `docker run -p 8233:8080 -e TEMPORAL_ADDRESS=host.docker.internal:7233 temporalio/ui` (sunucu `--Seyir:Bind=any`
  ile): workflow listesi, sorgu ve ayrıntı (timeline, geçmiş, query, signal, update, iptal, sonlandırma, reset),
  schedule'lar (oluşturma, düzenleme, duraklatma, tetikleme, backfill, silme), worker'lar ve task queue'lar,
  namespace sayfası çalışır. Batch sayfası ve toplu sonlandırma, iptal, signal ve reset çalışır. Temporal CLI'ın
  `workflow terminate|signal|cancel|reset|delete --query` ve `batch list|describe|terminate` komutları da çalışır. Seyir
  arayüzünde "Toplu işlemler" sayfası ve workflow listesinde "Toplu işlem" düğmesi var (işlemler `Seyir:Ui:ReadOnly=false` iken).
- `eng/python-sdk/`: Python SDK'nın kendi test paketi (temporalio 1.37.0; istemci, worker, workflow, activity,
  update-with-start, replayer, sandbox, schedule ...) çalışan bir Seyir'e karşı: 678 test ve Nexus testlerinden 292'si geçiyor. Dışarıda kalanlar
  `eng/python-sdk/deselect.txt`'te nedenleriyle: Seyir'de olmayan özellikler (worker deployment/versioning, standalone Nexus işlemleri, update geri çağrıları, `__temporal_system` endpoint'i), zamanlamaya ya da ortama bağlı birkaç
  test; paralelde birbirini etkileyenler `eng/python-sdk/serial.txt`'te ve paralel geçişten sonra tek işçide koşulur;
  Nexus dışında gömülü dev sunucu isteyen testler (`requires_local_server`) de koşulmaz (bunlardan Seyir'e karşı da çalışabilenler,
  ör. `test_workflow_buffered_metrics_worker_heartbeat`, `-m requires_local_server` ile elle koşulabilir).
- `bench/Seyir.Benchmarks`: BenchmarkDotNet + MemoryDiagnoser, iki kategori. `Core`: saf CPU ve allocation (cell
  yönlendirme ve yazı bileti, journal kodlama/çözme/bölme, tek activity'li workflow'un bütün yazılarının durum makinesi
  ve FlowState kodlaması, flow'un kayıttan kurulması, görünürlük sorgu çevirisi, lane eşleşmesi (bekleyen poll'a ve backlog'dan), dinleyici
  bağlıyken RPC ve persistence metrikleri). `Store`: motor + gerçek veritabanı
  (SQLite geçici dosya ve WAL; PostgreSQL Testcontainers ile, Docker gerekir): başlatma yazısı, tek activity'li
  workflow'un bütün yazıları, geçmiş okuma, dispatch sayfası okuma. Gece CI'ı `eng/allocation-budget.json` bütçelerini
  (Core) zorlar ve sonuçları önceki geceyle karşılaştırır (`eng/compare-benchmarks.sh`): Core'da allocation artışı
  build'i kırar, süre artışı ve Store'daki değişimler uyarıdır.

## Yük testi

`bench/Seyir.LoadGen` resmî Temporal .NET SDK'sıyla açık döngü yük verir: i'inci workflow planlanan anında başlatılır,
öncekilerin bitmesi beklenmez; uçtan uca gecikme planlanan andan ölçülür (sunucu yetişemezse gecikme büyür, gizlenmez).
Uçuştaki iş `MaxInFlight`'a ulaşırsa başlatma atlanır ve sayılır. Isınma süresi rapora girmez.

Senaryolar (`--Scenario`): `activity` (tek activity), `timer` (`--Timer`), `signal` (`--Signals`), `child`
(`--Children` paralel child), `history` (`--Activities` sıralı activity, `--ContinueAsNewEvery`), `heartbeat`
(`--Heartbeats`, `--HeartbeatInterval`), `update` (`--Updates` kez query + update), `standalone` (workflow'suz, istemciden
doğrudan başlatılan tek activity; sonucu `PollActivityExecution` ile beklenir, `workflow` satırı activity'nin uçtan uca süresidir),
`nexus` (workflow'dan hemen dönen tek Nexus işlemi) ve `nexusasync` (işlemin arkasında workflow çalışır). Rapor: başlatılan, biten, hata,
atlanan, bitmeyen; pencere içindeki tamamlanma hızı; işlem başına (`start`, `signal`, `query`, `update`, uçtan uca
`workflow`) p50/p90/p95/p99/p99.9/max; `schedule_lag` yük üreticisinin kendi gecikmesi (büyürse üretici yetişmiyordur),
`activity_schedule_to_start` sunucu saatiyle activity'nin planlanmasından worker'a verilmesine. Bitmeyen, atlanan ya da
hata veren iş varsa yüzdelikler alt sınırdır (`LatencyIsLowerBound`). `--Rates=50,100,200` doyma taraması yapar (her hız
bir basamak). Worker aynı süreçte (`--Mode=both`) ya da ayrı (`worker`, `load`) koşar; doyma ölçümünde ayrı süreç
önerilir. Aspire'a yük üreticisinin metrikleri ve SDK'nın kendi metrikleri (task schedule-to-start, poll) gider.

`eng/load/compose.yaml`: PostgreSQL + Seyir (tek düğüm, 7233; `--profile sqlite` ile SQLite'lı ikinci sunucu, 7243) +
Aspire Dashboard (http://localhost:18888; sunucu ve yük üreticisinin metrikleri OTLP ile). Kaynak sınırları
`SEYIR_CPUS`, `SEYIR_MEMORY`, `PG_CPUS`, `PG_MEMORY`.

```bash
eng/load/run.sh postgres --Scenario=activity --Rate=200 --Duration=00:02:00   # rapor: eng/load/results/
eng/load/run.sh sqlite --Scenario=timer --Rate=100
FRESH=1 eng/load/run.sh memory --Scenario=child --Rate=100   # yalnız test: bellek içi depo, 7263
SEYIR_ADDR=localhost:7233 eng/load/run.sh postgres --Scenario=signal          # ortamı kaldırmadan, verilen adrese
docker compose -f eng/load/compose.yaml --profile sqlite down -v              # ortamı ve verisini kaldır
eng/load/omes.sh workflow_with_single_noop_activity --duration 2m --max-iterations-per-second 100 --max-concurrent 1000
```

`memory` profili yalnızca test içindir: `bench/Seyir.MemoryServer`, depoyu `SeyirHost.BuildAsync`'e
`StoreRegistration` ile veren tek düğümlü bir sunucudur (üretim sunucusu bu depoyu içermez). PostgreSQL'i denklemden
çıkararak darboğazın depoda mı motorda mı olduğunu ayırmaya yarar. Depo her cell için (lane deposu her lane için) ayrı kilit kullanır ve
yazılarda kayıtları kopyalar, bu yüzden ölçülen kapasite motorun **alt sınırıdır**. Veriler koşular arasında birikir; ayrı ölçümler için
`FRESH=1` bellek sunucusunu yeniden yaratır (PostgreSQL'e dokunmaz). Metin arama sonuçları SQL depolarınınkiyle birebir
aynı olmayabilir.

Karşılaştırma için aynı ortamda Temporal sunucusu (`--profile temporal`, 7253; aynı PostgreSQL ve kaynak sınırları,
16 shard, 100 bağlantı; sürüm `TEMPORAL_VERSION`, varsayılan 1.32.2):
`docker compose -f eng/load/compose.yaml stop seyir`, `docker compose -f eng/load/compose.yaml --profile temporal up -d --wait`,
sonra `SEYIR_ADDR=localhost:7253 eng/load/run.sh postgres ...`. Aynı anda yalnızca biri ölçülmeli.

`eng/load/omes.sh` aynı yükü Temporal'ın resmî aracı [omes](https://github.com/temporalio/omes) ile verir (Go worker'ı,
compose ağında; `OMES_SERVER` ile başka sunucuya, ör. aynı makinedeki Temporal'a). Senaryo karşılıkları betiğin başında.

Çökme testi: `eng/load/chaos2.sh [etiket]` iki düğümlü kümede (`eng/load/compose.chaos.yaml`) karışık yük (activity,
signal, child, continue-as-new, timer, Nexus) altında zombi sahip (düğüm `docker pause` ile üyelik süresinden uzun dondurulur),
belirsiz commit (PostgreSQL bağlantıları sonlandırılır), düğüm ve PostgreSQL SIGKILL'i enjekte eder. İstemci geçici
hatalarda yeniden dener (`--RetryFor`); sonra her workflow'un geçmişi doğrulanır (`--Mode=verify`): olay kimlikleri
kesintisiz, her activity, timer, workflow task ve child için tek sonuç, signal sayısı tam, SDK replayer'dan geçer, her
başlatılan ID'nin workflow'u var ve tamamlanmış. Ayrıca açık run, zamanı gelmiş kuyruk görevi ve lane görevi kalmamalı.
`CHAOS_STORE=mongodb` aynı testi (ve `chaos3.sh`'i) MongoDB ile koşar.

Karışık namespace yük testi: `eng/load/namespaces.sh [etiket]` üç düğümlü kümede (Envoy, `localhost:27300`) beş
senaryoyu ve iki Nexus senaryosunu `--Namespaces` ile birden çok namespace'te aynı task queue ve workflow ID'leriyle koşar ve yalıtımı denetler
(namespace başına run sayısı, işaretli girdiler, run kimliği tekrarı, görev jetonu uyuşmazlığı). LoadGen'de
`--Namespaces=default,tenant-a,tenant-b` tek başına da kullanılabilir. Hata enjeksiyonu: `--RetryPercent=10` iterasyonların
%10'unda activity'yi 1–2 kez hata verdirip yeniden denemede tamamlatır, `--FailPercent=2` %2'sinde 3 denemenin hepsini
hata verdirip workflow'u başarısız bırakır (namespaces.sh'de varsayılan açık).

## Çalıştırma

```bash
dotnet test --solution Seyir.slnx              # SQLite ile, kurulum gerekmez
dotnet run --project src/Seyir.Server          # 7233 yalnızca bu makinede, Seyir:Store=sqlite varsayılan
dotnet run --project src/Seyir.Server -- --Seyir:Bind=any   # konteynerden ya da başka makineden de bağlanılacaksa
dotnet run --project src/Seyir.Server -- --Seyir:Store=postgres --Seyir:Postgres:ConnectionString="Host=..."
dotnet run --project src/Seyir.Server -- --Seyir:Store=mongodb --Seyir:Mongo:ConnectionString="mongodb://localhost:27017/?replicaSet=rs0"
dotnet run -c Release --project bench/Seyir.Benchmarks -- --anyCategories Core   # Store: Docker gerekir
eng/features/run.sh py                          # Docker + temporalio/features checkout'u (FEATURES_DIR) gerekir
eng/python-sdk/run.sh                           # uv + git; SDK'yı ve testlerini kendisi indirir
```

PostgreSQL bağlantı dizesinde verilmezse Seyir `No Reset On Close=true` (oturum durumu kullanılmaz; her havuz dönüşündeki
`DISCARD ALL` atlanır) ve `Max Auto Prepare=64` (sık ifadeler sunucuda hazırlanır) kullanır; yükte PostgreSQL'in CPU'sunu
belirgin düşürür. Şema izleyicisi şema sürümünün değiştiğini görünce bağlantı havuzunu boşaltır (hazırlanmış ifadeler eski
tabloya göre kalmasın). PgBouncer gibi bir havuzlayıcı transaction modunda kullanılıyorsa, havuzlayıcı hazırlanmış ifadeleri
desteklemiyorsa bağlantı dizesine `Max Auto Prepare=0` ekleyin. Seyir ayrıca `Options=-c idle_in_transaction_session_timeout=10s`
kullanır (transaction ortasında donan düğümün cell kirası kilidi kalmasın); PgBouncer başlangıç seçeneklerini reddeder,
arkasında `Options=` verip zaman aşımını sunucuda ya da havuzlayıcıda (`idle_transaction_timeout`) ayarlayın. Her düğüm,
bağlantı dizesindeki `Maximum Pool Size`'a ek olarak küme üyeliği (heartbeat) için en çok 2 bağlantılık ayrı bir havuz açar:
yoğun yükte iş havuzu dolsa da düğüm kümede kalır. `max_connections`'ı buna göre ayırın.
