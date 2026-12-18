# 11 — API katmanı (WorkflowService, OperatorService, AdminService, NodeService)

> Kapsam: `src/Seyir.Features/WorkflowApi/*` — `WorkflowServiceEndpoint` ve partial'ları, `OperatorServiceEndpoint`,
> `AdminServiceEndpoint` (+ `ClusterDescriber`), `NodeServiceEndpoint`, `PeerClients`'in API tarafı, `FlowDescription`,
> `IndexedTypes`; protolar `protos/seyir/{admin,node,wire}/*`. Schedule RPC'lerinin iç ayrıntısı [09-schedule.md](09-schedule.md)'dedir;
> burada yalnızca tabloda ve ortak kalıplarda yer alırlar. Düğüm/küme tarafı (SeyirNode, CellRing, LaneRouting) için
> [03-node-kume.md](03-node-kume.md).

## Önce bilinmesi gerekenler

**Temporal'ın gRPC API'si.** Temporal sunucusunun dışarıya açtığı tek sözleşme `temporal.api.workflowservice.v1.WorkflowService`
gRPC servisidir (bir de yönetim için `temporal.api.operatorservice.v1.OperatorService`). Resmî SDK'ların (Go, Java, .NET,
Python, TypeScript) hepsi yalnızca bu servisi konuşur; sunucunun iç servisleri (history, matching) SDK'ya görünmez. Seyir
bu yüzden tel düzeyinde bu servisi uygular: SDK Seyir'e Temporal sunucusuna bağlanır gibi bağlanır (varsayılan port 7233).

SDK bu API'yi iki rolde kullanır:

- **İstemci (client)** — uygulama kodu: `StartWorkflowExecution` (başlat), `SignalWorkflowExecution` (workflow'a dışarıdan
  asenkron mesaj = **signal**), `QueryWorkflow` (workflow durumunu salt-okunur sorgulama = **query**; worker workflow'u
  replay edip cevaplar), `UpdateWorkflowExecution` (senkron, durum değiştiren ve sonuç dönen istek = **update**),
  `RequestCancel…`/`Terminate…`, `DescribeWorkflowExecution`, `ListWorkflowExecutions` (görünürlük sorgusu). Sonucu beklemek
  için SDK, `GetWorkflowExecutionHistory`'yi `WaitNewEvent=true` + `HistoryEventFilterType=CloseEvent` ile **long poll**
  eder (sunucu kapanış olayı gelene ya da ~20 sn dolana kadar yanıtı bekletir; boş yanıtta SDK aynı isteği tekrarlar).
- **Worker** — workflow ve activity kodunu çalıştıran süreç: bir **task queue**'yu (adıyla belirlenen iş kuyruğu)
  `PollWorkflowTaskQueue` ve `PollActivityTaskQueue` ile long poll eder (~60 sn). Workflow task (Seyir: Turn) gelince
  workflow kodunu geçmiş (**history**, olay listesi) üstünde replay eder ve ürettiği **command**'ları
  (`ScheduleActivityTask`, `StartTimer`, `CompleteWorkflowExecution`…) `RespondWorkflowTaskCompleted` ile döner. Activity task
  (Seyir: Step) gelince activity'yi çalıştırır, uzun sürüyorsa `RecordActivityTaskHeartbeat` ile **heartbeat** gönderir ve
  sonucu `RespondActivityTask{Completed,Failed,Canceled}` ile bildirir. Her task, sunucunun verdiği opak bir **task token**
  taşır; cevaplar bu jetonla eşleştirilir. **Sticky queue**: worker'ın kendi özel kuyruğu; sonraki workflow task'lar oraya
  gelir ve worker workflow'u önbellekten sürdürür (tam replay gerekmez).
- **Namespace**: her isteğin taşıdığı yalıtım birimi (Seyir: Realm). Boşsa SDK'lar ve Seyir `default` kabul eder.
- **Hatalar**: Temporal, gRPC durum koduna ek olarak `grpc-status-details-bin` trailer'ında `google.rpc.Status` içine paketlenmiş
  bir ayrıntı mesajı (ör. `WorkflowExecutionAlreadyStartedFailure`, `NamespaceNotFoundFailure`, `MultiOperationExecutionFailure`)
  koyar. SDK'lar tipli istisnayı (ör. `WorkflowAlreadyStartedException`) bu ayrıntıdan üretir; ayrıntı yoksa yalnızca genel
  RpcException görürler. SDK'lar `Unavailable`, `ResourceExhausted` gibi kodlarda isteği kendiliğinden yeniden dener.

Seyir terimleri: Flow = workflow execution (run), Turn = workflow task, Step = activity task, Lane = task queue bölümü,
Cell = history shard, Realm = namespace, Journal = history, Relay = flow'lar arası teslim, epoch = cell sahipliği sayacı.

## Özet

`WorkflowServiceEndpoint` (`WorkflowService.WorkflowServiceBase`'ten türeyen tek bir `sealed partial` sınıf, 12 dosya) Temporal
RPC'lerini çekirdeğin API'lerine çevirir: doğrular, namespace'i realm'e çözer, flow'un cell'ini bulur, gerekiyorsa isteği **cell'in
sahibi düğüme iletir**, `FlowEngine`'in işlemini çağırır ve sonucu (`FlowCallStatus`) Temporal'ın beklediği gRPC durumuna ve zengin
hata ayrıntısına çevirir. Kendisi durum tutmaz; bütün durum `SeyirNode` (motorlar, lane'ler, namespace/attribute kayıtları, worker
kaydı) ve `ICatalogStore` (görünürlük) içindedir. `OperatorServiceEndpoint` search attribute kaydını ve namespace silmeyi,
`AdminServiceEndpoint` Seyir'e özgü salt-okunur küme görüntüsünü, `NodeServiceEndpoint` ise yalnızca iç porttan çağrılan düğümler
arası iç servisi sunar. Toplam 84 WorkflowService RPC'si uygulanmıştır; uygulanmayanlar (standalone Nexus işlemleri, worker deployment/versioning,
`UpdateWorkflowExecutionOptions`, eski List* RPC'leri…) taban sınıfın `Unimplemented` yanıtını döner.

## Dosya haritası

| Dosya | Satır | Sorumluluk |
| --- | ---: | --- |
| [WorkflowServiceEndpoint.cs](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs) | 1512 | Ana dosya: küme/sistem bilgisi, start/signal-with-start/signal/cancel/terminate/delete/reset/describe, workflow ve activity task'ları, history (sayfalı, long poll, ters), sticky; ortak yardımcılar (`RoutedAsync`, `EngineAsync`, `PollLaneAsync`, jeton, hata eşleme). |
| [ApiMetadata.cs](../../src/Seyir.Features/WorkflowApi/ApiMetadata.cs) | 276 | Her RPC'nin etki alanı (`ApiScope`: Namespace/Cluster/Internal), erişim düzeyi (`ApiAccess`) ve long poll bilgisi, tam gRPC adıyla; özel namespace çözümleyicili ve görev jetonlu metotların listesi. Yetkilendirme (sonraki adım) için; çalışma anında henüz kullanılmıyor. |
| [….Namespaces.cs](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Namespaces.cs) | 252 | `RealmAsync`; Register/Describe/List/Update/Deprecate Namespace; `NamespaceErrors`. |
| [….Nexus.cs](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Nexus.cs) | 181 | `PollNexusTaskQueue`, `RespondNexusTaskCompleted`, `RespondNexusTaskFailed` ([19](19-nexus.md) §3). |
| [….Query.cs](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Query.cs) | 357 | `QueryWorkflow` (tutarlı/doğrudan/sticky), `RespondQueryTaskCompleted`, query görevinin poll yanıtı; `Detailed()` zengin hata yardımcısı. |
| [….Update.cs](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Update.cs) | 236 | `UpdateWorkflowExecution`, `PollWorkflowExecutionUpdate`, aşama bekleme, update hata eşlemesi. |
| [….MultiOperation.cs](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.MultiOperation.cs) | 236 | `ExecuteMultiOperation` (update-with-start), `MultiOperationExecutionFailure`. |
| [….ActivityById.cs](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.ActivityById.cs) | 100 | `RespondActivityTask*ById`, `RecordActivityTaskHeartbeatById`. |
| [….ActivityOperations.cs](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.ActivityOperations.cs) | 117 | `PauseActivity`, `UnpauseActivity`, `ResetActivity`, `UpdateActivityOptions`. |
| [….Pause.cs](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Pause.cs) | 64 | `PauseWorkflowExecution`, `UnpauseWorkflowExecution` ([06 §10](06-flow-ozellikler.md)). |
| [….Rules.cs](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Rules.cs) | 228 | Temporal workflow rule RPC'leri ([18](18-workflow-kurallari.md)). |
| [….StandaloneActivity.cs](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.StandaloneActivity.cs) | 497 | `StartActivityExecution` ve standalone activity RPC'leri. |
| [….Schedules.cs](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Schedules.cs) | 380 | Schedule RPC'leri ([09-schedule.md](09-schedule.md)). |
| [….TaskQueues.cs](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.TaskQueues.cs) | 240 | `DescribeTaskQueue` (bölüm başına sahibine iletip birleştirme), `ListTaskQueuePartitions`. |
| [….Visibility.cs](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Visibility.cs) | 189 | `List/Count/ScanWorkflowExecutions`, `GetSearchAttributes`, görünürlük sayfa jetonu. |
| [….Workers.cs](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Workers.cs) | 196 | Worker heartbeat kaydı RPC'leri (kayıt sahibine yönlendirme). |
| [OperatorServiceEndpoint.cs](../../src/Seyir.Features/WorkflowApi/OperatorServiceEndpoint.cs) | 145 | Temporal OperatorService: search attribute ekle/kaldır/listele, `DeleteNamespace`. |
| [AdminServiceEndpoint.cs](../../src/Seyir.Features/WorkflowApi/AdminServiceEndpoint.cs) | 293 | `seyir.admin.v1.AdminService`: `DescribeCluster` ve `ClusterDescriber` (paylaşılan, önbellekli küme görüntüsü), `DiagnoseTaskQueue`, `DiagnoseWorkflow`, `AnalyzeCluster`, `PreviewSchedule`. |
| [Diagnostics/TaskQueueDiagnostics.cs](../../src/Seyir.Features/Diagnostics/TaskQueueDiagnostics.cs) | 128 | Task queue teşhisi: bölümlerin gözlemini sahiplerinden toplar (yerelde `LaneRegistry.DescribeAsync`, uzakta `DescribeLane`). |
| [Diagnostics/SchedulePreview.cs](../../src/Seyir.Features/Diagnostics/SchedulePreview.cs) | 91 | Kaydedilmemiş schedule takviminin sonraki anları (`PreviewSchedule`): schedule oluşturulurken olduğu gibi normalleştirme ve doğrulama, aynı jitter tohumu, normalleştirilmiş spec. |
| [Diagnostics/DiagnosticsLimits.cs](../../src/Seyir.Features/Diagnostics/DiagnosticsLimits.cs) | 108 | Teşhis RPC'lerinin sınırı (aynı anda 8, fazlası `ResourceExhausted`) ve aynı sorunun cevabını 2 sn paylaşan önbellek (`ResultCache`). |
| [Diagnostics/NodeLoad.cs](../../src/Seyir.Features/Diagnostics/NodeLoad.cs) | 544 | Düğümün sürekli açık yük örnekleyicisi (`NodeLoadMonitor`, 5 sn'de bir, son 10 dk bellekte) ve örnek tipi. |
| [Diagnostics/ClusterDiagnostics.cs](../../src/Seyir.Features/Diagnostics/ClusterDiagnostics.cs) | 209 | Küme analizi: küme görüntüsü ve üyelerin yükü (iç porttan `DescribeLoad`), yük örneğinin wire biçimi. |
| [Diagnostics/ClusterRules.cs](../../src/Seyir.Features/Diagnostics/ClusterRules.cs) | 354 | Küme darboğaz kuralları (saf): üyelik, cell ve düğüm yükü bulguları. |
| [Diagnostics/WorkflowDiagnostics.cs](../../src/Seyir.Features/Diagnostics/WorkflowDiagnostics.cs) | 98 | Workflow teşhisi: ayrıntı ve son olaylar Temporal API işleyicileriyle okunur, gereken task queue'lar teşhis edilir. |
| [Diagnostics/WorkflowRules.cs](../../src/Seyir.Features/Diagnostics/WorkflowRules.cs) | 316 | Workflow teşhis kuralları (saf): "neden takıldı?" bulguları ve task queue'ya bakılacak yerler. |
| [Diagnostics/TaskQueueRules.cs](../../src/Seyir.Features/Diagnostics/TaskQueueRules.cs) | 127 | Teşhis kuralları (saf): bölüm gözlemlerinden Türkçe bulgular. |
| [NodeServiceEndpoint.cs](../../src/Seyir.Features/WorkflowApi/NodeServiceEndpoint.cs) | 344 | `seyir.node.v1.NodeService`: `OfferTask`, `StartTask`, `Deliver`, `OfferQuery`, `OfferNexus`, `ReadQueryHistory`, `DescribeNode`, `DescribeLane`, `DescribeLoad`, `RefreshMembership`. |
| [PeerClients.cs](../../src/Seyir.Features/WorkflowApi/PeerClients.cs) | 408 | Düğüm başına paylaşılan `GrpcChannel`; SDK isteklerinin iletimi (`ForwardAsync`), iç servis istemcisi (`IPeerNodes`), iç port/iletim işaretleri. |
| [FlowDescription.cs](../../src/Seyir.Features/WorkflowApi/FlowDescription.cs) | 126 | `DescribeWorkflowExecutionResponse`'un `FlowMachine`'den kurulması (bekleyen activity/child/workflow task). |
| [IndexedTypes.cs](../../src/Seyir.Features/WorkflowApi/IndexedTypes.cs) | 31 | `CatalogValueType` ↔ Temporal `IndexedValueType`. |
| [protos/seyir/admin/v1/admin.proto](../../protos/seyir/admin/v1/admin.proto) | — | Yönetim servisi sözleşmesi. |
| [protos/seyir/node/v1/node.proto](../../protos/seyir/node/v1/node.proto) | 279 | İç servis sözleşmesi (`Delivery`, `DispatchRecord` taşıyan istekler, `StartedTurn`, `HistoryContinuation`, `QueryTask`). |
| [protos/seyir/wire/v1/task_token.proto](../../protos/seyir/wire/v1/task_token.proto) | — | SDK'ya verilen opak görev jetonu. |

Barındırma: [SeyirHost.cs:403–392](../../src/Seyir.Server/SeyirHost.cs#L554) dört servisi aynı Kestrel üzerinde eşler (SDK portu
ve iç port; `NodeService` iç port dışında `PermissionDenied`). Tek gRPC interceptor'ı `TelemetryInterceptor` (metrik ve trace; hata
eşlemez, bkz. [12-host-gozlem-ui.md](12-host-gozlem-ui.md)).

## Temel tipler ve sorumlulukları

```mermaid
classDiagram
    class WorkflowServiceEndpoint {
        <<sealed partial>>
        -SeyirNode node
        -PeerClients peers
        -ClusterFormat format
        -ICatalogStore catalog
        -RoutedAsync(local, remote)
        -EngineAsync(realm, flowId)
        -RealmAsync(ns, startsWork)
        -PollLaneAsync(...)
        -ReadLiveTokenAsync(bytes, kind, requestNamespace)
        -Failure / ExecutionFailure / TaskFailure
    }
    class PeerClients {
        +IsInternal(ctx)
        +IsForwarded(ctx)
        +ForwardedPartition(ctx)
        +ForwardAsync(addr, ctx, call, partition)
        +OfferAsync / StartAsync / DeliverAsync
        +QueryAsync / ReadQueryHistoryAsync / DescribeNodeAsync
    }
    class SeyirNode {
        +EngineForAsync(realm, flowId)
        +RouteLaneAsync(key)
        +LanesAsync()
        +Namespaces
        +SearchAttributes
        +Workers
    }
    class FlowEngine
    class NodeServiceEndpoint
    class OperatorServiceEndpoint
    class AdminServiceEndpoint
    class ClusterDescriber
    class FlowDescription {
        +Of(FlowMachine)$
    }
    WorkflowServiceEndpoint --> SeyirNode
    WorkflowServiceEndpoint --> PeerClients : iletim
    WorkflowServiceEndpoint --> FlowEngine : StartAsync/UpdateAsync/ReadAsync/...
    WorkflowServiceEndpoint ..> FlowDescription
    NodeServiceEndpoint --> SeyirNode
    NodeServiceEndpoint --> PeerClients : IsInternal
    OperatorServiceEndpoint --> SeyirNode
    AdminServiceEndpoint --> ClusterDescriber
    ClusterDescriber --> PeerClients : DescribeNodeAsync
    PeerClients ..|> IPeerNodes
```

- **`WorkflowServiceEndpoint`** ([WorkflowServiceEndpoint.cs:28](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L28)):
  primary constructor bağımlılıkları `SeyirNode`, `PeerClients`, `ClusterFormat` (kademeli yükseltme kapısı: `RequireFormat`, tek
  kapılı özellik batch işleri, [:584](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L590)) ve `ICatalogStore` (görünürlük).
  Sunucu sürümü olarak `1.25.0-seyir.0` bildirir ([:47](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L50)); SDK'ların
  sürüm denetimleri buna bakar.
- **`TaskToken`** ([task_token.proto](../../protos/seyir/wire/v1/task_token.proto)): `realm_name`, `realm_id`, `flow_id`, `run_id`,
  `kind` (1 turn, 2 step, 3 query), `scheduled_event_id`, `started_event_id`, `attempt`; query için `lane_name`, `query_id`,
  `sticky`; turn için `started_time_ticks` (aynı olay kimlikleriyle yeniden açılmış spekülatif turn'e eski worker'ın cevabı
  uygulanmasın). Jeton imzasızdır; içerik doğrulanır (`ReadToken`, [:1509](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L1514)),
  namespace'in silinmediği ve istekteki namespace'in jetonunkiyle aynı olduğu denetlenir (`ReadLiveTokenAsync`,
  [:1470](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L1475); bkz. "Görev jetonu ve task RPC'leri").
- **`FlowDescription.Of`** ([FlowDescription.cs:21](../../src/Seyir.Features/WorkflowApi/FlowDescription.cs#L21)): `engine.ReadAsync` içinde
  kilit altında çağrılır; yanıt makinenin alt mesajlarını **kopyalamadan paylaşır** (makine mesajları yerinde değiştirmez, yeni
  nesne atar — bu kural değişirse `Clone` gerekir). Kapanmış run'da bekleyen işler gösterilmez.
- **`IndexedTypes`**: `RunId` sütun tipi Temporal'a `Keyword` olarak görünür; bilinmeyen tip `Datetime`'a düşer.
- **`NamespaceErrors`** ([Namespaces.cs:225](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Namespaces.cs#L225)): namespace
  istisnalarını Temporal'ın zengin hatalarına çevirir (aşağıdaki hata tablosu).

## Ortak kalıplar

### Bir handler'ın iskeleti

Flow'a bağlı hemen her RPC aynı kalıbı izler:

```csharp
public override Task<XResponse> X(XRequest request, ServerCallContext context) =>
    RoutedAsync(context, () => XLocalAsync(request, context), (client, options) => client.XAsync(request, options));

private async Task<XResponse> XLocalAsync(...)
{
    Require(...);                                   // InvalidArgument
    var realm  = await RealmAsync(request.Namespace, context);
    var engine = await EngineAsync(realm, workflowId, context);   // sahip başkaysa ForwardToOwnerException
    var result = await engine.UpdateAsync(flow, (m, now) => m.Op(...), ct);
    return result.Status switch { Ok => ..., _ => throw ExecutionFailure(result.Status) };
}
```

`EngineAsync` handler'da **ilk yan etkili adım**dır: yönlendirme hiçbir yerel yan etkiden önce yapılır (README kuralı). Bu yüzden
istemcinin vermediği kimlikler (`RequestId` start/signal-with-start/multi-op'ta, `UpdateId`; UUIDv7) yönlendirmeden **önce** üretilir
([:100](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L103), [MultiOperation.cs:36](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.MultiOperation.cs#L36)):
belirsiz bir iletimden sonra istemcinin yeniden denemesi aynı kimliği taşır ve idempotent kalır. (`UpdateWorkflowExecution`'da ise
kimlik `EngineAsync`'ten sonra üretilir, [Update.cs:36](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Update.cs#L36); iletim
`request` nesnesini sahibine olduğu gibi gönderdiğinden kimliği sahip düğüm üretir.)

### Namespace çözümleme

- `NamespaceOf(ns)`: boş ad → `default` ([:1416](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L1440)).
- `RealmAsync(ns, context, startsWork)` ([Namespaces.cs:28](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Namespaces.cs#L28)) →
  `node.Namespaces.ResolveAsync(name, startsWork, ct, mustExist: peers.IsForwarded(context))`. `startsWork: true` (Start,
  SignalWithStart, multi-op'un başlatması, StartActivityExecution, CreateSchedule) Deprecated namespace'i reddeder. Başka düğümün
  ilettiği istekte `mustExist`: bilinmeyen ad önbelleği beklemeden tabloyu yeniden okutur (README: "başka düğümün ilettiği istekte
  her zaman"). Kayıtsız ad `NotFound` + `NamespaceNotFoundFailure`.
- Görev jetonlu RPC'ler namespace'i jetondaki realm kimliğiyle bulur; silinmişse `FailedPrecondition` + `NamespaceInvalidStateFailure`.
  İstekteki `namespace` dolu ve başka bir namespace ise uyuşmazlıktır (aşağıda).
- `OperatorService` boş namespace'i kabul etmez (`Namespace is not set on request.`), `UpdateNamespace`/`DeprecateNamespace` de (Temporal: `errNamespaceNotSet`).
- Komutların hedef namespace'leri (child, dış signal/iptal) `RespondWorkflowTaskCompleted`'da `TargetRealmsAsync` ile, Nexus endpoint'leri `NexusEndpointsAsync` ile önceden çözülür ([:665](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L671)).

### İstek doğrulama

- `Require(cond, msg)` → `InvalidArgument` ([:1577](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L1656)). Mesajlar mümkün olduğunca Temporal'ınkiyle aynı (SDK testleri metne bakabilir).
- Öncelik: `RequireValidPriority` (`Priorities.Validate`): negatif `priority_key`, 64 baytı aşan `fairness_key`, negatif ağırlık → `InvalidArgument`, Temporal'ın metniyle (start, signal-with-start, multi-operation start, `UpdateActivityOptions`, `UpdateActivityExecutionOptions`; standalone activity başlatmada `invalid priorities: …`).
- Süreler: `PositiveOrNull` — `null`/0 "ayarlanmamış" (Go/Java ayarsız süreyi 0 gönderir), negatif ya da > 100 yıl `InvalidArgument` ([:1291](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L1315)).
- Boyutlar `FlowMachineLimits`'ten: `MaxPayloadBytes` (input, header, memo, user metadata, signal input, update isteği), `MaxIdBytes` (identity, update id, sticky kuyruk adı, schedule/activity id).
- Ayrılmış adlar: `FlowMachine.IsSystemFlowId` (standalone activity, schedule ve batch önekleri) workflow RPC'lerinden saklanır; `LanePartitions.IsValidName` ayrılmış task queue adlarını reddeder; `TemporalNamespaceDivision` değeri olarak `TemporalScheduler`/activity bölümü verilemez.
- Retry politikası `FlowMachine.ValidateRetryPolicy`, cron `CronValidation.Validate` ile doğrulanır.

### Hata eşleme (Core → gRPC)

Çekirdek istisna fırlatmak yerine çoğunlukla `FlowCallStatus` döner ([FlowEngine.cs:93](../../src/Seyir.Core/Flows/FlowEngine.cs#L105)); handler'lar bunu bağlama göre çevirir:

| Core sonucu / istisna | Genel eşleme (`Failure`, [:1596](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L1688)) | Bağlama özgü |
| --- | --- | --- |
| `CellLost` | `Unavailable` "Shard ownership lost; retry." | — |
| `LimitExceeded` | `ResourceExhausted` | Signal: "Too many pending signals" |
| `Conflict` | `Aborted` "Concurrent update; retry." | — |
| `NotFound` | `NotFound` "workflow execution not found" | Schedule: "schedule not found"; activity: "activity execution not found" |
| `Closed` | (genel eşlemede yok → `Internal`) | `ExecutionFailure` ([:571](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L577)): `NotFound` "workflow execution already completed"; RequestCancel'da **başarı** (Temporal); signal'da `NotFound`. |
| `Stale` | — | `ExecutionFailure`: `NotFound` (ör. `first_execution_run_id` uyuşmadı); task RPC'lerinde `TaskFailure` → `NotFound` "… task not found."; activity operatörlerinde "activity not found". |
| `Invalid` | — | Sınır/boyut aşımı → `InvalidArgument`; task RPC'lerinde `NotFound`. |
| `Rejected` | — | Turn tamamlama: `InvalidArgument` (`UnhandledCommand` metni sdk-core'un sessiz yolu için birebir), heartbeat zaman aşımında `NotFound`; activity iptali: `InvalidArgument` "unable to mark activity as canceled…"; schedule update: `FailedPrecondition` "mismatched conflict token". |
| `Blocked` | — | Başlatma (`StartWorkflowExecution`, signal-with-start, multi-op): `FailedPrecondition`, mesajda kural kimliği (`Blocked`; workflow kuralı `BLOCK_START`, [18](18-workflow-kurallari.md)). |
| `AlreadyRunning` / `ReuseRejected` | — | `AlreadyExists` + `WorkflowExecutionAlreadyStartedFailure` (`AlreadyStarted`, [:1309](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L1333)); standalone activity'de `ActivityExecutionAlreadyStartedFailure`. |
| `CellNotOwnedException` (`EngineForAsync`) | iletilmemiş istekte → iletim; iletilmişse ya da adres yoksa `Unavailable` (iç adres sızmasın) | — |
| `NodeUnavailableException` | `Unavailable` | — |
| `CellLostException` (okuma sırasında) | `RoutedAsync` → `Unavailable` "moved to another node" | — |
| Namespace istisnaları | `NotFound`/`AlreadyExists`/`FailedPrecondition` (zengin ayrıntılı), `InvalidArgument`, `Unavailable` (çakışma, kayıt erişilemez, yakın zamanda silindi), `FailedPrecondition` (korumalı) | [Namespaces.cs:227](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Namespaces.cs#L227) |
| `ScheduleSpecException` | `InvalidArgument` | — |
| `VisibilityQueryException` | `InvalidArgument` "invalid query: …" | Bilinmeyen attribute'ta şema bir kez tazelenip yeniden denenir ([Visibility.cs:109](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Visibility.cs#L109)) |
| `TaskStartUnavailableException`, `LaneLostException`, `LaneUnavailableException`, iç `RpcException` (poll) | `Unavailable` "Task could not be delivered yet; retry." (başka düğümün iç hatası SDK'ya sızmasın) | — |
| `NoRecentPollerException` (query) | `FailedPrecondition` | — |
| `QueryLimitExceededException` | `ResourceExhausted` | — |
| `OperationCanceledException` (istemci süresi) | Query/Update: `DeadlineExceeded` | — |
| Diğer her istisna | Grpc.AspNetCore'un varsayılanı: `Unknown` | — |

Zengin ayrıntı üreten yardımcılar: `AlreadyStarted` ([:1309](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L1333)),
`Detailed(code, msg, detail)` ([Query.cs:361](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Query.cs#L361)), `NamespaceErrors.Rich`,
`MultiOperationFailed`. Hepsi `Seyir.Protocol.Rpc.Status`'ı (`google.rpc.Status`) `grpc-status-details-bin` trailer'ına yazar.

### Yanlış düğüme gelen isteğin iletilmesi

```mermaid
sequenceDiagram
    participant SDK
    participant A as Düğüm A (SDK portu)
    participant B as Düğüm B (iç port, cell sahibi)
    SDK->>A: SignalWorkflowExecution
    A->>A: RoutedAsync → Local → RealmAsync → EngineAsync
    A->>A: node.EngineForAsync → CellNotOwnedException(OwnerAddress=B)
    A->>A: ForwardToOwnerException(B) (IsForwarded=false)
    A->>B: PeerClients.ForwardAsync: aynı istek + seyir-forwarded-by: A,<br/>istemcinin süre sınırı (yoksa 2 dk), iptal, uygulama başlıkları
    B->>B: IsForwarded=true (iç port + başlık) → Local → EngineAsync (yerel)
    alt B de sahip değil (halka henüz yakınsamadı)
        B-->>A: Unavailable (bir daha iletilmez)
    else
        B->>B: engine.UpdateCurrentAsync(... m.Signal ...)
        B-->>A: yanıt / hata + trailer'lar
    end
    A-->>SDK: aynen (durum kodu + grpc-status-details-bin)
```

- `RoutedAsync` ([:1529](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L1573)) yerel çalıştırmayı dener;
  `EngineAsync` ([:1504](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L1548)) sahip başkaysa ve istek iletilmemişse
  özel `ForwardToOwnerException` fırlatır, `RoutedAsync` aynı isteği `remote` lambdasıyla sahibine gönderir.
- `RoutedLongPollAsync` ([:1565](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L1598)): uzun bekleyen RPC'ler
  (`GetWorkflowExecutionHistory` `WaitNewEvent` ile, `PollActivityExecution`) için aynısı, ama iletilen istek bu düğümün boşaltılmasına
  (`SeyirNode.Draining`) bağlanır: düğüm kapanırken iletilmiş bekleme yereldeki boşaltma dalının döndüğü boş yanıtla hemen biter
  (`DrainedHistoryPage`: kapanış beklemesinde `"wait"` jetonu, diğerinde isteğin jetonu). Yoksa sunucu kapanışı sahibi başka
  düğümde olan beklemelerin bitmesini (R1 ölçümünde kapanış başına ~6 sn) beklerdi.
- **Döngü yok:** `IsForwarded` = istek iç porttan geldi (bağlantının gerçek yerel portu, Host başlığı değil) **ve**
  `seyir-forwarded-by` başlığı var ([PeerClients.cs:85](../../src/Seyir.Features/WorkflowApi/PeerClients.cs#L85)). SDK portundan gelen
  `seyir-*` başlıkları yok sayılır (ve iletimde kopyalanmaz).
- `ForwardAsync` ([PeerClients.cs:153](../../src/Seyir.Features/WorkflowApi/PeerClients.cs#L153)): uygulama başlıklarını kopyalar
  (`grpc-*`, `seyir-*`, HTTP ve trace başlıkları hariç; trace bağlamını `TracingClientInterceptor` yeni bir istemci span'ıyla yazar),
  karşı tarafın hatasını durum + uygulama/binary trailer'larıyla yeniden fırlatır; istemci iptal etmeden gelen `Cancelled` ve bağlantı
  hataları `Unavailable` olur.
- Hangi RPC'ler nasıl yönlendirilir:
  - **Flow'a bağlı** (start, signal, cancel, terminate, describe, history, query, update, reset, delete, task cevapları, activity
    by-id/operatör, standalone activity, schedule'ın tekil RPC'leri): `RoutedAsync` + cell sahibi.
  - **Poll'lar**: `PollLaneAsync` ([:1329](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L1353)) lane'in sahibine iletir;
    bölümü ilk düğüm seçer (`LanePartitions.Pick()`) ve `seyir-partition` başlığıyla taşır; sticky kuyruk bölümsüzdür.
  - **`RespondQueryTaskCompleted`, `RespondNexusTaskCompleted`, `RespondNexusTaskFailed`**: jetondaki lane'in sahibine (cevabı bekleyen çağrı orada).
  - **Worker heartbeat RPC'leri**: namespace'in ayrılmış "worker registry lane"inin sahibine (`OnWorkerRegistryAsync`, [Workers.cs:153](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Workers.cs#L154)).
  - **`DescribeTaskQueue`**: her bölüm ayrı sahibine tek türlük istekle iletilir, sonuçlar birleştirilir ([TaskQueues.cs:107](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.TaskQueues.cs#L108)).
  - **`ShutdownWorker`**: sticky lane uzaktaysa en iyi çabayla iletilir.
  - **İletilmeyenler** (paylaşılan depodan yerel yanıt): namespace RPC'leri, görünürlük (`List/Count/Scan`, `ListSchedules`,
    `CountSchedules`, `List/CountActivityExecutions`), `GetSearchAttributes`, `GetSystemInfo`, `GetClusterInfo`, OperatorService.

### Long poll ve iptal

| Yer | Bekleme | İptal / sınır davranışı |
| --- | --- | --- |
| `PollWorkflowTaskQueue`, `PollActivityTaskQueue` (`PollAsync`, [:1362](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L1386)) | `min(LongPollTimeout = 55 sn, deadline − 1 sn)` | İstemci gitti → `null` → boş yanıt. Düğüm kapanıyor (`IsDraining`) → hemen boş yanıt; iletilmiş poll `node.Draining` ile bağlı iptal edilir ve boş döner. Lane sahibi bilinmiyorsa `NotOwnedPollWait = 1 sn` bekleyip boş yanıt (SDK sıcak döngüye girmesin). Her poll yeni bir poll istek kimliği alır (aynı turn iki poll'a verilmez). |
| `GetWorkflowExecutionHistory` `WaitNewEvent` ([:954](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L974)) | `HistoryPollDeadline`: `min(20 sn, deadline − 1 sn)` | Önce izleyici (`WatchChange`/`WatchClose`), sonra durum okunur (arada commit edilen kapanış kaçmaz); bildirim gelmese de (cell devri) en geç 5 sn'de bir yeniden okunur (`WaitForSignalAsync`; sürenin dolması istisna fırlatmaz, düğümün kapanışı bekleyeni hemen uyandırır). Aralık bilerek seyrek: yük birikince binlerce istek bekler, her okuma flow'u önbellekte taze tutar. Süre dolarsa boş sayfa ve aynı jeton (`CloseEvent`'te `"wait"`). |
| `UpdateWorkflowExecution`/`PollWorkflowExecutionUpdate` | `UpdateSoftTimeout = 20 sn` | Süre dolunca ulaşılan aşamayla boş sonuç (SDK yeniden sorar); istemci süresi dolarsa `DeadlineExceeded`. |
| `QueryWorkflow` | istemci süresi, yoksa 1 dk | Lane'de bekleme sonu süreden 1 sn önce ("no poller seen" `FailedPrecondition`); iptal → `DeadlineExceeded`. Sticky deneme kendi sticky süresiyle. |
| `DescribeActivityExecution` (long poll token), `PollActivityExecution` | `HistoryPollDeadline` | Aynı izleyici + 1 sn yeniden okuma kalıbı. |
| `IdleAsync` ([:1268](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L1292)) | `min(max ?? LongPollTimeout, deadline − 2 sn)` | İstemci iptali ve `node.Draining` ile bağlı bekleme. |

### Multi-operation: update-with-start ve signal-with-start

- **`ExecuteMultiOperation`** ([MultiOperation.cs:24](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.MultiOperation.cs#L24)):
  yalnızca `[StartWorkflow, UpdateWorkflow]` kabul edilir. İşlem başına kurallar (namespace tutarlılığı, cron/eager/start delay
  yasağı, update'te run id ve first execution run id yasağı, aynı workflow id) ayrı ayrı denetlenir; hata
  `MultiOperationFailed` ile **işlem başına durum** taşıyan `MultiOperationExecutionFailure` olur (hatalı işlem kendi kodu ve
  ayrıntısıyla, diğeri `Aborted` + `MultiOperationExecutionAborted`; üst düzey kod ilk gerçek hatanın kodu). Başlatma
  `PrepareStartAsync` (Start ile ortak doğrulama) → `FlowEngine.StartWithUpdateAsync` (run yoksa yeni run update ile birlikte
  yazılır; varsa update çalışan run'a verilir). Var olan run update'i görmeden kapanırsa bir kez daha denenir. Yeni run doğup update
  başarısız olursa başlatmanın durumu OK'dır (`startSucceeded`).
- **`SignalWithStartWorkflowExecution`** ([:195](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L199)): ayrı bir
  multi-op değil, `FlowStartRequest.InitialSignal`'lı tek bir `StartAsync`. Varsayılan çakışma politikası `UseExisting`
  (`Fail` reddedilir); signal'ın istek kimliği başlatmanınkidir (yeniden deneme signal'ı ikinci kez yazmaz).

### Linkler

Link (Temporal: `temporal.api.common.v1.Link`), bir olayı onu doğuran ya da ilgili başka bir nesneye (workflow olayı, batch işi,
activity) bağlayan bilgidir; davranışı değiştirmez. [`RequestLinks.Validate`](../../src/Seyir.Features/WorkflowApi/RequestLinks.cs#L12) (kurallar `LinkRules`'ta, [19](19-nexus.md) ile ortak) istek başına en çok 10,
link başına 4 000 bayt ve tür başına zorunlu alanları denetler (Temporal'ın sınırları ve mesajları; `InvalidArgument`). Başlatmanın
linkleri `WorkflowExecutionStarted`'a, signal ve signal-with-start'ınkiler `WorkflowExecutionSignaled`'a yazılır. Başlatma yanıtının
`link` alanı başlangıç olayını (`event_ref`, kimlik 1), istek çalışan run'a eklendiyse istek kimliğini (`request_id_ref`) gösterir;
istek kimliğinden olaya `DescribeWorkflowExecution`'ın `request_id_infos`'uyla gidilir.

### Tamamlanma geri çağrıları

Başlatmadaki `completion_callbacks`, workflow bitince sonucunun bildirileceği yerlerdir ([19](19-nexus.md) §5).
[`CompletionCallbacks.Validate`](../../src/Seyir.Features/WorkflowApi/CompletionCallbacks.cs#L21) en çok 32 geri çağrı, yalnızca `temporal://system` adresi ve boyut sınırlarını denetler (`InvalidArgument`;
bilinmeyen tür `Unimplemented`). Update-with-start'ın başlatmasında da kabul edilir. Küme biçim düzeyi 8 yoksa `Unavailable` (yükseltme bitince geçer; SDK
handler'ları kalıcı hata saymaz). Update'in `completion_callbacks`'i desteklenmez ve `Unimplemented` alır: kabul edilseydi sonucu bekleyen
işlem hiç bitmezdi.
`AttachCompletionCallbacks`, `AttachRequestId` olmadan `InvalidArgument`'tır.

### Görev jetonu ve task RPC'leri

`PollWorkflowTaskQueue` jetonu `TurnToken` (kind=1) ile, `PollActivityTaskQueue` `StepToken` (kind=2) ile, query görevi kind=3 ile
üretir. Cevap RPC'leri jetonu `ReadLiveTokenAsync` ile okur, `FlowOf(token)`'un motoruna gider; `StartedEventId`/`Attempt`
uyuşmazlığı çekirdekte `Stale` → `NotFound` ("task not found") olur ve SDK görevi bırakır.

**Jetonun namespace'i** (Temporal: `NamespaceValidatorInterceptor`). Jeton imzasız bir protobuf'tur: istemci içindeki her alanı
yazabilir, başka bir namespace'in jetonunu da gönderebilir. `ReadLiveTokenAsync` jetonlu bütün RPC'lerde (`RespondWorkflowTask{Completed,Failed}`,
`RespondActivityTask{Completed,Failed,Canceled}`, `RecordActivityTaskHeartbeat`, `RespondQueryTaskCompleted`, `RespondNexusTask{Completed,Failed}`; liste
`ApiMetadata.TaskTokenMethods`, mimari testi `task_token` alanı olan her isteğin listede olduğunu denetler) şunu yapar:

- İstekteki `namespace` boşsa jetonun namespace'i kullanılır, hata yok (Temporal: `setNamespaceIfNotPresent`).
- Doluysa jetondaki realm kimliğinin kaydıyla karşılaştırılır. Jetondaki `realm_name`'e bakılmaz, kimlik esastır. Sıcak yolda ek
  arama yoktur: istekteki ad, jetonun realm kaydının adıysa (kayıt adları realm başına tektir) eşleşir. Değilse ad önbellekteki
  listeden kimliğe çevrilir (`NamespaceRegistry.FindAsync(name)`; bilinmeyen ad tabloyu en çok `MissRefreshInterval`'da bir
  yeniden okutur) ve kimlikler karşılaştırılır. Bilinmeyen ad da uyuşmazlıktır (Temporal'da bulunamayan istek adı denetimi atlatır;
  Seyir'de yetkilendirme istekteki ada bakacağı için reddedilir).
- Uyuşmazlık `INodeEvents.TaskTokenNamespaceMismatch` ile bildirilir (`seyir_token_namespace_mismatch` sayacı + örneklenmiş uyarı,
  bkz. [12](12-host-gozlem-ui.md)). `Seyir:Namespaces:EnforceTokenNamespace=true` ise istek `InvalidArgument` "Operation requested
  with a token from a different namespace." ile reddedilir (Temporal: `frontend.enableTokenNamespaceEnforcement`, metin aynı).
  Varsayılan kapalı: var olan kurulumlar önce metrikle gözlenir, sonra açılır.
- İletilmiş istekte (`peers.IsForwarded`) denetim yapılmaz: kararı giriş düğümü verdi, uyuşmazlık iki kez sayılmasın.

### Yetkilendirme tablosu (`ApiMetadata`)

[ApiMetadata.cs](../../src/Seyir.Features/WorkflowApi/ApiMetadata.cs) her RPC'yi tam gRPC adıyla (`/paket.Servis/Metot`) tutar:
`ApiScope` (Namespace: tek namespace'e dokunur; Cluster: bütün kümeye; Internal: yalnız iç port, NodeService), `ApiAccess`
(ReadOnly/Write/Admin) ve `ApiPolling`. WorkflowService ve OperatorService girdileri Temporal sunucusunun `common/api/metadata.go`
tablosundan birebir alındı (Temporal API v1.64.3 ile metot kümeleri aynı). AdminService girdileri Seyir'indir: `DescribeCluster` ve
`AnalyzeCluster` küme/okuma; `Diagnose*`, `PreviewSchedule`, `ListWorkflowRules`, `DescribeWorkflowRule` namespace/okuma;
`Create/Delete/ExtendWorkflowRule` namespace/yazma. `grpc.health.v1.Health/Check` ve `GetSystemInfo` her zaman serbest
(`AlwaysAllowed`), `Health/Watch` değil. Tabloda olmayan metot `ApiMethodMetadata.Unknown` döner: yetkilendirme onu reddedecek
(fail closed). Namespace'i `namespace` alanından düz okunamayanlar `CustomNamespaceResolvers`'ta (`DescribeNamespace`: id ile de
sorulabilir; `ListWorkflowRules`: boş = hepsi) ve `TaskTokenMethods`'ta. Tablo bugün yalnızca veridir; kimlik doğrulama ve
yetkilendirme interceptor'ı (sonraki adım) buna dayanacak.

## RPC → işleyici → Core API tablosu

Yönlendirme sütunu: **C** = cell sahibine (`RoutedAsync`), **L** = lane sahibine, **W** = worker kaydı sahibine, **P** = bölüm
başına, **—** = iletilmez (paylaşılan depo / yerel). Satır numaraları `public override` satırıdır; yerel gövde hemen altındadır.

### Sistem ve küme

| RPC | İşleyici | Core API | Yön. | Not |
| --- | --- | --- | --- | --- |
| `GetSystemInfo` | [WorkflowServiceEndpoint.cs:75](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L78) | — | — | Yetenekler: signal/query header, internal error differentiation, encoded failure attributes, sdk metadata, activity failure heartbeat, upsert memo, eager start, count group by status, `nexus` (biçim düzeyi 8'den itibaren). |
| `GetClusterInfo` | [:53](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L56) | `node.Snapshot()`, `node.ClusterIdAsync` | — | Shard sayısı = cell sayısı; düğüm hazır değilse `Unavailable`. |

### Namespace

| RPC | İşleyici | Core API | Yön. | Not |
| --- | --- | --- | --- | --- |
| `RegisterNamespace` | [Namespaces.cs:40](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Namespaces.cs#L40) | `NamespaceRegistry.RegisterAsync` | — | Global namespace yok; saklama süresi zorunlu. |
| `DescribeNamespace` | [Namespaces.cs:59](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Namespaces.cs#L59) | `Namespaces.FindAsync` (ad/kimlik), `ResolveAsync`, `SearchAttributes.GetAsync` (takma adlar) | — | Yetenekler (sync/async update, eager start, worker heartbeats, standalone activities, poller ölçekleme ve otomatik katılım: `PollerAutoscaling`, `PollerAutoscalingAutoEnroll`, [07 §4.4](07-lanes-workers.md)) ve `SupportsSchedules`. |
| `ListNamespaces` | [Namespaces.cs:95](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Namespaces.cs#L95) | `Namespaces.ListAsync` | — | Sayfa jetonu 4 baytlık ofset; silinenler `include_deleted` ile. |
| `UpdateNamespace` | [Namespaces.cs:120](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Namespaces.cs#L120) | `Namespaces.UpdateAsync`, `NamespaceRegistry.ValidateRetention/ValidateStateChange` | — | Takma ad değişikliği reddedilir (OperatorService'te). |
| `DeprecateNamespace` | [Namespaces.cs:169](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Namespaces.cs#L169) | `Namespaces.UpdateAsync` (State=Deprecated) | — | |

### Başlatma ve workflow kontrolü

| RPC | İşleyici | Core API | Yön. | Not |
| --- | --- | --- | --- | --- |
| `StartWorkflowExecution` | [:97](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L100) | `PrepareStartAsync` → `FlowEngine.StartAsync(FlowStartRequest)`; eager'da `FlowTaskStarter.StartAsync` | C | `OnConflictOptions`: istek kimliği ve linkler çalışan run'a eklenir ([05 §4.2](05-flow-cekirdek.md)). `ContinuedFailure`/`LastCompletionResult` → `Unimplemented`. Eager turn başlatma yazısında başlatılır, yanıtta döner. |
| `SignalWithStartWorkflowExecution` | [:195](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L199) | `FlowEngine.StartAsync` (`InitialSignal`) | C | |
| `ExecuteMultiOperation` | [MultiOperation.cs:24](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.MultiOperation.cs#L24) | `FlowEngine.StartWithUpdateAsync`, update bekleme | C | Yalnızca [Start, Update]. |
| `SignalWorkflowExecution` | [:378](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L384) | `UpdateCurrentAsync`/`UpdateAsync` → `FlowMachine.Signal` | C | Kapanmış/olmayan run `NotFound`; sistem flow kimliği baştan `NotFound` (`Stale` da `NotFound`'a eşlenir). |
| `RequestCancelWorkflowExecution` | [:416](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L422) | `UpdateExecutionAsync` → `FlowMachine.RequestCancel` | C | Kapanmış run'a başarı. |
| `TerminateWorkflowExecution` | [:434](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L440) | `UpdateExecutionAsync` → `FlowMachine.Terminate` | C | |
| `DeleteWorkflowExecution` | [:455](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L461) | `DeleteFlowAsync` → `FlowMachine.RequestDeletion` | C | Beklemeden döner; silme alarmla. |
| `ResetWorkflowExecution` | [:488](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L494) | `FlowEngine.ResetAsync(FlowResetRequest)` | C | `RequestId` zorunlu; `PostResetOperations` → `Unimplemented`. Hariç tutulabilenler: signal, update, Nexus sonuçları. |
| `DescribeWorkflowExecution` | [:527](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L533) | `ResolveRunAsync` + `ReadAsync(FlowDescription.Of)` | C | Bekleyen Nexus işlemleri ve tamamlanma geri çağrıları dahil ([19](19-nexus.md) §6.1). |
| `PauseWorkflowExecution` | [Pause.cs:20](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Pause.cs#L20) | `UpdateExecutionAsync` → `FlowMachine.PauseWorkflow` | C | İkinci duraklatma (başka `request_id`) `FailedPrecondition` "workflow is already paused."; kapalı/olmayan run `NotFound`; 1000 bayttan uzun alan `InvalidArgument`. Ayrıntı [06 §10](06-flow-ozellikler.md). |
| `UnpauseWorkflowExecution` | [Pause.cs:39](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Pause.cs#L39) | `UpdateExecutionAsync` → `FlowMachine.UnpauseWorkflow` | C | Duraklatılmamış run `FailedPrecondition` "workflow is not paused.". |
| `ResetStickyTaskQueue` | [:1247](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L1271) | `FlowMachine.ResetSticky` | C | Sticky yoksa da başarı. |

### History

| RPC | İşleyici | Core API | Yön. | Not |
| --- | --- | --- | --- | --- |
| `GetWorkflowExecutionHistory` | [:925](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L934) | `ReadHistoryPageAsync`, `ReadHistoryAsync` (yalnızca son düğüm, `CloseEvent`; duraklatılmış run'da Temporal gibi son olay döner, CLI `workflow describe` buna dayanır), `WatchChange`/`WatchClose` | C | Sayfa ≤ 1000; jeton `seyir-history:<run>:<olay>:<txn>` (run'a ve journal yazısına bağlı); `seyir-turn-history:` önekli jeton workflow task geçmişinin devamıdır (`TurnHistoryPageAsync`, spekülatif olayları ekler). |
| `GetWorkflowExecutionHistoryReverse` | [:1068](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L1092) | `ReadHistoryPageReverseAsync` | C | Jeton `seyir-history-reverse:`. İki history RPC'si de sistem flow kimliğinde (jetonlu da) `NotFound`. |

### Workflow worker

| RPC | İşleyici | Core API | Yön. | Not |
| --- | --- | --- | --- | --- |
| `PollWorkflowTaskQueue` | [:595](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L601) | `node.RouteLaneAsync`, `LaneRegistry.Get(key).PollAsync` → `StartedTurn`/`StartedQuery` | L | Query görevi gelirse history flow sahibinden okunur (`ReadQueryHistoryAsync`). Turn ve step yanıtları lane'in poller ölçekleme önerisini taşır (`PollerScalingDecision`, [07 §4.4](07-lanes-workers.md)). |
| `RespondWorkflowTaskCompleted` | [:711](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L717) | `FlowEngine.CompleteTurnAsync(TurnCompletion)`; inline turn için `FlowTaskStarter.InlineTurnAsync` | C | Sticky kuyruk, attribute şeması, hedef realm'ler önceden çözülür. `ReturnNewWorkflowTask` ise yeni turn yanıtta. Eager başlatılan activity'ler (`FlowCallResult.EagerSteps`, `SeyirNodeOptions.EagerActivityExecution`) `activity_tasks` alanında döner. |
| `RespondWorkflowTaskFailed` | [:784](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L793) | `FlowMachine.FailTurnByRunner` | C | |
| `PollNexusTaskQueue` | [Nexus.cs](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Nexus.cs#L30) | `Lane.PollAsync` (`LaneKind.Nexus`) | P | Kalan süreler `request-timeout` ve `operation-timeout` başlıklarında. Sahip eski sürümse boş yanıt. |
| `RespondNexusTaskCompleted`, `RespondNexusTaskFailed` | [Nexus.cs](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Nexus.cs#L152) | `Lane.AnswerNexus` | L (jetondaki lane) | Bilinmeyen görev `NotFound`. |
| `RespondQueryTaskCompleted` | [Query.cs:249](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Query.cs#L249) | `Lane.AnswerQuery` | L (jetondaki lane) | Sınırı aşan cevap query'yi başarısız kılar. |
| `ShutdownWorker` | [:1200](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L1224) | `LaneRegistry.Remove(sticky key)`, `node.Workers.Record` (son heartbeat) | L, W | En iyi çaba, hata dönmez. |

### Activity worker

| RPC | İşleyici | Core API | Yön. | Not |
| --- | --- | --- | --- | --- |
| `PollActivityTaskQueue` | [:801](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L810) | `Lane.PollAsync` → `StartedStep` | L | `MaxTasksPerSecond` lane'e iletilir; standalone'da `ActivityRunId`. Yanıtın `priority`'si run'ınkiyle birleşmiş öncelik (`StartedStep.Priority`, Temporal: `RecordActivityTaskStarted`'ta `Merge(run, activity)`); eager activity'lerde de. `schedule_to_close_timeout` ve `start_to_close_timeout` boşsa 0 süre döner: TypeScript SDK boş alanla activity'yi çalıştıramaz (Temporal boşsa 0 ya da run süresini yazar). |
| `RespondActivityTaskCompleted` | [:852](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L861) | `FlowMachine.CompleteStep` | C | |
| `RespondActivityTaskFailed` | [:865](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L874) | `FlowMachine.FailStep` | C | |
| `RespondActivityTaskCanceled` | [:879](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L888) | `FlowMachine.CancelStep` | C | |
| `RecordActivityTaskHeartbeat` | [:896](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L905) | `FlowMachine.RecordStepHeartbeat` | C | Yanıt: `cancel_requested`, `activity_paused`, `activity_reset`. |
| `RespondActivityTaskCompletedById` | [ActivityById.cs:19](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.ActivityById.cs#L19) | `CompleteStep(forceStart: true)` | C | Başlamamış activity'yi sunucu adına başlatıp tamamlar. Workflow id boşsa standalone activity. |
| `RespondActivityTaskFailedById` | [ActivityById.cs:31](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.ActivityById.cs#L31) | `FailStep` | C | |
| `RespondActivityTaskCanceledById` | [ActivityById.cs:44](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.ActivityById.cs#L44) | `CancelStep` | C | |
| `RecordActivityTaskHeartbeatById` | [ActivityById.cs:56](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.ActivityById.cs#L56) | `RecordStepHeartbeat` | C | |

### Query ve update

| RPC | İşleyici | Core API | Yön. | Not |
| --- | --- | --- | --- | --- |
| `QueryWorkflow` | [Query.cs:41](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Query.cs#L41) | `FlowEngine.PlanQueryAsync` → `Buffered` (turn'le cevap, `RemoveQuery`) / `Direct` (`Lane.QueryAsync` ya da `PeerClients.QueryAsync` → `NodeService.OfferQuery`) | C (+ lane sahibine iç RPC) | En çok 4 plan denemesi; sticky önce, olmazsa `ResetSticky` + normal kuyruk. Cevap workflow'a bir link taşır (`Link.Workflow`, neden `Query processed` / `Query rejected`; Nexus handler'ı bununla işlemi workflow'a bağlar, [19](19-nexus.md)). |
| `UpdateWorkflowExecution` | [Update.cs:23](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Update.cs#L23) | `FlowEngine.AdmitUpdateAsync`, `ReadUpdateOutcomeAsync`; `FlowUpdate.Accepted/Outcome` görevleri | C | `Admitted` aşamasında bekleme `PermissionDenied` (Temporal); `CompletionCallbacks` → `Unimplemented`. Continue-as-new'de yeni run'a 3 denemeye kadar. |
| `PollWorkflowExecutionUpdate` | [Update.cs:134](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Update.cs#L137) | `FlowEngine.FindUpdateAsync`, `ReadUpdateOutcomeAsync` | C | |

### Workflow activity operatör komutları

| RPC | İşleyici | Core API | Yön. |
| --- | --- | --- | --- |
| `PauseActivity` | [ActivityOperations.cs:13](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.ActivityOperations.cs#L13) | `FlowMachine.PauseSteps(StepSelector)` | C |
| `UnpauseActivity` | [ActivityOperations.cs:31](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.ActivityOperations.cs#L31) | `FlowMachine.UnpauseSteps` | C |
| `ResetActivity` | [ActivityOperations.cs:51](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.ActivityOperations.cs#L51) | `FlowMachine.ResetSteps` | C |
| `UpdateActivityOptions` | [ActivityOperations.cs:71](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.ActivityOperations.cs#L71) | `FlowMachine.UpdateStepOptions` | C |

### Workflow rule'ları ([18](18-workflow-kurallari.md))

| RPC | İşleyici | Core API | Yön. |
| --- | --- | --- | --- |
| `CreateWorkflowRule` | [Rules.cs:22](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Rules.cs#L22) | `WorkflowRuleStore.CreateActivityPauseAsync`, `SeyirNode.RulesChangedAsync` | — |
| `DescribeWorkflowRule` | [Rules.cs:43](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Rules.cs#L43) | `WorkflowRuleStore` okuması | — |
| `DeleteWorkflowRule` | [Rules.cs:60](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Rules.cs#L60) | `WorkflowRuleStore.DeleteAsync` | — |
| `ListWorkflowRules` | [Rules.cs:75](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Rules.cs#L75) | `WorkflowRuleStore` okuması (sayfalama yok, Temporal'daki gibi) | — |
| `TriggerWorkflowRule` | [Rules.cs:94](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Rules.cs#L94) | `UpdateExecutionAsync` → `FlowMachine.TriggerActivityRule` | C |

Hata eşlemesi Temporal'ınkidir: olmayan ya da var olan kimlik, geçersiz spec/sorgu/koşul `InvalidArgument`; ayar yazısı
yarışı bitmezse `Unavailable`.

### Standalone activity

| RPC | İşleyici | Core API | Yön. |
| --- | --- | --- | --- |
| `StartActivityExecution` | [StandaloneActivity.cs:28](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.StandaloneActivity.cs#L28) | `FlowMachine.ValidateStandaloneActivity`, `FlowEngine.StartAsync(Activity=...)` | C |
| `DescribeActivityExecution` | [:110](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.StandaloneActivity.cs#L114) | `ReadAsync`, `WatchChange` (long poll token: olay sayısı, durum, deneme, başlama/pause, son heartbeat. Kapanmış activity'de boştur ve jetonlu çağrı beklemez) | C |
| `PollActivityExecution` | [:231](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.StandaloneActivity.cs#L230) | `WatchClose` + `ReadAsync` | C |
| `ListActivityExecutions` | [:265](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.StandaloneActivity.cs#L260) | `VisibilityQueries.ParseActivityQuery`, `ICatalogStore.ListAsync` | — |
| `CountActivityExecutions` | [:300](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.StandaloneActivity.cs#L295) | `ICatalogStore.CountAsync` | — |
| `RequestCancelActivityExecution` | [:330](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.StandaloneActivity.cs#L325) | `FlowMachine.RequestCancelStandalone` | C |
| `TerminateActivityExecution` | [:344](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.StandaloneActivity.cs#L339) | `FlowMachine.Terminate` | C |
| `DeleteActivityExecution` | [:356](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.StandaloneActivity.cs#L351) | `FlowMachine.RequestDeletion` | C |
| `PauseActivityExecution` | [:373](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.StandaloneActivity.cs#L368) | `PauseSteps(All)`; workflow id verilirse `PauseActivity` yolu | C |
| `UnpauseActivityExecution` | [:393](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.StandaloneActivity.cs#L388) | `UnpauseSteps` | C |
| `ResetActivityExecution` | [:414](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.StandaloneActivity.cs#L409) | `ResetSteps` | C |
| `UpdateActivityExecutionOptions` | [:437](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.StandaloneActivity.cs#L432) | `UpdateStepOptions` | C |

### Schedule ([09-schedule.md](09-schedule.md))

| RPC | İşleyici | Core API | Yön. |
| --- | --- | --- | --- |
| `CreateSchedule` | [Schedules.cs:33](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Schedules.cs#L33) | `FlowMachine.NormalizeSchedule`, `FlowEngine.StartAsync(Schedule=ScheduleStart)` | C |
| `DescribeSchedule` | [Schedules.cs:178](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Schedules.cs#L178) | `ReadAsync` → `Info.Schedule`, `FutureActionTimes` | C |
| `UpdateSchedule` | [Schedules.cs:210](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Schedules.cs#L210) | `FlowMachine.UpdateSchedule` | C |
| `PatchSchedule` | [Schedules.cs:240](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Schedules.cs#L240) | `FlowMachine.PatchSchedule` | C |
| `DeleteSchedule` | [Schedules.cs:254](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Schedules.cs#L254) | `FlowMachine.RequestDeletion` | C |
| `ListScheduleMatchingTimes` | [Schedules.cs:278](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Schedules.cs#L278) | `FlowMachine.ScheduleTimes` | C |
| `ListSchedules` | [Schedules.cs:297](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Schedules.cs#L297) | `ParseScheduleQuery`, `ICatalogStore.ListAsync` | — |
| `CountSchedules` | [Schedules.cs:332](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Schedules.cs#L332) | `ICatalogStore.CountAsync` | — |

### Batch ([16-batch.md](16-batch.md))

| RPC | İşleyici | Core API | Yön. |
| --- | --- | --- | --- |
| `StartBatchOperation` | [Batch.cs:28](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Batch.cs#L28) | `RequireFormat(BatchFlow)`, `ICatalogStore.CountAsync` (toplam, eşzamanlılık), `FlowEngine.StartAsync(Batch=BatchStart)` | C |
| `DescribeBatchOperation` | [Batch.cs:186](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Batch.cs#L186) | `ReadAsync` → `Info.Batch` | C |
| `StopBatchOperation` | [Batch.cs:229](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Batch.cs#L229) | `FlowMachine.Terminate` (yalnızca `IsBatch`) | C |
| `ListBatchOperations` | [Batch.cs:250](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Batch.cs#L250) | `VisibilityQueries.BatchFilter`, `ICatalogStore.ListAsync` | — |

### Görünürlük, task queue, worker kaydı

| RPC | İşleyici | Core API | Yön. | Not |
| --- | --- | --- | --- | --- |
| `ListWorkflowExecutions` | [Visibility.cs:24](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Visibility.cs#L24) | `VisibilityQueries.Parse`, `ICatalogStore.ListAsync`, `FlowCodec.Decode` | — | Sayfa ≤ 1000; jeton 34 bayt (sürüm, kapanış, başlangıç, run id). |
| `CountWorkflowExecutions` | [Visibility.cs:45](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Visibility.cs#L45) | `ICatalogStore.CountAsync` | — | `GROUP BY` değeri Keyword payload olarak. |
| `ScanWorkflowExecutions` | [Visibility.cs:63](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Visibility.cs#L63) | `ListWorkflowExecutions`'a devreder | — | |
| `GetSearchAttributes` | [Visibility.cs:132](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Visibility.cs#L132) | `SearchAttributeSchema.SystemAttributes`, `VisibilityQueries.PreallocatedColumns` | — | Namespace almaz. |
| `DescribeTaskQueue` | [TaskQueues.cs:27](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.TaskQueues.cs#L27) | `LaneRegistry.DescribeAsync(key)` | P | Eski "enhanced" kip; Nexus türünde backlog hep 0. `report_stats` ile `stats_by_priority_key` (backlog'u ya da yakın zamanda işi olan öncelik seviyeleri; bölümlerde toplanır). |
| `ListTaskQueuePartitions` | [TaskQueues.cs:156](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.TaskQueues.cs#L157) | `node.RouteLaneAsync` | — | Sahip adresleri iç adreslerdir. |
| `RecordWorkerHeartbeat` | [Workers.cs:34](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Workers.cs#L34) | `node.Workers.Record` | W | ≤ 100 heartbeat/istek, ≤ 64 KB/heartbeat. |
| `ListWorkers` | [Workers.cs:51](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Workers.cs#L51) | `node.Workers.List` | W | Eski `workers_info` da doldurulur. |
| `DescribeWorker` | [Workers.cs:77](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Workers.cs#L77) | `node.Workers.Describe` | W | |
| `CountWorkers` | [Workers.cs:89](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Workers.cs#L89) | `node.Workers.Count` | W | |

### Uygulanmayan RPC'ler (`Unimplemented`)

Taban sınıf, override edilmeyen her RPC için `Unimplemented` döner. Aşağıdaki liste, Seyir'in kopyaladığı API
sürümündeki (`protos/TEMPORAL_API_VERSION` = `v1.64.3`, `protos/temporal/temporal/api/workflowservice/v1/service.proto`)
123 `WorkflowService` RPC'si ile Seyir'deki 84 `override` arasındaki farktır (123 − 84 = 39).

| Grup | RPC'ler |
| --- | --- |
| Standalone Nexus işlemleri | `StartNexusOperationExecution`, `DescribeNexusOperationExecution`, `PollNexusOperationExecution`, `ListNexusOperationExecutions`, `CountNexusOperationExecutions`, `RequestCancelNexusOperationExecution`, `TerminateNexusOperationExecution`, `DeleteNexusOperationExecution` |
| Worker deployment / versioning | `CreateWorkerDeployment`, `CreateWorkerDeploymentVersion`, `DeleteWorkerDeployment`, `DeleteWorkerDeploymentVersion`, `DescribeWorkerDeployment`, `DescribeWorkerDeploymentVersion`, `ListWorkerDeployments`, `SetWorkerDeploymentCurrentVersion`, `SetWorkerDeploymentRampingVersion`, `SetWorkerDeploymentManager`, `UpdateWorkerDeploymentVersionMetadata`, `UpdateWorkerDeploymentVersionComputeConfig`, `ValidateWorkerDeploymentVersionComputeConfig`, `DescribeDeployment`, `ListDeployments`, `GetCurrentDeployment`, `SetCurrentDeployment`, `GetDeploymentReachability`, `GetWorkerBuildIdCompatibility`, `UpdateWorkerBuildIdCompatibility`, `GetWorkerVersioningRules`, `UpdateWorkerVersioningRules`, `GetWorkerTaskReachability` |
| Workflow seçenekleri | `UpdateWorkflowExecutionOptions` |
| Eski görünürlük / arşiv | `ListOpenWorkflowExecutions`, `ListClosedWorkflowExecutions`, `ListArchivedWorkflowExecutions` |
| Worker/task queue yapılandırması | `FetchWorkerConfig`, `UpdateWorkerConfig`, `UpdateTaskQueueConfig` |
| Diğer | `PollWorkflowExecutionTimeSkipping` |

Uygulanan RPC'lerin içinde de `Unimplemented` dönen alanlar vardır: Start'ta `ContinuedFailure`/`LastCompletionResult`
([:112](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L115)), multi-op'ta aynısı, Reset'te
`PostResetOperations` ([:501](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L507)). StartActivityExecution'da
`CompletionCallbacks` `InvalidArgument` ile reddedilir.

## OperatorService

[OperatorServiceEndpoint.cs](../../src/Seyir.Features/WorkflowApi/OperatorServiceEndpoint.cs) — iletilmez; kayıtlar paylaşılan
depoda. Kaydı yapan düğüm hemen, öbürleri en çok `SearchAttributeRegistry.RefreshInterval` (10 sn) sonra görür.

| RPC | İşleyici | Core API | Not |
| --- | --- | --- | --- |
| `AddSearchAttributes` | [:20](../../src/Seyir.Features/WorkflowApi/OperatorServiceEndpoint.cs#L20) | `SearchAttributeRegistry.AddAsync(realm, ad→tip)` | Ad 1–255 karakter, ters tırnak/kontrol karakteri yok, ayrılmış ad değil; tip `IndexedTypes.From`. `SearchAttributeRegistrationException` → `InvalidArgument` ya da `Unavailable`. |
| `RemoveSearchAttributes` | [:47](../../src/Seyir.Features/WorkflowApi/OperatorServiceEndpoint.cs#L47) | `SearchAttributeRegistry.RemoveAsync` | Kayıtsız ad sessizce geçilir (README). |
| `ListSearchAttributes` | [:60](../../src/Seyir.Features/WorkflowApi/OperatorServiceEndpoint.cs#L60) | `SearchAttributes.GetAsync`, `SearchAttributeSchema.SystemAttributes` | |
| `DeleteNamespace` | [:82](../../src/Seyir.Features/WorkflowApi/OperatorServiceEndpoint.cs#L82) | `NamespaceRegistry.DeleteAsync`, `node.WakeNamespacePurger()` | Görünürlük deposu yoksa ya da namespace bir Nexus endpoint'inin hedefiyse `FailedPrecondition`; ad ve kimlik birlikte verilemez; `namespace_delete_delay` yok sayılır. |
| `CreateNexusEndpoint`, `UpdateNexusEndpoint`, `DeleteNexusEndpoint`, `GetNexusEndpoint`, `ListNexusEndpoints` | [OperatorServiceEndpoint.Nexus.cs](../../src/Seyir.Features/WorkflowApi/OperatorServiceEndpoint.Nexus.cs) | `NexusEndpointRegistry` | Doğrulama, sürüm ve sayfalama: [19](19-nexus.md) §2.4. Deposu olmayan düğümde `Unimplemented`; tablosu henüz kurulmamışsa (kademeli yükseltme) `FailedPrecondition`. |

Uygulanmayanlar (`Unimplemented`): `SoftDeleteNamespace`, `RestoreNamespace`, `DescribeNamespaceRestore`, `AddOrUpdateRemoteCluster`,
`RemoveRemoteCluster`, `ListClusters`. Liste, v1.64.3'teki `operatorservice/v1/service.proto` dosyasının 15 RPC'sinden uygulanan 9'u çıkarılarak elde edildi.

## AdminService (Seyir'e özgü)

`seyir.admin.v1.AdminService/DescribeCluster` ([AdminServiceEndpoint.cs:31](../../src/Seyir.Features/WorkflowApi/AdminServiceEndpoint.cs#L71)) —
SDK portunda, kimlik doğrulamasız; servis workflow kuralı RPC'leri ([18](18-workflow-kurallari.md); `DescribeWorkflowRule` kurala uyan çalışan workflow sayısını da verir, `running_workflows`; `Describe`/`Delete`/`Extend` isteğin `namespace`'ine bakar, `CreateWorkflowRule.request_id` yinelenen isteği aynı kurala çevirir, okunamayan kural `WorkflowRuleInfo.broken` ile döner) dışında **salt-okunur** (Temporal'ın `adminservice DescribeCluster/ListClusterMembers`'ına benzer; arayüzün
küme sayfası kullanır). İşi `ClusterDescriber` yapar ([:52](../../src/Seyir.Features/WorkflowApi/AdminServiceEndpoint.cs#L87)):

```mermaid
sequenceDiagram
    participant UI as Arayüz / operatör
    participant A as AdminServiceEndpoint (düğüm X)
    participant D as ClusterDescriber
    participant M as IMembershipStore
    participant P as Diğer üyeler (NodeService.DescribeNode)
    UI->>A: DescribeCluster
    A->>D: DescribeAsync(ct)
    alt son görüntü < 1 sn ya da hâlâ üretiliyor
        D-->>A: paylaşılan Task
    else
        D->>D: Task.Run(BuildAsync) (30 sn sınır, çağıranın iptalinden bağımsız)
        D->>M: ListLiveAsync
        par en çok 16 eşzamanlı, üye başına 3 sn
            D->>P: DescribeNodeAsync(adres)
        end
        D->>D: oturum eşleşmesi (OtherProcess), Unimplemented → Unsupported,<br/>hata → Unreachable, halka bu düğümün görüntüsü
    end
    A-->>UI: üyeler, cell başına ring_owner + holders(epoch), şema/biçim düzeyi
```

- Yanıt alanları [admin.proto](../../protos/seyir/admin/v1/admin.proto)'da: `answered_by`, `cell_count`, `applied_schema_version`,
  `format_level`, `members` (adres, şema sürümü, oturum/heartbeat/süre sonu, `reachability`, `ready`, `draining`, `membership_fresh`,
  `hosted_cells`, `rules_version`), `cells` (`ring_owner`, `holders`, `owner_known`), `time`.
- Bir üyenin hatası çağrıyı başarısız kılmaz; yalnızca bu düğüm hazır değilse ya da üyelik okunamazsa `Unavailable`. Üretim zaman aşımına
  uğrar ve çağıran iptal etmemişse `Unavailable "Cluster view timed out"`.
- Kayıt "bu süreç mi" kararı ad + oturum kimliğiyle verilir (aynı adla yeniden başlamış süreç başkadır).
- Paylaşılan iş `Activity.Current = null` ile başlar: ilk çağıranın trace'ine bağlanmaz.

### Teşhis RPC'lerinin yük sınırı

`DiagnoseTaskQueue`, `DiagnoseWorkflow` ve `AnalyzeCluster` kimlik doğrulamasız SDK portunda sunulur ve her biri veritabanı okuması ya da düğümler arası çağrı yapar. Bu yüzden ([DiagnosticsLimits.cs](../../src/Seyir.Features/Diagnostics/DiagnosticsLimits.cs)): aynı sorunun (namespace + task queue; namespace + workflow + run; küme) cevabı **2 sn paylaşılır** (süren iş de paylaşılır; başarısız iş paylaşılmaz), aynı anda en çok **8** teşhis çalışır ve fazlası beklemeden `ResourceExhausted` alır. Task queue ve küme işleri çağıranların iptalinden bağımsız, 20 sn sınırlı kendi belirteçleriyle; workflow teşhisi iletim için ilk çağıranın bağlamıyla çalışır (o vazgeçerse bekleyen diğerleri de hata alır). Küme analizi üyelere en çok 16'sı aynı anda sorar; `max_samples` paylaşılan cevabın kopyasında kırpılır. Teşhis namespace kaydetmez ve bilinmeyen adla kayıt tablosunu ad başına sınırlı sıklıkta okutur (`FindAsync`). Bölüm gözlemindeki her hata (kapanan düğüm, yerel sayımda veritabanı hatası) o bölümün gözlenemediği bulgusu olur; workflow teşhisi task queue okunamasa da kendi bulgularıyla döner. Arayüz canlı izlemede workflow teşhisini en çok 10 sn'de bir ve tek çağrı olarak ister.

### DiagnoseTaskQueue ([AdminServiceEndpoint.cs:24](../../src/Seyir.Features/WorkflowApi/AdminServiceEndpoint.cs#L43))

Task queue teşhisi. Kurallar **sunucuda tek yerde** çalışır; arayüz kural taşımaz, bulguları gösterir.

- [TaskQueueDiagnostics.DiagnoseAsync](../../src/Seyir.Features/Diagnostics/TaskQueueDiagnostics.cs#L26): ad geçersizse `InvalidArgument`; namespace `mustExist: true` ile çözülür (teşhis namespace kaydetmez, kayıtsızsa `NotFound`). Workflow (`Turn`) ve activity (`Step`) türünün her bölümü için lane yönlendirilir: bu düğümdeyse `LaneRegistry.DescribeAsync` (lane açılmaz; açık değilse yalnızca store'daki backlog), başka düğümdeyse iç porttan `NodeService/DescribeLane` (3 sn). Sahibi bilinmeyen, el değiştiren (`hosted=false`) ya da ulaşılamayan bölüm `observed=false` ve `error` ile döner; teşhis başarısız olmaz, bulgu olur.
- [TaskQueueRules.Evaluate](../../src/Seyir.Features/Diagnostics/TaskQueueRules.cs#L24): aynı türün bölümleri toplanır (backlog, hızlar, bekleyen poll toplamı; poller kimlikleri tekilleştirilir; son poll'dan beri geçen süre bölümlerin en küçüğü). Kurallar (eşikler sabit):

| Kod | Önem | Koşul | Öneri özeti |
| --- | --- | --- | --- |
| `task_queue.no_worker` | kritik | backlog > 0, son 5 dk'da poller yok | Worker başlat; task queue adını (büyük/küçük harf) ve namespace'i kontrol et; activity türünde activity'leri kaydet |
| `task_queue.pollers_stalled` | kritik | backlog > 0, poller görülmüş, bekleyen poll yok, son poll'dan beri > 75 sn (`StalePoll`: SDK long poll'u ≈70 sn) | Slotlar dolu, worker takılmış ya da kapanmış olabilir |
| `task_queue.falling_behind` | uyarı | backlog ≥ 20, bekleyen poll yok, eklenme hızı > verilme hızı × 1,1 | Worker/slot/poller artır |
| `task_queue.lane_busy` | uyarı | son 30 sn'de `LaneBusyException` ile ertelenen iş var | Veritabanı yazma gecikmesi; tek bölüm sınırı |
| `task_queue.idle_pollers` | bilgi | ≥ 50 bekleyen poll, verilme < 0,1/sn, backlog yok | Poller sayısı düşürülebilir |
| `task_queue.partition_unobserved` | uyarı | bölüm gözlenemedi | Küme sayfasında sahibi kontrol et |

  Bulgular önem sırasına göre döner; metinler Türkçedir, `code` kararlıdır, `evidence` sinyal/değer/eşik taşır; `task_queue`, `activity_id`, `event_id` arayüzün bağlantı kurduğu yerlerdir. Sticky ıskası ve slot bilgisi (worker heartbeat'i) bu turda kullanılmaz (.NET SDK 1.22 heartbeat göndermez).

### DiagnoseWorkflow ([AdminServiceEndpoint.cs:21](../../src/Seyir.Features/WorkflowApi/AdminServiceEndpoint.cs#L30))

Tek bir run'ın "neden takıldı?" teşhisi (plan F3). Kapanmış run'da bulgu yoktur (kapanış nedeni zaten görünür).

- [WorkflowDiagnostics.DiagnoseAsync](../../src/Seyir.Features/Diagnostics/WorkflowDiagnostics.cs#L36): `DescribeWorkflowExecution` ve son 500 olay (`GetWorkflowExecutionHistoryReverse`) **Temporal API'sinin kendi işleyicileriyle** okunur (`WorkflowServiceEndpoint` durumsuzdur, teşhis kendi örneğini oluşturur ve yönetim çağrısının `ServerCallContext`'ini verir): flow başka düğümdeyse istek iletilir, hatalar (ör. `NotFound`) API'deki gibi döner. Bekleyen işin alınmadığı her task queue için `TaskQueueDiagnostics` çalışır; ilgili türün bulguları kapsamı "Task queue X · …" olarak eklenir, bulgu yoksa genel `workflow.task_not_picked` / `workflow.activity_not_picked`.
- [WorkflowRules.Evaluate](../../src/Seyir.Features/Diagnostics/WorkflowRules.cs#L48) (eşikler sabit):

| Kod | Önem | Koşul |
| --- | --- | --- |
| `workflow.nondeterminism` / `workflow.task_failing` / `workflow.task_timing_out` | kritik | bekleyen workflow task'ın denemesi > 1; neden son `WorkflowTaskFailed`/`TimedOut` olayından (nondeterminism'e özel öneri: sürümleme, eski kod, reset) |
| (task queue denetimi) | — | workflow task planlandı ve > 10 sn alınmadı; activity ilk denemede > 10 sn alınmadı ya da sıradaki denemenin zamanı geçti ve alınmadı (task queue, activity'nin `ActivityTaskScheduled` olayından; bulunamazsa workflow'unki) |
| `workflow.activity_retrying` | uyarı, ≥ 10. denemede kritik | activity ≥ 3. denemede ve son hatası var (tip, mesaj, sonraki deneme; kalıcı hatada nonRetryable/MaximumAttempts önerisi) |
| `workflow.nexus_blocked` | kritik | Nexus işleminin çağrısı açık devre kesiciyi bekliyor ([19](19-nexus.md) §6) |
| `workflow.nexus_retrying` | uyarı, ≥ 10 denemede kritik | Nexus işlemi en az 3 kez denendi ve son hatası var; cevap gelmediyse (`UPSTREAM_TIMEOUT`) worker'a bakılması önerilir |
| `workflow.activity_heartbeat_old` | bilgi | çalışan activity'nin son heartbeat'i > 5 dk önce |
| `workflow.cancel_requested` | bilgi, > 1 dk ise uyarı | iptal istendi, run sürüyor |
| `workflow.paused` | uyarı | run duraklatılmış (`PauseWorkflowExecution`; kim, ne zaman, neden). Durum `Paused` iken tek bulgu budur ([06 §10](06-flow-ozellikler.md)) |
| `workflow.held` | uyarı | run bir `HOLD` workflow kuralına uyuyor (`WorkflowDiagnostics.HeldByAsync`; `StartTime` olarak bu run'ınki kullanılır, zincirin ilk run'ınınki değil: ardıl run'larda yaklaşıktır; aynı değer `BLOCK_START` kuralının "kuraldan sonra doğmuş" ayrımı için `RunStart` olarak da verilir). Bulgu en başa konur, task queue denetimleri yapılmaz ([18](18-workflow-kurallari.md)) |
| `workflow.waiting_timer` | bilgi | bekleyen iş yok, açık timer var (son olaylarda başlayıp dolmayan/iptal edilmeyen; ilki ve dolma anı) |
| `workflow.waiting_external` | bilgi | bekleyen iş (workflow task, activity, child, Nexus) ve açık timer yok: workflow kendiliğinden ilerleyemez, ancak signal, update ya da iptal isteğiyle devam eder. Okunan olaylar geçmişin başını (olay 1) da içeriyorsa kesin dille ("bir signal ya da update bekliyor"), içermiyorsa "büyük olasılıkla" ile söylenir; son olay `WorkflowTaskCompleted` ise (son workflow task komutsuz bitti) bu olaya bağlanır ve kanıta eklenir |
| `workflow.waiting_children` | bilgi | yalnızca child'lar sürüyor |
| `workflow.waiting_nexus` | bilgi | workflow task, activity ve child yok, Nexus işlemleri sürüyor |
| `workflow.history_large` | uyarı, ≥ 40 960 olay ya da 40 MB'de kritik | geçmiş ≥ 10 240 olay ya da 10 MB (Temporal sınırı 51 200 / 50 MB) |
| `workflow.run_expiring` | uyarı | run zaman aşımına < 10 dk |

  Açık timer'lar yalnızca okunan son 500 olaydan çıkarılır; bu yüzden 500 olaydan uzun geçmişte `workflow.waiting_external` "büyük olasılıkla" der (daha eski, hâlâ açık bir timer görülemez). Sunucu kodun *neyi* beklediğini bilmez (Temporal'da workflow kodu `wait_condition` gibi bir beklemede durduğunda worker sunucuya bir şey bildirmez); bunu arayüz worker'a sorarak gösterir ([12](12-host-gozlem-ui.md)).

### PreviewSchedule ([SchedulePreview.cs](../../src/Seyir.Features/Diagnostics/SchedulePreview.cs))

Arayüzün schedule formundaki önizleme (plan H2). Temporal'ın `ListScheduleMatchingTimes`'ı yalnızca kayıtlı schedule'ı hesaplar; bu RPC kaydedilmemiş bir `ScheduleSpec` alır. Spec, `CreateSchedule`'daki `FlowMachine.NormalizeSchedule` ile (eylem yerine yer tutucu verilerek) normalleştirilir ve doğrulanır, sonraki anlar `CompiledScheduleSpec.GetNextTime` ile `FlowMachine.ScheduleTimes`'taki yürüyüşle hesaplanır. Jitter tohumu kayıtlı schedule'ınkiyle aynıdır (`JitterSeedOf(namespace kimliği, ScheduleFlowId(schedule_id))`): aynı ID'yle kaydedilince Describe'ın gelecek anları önizlemeyle birebir aynıdır (testle sınanır). İstek: `namespace`, `schedule_id`, `spec`, `start_time` (boşsa şimdi), `count` (1..100; 0: 10). Cevap: anlar ve normalleştirilmiş spec (`canonical`; cron'un yapılandırılmış hali; arayüzün cron'a geri çevirisi bununla sınanır). Geçersiz spec `InvalidArgument` (doğrulama mesajı), kayıtsız namespace `NotFound` (kaydetmez). Hiçbir şey yazmaz; teşhislerle aynı eşzamanlılık sınırında (`DiagnosticsLimits.RunAsync`) çalışır, paylaşılmaz.

### AnalyzeCluster ([AdminServiceEndpoint.cs:22](../../src/Seyir.Features/WorkflowApi/AdminServiceEndpoint.cs#L23))

Küme darboğaz analizi (plan F4). İstek: `max_samples` (düğüm başına döndürülecek en yeni örnek; 0 hepsi; kurallar her zaman bütün örneklere bakar).

- [NodeLoadMonitor](../../src/Seyir.Features/Diagnostics/NodeLoad.cs#L60) her düğümde sürekli açık (hosted service, kendi thread'i): 5 sn'de bir örnek, son 120 örnek (10 dk) bellekte; her örnek `Sampled` olayıyla da yayımlanır (ayrıntılı teşhis logu, [12](12-host-gozlem-ui.md)). Kaynaklar: işlemci (`Environment.CpuUsage`), çalışma kümesi, ayırma hızı, GC duraklaması ve gen2 (`GC`), thread pool kuyruğu ve thread sayısı, kilit çekişmesi; **thread pool gecikmesi** her örnekte thread pool'a konan bir sondanın başlama gecikmesidir (sonda bekliyorsa yaşı: tıkanma örnekleme thread'ini durdurmaz). Bir `MeterListener` bu host'un `IMeterFactory`'sinden gelen `Seyir` meter'ını (`service_latency` long poll'lar hariç, `service_errors`, `service_errors_resource_exhausted`, `persistence_*` ve `visibility_persistence_*` süre ve hataları, `task_schedule_to_start_latency`, `task_errors`, `task_terminal_failures`) ve Kestrel'i (`kestrel.active_connections`, `queued_requests`, `queued_connections`), süreç genelindeki `Npgsql` meter'ını (`db.client.connection.count` `used`, `.max`, `.npgsql.pending_requests`, `.npgsql.timeouts`) okur. p95 değerleri kendi kovalarından (1 ms – 60 sn), aralıktaki en büyük değerle sınırlı; aralıkta 5'ten az ölçüm varsa boş. İç sinyaller: düğümün `NodeCounters`'ı (cell yazı bileti beklemesi, flow cache isabet/ıska/atma, SQLite yazar kapısında bekleme; kümülatif, örnekleyici farkını alır) ve `SeyirNode.WorstQueueLag` (en geride kuyruk işleyicisi, türü ve cell'i; [04](04-cell-kuyruklar.md)).
- [ClusterDiagnostics.AnalyzeAsync](../../src/Seyir.Features/Diagnostics/ClusterDiagnostics.cs#L20): `ClusterDescriber` görüntüsü (≈1 sn paylaşılır), cevaplayan düğümün yükü doğrudan, diğer ulaşılabilir üyelerinki iç porttan `DescribeLoad` (3 sn); okunamayan üye `observed=false` ve hatasıyla döner. Üyelik veritabanından okunduğundan küme görüntüsü 4 sn'de gelmezse ya da okunamazsa (`ClusterDiagnostics.ViewTimeout`) analiz yalnızca bu düğümün görüntüsü ve yüküyle sürer ve `cluster.view_unavailable` ekler: veritabanı yanıt vermezken de cevap verir. Cevap dayandığı küme görüntüsünü de taşır (`cluster`); arayüz tek çağrıyla yetinir.
- [ClusterRules.Evaluate](../../src/Seyir.Features/Diagnostics/ClusterRules.cs#L27): yük kuralları son 3 örneğe bakar ve koşulun en az 2'sinde sağlanmasını ister (tek sıçrama ve tek örnek bulgu üretmez; aynı adla iki üye gelirse biri alınır); metin ve kanıtlar pencerenin en kötü örneğinden (son örnek düzelmiş olabilir); bulgunun `node_id`'si düğümdür.

| Kod | Önem | Koşul |
| --- | --- | --- |
| `cluster.node_unreachable` | kritik | üye canlı ama iç porttan cevap vermiyor ya da adreste başka süreç |
| `cluster.node_old_version` / `node_draining` / `node_not_ready` | bilgi / bilgi / uyarı | `DescribeNode`'u bilmiyor / kapanıyor / hazır değil |
| `cluster.membership_stale` | uyarı | üyelik görüntüsü bayat ya da canlı kaydı yok |
| `cluster.cell_count_mismatch` | kritik | düğümün cell sayısı kümeninkinden farklı |
| `cluster.cells_unheld` / `cells_contested` | uyarı | halkadaki sahibi bilinen ama tutanı olmayan cell / birden çok tutanı olan cell |
| `cluster.cell_imbalance` | bilgi | en yüklü düğüm en azın 2 katından ve 4 cell'den fazla tutuyor (≥ 2 düğüm, cell ≥ 4 × düğüm) |
| `node.thread_pool_starved` | uyarı ≥ 100 ms, kritik ≥ 1 sn | thread pool gecikmesi |
| `node.cpu_high` / `node.gc_pressure` | uyarı | işlemci ≥ %85 / GC duraklaması ≥ %10 |
| `node.store_slow` | uyarı ≥ 100 ms, kritik ≥ 1 sn | store p95 |
| `node.store_errors` / `node.task_errors` / `node.rate_limited` | uyarı | pencerede store hatası / kuyruk sayfası hatası / ResourceExhausted |
| `node.db_pool_exhausted` | uyarı, zaman aşımı varsa kritik | Npgsql havuzunda kullanım ≥ %90 ya da bağlantı bekleyen istek |
| `node.rpc_slow` | uyarı | RPC p95 ≥ 500 ms |
| `node.schedule_to_start_high` | uyarı | workflow task ya da activity schedule-to-start p95 ≥ 1 sn (türler ayrı; türü ayırmayan eski düğümde toplam). Başlık geciken türü söyler; sunucu rahatsa (işlemci, thread pool, store, kuyruk işleyicisi eşiklerin altında) öneri worker tarafını (poller ve slot ayarları) gösterir, değilse sunucu bulgularına yönlendirir. Kanıtta aralığın en geç verilen task queue'su; bulgunun `task_queue` alanı arayüzde o kuyruğa bağlanır |
| `node.tasks_parked` | kritik | bellekteki bütün örneklerde (10 dk) park edilen task |
| `node.http_queued` | uyarı | Kestrel'de kuyrukta istek ya da bağlantı |
| `node.queue_behind` | uyarı ≥ 5 sn, kritik ≥ 1 dk | en geride kuyruk işleyicisi: okuma sınırına yetişemeden (hep dolu sayfa ya da hata) geçen süre (kuyruğa göre etki metni: dispatch, alarm, relay, catalog) |
| `node.write_wait` | uyarı | aralıkta ≥ 10 yazı bilet için bekledi ve ortalaması ≥ 20 ms, ya da ≥ 5 yazı 100 ms'yi aştı (beklemeden bilet alanlar sayılmaz) |
| `node.sqlite_writer_busy` | uyarı | SQLite yazar kapısında ortalama bekleme ≥ 20 ms |
| `node.flow_cache_churn` | uyarı | pencerede atma var, ≥ 50 erişim ve ıska oranı ≥ %20; öneri, atmaların çoğunun hangi sınırdan olduğuna göre `MaxCachedFlows` ya da `MaxCachedMegabytes` (`flow_cache_byte_evictions`) |
| `cluster.view_unavailable` | uyarı | üyelik okunamadı; yalnızca bu düğüm |
| `node.load_unobserved` | bilgi | ulaşılabilir üyenin yükü okunamadı (eski sürüm) |

  **Doğrulama** ([eng/load/diagnose/run.sh](../../eng/load/diagnose/run.sh), ayrı docker projesi): bağlantı havuzu 3 → `node.db_pool_exhausted` (işlenen 142 → 46 workflow/sn); PostgreSQL 25 sn duraklatma → `node.store_slow` (kritik), `node.db_pool_exhausted` (kritik, zaman aşımları), `node.queue_behind` (≈30 sn), `node.store_errors`, `node.task_errors`, `cluster.membership_stale`, `cluster.view_unavailable` (analiz duraklama boyunca cevap verdi); SQLite'a 300/sn → `node.sqlite_writer_busy` (32 ms) ve `node.queue_behind`; `MaxCachedFlows=10` → `node.flow_cache_churn`. Thread pool tıkanması yük altında oluşturulmadı (Seyir zaman uyumsuz çalışır); kural birim testiyle sınanır. Npgsql'in `pending_requests` enstrümanı denemelerde hep 0 geldi (doğrulanmadı: neden); havuz kuralı kullanım oranına da bakar. SDK varsayılan poller'larıyla 200/sn activity (`pollers` senaryosu, 2026-12-03) → `node.schedule_to_start_high` "Workflow task'ları worker'a geç veriliyor", p95 9,9 sn, işlemci %60–80, store p95 2–5 ms; diğer senaryolar worker darboğaz olmasın diye 20 poller'la koşar.

  Npgsql bağlantı sayısını gözlenebilir enstrümanla, bağlantı bekleyen istekleri (`pending_requests`) ise düz `UpDownCounter`'la yayımlar: örnekleyici ikincisinin değişimlerini toplar. Üyeliğin ayrı havuzu (`NodeLoadMonitor.MembershipPool`) sayılmaz: göstergeler iş yükünün havuzunu anlatır.
  Npgsql'in meter'ı süreç geneldir: aynı süreçte birden çok sunucu (testler) havuzlarını birlikte görür. Örnekleyici yalnızca son 10 dakikayı bilir; daha uzun geçmiş için OTLP metrikleri.

## NodeService (iç servis)

[NodeServiceEndpoint.cs](../../src/Seyir.Features/WorkflowApi/NodeServiceEndpoint.cs), sözleşme [node.proto](../../protos/seyir/node/v1/node.proto).
Her RPC önce `RequireInternal` (iç port değilse `PermissionDenied`, [:302](../../src/Seyir.Features/WorkflowApi/NodeServiceEndpoint.cs#L329)).
Bu düğüm istenen lane'in ya da cell'in sahibi değilse iş **yapılmaz**, `Unavailable` döner; çağıran işi kuyrukta tutup yeniden dener
(burada bir daha iletilmez). Geçici sayılan istisnalar (`IsTransient`, [:314](../../src/Seyir.Features/WorkflowApi/NodeServiceEndpoint.cs#L341)):
`CellNotOwned`, `NodeUnavailable`, `CellLost`, `LaneLost`, `LaneUnavailable`, `TaskStartUnavailable`, `Timeout`,
`CommitOutcomeUnknown`, `OperationCanceled`, `RelayUnavailable` → `Unavailable`. Çağıran taraf `PeerClients`'tir.

| RPC | İşleyici | Temporal karşılığı | Ne yapar | İstemci tarafı (`PeerClients`) |
| --- | --- | --- | --- | --- |
| `OfferTask(record, partition)` | [:24](../../src/Seyir.Features/WorkflowApi/NodeServiceEndpoint.cs#L24) | matching `AddWorkflowTask`/`AddActivityTask` | Dispatch kaydını lane'e verir (`Lane.OfferAsync`): ya bekleyen poller'a eşlenip başlatılır, ya bayat bulunur, ya kalıcı backlog'a yazılır. Tanınmayan iş türü → `Unimplemented` (gönderen `LaneBusyException` sayar: yalnızca o iş ertelenir). Lane burada değilse `Unavailable` (yanlış düğümde lane açmak doğru sahibin epoch'unu fence'lerdi). Sticky lane yoksa `FailedPrecondition` (gönderen normal kuyruğa düşer); `LaneBusyException` → `ResourceExhausted`. | `OfferAsync`, 30 sn; `FailedPrecondition` → `StickyUnavailableException`, `ResourceExhausted` → `LaneBusyException`, ulaşılamaz → `LaneUnavailableException`. |
| `StartTask(record, identity, request_id)` | [:68](../../src/Seyir.Features/WorkflowApi/NodeServiceEndpoint.cs#L68) | history `RecordWorkflowTaskStarted`/`RecordActivityTaskStarted` | İşi flow'un cell'inde başlatır (`FlowTaskStarter.StartAsync`), `StartedTurn`/`StartedStep` döner (step'te birleşmiş öncelikle; eski düğüm boş bırakırsa activity'ninki); bayatsa boş. Çağıranın iptaline bağlı değildir (10 sn kendi sınırı); aynı istek kimliğiyle idempotent. | `StartAsync`: poll'un kalan süresi − 2 sn'ye sığmazsa denenmez; ulaşılamaz → `TaskStartUnavailableException`. |
| `Deliver(Delivery)` | [:105](../../src/Seyir.Features/WorkflowApi/NodeServiceEndpoint.cs#L111) | history signal/cancel/terminate/start/`RecordChildExecutionCompleted` iç yolları | Relay işini hedef cell'de `RelayTarget.ApplyAsync` ile uygular: `signal`, `cancel`, `terminate`, `start` (child), `scheduled_start`, `child_closed`, `watched_closed`, `verify_child`, `forget_signal` (artık gönderilmez, yok sayılır). | `DeliverAsync`, 10 sn; ulaşılamaz → `RelayUnavailableException`; bilinmeyen sonuç `InvalidOperationException`. |
| `OfferQuery(realm, task_queue, partition, QueryTask)` | [:132](../../src/Seyir.Features/WorkflowApi/NodeServiceEndpoint.cs#L138) | matching `QueryWorkflow` | Query'yi lane'deki poller'a verir ve cevabı bekler (kalıcı değil). `NoRecentPoller` → `FailedPrecondition`, sınır → `ResourceExhausted`, iptal → `DeadlineExceeded`. | `QueryAsync`: kodları geri istisnalara çevirir; diğer RpcException'lar iç metin sızmasın diye `Internal`. |
| `ReadQueryHistory(realm, flow, run)` | [:179](../../src/Seyir.Features/WorkflowApi/NodeServiceEndpoint.cs#L223) | matching'in query için history okuması | Query görevi poller'a verilirken run'ın bütün history'sini flow sahibinden okur; run yoksa `found=false`. | `ReadQueryHistoryAsync` (iptal = 30 sn sınır). |
| `DescribeLane(realm, task_queue, kind, partition)` | [:247](../../src/Seyir.Features/WorkflowApi/NodeServiceEndpoint.cs#L253) | — | Lane'in teşhis gözlemi (`DiagnoseTaskQueue` için); bu düğüm sahibi değilse `hosted=false` (lane açılmaz). | `DescribeLaneAsync` (3 sn). |
| `DescribeLoad(max_samples)` | [:267](../../src/Seyir.Features/WorkflowApi/NodeServiceEndpoint.cs#L273) | — | Düğümün son yük örnekleri (`AnalyzeCluster` için). | `DescribeLoadAsync` (3 sn). |
| `DescribeNode()` | [:266](../../src/Seyir.Features/WorkflowApi/NodeServiceEndpoint.cs#L293) | — | Düğüm adı, oturum, hazır/kapanıyor, üyelik tazeliği, tuttuğu cell'ler ve epoch'ları (`ClusterDescriber.ToWire`). | `DescribeNodeAsync` (3 sn). |
| `OfferNexus(realm, task_queue, partition, NexusTask, timeout)` | [NodeServiceEndpoint.cs](../../src/Seyir.Features/WorkflowApi/NodeServiceEndpoint.cs#L185) | matching `DispatchNexusTask` | Nexus görevini lane'deki poller'a verir, cevabı bekler (kalıcı değil). Sonuç: cevap, handler hatası (eski ya da yeni biçim) ya da süre aşımı (`delivered`: worker'a verilmiş miydi). | `OfferNexusAsync`: süre + 2 sn; `ResourceExhausted` → `LaneBusyException`, `Unimplemented` ve ulaşılamama → `LaneUnavailableException` (worker'a ulaşılmadı, yeniden denenir). |
| `RefreshMembership(from_node_id)` | [:279](../../src/Seyir.Features/WorkflowApi/NodeServiceEndpoint.cs#L285) | — | Düzgün kapanan düğüm üyelikten çıktıktan sonra gönderir: alıcı üyeliği bir sonraki heartbeat'i beklemeden okur (`MembershipAgent.Nudge`) ve bırakılan cell'leri hemen devralır ([03 §4.5](03-node-kume.md)). | `RefreshMembershipAsync`: en iyi çaba, 1 sn; ulaşılamama ve `Unimplemented` (eski sürüm) yutulur. |

`PeerClients` ayrıntıları ([PeerClients.cs](../../src/Seyir.Features/WorkflowApi/PeerClients.cs)): adres başına tek `GrpcChannel`
(`Lazy` ile yarışsız), `EnableMultipleHttp2Connections`, keep-alive ping 30 sn, bağlantı 5 sn, mesaj sınırı 64 MB. Üyelikten çıkan
adreslerin kanalları havuzdan alınır ama uçuştaki çağrılar (long poll) kesilmesin diye 2 dk sonra kapatılır. İç çağrılar
`seyir-forwarded-by` başlığını taşır. `IsUnreachable`: `Unavailable`, `DeadlineExceeded`, `Unimplemented` (karışık sürüm),
`ResourceExhausted`, `Aborted`, istenmemiş `Cancelled`, `HttpRequestException`, `ObjectDisposedException` geçicidir; diğerleri kalıcı
sayılıp yükselir (park kararına girer).

## Durum, invariant'lar ve eşzamanlılık

- Uç noktalar durumsuzdur (ASP.NET Core gRPC'nin varsayılan ömrü; bağımlılıklar singleton). Eşzamanlılık kuralları çekirdekte:
  motor işlemleri flow kilidi altında, lane'ler kendi tek yazarlarıyla (bkz. [05](05-flow-cekirdek.md), [07](07-lanes-workers.md)).
- **Yönlendirme yerel yan etkiden önce** — `EngineAsync`/`RouteLaneAsync` handler'da ilk yan etkili adım olmalı. Aksi halde istek iki
  düğümde yarım uygulanabilir.
- **İletilmiş istek bir daha iletilmez** (`!peers.IsForwarded(context)` her iletim noktasında denetlenir).
- **İç adres istemciye sızmaz**: iletilemeyen durumlarda mesaj genel tutulur (`Unavailable "...owned by another node..."`).
  İstisna: `ListTaskQueuePartitions`'ın `OwnerHostName` alanı iç adresi gösterir (Temporal'da da host adı döner).
- `FlowDescription` yanıtı makinenin mesajlarını paylaşır; makinedeki "yerinde değiştirme yok" kuralına bağlıdır.
- Kademeli yükseltme kapısı `RequireFormat`'ı bugün yalnızca `StartBatchOperation` kullanır.

## Kalıcılık / diğer alanlarla sınırlar

- Mimari kural (README, Seyir.Features): uç noktalar yalnızca `Seyir.Core`'u ve store portlarını kullanır; adapter seçimi
  `Seyir.Server`'da (mimari testle zorlanır, [13-test-altyapi.md](13-test-altyapi.md)). Doğrudan kullanılan port: `ICatalogStore`
  (görünürlük okuma); `ClusterDescriber` `IMembershipStore`.
- Çağrılan çekirdek API'leri: `SeyirNode` (`EngineForAsync`, `RouteLaneAsync`, `LanesAsync`, `Namespaces`, `SearchAttributes`,
  `Workers`, `Snapshot`, `ClusterIdAsync`, `WakeNamespacePurger`), `FlowEngine` (`StartAsync`, `StartWithUpdateAsync`, `UpdateAsync`,
  `UpdateCurrentAsync`, `ReadAsync`, `GetCurrentAsync`, `ResetAsync`, `CompleteTurnAsync`, `PlanQueryAsync`, `RemoveQuery`,
  `AdmitUpdateAsync`, `FindUpdateAsync`, `ReadUpdateOutcomeAsync`, `ReadHistoryPageAsync`, `ReadHistoryPageReverseAsync`,
  `ReadHistoryAsync`, `ReadQueryHistoryAsync`, `WatchChange`, `WatchClose`), `FlowTaskStarter`, `Lane`/`LaneRegistry`,
  `RelayTarget`, `VisibilityQueries`, `FlowCodec`, `CatalogEntries`.
- Metrik ve trace'ler `TelemetryInterceptor`'da: iç porttan gelenler `service_name=history`, SDK portu `frontend`; OperatorService ve
  AdminService işlem adları önekli (`OperatorAddSearchAttributes`, `AdminDescribeCluster`).

## Yapılandırma ve sınırlar

| Sabit / ayar | Değer | Yer |
| --- | --- | --- |
| `SeyirNodeOptions.LongPollTimeout` | 55 sn | [SeyirNode.cs:43](../../src/Seyir.Features/Node/SeyirNode.cs#L44) |
| `HistoryLongPoll` / `HistoryRecheck` | 20 sn / 5 sn | [WorkflowServiceEndpoint.cs:33–36](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L33) |
| `NotOwnedPollWait` | 1 sn | [:42](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L45) |
| `MaxHistoryPageSize` | 1000 | [:1173](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L1197) |
| `MaxVisibilityPageSize` | 1000 | Visibility.cs:22 |
| `UpdateSoftTimeout` | 20 sn | Update.cs:21 |
| `MaxQueryWait` / `QueryHistoryLimit` | 1 dk / 30 sn | Query.cs:33–36 |
| Worker heartbeat: sayfa, istek, boyut | 100 (en çok 1000), 100 heartbeat, 64 KB; shutdown heartbeat 5 sn | Workers.cs:20–32 |
| `PeerClients`: offer / start / deliver / iletim varsayılan süresi | 30 sn / 10 sn / 10 sn / 2 dk | PeerClients.cs:39–146 |
| `ClusterDescriber`: önbellek, üye süresi, eşzamanlılık, toplam | 1 sn, 3 sn, 16, 30 sn | AdminServiceEndpoint.cs:44–51 |
| `NodeServiceEndpoint.StartLimit` | 10 sn | NodeServiceEndpoint.cs:22 |
| `Seyir:Namespaces:EnforceTokenNamespace` | `false` | `SeyirNodeOptions.EnforceTokenNamespace`. Açıksa başka namespace'in görev jetonu `InvalidArgument` ile reddedilir; kapalıyken yalnızca sayılır. |
| `Seyir:Port`, `Seyir:InternalPort`, `Seyir:Bind`, `Seyir:StickyExecution`, `Seyir:EagerActivityExecution`, `Seyir:ClusterName` | README "Küme" tablosu | `StickyExecution=false` ise `RespondWorkflowTaskCompleted` sticky kuyruğu yok sayar. `EagerActivityExecution=false` ise eager istekleri yok sayılır, activity'ler normal kuyruktan gider. |

## Testler

| Test | Kapsam |
| --- | --- |
| [tests/Seyir.Sdk.Tests/DotnetSdkTests.cs](../../tests/Seyir.Sdk.Tests/DotnetSdkTests.cs) | Resmî .NET SDK ile uçtan uca: activity, signal, timer, retry, cancel/terminate, continue-as-new, cron, signal-with-start, child, query, update, sticky, local activity, by-id tamamlama, upsert; `Node_service_is_refused_on_the_sdk_port`. |
| [MultiNodeTests.cs](../../tests/Seyir.Sdk.Tests/MultiNodeTests.cs) | İki düğüm: iletim (`Requests_for_a_flow_owned_by_another_node_are_forwarded_to_it`), task queue ve flow farklı düğümlerde, uzak `DescribeTaskQueue`, query, dış signal, reset, devralma, Faz 4 RPC'lerinin sahibi olmayan düğümden çalışması, worker heartbeat kaydı, admin servisi. |
| [NamespaceIsolationTests.cs](../../tests/Seyir.Sdk.Tests/NamespaceIsolationTests.cs) | İki namespace aynı task queue adı ve workflow id ile: poll, describe, list yalıtımı; başka namespace'in jetonu (zorlama açık: `InvalidArgument`, kapalı: yalnızca sayılır), boş namespace'le jeton; update-with-start'ta işlem namespace'i uyuşmazlığı. |
| [tests/Seyir.Architecture.Tests/ApiMetadataTests.cs](../../tests/Seyir.Architecture.Tests/ApiMetadataTests.cs) | Dört servisin her RPC'si `ApiMetadata`'da (fazlası da yok); bilinmeyen metot reddedilir; namespace kapsamlı isteklerde `namespace` alanı ya da bildirilmiş çözümleyici; küme kapsamlıda `namespace` alanı yok; `task_token`'lı istekler = `TaskTokenMethods`. |
| [UpdateWithStartTests.cs](../../tests/Seyir.Sdk.Tests/UpdateWithStartTests.cs) | `ExecuteMultiOperation`: yeni run, UseExisting/Fail, kapanmış run, TerminateExisting, kayıtlı sonuç. |
| [HistoryPagingTests.cs](../../tests/Seyir.Sdk.Tests/HistoryPagingTests.cs) | İleri/ters sayfalar, workflow task geçmiş devamı, bozuk jeton. |
| [AdminServiceTests.cs](../../tests/Seyir.Sdk.Tests/AdminServiceTests.cs) | Ulaşılamayan üye ve başka süreç durumları. |
| [WorkflowDiagnosticsTests.cs](../../tests/Seyir.Sdk.Tests/WorkflowDiagnosticsTests.cs) | Workflow teşhis kuralları (saf) ve gerçek sunucuda timer bekleyen, kapanmış ve olmayan workflow; `MultiNodeTests.Workflow_diagnosis_reads_a_workflow_owned_by_another_node` iletimi. |
| [ClusterDiagnosticsTests.cs](../../tests/Seyir.Sdk.Tests/ClusterDiagnosticsTests.cs) | Yük örnekleyicisi (bu host'un meter'ları, long poll hariç, aralık sıfırlama, 10 dk), küme kuralları (saf) ve gerçek sunucuda `AnalyzeCluster`; `MultiNodeTests.Cluster_analysis_reads_the_load_of_every_node` uzak düğümün yükü. |
| [TaskQueueDiagnosticsTests.cs](../../tests/Seyir.Sdk.Tests/TaskQueueDiagnosticsTests.cs) | Teşhis kuralları (saf) ve gerçek sunucuda worker'sız task queue; `MultiNodeTests.Task_queue_diagnosis_reads_a_lane_owned_by_another_node` uzak bölümü. |
| `TaskQueueTests`, `WorkerHeartbeatTests`, `VisibilityTests`, `NamespaceTests`, `DeleteWorkflowTests`, `ActivityOperationsTests`, `StandaloneActivityTests`, `ScheduleTests`, `StartMetadataTests`, `ClusterInfoTests`, `ClusterFormatTests`, `ResetChildTests`, `ResetUpdateTests`, `TracingTests`, `MetricsTests`, `UiApiTests`, `UiViewTests`, `UiHistoryTests`, `UiScreensTests` | İlgili RPC grupları (Seyir.Sdk.Tests). |
| [tests/Seyir.Engine.Tests/FlowDescriptionTests.cs](../../tests/Seyir.Engine.Tests/FlowDescriptionTests.cs) | `FlowDescription`. |
| `eng/features/`, `eng/python-sdk/` | `temporalio/features` (Python, .NET, Go schedule) ve Python SDK'nın 678 testi Seyir'e karşı (Docker). |

Çalıştırma: `dotnet test tests/Seyir.Sdk.Tests` (PostgreSQL'li iki düğümlü testler Docker/Testcontainers ister);
tek grup için `--filter "FullyQualifiedName~MultiNodeTests"`.

## Değişiklik yaparken dikkat

- **Yeni bir RPC eklemek:** ilgili partial'a `public override` + `RoutedAsync(local, remote)` ekle (flow'a bağlıysa); yerel gövdede
  sıra `Require` → `RealmAsync` → `EngineAsync` → motor işlemi → `FlowCallStatus` eşlemesi. İstemci kimliği üretilecekse
  **yönlendirmeden önce** üret. Hata metinlerini Temporal'ınkiyle aynı tut; SDK'nın tipli istisnası bir ayrıntı mesajı bekliyorsa
  `Detailed`/`AlreadyStarted` kullan. `GetSystemInfo`/`DescribeNamespace` yetenek bayrağı gerekiyorsa aç. Metrik işlem adı
  otomatik (RPC adı). Kümede yeni kalıcı veri yazıyorsa `RequireFormat` ile kapıla. RPC'yi `ApiMetadata`'ya ekle (Temporal
  RPC'si ise `metadata.go`'daki değerle); eklenmezse mimari testi kırılır, yetkilendirme açılınca da RPC reddedilir. İstek
  `task_token` taşıyorsa jetonu `ReadLiveTokenAsync(…, request.Namespace, context)` ile oku ve `TaskTokenMethods`'a ekle.
- **Yeni bir iç servis RPC'si:** node.proto'ya ekle (alan numarası asla yeniden kullanılmaz), `NodeServiceEndpoint`'te `RequireInternal`
  ile başla, sahiplik değilse `Unavailable`; `PeerClients`'te istemci tarafını ve `IsUnreachable` sınıflamasını yaz. Eski düğümler
  `Unimplemented` döner — geçici sayılır, karışık sürümde iş takılmaz ama ilerlemez.
- **Workflow RPC'lerinden sistem flow'larını saklamak:** yeni bir flow türü eklenirse `FlowMachine.IsSystemFlowId`'ye ekle; `ResolveRunAsync`,
  `UpdateExecutionAsync`, `DeleteWorkflowExecution`, `ResetWorkflowExecution` ve `PrepareStartAsync` buna dayanır.
  `QueryWorkflow`/`UpdateWorkflowExecution`/`DescribeWorkflowExecution` bunu `ResolveRunAsync` üzerinden alır.
  `SignalWorkflowExecution` ile `GetWorkflowExecutionHistory`/`Reverse` (sayfa jetonlu istek `ResolveRunAsync`'i atlar) kimliği
  başta kendileri denetler. Yeni bir workflow RPC'si `ResolveRunAsync`/`UpdateExecutionAsync` kullanmıyorsa aynı denetimi yapmalı;
  yoksa çekirdekteki `Stale` (`HasTurns == false`) genel eşlemede `Internal`'a düşer (`5c6a688` öncesi signal'da olduğu gibi).
- `ForwardAsync` hatayı `ex.Status` ile yeniden fırlatır; yerel hatalarda zengin ayrıntı trailer'ı eklemeyi unutmak iletilmiş isteklerde
  de ayrıntının kaybolması demektir (ayrıntı karşı düğümde üretilir, burada yalnızca taşınır).
- `FlowDescription`'a makine nesnesi döndüren yeni alan eklerken paylaşım kuralını (yerinde değiştirme yok) hatırla.
- `TaskToken`'a alan eklemek SDK'yı etkilemez (opak) ama düğümler arası iletimde eski düğümler yeni alanı yok sayar.
- `src/Seyir.Features/README.md`'deki "Desteklenen RPC'ler" tablosu güncel değil; bu sayfadaki tablo koddan çıkarıldı.

## Bilinen eksikler

README "Bilinen eksikler"inden ve koddan bu alana ait olanlar:
- **Güvenlik:** SDK portunda ve iç portta kimlik doğrulama yok, düğümler arası trafik düz metin HTTP/2 (TLS/mTLS sonra). İç servis
  yalnızca iç porttan kabul edilir; iç port güvenlik duvarıyla küme ağına kapatılmalı. Yönetim servisi düğüm adlarını ve iç adresleri gösterir.
  Başka namespace'in görev jetonu varsayılan olarak yalnızca sayılır; `Seyir:Namespaces:EnforceTokenNamespace=true` ile reddedilir.
  `DescribeNamespace` (id ile de) ve `ListNamespaces` her namespace'i gösterir; namespace başına yetki yetkilendirme adımıyla gelecek.
- Uygulanmayan RPC grupları: standalone Nexus işlemleri, worker deployment ve versioning,
  `UpdateWorkflowExecutionOptions`, eski `ListOpen/ListClosed` (bkz. tablo).
- Başlatmada `ContinuedFailure`/`LastCompletionResult`, standalone activity'de `completion_callbacks`,
  Reset'te `PostResetOperations` yok. Turn tamamlamadaki `BinaryChecksum`, `WorkerVersionStamp`, `DeploymentOptions`,
  `VersioningBehavior` yok sayılır. Cancel ve terminate isteklerindeki `links` yok sayılır; `SignalWorkflowExecution` yanıtında `link`,
  signal-with-start yanıtında `signal_link` dönmez.
- Görünürlük sayfa jetonu namespace'e bağlı değil (Temporal'ınki de değil).
- `DescribeTaskQueue`'da backlog yaşı yok; her task queue tek bölüm (`LanePartitions`).
