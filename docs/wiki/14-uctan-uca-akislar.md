# 14 — Uçtan uca akışlar

> Bu sayfa, alan sayfalarında parça parça anlatılan kodu tek bir isteğin gözünden birleştirir. Her adımda kodun
> nerede olduğu verilir; ayrıntı için ilgili alan sayfasına git. Bir hatayı ararken "istek nereden geçiyor?"
> sorusunun cevabı buradadır.

Satır numaraları `2824eae` commit'ine aittir. Kod değiştikçe kayabilir; metot adlarıyla aramak daha
güvenlidir.

## İçindekiler

1. [Sunucu açılışı](#1-sunucu-açılışı)
2. [Her RPC'nin ortak girişi ve yönlendirme](#2-her-rpcnin-ortak-girişi-ve-yönlendirme)
3. [Workflow başlatma](#3-workflow-başlatma)
4. [Turn'ün lane'e gitmesi (dispatch)](#4-turnün-lanee-gitmesi-dispatch)
5. [Worker poll'u ve turn'ün başlatılması](#5-worker-pollu-ve-turnün-başlatılması)
6. [Turn'ün tamamlanması ve komutlar](#6-turnün-tamamlanması-ve-komutlar)
7. [Activity: zamanlama, poll, tamamlama, retry](#7-activity-zamanlama-poll-tamamlama-retry)
8. [Timer](#8-timer)
9. [Signal](#9-signal)
10. [Sonucu bekleme (history long-poll)](#10-sonucu-bekleme-history-long-poll)
11. [Görünürlük: workflow'un listede görünmesi](#11-görünürlük-workflowun-listede-görünmesi)
12. [Continue-as-new](#12-continue-as-new)
13. [Dış signal ve child workflow (relay)](#13-dış-signal-ve-child-workflow-relay)
14. [Boştaki workflow'a update (spekülatif turn)](#14-boştaki-workflowa-update-spekülatif-turn)
15. [Schedule'ın bir workflow başlatması](#15-scheduleın-bir-workflow-başlatması)
16. [Reset](#16-reset)
17. [Retention ve silme](#17-retention-ve-silme)
18. [Düğüm düşmesi ve cell devri](#18-düğüm-düşmesi-ve-cell-devri)

---

## 1. Sunucu açılışı

Ayrıntı: [12](12-host-gozlem-ui.md), [03](03-node-kume.md), [10](10-persistence.md).

```mermaid
sequenceDiagram
    participant P as Program.cs
    participant H as SeyirHost.BuildAsync
    participant M as MigrationRunner
    participant N as SeyirNode (hosted service)
    participant A as MembershipAgent
    P->>H: BuildAsync(args)
    H->>H: yapılandırma ayrıştırma, DI, Kestrel (7233 + iç port)
    alt SQLite veya PostgreSQL
        H->>M: migration (iki geçiş, contract kapısı)
        H->>H: verifySchema temsilcisini hazırla (katıldıktan sonra çalışacak)
    else dışarıdan verilen depo (StoreRegistration, ör. bellek)
        H->>H: format.Observe(kaydın şema sürümü), migration yok
    end
    H->>H: default namespace (EnsureDefaultAsync)
    H->>H: gRPC servislerini eşle (MapGrpcService)
    P->>N: app.RunAsync → ExecuteAsync
    N->>A: üyelik kaydı + heartbeat
    N->>N: VerifySchemaAfterJoin (dış depoda hemen tamamlanır)
    N->>N: MembershipWatch → CellController.Reconcile: halkaya göre cell'leri sahiplen
```

| Adım | Kod |
| --- | --- |
| Giriş | [Program.cs:3](../../src/Seyir.Server/Program.cs#L3) → [`SeyirHost.BuildAsync`](../../src/Seyir.Server/SeyirHost.cs#L230) |
| Store seçimi | [SeyirHost.cs:243](../../src/Seyir.Server/SeyirHost.cs#L282) (`Seyir:Store`: `sqlite` / `postgres` / `mongodb`; ya da dışarıdan `StoreRegistration`) |
| Migration | [SeyirHost.cs:436](../../src/Seyir.Server/SeyirHost.cs#L531) → [`StartMigrationAsync`](../../src/Seyir.Server/SeyirHost.cs#L660), iki geçiş: [SeyirHost.cs:576–611](../../src/Seyir.Server/SeyirHost.cs#L753) |
| Üyelik, şema doğrulama, cell sahiplenme | `BuildAsync` döndükten sonra, `app.RunAsync` ile başlayan hosted service'te: [`SeyirNode.ExecuteAsync`](../../src/Seyir.Features/Node/SeyirNode.cs#L638) (şema doğrulama temsilcisi [SeyirHost.cs:596](../../src/Seyir.Server/SeyirHost.cs#L700)) |
| Kapanışta boşaltma | `BeginDrain` → `ApplicationStopping` ([SeyirHost.cs:439](../../src/Seyir.Server/SeyirHost.cs#L534)) |
| Default namespace | [SeyirHost.cs:447](../../src/Seyir.Server/SeyirHost.cs#L545) |
| Servis eşlemeleri | [SeyirHost.cs:403–392](../../src/Seyir.Server/SeyirHost.cs#L554) |

Dışarıdan verilen depo (`StoreRegistration`) yalnızca test ve yük sunucuları içindir; üretim `Program.cs` vermez. Tek kullanıcısı `bench/Seyir.MemoryServer`: bellek içi depo, tek düğüm (`Seyir:Address` reddedilir), veriler süreç bitince kaybolur. Bu yolda migration ve şema izleyicisi çalışmaz, `ClusterFormat` kaydın bildirdiği şema sürümüyle (PostgreSQL şemasının son sürümü) açılır, üyelik sonrası doğrulama hemen tamamlanır; diğer açılış adımları aynıdır ([SeyirHost.cs:227](../../src/Seyir.Server/SeyirHost.cs#L266), [L425](../../src/Seyir.Server/SeyirHost.cs#L525)).

## 2. Her RPC'nin ortak girişi ve yönlendirme

Ayrıntı: [11](11-api.md), [03](03-node-kume.md).

SDK herhangi bir düğüme bağlanabilir. Flow'a bağlı her RPC'de handler'ın **ilk işi** motoru bulmaktır. Cell başka
düğümdeyse istek, hiçbir yerel yan etki oluşmadan, olduğu gibi sahibine iletilir.

```mermaid
sequenceDiagram
    participant SDK
    participant TI as TelemetryInterceptor
    participant E as WorkflowServiceEndpoint (düğüm A)
    participant SN as SeyirNode
    participant PC as PeerClients
    participant B as Düğüm B (iç port)
    SDK->>TI: RPC
    TI->>E: handler (span + metrik)
    E->>SN: EngineForAsync(realm, flowId)
    alt cell bu düğümde
        SN-->>E: FlowEngine
        E->>E: yerel işlem
    else cell B'de
        SN-->>E: CellNotOwnedException(OwnerAddress)
        E->>E: ForwardToOwnerException
        E->>PC: ForwardAsync(adres, aynı istek)
        PC->>B: aynı RPC + "iletildi" işareti
        B-->>SDK: yanıt / hata (ayrıntılarıyla)
    end
```

| Adım | Kod |
| --- | --- |
| Telemetri girişi | [`TelemetryInterceptor.UnaryServerHandler`](../../src/Seyir.Server/TelemetryInterceptor.cs#L30) |
| Motoru bul | [`EngineAsync`](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L1548) → [`SeyirNode.EngineForAsync`](../../src/Seyir.Features/Node/SeyirNode.cs#L597) |
| Yerel ya da ilet | [`RoutedAsync`](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L1573) → [`PeerClients.ForwardAsync`](../../src/Seyir.Features/WorkflowApi/PeerClients.cs#L153) |
| Döngü koruması | [`PeerClients.IsForwarded`](../../src/Seyir.Features/WorkflowApi/PeerClients.cs#L85): iletilmiş istek bir daha iletilmez |
| İstemci tarafı span | [`TracingClientInterceptor`](../../src/Seyir.Server/TracingClientInterceptor.cs#L16) |

Karşı düğüm iletilen isteği iç porttan alır ve aynı handler'ı çalıştırır. Metriklerde istek bir kez `frontend`,
bir kez de `history` olarak görünür ([12](12-host-gozlem-ui.md)). Sahip bilinmiyorsa ya da düğüm kapanıyorsa
istemci `Unavailable` alır ve yeniden dener.

## 3. Workflow başlatma

Ayrıntı: [05 §4.2](05-flow-cekirdek.md), [04](04-cell-kuyruklar.md).

```mermaid
sequenceDiagram
    participant E as WorkflowServiceEndpoint
    participant FE as FlowEngine
    participant FM as FlowMachine
    participant CC as CellContext
    participant FS as IFlowStore
    E->>E: RequestId yoksa üret (iletimden önce)
    E->>FE: StartAsync(FlowStartRequest)
    FE->>FE: DecideStartAsync (reuse/conflict politikası, current run)
    FE->>FM: Start(...) → Started + WorkflowTaskScheduled olayları
    FE->>CC: BeginWriteAsync (yazı bileti, task ID'leri, epoch)
    FE->>FE: journal düğümlerini hazırla (AddJournalAppends)
    FE->>FS: CreateAsync: journal düğümleri + flow kaydı + current + parçalar + Dispatch/Alarm/Catalog görevleri (tek transaction, epoch koşullu)
    FE->>CC: CompleteWriteAsync, NoteQueued, AfterWrite → işleyicileri uyandır
    FE-->>E: RunId
```

| Adım | Kod |
| --- | --- |
| RPC | [`StartWorkflowExecution`](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L100) |
| Motor | [`FlowEngine.StartAsync`](../../src/Seyir.Core/Flows/FlowEngine.cs#L585) → `DecideStartAsync` (L506) → `TryCreateAsync` (L669) |
| Makine | [`FlowMachine.Start`](../../src/Seyir.Core/Flows/FlowMachine.cs#L546) |
| Yazı | [`TryWriteNewAsync`](../../src/Seyir.Core/Flows/FlowEngine.cs#L866) → [`CellContext.BeginWriteAsync`](../../src/Seyir.Core/Cells/CellContext.cs#L242) → `IFlowStore.CreateAsync` ([FlowEngine.cs:824](../../src/Seyir.Core/Flows/FlowEngine.cs#L894)) → [`CompleteWriteAsync`](../../src/Seyir.Core/Cells/CellContext.cs#L312) |

Önemli noktalar:

- **Transactional outbox:** Dispatch, Alarm, Catalog ve Relay görevleri flow kaydıyla **aynı transaction'da** yazılır.
  Ya hepsi olur ya hiçbiri. İş kaybolmaz; en az bir kez işlenir.
- **Journal aynı transaction'da:** olaylar flow kaydıyla birlikte commit edilir (başlatma başına tek commit, PostgreSQL'de
  tek WAL fsync'i). Flow yazısı düşerse journal düğümü de kalmaz. Eski sürümlerden kalmış sahipsiz düğümleri okuyucu
  zinciri izleyerek atlar, temizleyici siler ([05](05-flow-cekirdek.md), [10](10-persistence.md)).
- **Epoch:** yazı, cell'in kira satırındaki epoch tutmazsa reddedilir. Böylece eski sahip yazamaz ([04](04-cell-kuyruklar.md)).
- **Eager başlatma:** `RequestEagerExecution` istenmişse (start delay ve cron yoksa) ilk turn aynı yazıda başlatılır ve yanıtta döner. Bu durumda
  dispatch/poll adımları atlanır.

## 4. Turn'ün lane'e gitmesi (dispatch)

Ayrıntı: [04](04-cell-kuyruklar.md), [07](07-lanes-workers.md), [03](03-node-kume.md).

```mermaid
sequenceDiagram
    participant DP as DispatchProcessor (cell sahibi)
    participant RS as RoutedDispatchSink
    participant PC as PeerClients
    participant NS as NodeServiceEndpoint (lane sahibi)
    participant L as Lane
    DP->>DP: dispatch kuyruğundan sayfa oku (okuma sınırı)
    DP->>RS: DispatchAsync(DispatchRecord)
    alt lane bu düğümde
        RS->>L: OfferAsync
    else lane başka düğümde
        RS->>PC: OfferAsync
        PC->>NS: OfferTask
        NS->>L: OfferAsync
    end
    alt bekleyen poller var (sync match)
        L->>L: FlowTaskStarter ile flow'da "started" yap, poller'a ver
    else poller yok
        L->>L: backlog'a toplu ekle (ILaneStore.AppendAsync)
    end
    DP->>DP: işlenen aralığı (ertelenmiş, birleştirilmiş) sil
```

| Adım | Kod |
| --- | --- |
| İşleyici | [`DispatchProcessor`](../../src/Seyir.Core/Queues/QueueProcessors.cs#L180) (`DispatchAsync` L167) |
| Yönlendirme | [`RoutedDispatchSink.DispatchAsync`](../../src/Seyir.Features/Node/LaneRouting.cs#L70) |
| Uzak teklif | [`PeerClients.OfferAsync`](../../src/Seyir.Features/WorkflowApi/PeerClients.cs#L202) → [`NodeServiceEndpoint.OfferTask`](../../src/Seyir.Features/WorkflowApi/NodeServiceEndpoint.cs#L24) |
| Lane | [`Lane.OfferAsync`](../../src/Seyir.Core/Lanes/Lane.cs#L528), backlog yazısı [Lane.cs:876](../../src/Seyir.Core/Lanes/Lane.cs#L1023) |

Lane sahibine ulaşılamazsa iş, run'ın kaydına bir alarmla ertelenir ve geri çekilmeyle yeniden dağıtılır
(`FlowMachine.DeferDispatch`, [06](06-flow-ozellikler.md)). Böylece cell'in diğer task queue'lara giden işleri
beklemez. `LaneBusyException` (geri basınç) ile `LaneUnavailableException` farklı ele alınır ([07](07-lanes-workers.md)).

## 5. Worker poll'u ve turn'ün başlatılması

Ayrıntı: [07](07-lanes-workers.md), [05 §4.3](05-flow-cekirdek.md).

```mermaid
sequenceDiagram
    participant W as Worker
    participant E as WorkflowServiceEndpoint
    participant L as Lane (lane sahibi)
    participant TS as FlowTaskStarter
    participant FE as FlowEngine (cell sahibi)
    W->>E: PollWorkflowTaskQueue
    E->>E: PollLaneAsync: lane sahibi değilse sahibine ilet
    E->>L: PollAsync(timeout)
    L->>L: backlog'dan oku ya da Waiter olarak bekle
    L->>TS: TryStartAsync(record, poll)
    alt flow'un cell'i bu düğümde
        TS->>FE: UpdateAsync(RecordTurnStarted)
    else başka düğümde
        TS->>FE: PeerClients.StartAsync → NodeService.StartTask
    end
    FE-->>TS: StartedTurn (bayatsa null)
    TS->>FE: history sayfası oku (sticky ise yalnızca yeniler)
    L-->>E: StartedTurn
    E-->>W: PollWorkflowTaskQueueResponse (TaskToken, history)
```

| Adım | Kod |
| --- | --- |
| RPC | [`PollWorkflowTaskQueue`](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L601) → `PollLaneAsync` (L1237) → `PollAsync` (L1270) |
| Lane sahibi | [`SeyirNode.RouteLane`](../../src/Seyir.Features/Node/SeyirNode.cs#L512) |
| Lane | [`Lane.PollAsync`](../../src/Seyir.Core/Lanes/Lane.cs#L683) |
| Başlatıcı | [`FlowTaskStarter.TryStartAsync`](../../src/Seyir.Core/Lanes/FlowTaskStarter.cs#L67) → `StartTurnAsync` (L98) |
| Uzak flow | [`PeerClients.StartAsync`](../../src/Seyir.Features/WorkflowApi/PeerClients.cs#L229) → [`NodeServiceEndpoint.StartTask`](../../src/Seyir.Features/WorkflowApi/NodeServiceEndpoint.cs#L68) |
| Makine | [`FlowMachine.RecordTurnStarted`](../../src/Seyir.Core/Flows/FlowMachine.cs#L749) |
| History | `ReadHistoryPageAsync` ([FlowEngine.cs:268](../../src/Seyir.Core/Flows/FlowEngine.cs#L297)) |

**Neden iş kaybolmaz, neden iki kez verilmez?** Lane işi **en az bir kez** yazar ve teslim eder. Flow ise turn'ü
**en çok bir kez** başlatır, çünkü `RecordTurnStarted` turn'ün hâlâ beklediğini ve poll'un `RequestId`'sini denetler.
Çift yazılan, yeniden okunan ya da bayatlamış bir iş başlatma sırasında bayat çıkar (`null`); lane onu siler ve
poller boş döner. SDK hemen yeniden poll eder ([07](07-lanes-workers.md)).

Görev jetonu (`protos/seyir/wire/v1/task_token.proto`) flow'u, olay kimliğini ve başlama zamanını taşır. Worker'ın
sonraki `Respond*` çağrıları bu jetonla doğru cell'e yönlenir.

## 6. Turn'ün tamamlanması ve komutlar

Ayrıntı: [05 §4.3–4.5](05-flow-cekirdek.md), [06](06-flow-ozellikler.md).

| Adım | Kod |
| --- | --- |
| RPC | [`RespondWorkflowTaskCompleted`](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L717): jetonu oku, sticky kuyruğu al, search attribute şeması ve hedef realm'leri çöz |
| Motor | [`FlowEngine.CompleteTurnAsync`](../../src/Seyir.Core/Flows/FlowEngine.cs#L1286) |
| Makine | [`FlowMachine.CompleteTurn`](../../src/Seyir.Core/Flows/FlowMachine.cs#L828): komutları doğrula (`ValidateCommand`), uygula (`ApplyCommandCore`), gelen kutusunu boşalt |
| Yazı | `WriteAsync` ([FlowEngine.cs:1605](../../src/Seyir.Core/Flows/FlowEngine.cs#L1694)) |

`CompleteTurn` bir transaction'ın içinde şunları üretir:

- `WorkflowTaskCompleted` ve her komutun olayı (`ActivityTaskScheduled`, `TimerStarted`,
  `WorkflowExecutionCompleted`…)
- Kuyruk görevleri: step için Dispatch, timer ve zaman aşımı için Alarm, dış işler için Relay, görünürlük değiştiyse Catalog
- Turn sürerken gelen kutusunda (inbox) biriken olaylar. Bunlar varsa yeni bir turn zamanlanır.
- `ReturnNewTurn` istendiyse ve yeni turn hemen açılabiliyorsa, turn aynı yazıda başlatılır ve yanıtta döner
  (`InlineTurn`). Worker poll etmeden devam eder.

Komutlar reddedilirse `WorkflowTaskFailed` yazılır. Temporal'ın "transient workflow task" optimizasyonu yoktur;
başarısız her turn history'ye girer ([05](05-flow-cekirdek.md)).

## 7. Activity: zamanlama, poll, tamamlama, retry

Ayrıntı: [05 §4.6](05-flow-cekirdek.md), [06](06-flow-ozellikler.md) (step operasyonları).

```mermaid
sequenceDiagram
    participant FM as FlowMachine
    participant Q as Dispatch / Alarm kuyruğu
    participant L as Lane
    participant W as Worker
    participant E as Endpoint
    FM->>Q: ScheduleActivityTask → ActivityTaskScheduled + Dispatch(step) + Alarm(timeout'lar)
    Q->>L: dispatch (bölüm 4)
    W->>L: PollActivityTaskQueue
    L->>FM: RecordStepStarted (journal'a YAZILMAZ, step kaydı güncellenir)
    L-->>W: activity task
    alt başarı
        W->>E: RespondActivityTaskCompleted
        E->>FM: CompleteStep → ActivityTaskStarted + ActivityTaskCompleted + yeni turn
    else hata, retry var
        W->>E: RespondActivityTaskFailed
        E->>FM: FailStep → yalnızca step parçası + StepRetry alarmı
        Q->>FM: alarm ateşlenir → yeniden dispatch
    else zaman aşımı
        Q->>FM: FireAlarm (StartToClose/Heartbeat/...) → retry ya da ActivityTaskTimedOut
    end
```

**Eager activity:** worker `ScheduleActivityTask`'ta `request_eager_execution` istediyse, step run'ın kendi task
queue'suna gidiyorsa ve `Seyir:EagerActivityExecution` açıksa (varsayılan) yukarıdaki dispatch, lane ve poll adımları
atlanır: `CompleteTurn` step'i aynı yazıda başlatır (`StartEagerSteps`, [05 §4.3](05-flow-cekirdek.md)) ve
`RespondWorkflowTaskCompleted` cevabı activity task'ını `activity_tasks` alanında taşır. Tamamlama ve retry aynıdır;
yeniden denemeler her zaman normal kuyruktan gider.

| Adım | Kod |
| --- | --- |
| Başlatma | `FlowTaskStarter.StartStepAsync` → [`RecordStepStarted`](../../src/Seyir.Core/Flows/FlowMachine.cs#L982) |
| Poll RPC | [`PollActivityTaskQueue`](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L810) |
| Tamamlama | [`RespondActivityTaskCompleted`](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L861) → `UpdateStepAsync` → [`CompleteStep`](../../src/Seyir.Core/Flows/FlowMachine.cs#L1032) |
| Hata | [`FailStep`](../../src/Seyir.Core/Flows/FlowMachine.cs#L1050) |

`ActivityTaskStarted` olayı sonuç olayıyla birlikte yazılır. Ara denemeler history'ye girmez (Temporal ile aynı).
Heartbeat, step'in input'unu yeniden yazmaz; input ayrı bir parçada tutulur ([05](05-flow-cekirdek.md),
[10](10-persistence.md)).

## 8. Timer

Ayrıntı: [04](04-cell-kuyruklar.md), [05 §4.7](05-flow-cekirdek.md).

| Adım | Kod |
| --- | --- |
| Komut | [`StartTimer`](../../src/Seyir.Core/Flows/FlowMachine.cs#L3940) → `TimerStarted` + Alarm görevi (`fire_at`) |
| İşleyici | [`AlarmProcessor`](../../src/Seyir.Core/Queues/QueueProcessors.cs#L586): zamanı gelen alarmları `(fire_at, task_id)` sırasıyla okur. Sıradaki alarmın zamanını bellekte izler; o zamana kadar veritabanına bakmaz ([04](04-cell-kuyruklar.md)) |
| Handler | [`FlowAlarmHandler.HandleAsync`](../../src/Seyir.Core/Queues/QueueProcessors.cs#L1565) → `engine.UpdateAsync(machine.FireAlarm)` |
| Makine | [`FireAlarm`](../../src/Seyir.Core/Flows/FlowMachine.cs#L1368) → `FireUserTimer` → `AddExternal` → `TimerFired` + yeni turn |

İptal edilen timer'ın alarmı kuyruktan silinmez. Ateşlendiğinde kendini bayat bulur (olay kimliği/zaman karşılaştırması)
ve "işlendi" sayılır. Bütün alarm türleri bu kurala uyar ([05 §9](05-flow-cekirdek.md)).

## 9. Signal

| Adım | Kod |
| --- | --- |
| RPC | [`SignalWorkflowExecution`](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L384) → `RoutedAsync` (bölüm 2) |
| Makine | [`FlowMachine.Signal`](../../src/Seyir.Core/Flows/FlowMachine.cs#L1170): `RequestId` ile tekilleştirme, sınırlar |
| Olay | Turn çalışmıyorsa `WorkflowExecutionSignaled` hemen yazılır ve turn zamanlanır. Çalışıyorsa olay gelen kutusuna (inbox) girer ve turn bitince yazılır. Run bir workflow kuralıyla durduruluyorsa olay yazılır ama turn kural kalkana kadar ertelenir ([18](18-workflow-kurallari.md)). |

## 10. Sonucu bekleme (history long-poll)

SDK'nın `GetResultAsync`'i `GetWorkflowExecutionHistory`'yi `WaitNewEvent=true` ve `HistoryEventFilterType=CloseEvent`
ile çağırır.

| Adım | Kod |
| --- | --- |
| RPC | [`GetWorkflowExecutionHistory`](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L934), kapanış olayı ve bekleme: L853–979 |
| Motor | `WatchChange` / `WatchClose`: makinenin değişikliğinde uyanan bekleyiciler ([05 §4.12](05-flow-cekirdek.md)) |

Bekleme bellektedir. Cell başka düğüme geçerse istemci yeniden dener ve yeni sahibe yönlenir.

## 11. Görünürlük: workflow'un listede görünmesi

Ayrıntı: [08](08-gorunurluk-namespace.md), [10](10-persistence.md).

1. Görünürlüğü etkileyen her değişiklikte (başlama, kapanma, search attribute ya da memo değişimi) makine
   `_catalogChanged` işaretini koyar ([FlowMachine.cs:686](../../src/Seyir.Core/Flows/FlowMachine.cs#L703)).
2. `TakeChanges` yazıya **veri taşımayan** tek bir Catalog görevi ekler ([FlowMachine.cs:1374](../../src/Seyir.Core/Flows/FlowMachine.cs#L1412)).
3. [`CatalogProcessor`](../../src/Seyir.Core/Queues/QueueProcessors.cs#L392) → [`FlowCatalogHandler.HandleAsync`](../../src/Seyir.Core/Queues/QueueProcessors.cs#L2241)
   run'ın **o anki** durumunu okur, `CatalogEntries.Of` ile kayıt üretir ve sürüm korumalı yazar. Sayfanın farklı run'ları
   önce `PrepareAsync`'te tek commit'te yazılır (`ICatalogStore.UpsertManyAsync`); task başına yol yalnızca yazılmamış
   sürümü `UpsertAsync` ile yazar. Okuma bildirimden sonra 150 ms bekler (`CatalogLinger`). Geç işlenen eski bir görev
   yeni kaydı ezmez.
4. Sorgu: [`ListWorkflowExecutions`](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Visibility.cs#L24) →
   [`VisibilityQueries.Parse`](../../src/Seyir.Core/Visibility/VisibilityQuery.cs#L168) → `QueryParser` →
   `CatalogFilter` ağacı → adapter'ın SQL çevirmeni.

Bu yüzden listeye yansıma eşzamansızdır ve kısa bir gecikme olur.

## 12. Continue-as-new

| Adım | Kod |
| --- | --- |
| Komut | [`ContinueAsNew`](../../src/Seyir.Core/Flows/FlowMachine.cs#L3582) |
| Ardıl kurulumu | `UpdateAsync` içinde ([FlowEngine.cs:904–857](../../src/Seyir.Core/Flows/FlowEngine.cs#L982)) |
| Tek yazı | `WriteAsync` `NewRun` dalı ([FlowEngine.cs:1639–1604](../../src/Seyir.Core/Flows/FlowEngine.cs#L1730)): kapanan run ve ardılı aynı transaction'da |

Retry ve cron ardılları da aynı yolu kullanır. Sıkı continue-as-new döngüsüne karşı ardılın ilk turn'ü, ömrü 1 sn'den
kısaysa bekletilir ([05 §4.10](05-flow-cekirdek.md)).

## 13. Dış signal ve child workflow (relay)

Ayrıntı: [06](06-flow-ozellikler.md) (Relay), [04](04-cell-kuyruklar.md).

```mermaid
sequenceDiagram
    participant S as Kaynak FlowMachine
    participant RP as RelayProcessor / FlowRelayHandler
    participant SN as SeyirNode / PeerClients
    participant T as RelayTarget (hedef cell)
    S->>S: SignalExternal / StartChild → AddLink + Relay görevi
    RP->>RP: bağlantıyı oku
    RP->>SN: DeliverAsync (hedef başka düğümdeyse NodeService.Deliver)
    SN->>T: ApplyAsync (istek kimliği "{runId}:{initiatedEventId}" ile tekilleştirme)
    T-->>RP: sonuç
    RP->>S: RecordLinkOutcome → ExternalWorkflowExecutionSignaled / ChildWorkflowExecutionStarted ...
```

| Adım | Kod |
| --- | --- |
| Komut | `SignalExternal` ([FlowMachine.cs:1897](../../src/Seyir.Core/Flows/FlowMachine.cs#L1950)) → `AddLink` (L1953) |
| Handler | [`FlowRelayHandler.HandleAsync`](../../src/Seyir.Core/Queues/QueueProcessors.cs#L1713) |
| Taşıma | [`SeyirNode.DeliverAsync`](../../src/Seyir.Features/Node/SeyirNode.cs#L682) → `PeerClients.DeliverAsync` → [`NodeServiceEndpoint.Deliver`](../../src/Seyir.Features/WorkflowApi/NodeServiceEndpoint.cs#L111) |
| Hedef | [`RelayTarget.ApplyAsync`](../../src/Seyir.Core/Flows/FlowRelay.cs#L39) |
| Sonuç | `RecordLinkOutcome` ([FlowMachine.cs:1941](../../src/Seyir.Core/Flows/FlowMachine.cs#L1996)) |

Child zinciri kapanınca `AddCloseLink` bir kapanış bağlantısı ekler. Relay bunu ebeveyne iletir ve ebeveyne
`ChildWorkflowExecutionCompleted` vb. yazılır. Ebeveyn kapanırsa child'lara `ParentClosePolicy` uygulanır
(`CloseAsync`, [06](06-flow-ozellikler.md)).

**Eşzamansız Nexus işlemi** aynı relay yolunu ters yönde kullanır: handler'ın başlattığı workflow bitince kapanış yazısı geri çağrının
relay task'ını da ekler, `FlowRelayHandler.HandleCallbackAsync` sonucu çağıranın bekleyen işlemine teslim eder. Sıra diyagramı: [19](19-nexus.md) §5.2.

## 14. Boştaki workflow'a update (spekülatif turn)

Ayrıntı: [06](06-flow-ozellikler.md) (Update, Speculative).

1. [`UpdateWorkflowExecution`](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Update.cs#L23) →
   [`FlowEngine.AdmitUpdateAsync`](../../src/Seyir.Core/Flows/FlowEngine.cs#L1346): update **bellekte** `FlowUpdates`'e kabul edilir.
2. Bekleyen turn yoksa `RequestTurnForUpdate` ([FlowMachine.Updates.cs:66](../../src/Seyir.Core/Flows/FlowMachine.Updates.cs#L66))
   → `OpenSpeculative` ([FlowMachine.Speculative.cs:112](../../src/Seyir.Core/Flows/FlowMachine.Speculative.cs#L112)):
   yalnızca bellekte duran, olayları yazılmayan bir turn açılır.
3. Spekülatif turn doğrudan lane'e gönderilir (`ScheduleSpeculative`/`DirectDispatch`, [FlowEngine.cs:1048](../../src/Seyir.Core/Flows/FlowEngine.cs#L1126)).
4. Worker turn'ü alır. `FlowTaskStarter` sentezlenmiş `Scheduled`/`Started` olaylarını ve update mesajlarını ekler.
5. `CompleteTurnAsync`: worker yalnızca reddettiyse turn atılır (`TryDiscardSpeculative`) ve history'de iz kalmaz.
   Kabul, komut ya da araya giren olay varsa turn `Materialize` edilip normal turn olarak yazılır. Sonuçlar
   bekleyenlere `FlowUpdates.ApplyTurn` ile verilir.

Kabul edilmemiş update'ler ve spekülatif turn düğüm çökünce kaybolur. İstemci `Unavailable` alır ve yeniden dener.

## 15. Schedule'ın bir workflow başlatması

Ayrıntı: [09](09-schedule.md).

| Adım | Kod |
| --- | --- |
| Oluşturma | `CreateSchedule` ([Schedules.cs:33](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Schedules.cs#L33)) → `StartSchedule` ([FlowMachine.Schedule.cs:141](../../src/Seyir.Core/Flows/FlowMachine.Schedule.cs#L141)): turn'süz flow, `ScheduleWake` alarmı |
| Uyanma | `FireScheduleWake` (L209) → `ProcessSchedule` (L221) → `ProcessBuffer` (L331, örtüşme politikaları) |
| Başlatma | `StartScheduledWorkflow` (L429) → olaysız (negatif kimlikli) relay bağlantısı → `FlowRelayHandler` → [`RelayTarget.StartScheduledAsync`](../../src/Seyir.Core/Flows/FlowRelay.cs#L210) → `RecordScheduledStart` (L531) |
| Kapanış bildirimi | Workflow zinciri biter → `AddCloseLink` (close watcher) → `CloseAsync` → `RecordWatchedClosed` (L591) |

## 16. Reset

Ayrıntı: [06](06-flow-ozellikler.md) (Reset, Rebuild).

1. `ResetWorkflowExecution` ([WorkflowServiceEndpoint.cs:488](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L494)) →
   [`FlowEngine.ResetAsync`](../../src/Seyir.Core/Flows/FlowEngine.Reset.cs#L35).
2. Yeni run'ın durumu, base run'ın journal'ından reset noktasına kadar **kilit dışında** yeniden kurulur
   (`FlowMachine.Rebuild`, [FlowMachine.Rebuild.cs:38](../../src/Seyir.Core/Flows/FlowMachine.Rebuild.cs#L38)). Journal dalı
   o noktada çatallanır; olaylar kopyalanmaz.
3. Kilit altında `CompleteReset` / `TerminateForReset` ([FlowMachine.Reset.cs:39, 120](../../src/Seyir.Core/Flows/FlowMachine.Reset.cs#L39))
   çalışır. Güncel run sonlandırılır, yeni run tek yazıda doğar, signal'lar ve update'ler yeniden uygulanır.
4. Kilit dışındaki kurulumla yarış, işlem içinde journal ucunun değişip değişmediğine bakılarak yakalanır ve yeniden denenir.

## 17. Retention ve silme

Ayrıntı: [08](08-gorunurluk-namespace.md), [05](05-flow-cekirdek.md).

1. Run kapanırken aynı yazıda `kapanış + namespace saklama süresi` zamanlı silme alarmı kurulur
   (`AddRetentionAlarm`, [FlowMachine.cs:4049](../../src/Seyir.Core/Flows/FlowMachine.cs#L4106)).
2. Alarm ateşlenince [`FlowEngine.DeleteRunAsync`](../../src/Seyir.Core/Flows/FlowEngine.cs#L1837) kapanış işlerine
   (ebeveyne bildirim, child politikası) bakar. Bitmemişlerse `Busy` döner ve silme ertelenir (`FlowAlarmHandler.DeletionRetryDelay`, 1 dk).
   Bitmişse durumu ve current işaretçisini siler; görünürlük kaydının silinmesi aynı yazıda Catalog görevi olarak kuyruğa girer.
3. Journal ağacı sınırlı transaction'larla ayrıca silinir. Büyük ağacın kalanı için yeni bir alarm kurulur, böylece
   alarm kuyruğu tıkanmaz. Reset run'ları ağacı paylaştığı için ağaç, onu kullanan son run silinince gider.
4. Namespace silme: `OperatorServiceEndpoint.DeleteNamespace` → `NamespaceRegistry.DeleteAsync` →
   [`NamespacePurger.TickAsync`](../../src/Seyir.Features/Node/NamespacePurger.cs#L80): her cell'de realm kapatılır,
   run'lar partilerle silinir ([03](03-node-kume.md), [08](08-gorunurluk-namespace.md)).

## 18. Düğüm düşmesi ve cell devri

Ayrıntı: [03](03-node-kume.md), [04](04-cell-kuyruklar.md).

```mermaid
sequenceDiagram
    participant A as Düğüm A (çöktü)
    participant DB as Store
    participant B as Düğüm B
    A--xDB: heartbeat kesildi
    B->>DB: MembershipAgent.BeatAsync: canlı üyeleri oku (DB saatiyle TTL)
    B->>B: MembershipWatch → halka değişti → CellController.Reconcile
    B->>DB: CellContext.AcquireAsync: epoch + 1 (A fence'lendi)
    B->>DB: kuyrukları QueueKey.Min'den zorunlu okumayla baştan oku
    Note over B: silinmemiş görev = işlenmemiş görev. Hepsi yeniden işlenir (handler'lar idempotent)
    A--xDB: (A geri dönüp yazmaya çalışırsa) epoch tutmaz → reddedilir
```

| Adım | Kod |
| --- | --- |
| Üyelik | [`MembershipAgent.BeatAsync`](../../src/Seyir.Cluster/Membership/MembershipAgent.cs#L150) |
| Değişim izleme | `MembershipWatch` ([LaneRouting.cs:157](../../src/Seyir.Features/Node/LaneRouting.cs#L163)) |
| Uzlaştırma | [`CellController.Reconcile`](../../src/Seyir.Features/Node/CellController.cs#L55) → `CellHost.RunAsync`/`AcquireAsync` ([CellHost.cs:94, 139](../../src/Seyir.Features/Node/CellHost.cs#L100)) |
| Kira | [`CellContext.AcquireAsync`](../../src/Seyir.Core/Cells/CellContext.cs#L219) |
| Kuyrukları baştan okuma | `CellHost.RunOwnedAsync` ([CellHost.cs:176](../../src/Seyir.Features/Node/CellHost.cs#L184)) → `ImmediateQueueLoop.RunAsync` ([QueueProcessors.cs:430](../../src/Seyir.Core/Queues/QueueProcessors.cs#L480)) |

Önemli:

- **Cell kirasının süresi yoktur** ve düzenli olarak yenilenmez. Canlılık üyelik TTL'iyle izlenir. Devralan düğüm,
  eski sahibin rızasını beklemeden epoch'u bir artırır.
- **Ack seviyesi saklanmaz:** işlenen görevler silinir, okuma konumu yalnızca bellektedir.
- Bellekteki şeyler kaybolur: bekleyen query'ler, kabul edilmemiş update'ler, spekülatif turn'ler, sticky kuyruklar
  ve worker heartbeat kayıtları. İstemciler `Unavailable` alıp yeniden dener. Sticky işler, sticky süresi dolunca
  normal kuyruğa geçer.
- Düzgün kapanışta (`BeginDrain`) önce cell'ler süreç içinde durdurulur (`CellContext.DisposeAsync` veritabanına
  yazmaz), ardından üyelik kaydı silinir (`LeaveAsync`). Devri TTL'i beklemeden hızlandıran şey bu silmedir.
