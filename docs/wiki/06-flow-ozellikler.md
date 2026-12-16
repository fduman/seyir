# 06 — Flow özellikleri: update, sticky, reset, standalone activity, step operasyonları, dispatch retry, relay, cron, workflow duraklatma

## Özet

Bu sayfa `FlowMachine`'in (Temporal: mutable state + komut işleyici) çekirdeğin üstüne eklenen özellik partial'larını ve
onlara eşlik eden yardımcı sınıfları anlatır. Çekirdek durum makinesi, `FlowEngine`'in kilit/yazı döngüsü ve journal
okuma [05-flow-cekirdek.md](05-flow-cekirdek.md) sayfasında; burada yalnızca bu özellikleri anlamaya yetecek kadarı tekrar
edilir. Özelliklerin hepsi aynı kurala uyar: `FlowMachine` saf ve tek yazarlıdır, saat dışarıdan verilir, değişiklikler
`TakeChanges` ile alınıp `FlowEngine` tarafından tek yazıda (journal düğümü + flow parçaları + kuyruk görevleri) commit
edilir. Bellekte kalan (kalıcı olmayan) parçalar — kabul edilmemiş update'ler, spekülatif turn, sticky sıfırlaması — bu
sayfada ayrıca işaretlenmiştir; kalıcılık sınırının nerede olduğu bu özelliklerin en çok tuzak içeren yanıdır.

> **Önce bilinmesi gerekenler (Temporal kavramları, kısa)**
> - **History / event (Seyir: Journal):** Her workflow çalıştırmasının (run) değişmez olay listesi. SDK workflow kodunu bu
>   listeyi baştan oynatarak (replay) yeniden kurar; sunucu da kendi durumunu bu olaylardan türetebilir.
> - **Workflow task (Seyir: Turn):** Sunucunun worker'a "yeni olaylar var, workflow kodunu ilerlet" dediği iş birimi.
>   Worker task'ı *poll* ile alır (`PollWorkflowTaskQueue`), kodu çalıştırır ve **command**'lar (activity zamanla, timer kur,
>   tamamla…) ile cevap verir (`RespondWorkflowTaskCompleted`). Olaylar: `WorkflowTaskScheduled` → `Started` →
>   `Completed`/`Failed`/`TimedOut`.
> - **Activity (Seyir: Step):** Workflow'un dış dünyaya yan etkili iş yaptığı birim; worker ayrı bir *activity task*
>   olarak poll eder. Retry politikası (deneme sayısı, geri çekilme) ve dört zaman aşımı (ScheduleToStart, StartToClose,
>   ScheduleToClose, Heartbeat) sunucuda uygulanır. *Heartbeat*: uzun activity'nin "yaşıyorum" bildirimi; cevabında sunucu
>   iptal/duraklatma gibi işaretler döner.
> - **Task queue (Seyir: Lane):** Worker'ların poll ettiği adlandırılmış kuyruk. Bkz. [07-lanes-workers.md](07-lanes-workers.md).
> - **Signal:** Dışarıdan çalışan workflow'a gönderilen, sonucu beklenmeyen tek yönlü mesaj (`WorkflowExecutionSignaled`
>   olayı). **Query:** Durumu değiştirmeyen okuma. **Update:** Durumu değiştirebilen, çağıranın sonucunu beklediği
>   istek-yanıt (aşağıda ayrıntılı).
> - **Continue-as-new:** Workflow'un kendi run'ını kapatıp aynı workflow ID ile temiz geçmişli yeni bir run başlatması
>   (geçmiş sınırına takılmamak için). Run'lar bir *zincir* oluşturur; zincirin ilk run'ı `FirstRunId`.
> - **Child workflow:** Bir workflow'un başlattığı başka workflow; kapanınca ebeveynine bildirilir, ebeveyn kapanınca
>   `ParentClosePolicy` (Terminate/RequestCancel/Abandon) uygulanır.
> - **Namespace (Seyir: Realm):** Kiracı/izolasyon birimi.
> - **Seyir terimleri:** Cell (Temporal: shard) — flow'ların bölündüğü sahiplik birimi; epoch — cell sahipliğinin fence
>   sayacı; alarm — zamanlı kuyruk görevi (Temporal: timer task); dispatch kuyruğu (Temporal: transfer queue'nun matching'e
>   giden kısmı); relay kuyruğu (Temporal: transfer queue'nun signal/cancel/child task'ları); Link — sonucu beklenen dış
>   iş kaydı (Temporal: `SignalInfo`, `RequestCancelInfo`, `ChildExecutionInfo`). Genel sözlük: [01-genel-bakis.md](01-genel-bakis.md).

## Dosya haritası

| Dosya | Satır | Sorumluluk |
| --- | --- | --- |
| [FlowMachine.Updates.cs](../../src/Seyir.Core/Flows/FlowMachine.Updates.cs) | 335 | Update mesajlarının doğrulanması ve uygulanması, update için turn açma, geçmişe yazılmış (Admitted) update'ler |
| [FlowMachine.Speculative.cs](../../src/Seyir.Core/Flows/FlowMachine.Speculative.cs) | 316 | Spekülatif turn: açma, sentezlenmiş olaylar, normal turn'e çevirme (`Materialize`), atma, bellekteki zaman aşımı |
| [FlowMachine.Sticky.cs](../../src/Seyir.Core/Flows/FlowMachine.Sticky.cs) | 100 | Sticky kuyruk durumu, `ResetSticky`, sticky ScheduleToStart zaman aşımı |
| [FlowMachine.Reset.cs](../../src/Seyir.Core/Flows/FlowMachine.Reset.cs) | 231 | Reset'in yeni run tarafı (`CompleteReset`: turn'ü başarısız yaz, yeniden uygula) ve güncel run tarafı (`TerminateForReset`) |
| [FlowMachine.Rebuild.cs](../../src/Seyir.Core/Flows/FlowMachine.Rebuild.cs) | 345 | Base run'ın journal'ından `[1, R)` aralığını katlayarak yeni run durumunu kurma, journal dalını çatallama, görevleri yeniden kurma |
| [FlowEngine.Reset.cs](../../src/Seyir.Core/Flows/FlowEngine.Reset.cs) | 198 | `ResetAsync`: okuma, yeniden uygulanacak olayları toplama (continue-as-new zinciri dahil), kilit dışı rebuild, tek yazı |
| [FlowMachine.Standalone.cs](../../src/Seyir.Core/Flows/FlowMachine.Standalone.cs) | 228 | Standalone activity: turn'süz, tek step'li flow türü; kapanış, iptal, sonlandırma |
| [FlowMachine.StepOperations.cs](../../src/Seyir.Core/Flows/FlowMachine.StepOperations.cs) | 561 | Activity operatör komutları: pause, unpause, reset, update options (olaysız) |
| [FlowMachine.DispatchRetry.cs](../../src/Seyir.Core/Flows/FlowMachine.DispatchRetry.cs) | 57 | Task queue sahibine ulaşılamayan dağıtımı alarmla erteleme |
| [FlowUpdates.cs](../../src/Seyir.Core/Flows/FlowUpdates.cs) | 447 | Motorun bellekteki update kaydı (`FlowUpdates`), tek update'in bekleme nesnesi (`FlowUpdate`), aşamalar ve iptal nedenleri |
| [FlowRelay.cs](../../src/Seyir.Core/Flows/FlowRelay.cs) | 362 | Relay'in **hedef** tarafı: `RelayTarget.ApplyAsync` (signal, cancel, terminate, child başlatma/kapanış, geç signal tekilleştirmesi) ve `IRelayTransport` portu |
| [FlowMachine.Pause.cs](../../src/Seyir.Core/Flows/FlowMachine.Pause.cs) | 216 | Workflow duraklatma (`PauseWorkflow`/`UnpauseWorkflow`) ve Temporal workflow rule'unun activity duraklatması ([18](18-workflow-kurallari.md)) |
| [WorkflowCron.cs](../../src/Seyir.Core/Flows/WorkflowCron.cs) | 184 | Workflow `CronSchedule` ifadesinin (robfig kuralları) Cronos üzerinde ayrıştırılması ve sonraki zamanın hesabı |

Bu sayfayı anlamak için gereken ama başka sayfalarda ayrıntılanan yerler: relay'in **gönderen** tarafı
`FlowRelayHandler` ([QueueProcessors.cs:1332](../../src/Seyir.Core/Queues/QueueProcessors.cs#L1681)) ve dispatch
işleyicisi `DispatchProcessor` ([QueueProcessors.cs:148](../../src/Seyir.Core/Queues/QueueProcessors.cs#L171)) →
[04-cell-kuyruklar.md](04-cell-kuyruklar.md); turn'ü worker'a veren `FlowTaskStarter` → [07-lanes-workers.md](07-lanes-workers.md);
API uçları (`WorkflowServiceEndpoint.Update/ActivityOperations/StandaloneActivity`) → [11-api.md](11-api.md);
`FlowMachine.Schedule.cs` → [09-schedule.md](09-schedule.md).

## Temel tipler ve sorumlulukları

```mermaid
classDiagram
    class FlowMachine {
        +FlowInfo Info
        +RequestTurnForUpdate()
        +CompleteTurn()
        +TimeOutSpeculativeTurn()
        +ResetSticky()
        +Rebuild()$ FlowMachine
        +CompleteReset()
        +TerminateForReset()
        +PauseSteps()
        +UnpauseSteps()
        +ResetSteps()
        +UpdateStepOptions()
        +RequestCancelStandalone()
        +DeferDispatch()
        +DeferLink()
        +RecordLinkOutcome()
    }
    class FlowEngine {
        -FlowUpdates _updates
        +AdmitUpdateAsync()
        +CompleteTurnAsync()
        +ResetAsync()
        +DeferDispatchAsync()
        -ScheduleSpeculative()
    }
    class FlowUpdates {
        -Dictionary~FlowRef, Dictionary~string,FlowUpdate~~ _byFlow
        +Add()
        +Send()
        +ApplyTurn()
        +AfterCommit()
        +AbortSent()
        +Clear()
    }
    class FlowUpdate {
        +FlowUpdateStage Stage
        +Task Accepted
        +Task Outcome
    }
    class RelayTarget {
        +ApplyAsync(engine, Delivery)$
    }
    class FlowRelayHandler {
        +HandleAsync(RelayRecord)
    }
    class IRelayTransport {
        <<interface>>
        +DeliverAsync(Delivery)
    }
    class WorkflowCron {
        +Parse()$
        +Next(after)
    }
    FlowEngine --> FlowMachine : kilit altında işlem
    FlowEngine --> FlowUpdates
    FlowUpdates --> FlowUpdate
    FlowRelayHandler --> IRelayTransport
    IRelayTransport ..> RelayTarget : yerel motor ya da iç RPC
    RelayTarget --> FlowEngine : UpdateAsync / StartAsync
    FlowMachine ..> WorkflowCron : Start, CronSuccessor
```

| Tip | Ne tutar / ne yapar |
| --- | --- |
| `FlowUpdates` (internal) | Motor başına tek, kendi `Lock`'u var. Flow başına `updateId → FlowUpdate`. Kabul edilmemiş update'lerin **tek** kaydı burasıdır. |
| `FlowUpdate` | Bir update'i bekleyenler için iki `TaskCompletionSource`: `Accepted` (null = kabul, `Failure` = ret) ve `Outcome`. `Stage`: `Admitted` → `Sent` → `Accepted`, ya da `InHistory`. |
| `UpdateRecord` (proto, `FlowInfo.updates`) | Kalıcı kısım: `admitted_event_id`, `accepted_event_id`, `completed_event_id`, `completed_batch_id`. |
| `SpeculativeTimeout` | Spekülatif turn'ün bellekteki zaman aşımı; `Generation` turn kimliği (aynı olay kimlikleriyle yeniden açılan turn'ü ayırır). |
| `StandaloneActivity` | Standalone activity başlatmasının parametresi (`ScheduleActivityTaskCommandAttributes` + `StartDelay`). |
| `StepSelector` / `StepHeartbeatSignal` | Operatör komutunun hedefi (activity id / tür / hepsi) ve heartbeat yanıtına taşınan `CancelRequested/Paused/Reset`. |
| `FlowResetRequest` / `FlowResetResult` | Reset isteği (`FinishEventId`, `ReapplySignals`, `ReapplyUpdates`, `ReapplyNexus`) ve sonucu. |
| `JournalNode`, `ResetRefusedException` | Rebuild'in girdisi (düğüm başı kimliği + olaylar) ve reddedilen reset. |
| `RelayTarget` (static) | Relay teslimini hedef cell'de uygular. `IRelayTransport` onu yerelde ya da iç RPC'yle (`NodeService/Deliver`) çağırır. |
| `WorkflowCron` | robfig/cron kurallı ifade; Cronos `CronExpression`'larına (gerekirse iki taneye) çevrilir. |

---

## Özellikler

### 1. Workflow update (normal)

**Temporal'da.** Update, istemcinin çalışan bir workflow'a gönderdiği ve sonucunu beklediği istektir (signal'ın
istek-yanıt hâli). SDK tarafında workflow'da bir `[WorkflowUpdate]` işleyicisi (ve isteğe bağlı doğrulayıcı) tanımlanır;
istemci `ExecuteUpdateAsync` ile çağırır. Sunucu isteği worker'a bir workflow task'la *protocol message* olarak taşır;
worker doğrulayıcıyı çalıştırıp **kabul** ya da **ret** eder, kabul ettiyse işleyiciyi çalıştırıp **sonuç** döner. Ret
geçmişte iz bırakmaz; kabul ve sonuç `WorkflowExecutionUpdateAccepted` / `WorkflowExecutionUpdateCompleted` olaylarıdır.

**Seyir'de modelleme.** İki katman vardır:
- **Bellek (motor):** `FlowEngine._updates` (`FlowUpdates`). `AdmitUpdateAsync`
  ([FlowEngine.cs:1265](../../src/Seyir.Core/Flows/FlowEngine.cs#L1324)) önce `ReadAsync` içinde `Admit`
  ([FlowEngine.cs:1304](../../src/Seyir.Core/Flows/FlowEngine.cs#L1362)) ile sınırları denetler ve kaydı açar; turn
  gerekiyorsa ayrı bir `UpdateAsync` ile `FlowMachine.RequestTurnForUpdate`
  ([FlowMachine.Updates.cs:66](../../src/Seyir.Core/Flows/FlowMachine.Updates.cs#L66)) çağrılır. Bu metot olabiliyorsa
  spekülatif turn açar (bkz. §2), değilse normal turn zamanlar; turn zaten bekliyor/çalışıyorsa ya da ilk turn
  gecikmesindeyse hiçbir şey yapmaz (update o turn'le ya da arkasındakiyle gider).
- **Durum makinesi:** Mesajlar turn tamamlanırken `CompleteTurn` içinde işlenir: önce `ValidateMessages`
  ([FlowMachine.Updates.cs:94](../../src/Seyir.Core/Flows/FlowMachine.Updates.cs#L94)) bütün mesajları ve
  `ProtocolMessage` komutlarını sırayla doğrular (Temporal'ın update durum geçişleri; hata
  `BadUpdateWorkflowExecutionMessage`, boyut aşımı run'ı sonlandırır), sonra `ApplyMessage`
  ([FlowMachine.Updates.cs:261](../../src/Seyir.Core/Flows/FlowMachine.Updates.cs#L261)) her mesajı
  `ProtocolMessage` komutunun **yerinde**, komutla referanslanmamış kalanları komutlardan **sonra** uygular. Sonuçlar
  `LastUpdateOutcomes` listesine düşer; motor bunları yalnızca yazı commit edilince `FlowUpdates.ApplyTurn`
  ([FlowUpdates.cs:330](../../src/Seyir.Core/Flows/FlowUpdates.cs#L337)) ile bekleyenlere verir.

**Durum alanları.**
- Kalıcı: `FlowInfo.updates` (`map<string, UpdateRecord>`), `FlowInfo.Turn.Attempt` (art arda başarısız turn → `NotReady`).
- Bellek: `FlowUpdate.Stage`, `SentTurn` (gönderildiği turn'ün started olayı), `Order` (mesaj sırası), `Request`.
- `TurnCompletion` üzerinde motorun doldurduğu iki alan: `InFlightUpdates` (kabul edilmemiş istekler; doğrulama için)
  ve `HasPendingUpdates` (henüz hiçbir turn'le gönderilmemiş update var mı).

**Akış.**

```mermaid
sequenceDiagram
    participant C as İstemci (UpdateWorkflowExecution)
    participant E as FlowEngine
    participant U as FlowUpdates (bellek)
    participant M as FlowMachine
    participant S as FlowTaskStarter / worker
    C->>E: AdmitUpdateAsync(flow, request)
    E->>M: ReadAsync → Admit (sınırlar, tekrar)
    E->>U: Add(stage=Admitted)
    E->>M: UpdateAsync → RequestTurnForUpdate
    Note over M: spekülatif turn (bellek) ya da ScheduleTurn
    S->>E: poll → RecordTurnStarted
    S->>U: SendUpdates(startedEventId) → Stage=Sent, Message{Id="<id>/request"}
    S-->>S: worker doğrular, işler
    S->>E: CompleteTurnAsync(messages, commands)
    E->>M: CompleteTurn (InFlightUpdates, HasPendingUpdates)
    M->>M: ValidateMessages → ApplyMessage (Accepted/Completed olayları)
    E->>E: tek yazı commit
    E->>U: ApplyTurn(outcomes) → Accept / Complete / Reject
    U-->>C: Accepted / Outcome görevleri tamamlanır
```

`SendUpdates` ([FlowUpdates.cs:290](../../src/Seyir.Core/Flows/FlowUpdates.cs#L297)) her turn denemesinde, turn başlarken
bekleyen kabul edilmemiş **bütün** update'leri tekrar gönderir (Temporal: `includeAlreadySent`); turn başladıktan sonra gelen
update (`TurnCargo.LastUpdateOrder`'dan büyük sıra) gönderilmemiş kalır ve turn'ün arkasından açılan turn'le gider; mesajın `EventId`'si turn'ün started olayından bir
öncekidir (sequencing event). Turn uzatmasında (`ForceNewTurn`, ör. local activity sürerken) daha önce gönderilmiş olanlar
yeniden gönderilmez (`includeAlreadySent: false`, [FlowTaskStarter.cs:220](../../src/Seyir.Core/Lanes/FlowTaskStarter.cs#L253)).

**Kalıcılık.** Ret hiçbir şey yazmaz. Kabul → `WorkflowExecutionUpdateAccepted` olayı (istekle birlikte; istek geçmişte
`Admitted` olarak varsa yeniden yazılmaz) ve `UpdateRecord.accepted_event_id`. Sonuç → `WorkflowExecutionUpdateCompleted`
ve `completed_event_id` + `completed_batch_id` (sonucu sonradan okumak için yazının ilk olayı;
`ReadUpdateOutcomeAsync` oradan okur, [FlowEngine.cs:1387](../../src/Seyir.Core/Flows/FlowEngine.cs#L1449)).
Kabul edilmemiş update yalnızca bellektedir.

**Kenar durumları ve tekilleştirme.**
- **Aynı update kimliği:** `Admit` önce bellekteki kaydı, sonra `Info.Updates`'i arar; bekleyen varsa aynı `FlowUpdate`
  döner, tamamlanmışsa `Recorded` (kaydın sonucu okunur). Run kapandıktan sonra da kabul edilmiş update'in sonucu
  sorulabilir; kabul edilmeden kapanan run için `Closed`.
- **Kabul edilmiş ama motorda kaydı olmayan update** (motor yeniden yüklendi): `PendingOf` `Accepted` ya da `InHistory`
  aşamasında yeni bir bekleme kaydı açar ([FlowEngine.cs:1356](../../src/Seyir.Core/Flows/FlowEngine.cs#L1418)).
- **Worker update'i görmezden gelirse:** turn'le gönderilip ne kabul ne ret edilen update'ler `UnprocessedUpdate`
  hatasıyla reddedilir (`ApplyTurn`'ün son döngüsü). Run aynı turn'de kapandıysa ya da turn uzatılıyorsa (`extending`)
  reddedilmez.
- **Sunucunun unuttuğu update'i yeniden canlandırma:** kabul mesajı isteği taşıyorsa (`Acceptance.AcceptedRequest`) ve
  istek geçerliyse kabul edilir; taşımıyorsa `"update ... wasn't found on the server"` ile turn başarısız olur (Temporal ile
  aynı geçici hata).
- **Run kapanınca** (`FlowUpdates.AfterCommit`, [FlowUpdates.cs:372](../../src/Seyir.Core/Flows/FlowUpdates.cs#L379)):
  kabul edilmişler `AcceptedUpdateCompletedWorkflow` hatasıyla biter; kabul edilmemişler `Continuing` (zincir sürüyorsa;
  API ucu isteği yeni run'a yeniden verir, [WorkflowServiceEndpoint.Update.cs:50](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Update.cs#L50))
  ya da `Closed` ile iptal edilir. `ApplyMessage` run aynı turn'de kapandıysa kabul ve sonucu yazmaz, reddi yine bildirir.
- **Turn başarısız/zaman aşımı:** gönderilmiş update'ler bitmez, sonraki denemeyle yeniden gider. Sunucu turn'ü
  **reddederse** (geçersiz komut/mesaj) o turn'le gidenler `TurnFailed` alır (`AbortSent`, [FlowUpdates.cs:399](../../src/Seyir.Core/Flows/FlowUpdates.cs#L406)).
- **Yazının sonucu belirsiz** (yazı istisna attı) ya da cell gitti: `FlowUpdates.Clear(flow)` / `ClearAll()` → `Cleared`;
  istemci yeniden dener.
- **Sınırlar** (`FlowMachineLimits`): aynı anda bekleyen 10 (`MaxInFlightUpdates`; geçmişte Admitted olanlar dahil),
  bekleyen isteklerin toplamı 20 MB (`MaxInFlightUpdateBytes`), run başına 2000 (`MaxUpdatesPerRun`). Turn denemesi ≥ 3
  ise `NotReady` ([FlowEngine.cs:1332](../../src/Seyir.Core/Flows/FlowEngine.cs#L1394)). Run bir workflow kuralıyla
  durduruluyorsa yeni update `Held` ile reddedilir (bekleyen ve kayıtlı olanlar her zamanki gibi döner); istemci
  `FailedPrecondition` alır ([18](18-workflow-kurallari.md)).
- **Geçmişe yazılmış update (`InHistory`, reset'in yeniden uygulaması):** `RejectUnprocessedInHistory`
  ([FlowMachine.Updates.cs:204](../../src/Seyir.Core/Flows/FlowMachine.Updates.cs#L204)) turn'den önce yazılmış ama
  worker'ın ne kabul ne ret ettiği istekleri reddeder ve kaydı siler (ör. olayı tanımayan eski worker). Bkz. §4.

**Bilinen eksikler.** Kabul edilmemiş update'ler bellektedir: cell başka düğüme geçerse istemci `Unavailable` alır ve
yeniden dener (README). `Admitted` aşamasını bekleyen asenkron update `PermissionDenied` ile reddedilir
([WorkflowServiceEndpoint.Update.cs](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Update.cs)). Update-with-start
ayrıntısı [11-api.md](11-api.md) / [05-flow-cekirdek.md](05-flow-cekirdek.md)'de.

---

### 2. Speculative workflow task (update için spekülatif turn)

**Temporal'da.** Boşta duran bir workflow'a update gelince sunucu, yalnızca o update için geçmişe hiçbir şey yazmadan
bir workflow task açar. Worker update'i reddederse task atılır ve geçmişte iz kalmaz (reddedilen update'ler history'yi
şişirmez); kabul ederse ya da arada başka olay gelirse task normal task'a çevrilip olaylarıyla yazılır. SDK kullanıcısı
bunu fark etmez; yalnızca "reddedilen update geçmişte görünmez" davranışını görür.

**Seyir'de modelleme.** `TurnInfo.speculative = true` olan turn ([FlowMachine.Speculative.cs](../../src/Seyir.Core/Flows/FlowMachine.Speculative.cs)).
- **Açılış koşulu** `CanOpenSpeculative` ([:106](../../src/Seyir.Core/Flows/FlowMachine.Speculative.cs#L106)): run çalışıyor,
  turn yok, ilk turn gecikmesinde değil, ilk turn tamamlanmış, gelen kutusu boş, bu işlemde bekleyen değişiklik yok ve
  geçmişte kabul bekleyen update yok.
- **`OpenSpeculative`** ([:113](../../src/Seyir.Core/Flows/FlowMachine.Speculative.cs#L112)) `WorkflowTaskScheduled`
  olayını oluşturur ama yazmaz; kimliği `NextEventId` olarak **ayrılır**. Kalıcı dispatch kaydı yerine
  `_speculativeDispatch` hazırlanır; motor commit'ten (ya da yazısız işlemden) sonra bunu `DirectDispatch` ile doğrudan
  lane'e verir ([FlowEngine.cs:1048](../../src/Seyir.Core/Flows/FlowEngine.cs#L1104); `CellHost` bağlar). ScheduleToStart
  zaman aşımı (normalde 5 sn, sticky'de sticky süresi) bellekteki bir `ITimer`'dır.
- **Başlama** (`RecordTurnStarted` → `StartSpeculative`): `WorkflowTaskStarted` sentezlenir (kimlik `NextEventId + 1`),
  StartToClose zaman aşımı yine bellekte. Poll yanıtına `SpeculativeEvents()` eklenir
  ([FlowTaskStarter.cs:122](../../src/Seyir.Core/Lanes/FlowTaskStarter.cs#L157)).
- **Atma** `TryDiscardSpeculative` ([:249](../../src/Seyir.Core/Flows/FlowMachine.Speculative.cs#L250)): komut yok,
  `ForceNewTurn` yok, yalnızca ret mesajları varsa ve önceki tamamlanan turn'den sonra worker'a olay gitmediyse (ya da
  worker `DiscardSpeculativeWithEvents` yeteneğini bildirdiyse ve olay sayısı ≤ 10) turn atılır, hiçbir şey yazılmaz.
  Atılamadıysa nedeni (`worker_returned_commands`, `force_create_task`, `interleaved_events`,
  `too_many_interleaved_events`, `update_accepted`) Temporal'ın metrik etiketiyle gözlemlenir.
- **Çevirme** `Materialize` ([:172](../../src/Seyir.Core/Flows/FlowMachine.Speculative.cs#L173)): ayrılmış kimliklerle
  Scheduled (ve Started) yazılır; kimlik kayarsa `InvalidOperationException` (invariant). `withTasks` true ise turn'ün
  kalıcı işleri eklenir (başlamadıysa dispatch kaydı + sticky ise ScheduleToStart alarmı; başladıysa StartToClose
  alarmı). `Append` her çağrıda önce `Materialize` çağırır ([FlowMachine.cs:2590](../../src/Seyir.Core/Flows/FlowMachine.cs#L2649)),
  `TakeChanges` de bekleyen değişiklik varsa çağırır ([FlowMachine.cs:1364](../../src/Seyir.Core/Flows/FlowMachine.cs#L1403)):
  böylece **spekülatif turn hiçbir zaman kalıcı duruma yazılmaz** (Temporal: closeTransaction'da çevirme). Başka bir
  yazının çevirmesi `close_transaction` nedeniyle sayılır.

```mermaid
stateDiagram-v2
    [*] --> Bellekte: RequestTurnForUpdate / OpenSpeculativeAfterCommit
    Bellekte --> BellekteBasladi: RecordTurnStarted (Started sentezlenir)
    Bellekte --> Normal: signal/timer/başka yazı (Materialize)
    Bellekte --> Normal: ScheduleToStart zaman aşımı (TimedOut yazılır, yeni deneme)
    BellekteBasladi --> Atildi: yalnızca ret (TryDiscardSpeculative)
    BellekteBasladi --> Normal: kabul / komut / heartbeat / araya olay
    BellekteBasladi --> Normal: StartToClose zaman aşımı (deneme sayılır)
    Atildi --> Bellekte: kalan update varsa yeni spekülatif turn (commit sonrası)
    Normal --> [*]
    Atildi --> [*]
    Bellekte --> Kayip: makine önbellekten düştü / yazı başarısız
    BellekteBasladi --> Kayip: makine önbellekten düştü / yazı başarısız
    Kayip --> [*]: FlowUpdates.Clear → istemci Unavailable, yeniden dener
```

**Durum alanları (hepsi bellek).** `_speculativeScheduled`, `_speculativeStarted`, `_speculativeDispatch`,
`_speculativeTimeouts`, `_speculativeAfterCommit`, `_speculativeGeneration` (süreç genelinde artan statik sayaçtan). Motor
tarafında `Entry.SpeculativeAtRisk` ve `_speculativeTimers`.

**Kalıcılık ve güvenlik ağı.** Spekülatif turn'ü olan makine önbellekten atılmaz (`EvictIdleLocked`,
[FlowEngine.cs:2153](../../src/Seyir.Core/Flows/FlowEngine.cs#L2224)). İşlem spekülatif turn'ü çevirip yazamadan biterse
(`Entry.Forget`) `SpeculativeLost` ([FlowEngine.cs:1130](../../src/Seyir.Core/Flows/FlowEngine.cs#L1186)) query ve
update'leri temizler ve `seyir_speculative_workflow_task_lost` metriğini artırır. Lane'e doğrudan teslim kaybolursa
ScheduleToStart zaman aşımı turn'ü `WorkflowTaskTimedOut` ile normal turn'e çevirir (deneme sayılmadan).

**Kenar durumları.**
- **Aynı olay kimlikleri:** Atılan turn hiçbir şey yazmadığı için sonraki spekülatif turn aynı Scheduled/Started
  kimliklerini alır. İki koruma var: zaman aşımında `Generation` karşılaştırması (`IsSpeculative(generation)`), turn
  tamamlamada görev jetonundaki başlama zamanının (`TurnCompletion.StartedTime`) turn'ünkiyle aynı olması (`SameStart`).
- **Normal turn tamamlanırken gönderilmemiş update kaldıysa** `_speculativeAfterCommit` işaretlenir; motor commit'ten sonra
  `OpenSpeculativeAfterCommit` çağırır ([FlowMachine.cs:920](../../src/Seyir.Core/Flows/FlowMachine.cs#L940)). Temporal bu
  turn'ü cevapta döner; Seyir kuyruktan gönderir (bir gidiş-dönüş fazla, kod yorumunda belirtilmiş).
- **Sonlandırma:** başlamamış spekülatif turn yazılmadan düşer; başlamış olan önce yazılıp `ForceCloseCommand` ile
  başarısız yazılır (`TerminateRun`).
- **Turn heartbeat'i** (`ForceNewTurn`) spekülatif turn'ü her zaman yazdırır.

**Bilinen eksikler.** Zaman aşımları bellektedir: düğüm çökerse ya da makine önbellekten düşerse bekleyen update'ler
`Unavailable` ile biter (README "Update"). Yukarıdaki fazladan gidiş-dönüş.

---

### 3. Sticky queue (sticky yürütme)

**Temporal'da.** Bir workflow task'ı tamamlayan worker, workflow'un durumunu (replay edilmiş kodunu) belleğinde tutar ve
sunucuya kendi özel kuyruğunu (sticky task queue) bildirir. Sonraki task önce o kuyruğa ve yalnızca yeni olaylarla gider;
worker baştan replay etmez. Worker süresinde almazsa task normal kuyruğa döner. SDK bunu otomatik yapar
(`MaxCachedWorkflows`, `StickyQueueScheduleToStartTimeout`); kullanıcı açısından etkisi performanstır.

**Seyir'de modelleme.** [FlowMachine.Sticky.cs](../../src/Seyir.Core/Flows/FlowMachine.Sticky.cs) ve çekirdekteki birkaç yer:
- `CompleteTurn` sonunda `SetSticky(completion.StickyQueue, completion.StickyScheduleToStart)`
  ([FlowMachine.cs:881](../../src/Seyir.Core/Flows/FlowMachine.cs#L898)). `SetSticky`
  ([Sticky.cs:58](../../src/Seyir.Core/Flows/FlowMachine.Sticky.cs#L58)) boş, normal kuyrukla aynı, `/_sys/` önekli ya da
  kimlik sınırını aşan adı kabul etmez (sticky kapanır); süreyi 0 ise 10 sn'ye, 30 sn'den büyükse 30 sn'ye kırpar.
- `ScheduleTurn` sticky açıksa turn'ü sticky kuyruğa yazar (`TaskQueueKind.Sticky`, `NormalName`) ve ScheduleToStart
  alarmı kurar ([FlowMachine.cs:2691](../../src/Seyir.Core/Flows/FlowMachine.cs#L2751)).
- `RecordTurnStarted` ([FlowMachine.cs:727](../../src/Seyir.Core/Flows/FlowMachine.cs#L749)): sticky poller'a normal turn
  verilmez (Stale); sticky turn başka kuyruktan alınırsa sticky kapanır (başka worker baştan replay eder).
- Başarısızlık/zaman aşımında `RescheduleAfterFailure` sticky'yi kapatır ve sticky turn'ün hatası **deneme sayılmaz**
  ([FlowMachine.cs:2823](../../src/Seyir.Core/Flows/FlowMachine.cs#L2882)).
- `TimeOutStickyTurn` ([Sticky.cs:82](../../src/Seyir.Core/Flows/FlowMachine.Sticky.cs#L82)): sticky turn süresinde
  başlamadıysa `WorkflowTaskTimedOut(ScheduleToStart)` yazılır, turn normal kuyrukta deneme sayılmadan yeniden zamanlanır.
- `ResetSticky` ([Sticky.cs:40](../../src/Seyir.Core/Flows/FlowMachine.Sticky.cs#L40)): `ResetStickyTaskQueue` RPC'si ve
  sticky query'nin cevapsız kalması ([WorkflowServiceEndpoint.Query.cs:165](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Query.cs#L165))
  çağırır. **Olay ya da kayıt üretmez**: motorda değişiklik boş olduğundan yazı yapılmaz, yalnızca önbellekteki makine
  değişir ve sonraki yazıyla kalıcı olur (Temporal: Noop güncelleme). Makine önbellekten düşerse sticky geri gelir; en
  kötü bir sticky denemesi daha olur.

```mermaid
sequenceDiagram
    participant W as Worker A
    participant M as FlowMachine
    participant L as Lane (sticky / normal)
    W->>M: CompleteTurn(StickyQueue="A-sticky", 10s)
    M->>M: SetSticky
    Note over M: yeni olay (signal) gelir
    M->>L: ScheduleTurn → dispatch(sticky, normal=tq) + ScheduleToStart alarmı (10s)
    alt Worker A süresinde poll eder
        W->>M: RecordTurnStarted(stickyQueue="A-sticky") — kısmi geçmiş
    else süre doldu
        M->>M: TimeOutStickyTurn: WorkflowTaskTimedOut(ScheduleToStart), ClearSticky
        M->>L: normal kuyruğa yeniden zamanla (attempt=1)
    end
```

**Durum alanları.** `FlowInfo.sticky_task_queue`, `sticky_schedule_to_start`; `TurnInfo.sticky`, `task_queue`;
`DispatchRecord.sticky`, `normal_task_queue`.

**Kalıcılık.** Sticky durumu flow kaydındadır ama sticky **kuyruklar** (lane) bellektedir (bkz.
[07-lanes-workers.md](07-lanes-workers.md)). Kapanmış run'da `IsSticky` false döner. Rebuild sticky'yi her zaman kapatır.

**Kenar durumları.** Sticky kuyruk sahibine ulaşılamazsa `DispatchProcessor` işi normal kuyruğa düşürür
(`LaneRegistry.Unstick`, [QueueProcessors.cs](../../src/Seyir.Core/Queues/QueueProcessors.cs#L248)). Kısmi geçmiş yalnızca
sticky lane'den alınmış ve son tamamlanan turn'ü olan turn'de gönderilir ([FlowTaskStarter.cs](../../src/Seyir.Core/Lanes/FlowTaskStarter.cs#L155)).
Turn heartbeat süresi aşılınca (`TimeOutHeartbeat`) sticky kapanır.

**Bilinen eksikler.** Sticky backlog bellekte (Temporal'da kalıcı): düğüm çökerse sticky turn süresi (en çok 30 sn)
dolana kadar bekler, sonra normal kuyruğa geçer ve bir kez tam replay olur. `Seyir:StickyExecution=false` ile kapatılabilir
(README).

---

### 4. Reset ve rebuild

**Temporal'da.** Reset, bir workflow'u geçmişindeki bir workflow task sonuna "geri sarar": sunucu o noktaya kadar olan
geçmişi paylaşan yeni bir run oluşturur, o noktadaki task'ı `ResetWorkflow` nedeniyle başarısız yazar ve worker yeni
run'ı o noktadan itibaren yeniden yürütür. Tipik kullanım: hatalı kod deploy edilip düzeltildikten sonra takılmış
workflow'ları kurtarmak. Reset noktasından sonra gelen signal'lar (ve update'ler) isteğe bağlı olarak yeni run'a yeniden
uygulanır; çalışan güncel run sonlandırılır. CLI: `temporal workflow reset`.

**Seyir'de modelleme.** Üç parça:
1. **`FlowEngine.ResetAsync`** ([FlowEngine.Reset.cs:35](../../src/Seyir.Core/Flows/FlowEngine.Reset.cs#L35)) —
   orkestrasyon. Base run verilmemişse güncel run'a **ilk turda sabitlenir** (yeniden denemede kaymasın). Aynı
   `RequestId` güncel run'ın `CreateRequestId`'siyle eşleşirse o run döner (idempotency); istemci vermezse sunucu UUIDv7 üretir. Base'in `[1, R)` journal
   düğümleri **kilit dışında** okunur (commit edilmiş ve değişmez); R düğüm sınırında değilse `JournalReader.ReadNodesAsync`
   reddeder. Yeniden uygulanacak olaylar base'in R'den sonrası **ve** continue-as-new zinciri boyunca güncel run'a kadar
   (en çok `MaxReapplyChain` = 100 run) toplanır; child ve Nexus olayları yalnızca base'den alınır (sonraki run'ların olay
   kimlikleri yeni run'ınkilerle çakışabilir).
2. **`FlowMachine.Rebuild`** ([FlowMachine.Rebuild.cs:38](../../src/Seyir.Core/Flows/FlowMachine.Rebuild.cs#L38)) —
   base'in `FlowInfo`'sunu klonlayıp sıfırlar, düğümleri `Fold` ile katlar (step, timer, link ve Nexus işlemi kayıtları canlı yolun
   kurucularıyla), `RefreshTasks` ile bekleyen işlerin görevlerini **şimdiden** yeniden kurar. Tamamlanma geri çağrıları da olaylardan
   kurulur ve yeni run'a geçer; sonlandırılan run onları bildirmez ([19](19-nexus.md) §5.3). Journal dalı `ForkAncestors`
   ile çatallanır: olaylar kopyalanmaz, yeni dal base'in R'ye kadarki atalarına bağlanır (Temporal: ForkHistoryBranch).
   İlk denemede rebuild işlem kilidinin **dışında** yapılır (büyük geçmişte flow'un diğer işlemleri beklemesin); araya
   yazı girip deneme tekrarlanırsa kilit altında yapılır.
3. **`CompleteReset` + `TerminateForReset`** ([FlowMachine.Reset.cs:39](../../src/Seyir.Core/Flows/FlowMachine.Reset.cs#L39),
   [:131](../../src/Seyir.Core/Flows/FlowMachine.Reset.cs#L131)) — işlem içinde: yeni run'da R'deki turn (başlamamışsa önce
   sunucu adına başlatılıp) `ResetWorkflow` ile başarısız yazılır, olaylar yeniden uygulanır, yeni turn zamanlanır; güncel
   run çalışıyorsa `history-resetter` kimliğiyle sonlandırılır ve yeni run aynı yazıda current olur
   (`TakeResetSuccessor`; motor `next` olarak yazar).

```mermaid
sequenceDiagram
    participant API as ResetWorkflowExecution
    participant E as FlowEngine.ResetAsync
    participant J as Journal
    participant B as Güncel run (FlowMachine, kilit altında)
    participant N as Yeni run (Rebuild)
    API->>E: FlowResetRequest(base?, R, requestId, reapply...)
    E->>E: GetCurrent, CreateRequestId == requestId ise aynı run'ı dön
    E->>J: ReadNodesAsync([1,R)) — kilit dışı
    E->>J: R..uç ve continue-as-new zinciri (signal/update/child olayları)
    E->>N: Rebuild (attempt 0: kilit dışı) → Fold + RefreshTasks + ForkAncestors
    E->>B: UpdateAsync(current, Op)
    B->>B: uç değişti mi? (NextEventId / LastJournalTxnId) → Stale ise yeniden dene
    B->>N: CompleteReset(reapply + gelen kutusundaki signal'lar)
    B->>B: TerminateForReset (çalışıyorsa Terminated, history-resetter)
    E-->>API: yeni RunId (tek yazı: kapanış + yeni run current)
```

**Durum alanları.** Yeni run: `reset_point_event_id`, `original_run_id` (soy; base'inkini devralır), `create_request_id`
(= reset isteği kimliği), yeni `journal_branch_id` ve `journal_ancestors`. Base: `reset_run_id` (yalnızca Describe için,
base güncel run'sa). Bellek: `_resetSuccessor`, `_terminatedByReset`, `_spareChildrenBefore`, `_reapplying`,
`ResetBaseRunId` (yazı tabanın hâlâ var olmasını koşul koyar).

**Rebuild'in bilinçli kayıpları** (Temporal ile aynı, sınıf yorumu): bekleyen step'ler **ilk denemeden** ve şimdiden
yeniden zamanlanır (Seyir `ActivityTaskStarted`'ı sonuçla yazdığı için "başlamış activity" durumu yoktur); timer'lar kendi
zamanlarıyla (geçmiş olanlar hemen ateşlenir); sticky kapanır; gelen kutusu boş; `SignalCount`/istek kimlikleri olaylardan
geri gelir (tekrar eden signal reset'ten sonra da bir kez yazılır); memo ve search attribute'lar R'deki hâline katlanır;
zincir süresi (execution timeout) reset anından yeniden sayılır (yoksa süresi dolmuş workflow'un reset'i hemen zaman
aşımına düşerdi); tabanın silme isteği yeni run'a geçmez.

**Kenar durumları ve tekilleştirme.**
- **R doğrulaması:** `finish ∈ (1, NextEventId)`, R bir journal düğümünün başı, R-1 bir turn'ün `WorkflowTaskStarted`'ı ya
  da (hiç başlamamışsa) `WorkflowTaskScheduled`'ı olmalı; aksi halde `ResetRefusedException` → `InvalidArgument`.
- **Yarış:** Op, base güncel run'sa uçların (`NextEventId`, `LastJournalTxnId`) değişmediğini, değilse güncel run'ın ucunun
  zincir okumasındaki ucuyla aynı olduğunu denetler; değiştiyse `Stale` ve baştan (`MaxConditionRetries`).
- **Her deneme yeni run kimliği ve yeni dal alır**: yazılamamış denemelerin düğümleri sahipsiz kalır; taban deneme
  sırasında silinirse `PurgeJournalTreeAsync` ile temizlenir, aksi halde journal temizleyicisi (scavenger) siler.
- **Sınırlar:** yeniden uygulama run'ın signal, update ya da geçmiş sınırını aşacaksa reset **reddedilir** (Temporal
  denetlemez; Seyir'de aksi halde yeni run doğduğu yazıda sonlanırdı).
- **Signal yeniden uygulaması:** istek kimlikleri yeni run'ın kümesine eklenir; base çalışıyorsa turn sırasında gelen
  kutusunda bekleyen signal'lar da eklenir.
- **Ekleme yeniden uygulaması:** R'den sonra eklenmiş başlatma istekleri (`WorkflowExecutionOptionsUpdated`, gelen
  kutusundakiler dahil) yeni run'a linkleriyle yazılır; hariç tutulamaz (Temporal gibi). R'den öncekiler `Fold` ile gelir.
  Böylece aynı isteğin tekrarı reset'ten sonra da yeni run'ı bulur.
- **Update yeniden uygulaması:** base'in (ve zincirin) R'den sonra kabul ettiği ya da geçmişe yazdığı istekler yeni run'a
  `WorkflowExecutionUpdateAdmitted` (origin `REAPPLY`) olarak yazılır (`AdmitUpdateInHistory`,
  [FlowMachine.Updates.cs:232](../../src/Seyir.Core/Flows/FlowMachine.Updates.cs#L232)); runner isteği olaydan okur, mesaj
  gönderilmez. Güncel run'ın **bellekteki** (kabul edilmemiş) update'leri yeniden uygulanmaz, kapanışla iptal edilir.
  `ResetReapplyType`/`ExcludeTypes` eşlemesi API ucunda ([WorkflowServiceEndpoint.cs:509](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L515)).
- **Nexus sonuçları:** base'in R'den sonra yazdığı işlem sonuçları yeni run'a da yazılır (`ReapplyNexusEvent`; `ReapplyNexus=false`
  ise işlem yeniden çağrılır). Ayrıntı: [19](19-nexus.md) §6.2.
- **Ebeveyn bildirimi:** sonlanan run'ın yeni run'ı aynı ebeveynin aynı child'ıysa ebeveyne bildirim yapılmaz
  (`_terminatedByReset`; yeni run child olarak sürer); ID yeniden kullanılmışsa bildirilir.
- **Child'ların devri** (Temporal: `allowResetWithPendingChildren` varsayılanı): R'den önce başlatılmış child'lar yeni
  run'a geçer. Base'in R'den sonra yazdığı child olayları (başlama, başlatılamama, kapanış) yeni run'a da yazılır
  (`ReapplyChildEvent`; signal'lar hariç tutulsa da). Tabanı olarak sonlanan run devredilen child'lara kapanış politikası
  uygulamaz (`SpareChildrenBeforeEventId`). Başlamamış child'ın yeniden başlatması base'in aynı olayla başlattığı child'a
  bağlanır (`DeliverStart.Reconnect`), başlamış child'ın zinciri relay'in `VerifyChild` teslimiyle bir kez doğrulanır.
  Ayrıntı §8.

**Bilinen eksikler.** `PostResetOperations` desteklenmez (`Unimplemented`; Temporal'ın tek işlemi Seyir'de olmayan
`UpdateWorkflowExecutionOptions`'a dayanır). R'den sonra başlatılmış child'lar Temporal'daki gibi yeniden başlatılmaz,
sonlanan run'ın kapanış politikasını alır. Zincir okuması 100 run ile sınırlı. Standalone activity ve schedule
reset'lenemez (API `NotFound`).

---

### 5. Standalone activity (flow'un özel bir türü)

**Temporal'da.** Standalone activity, bir workflow olmadan doğrudan istemciden başlatılan activity'dir
(`StartActivityExecution`): kendi ID'si, retry politikası, zaman aşımları, heartbeat'i vardır; sonucu `Describe/Poll`
ile okunur, iptal ve sonlandırılabilir. SDK kullanıcısı için "tek adımlık iş için workflow yazmadan dayanıklı yürütme"dir.

**Seyir'de modelleme.** Ayrı bir durum makinesi ya da tablo yoktur: `FlowInfo.kind = 1` olan, turn'süz ve tek step'li bir
flow ([FlowMachine.Standalone.cs](../../src/Seyir.Core/Flows/FlowMachine.Standalone.cs)). Dağıtım, denemeler, zaman
aşımları, heartbeat ve pause/reset workflow activity'siyle **aynı kod**dur.
- **Kimlik alanı:** flow ID `"\u001Factivity\u001F" + activityId` (`ActivityFlowId`); workflow kimlikleriyle çakışmaz.
  `IsSystemFlowId` workflow RPC'lerinin ve child komutlarının bu alana erişimini engeller.
- **Başlatma:** `FlowMachine.Start` `request.Activity` doluysa `StartStandaloneActivity` çağırır: turn zamanlanmaz,
  `ScheduleStep(..., startDelay)` ile tek step kurulur; `ExecutionTime` = şimdi + başlangıç gecikmesi.
  `ValidateStandaloneActivity` ([:44](../../src/Seyir.Core/Flows/FlowMachine.Standalone.cs#L44)) workflow'un
  `ScheduleActivityTask` komutunun kurallarını uygular (StartToClose ya da ScheduleToClose zorunlu vb.).
- **Kapanış:** `FinishStepEvents` ([:92](../../src/Seyir.Core/Flows/FlowMachine.Standalone.cs#L92)) workflow'da olayları
  gelen kutusuna/journal'a verip turn açarken, standalone'da journal'a yazar ve `CloseStandalone` ile activity sonucunu
  karşılık gelen workflow kapanış olayına ve durumuna çevirir (Completed/Canceled/TimedOut/Failed). Sonuç
  `activity_outcome`'a, son step kaydı `activity_step`'e yazılır (Describe ve Poll için); kapanış olayı payload'ı tekrar
  etmez.
- **Workflow işlemleri reddedilir:** `HasTurns` false olduğundan `Signal`, `RequestCancel`, `RequestTurnForUpdate`,
  `ResetSticky` `Stale` döner; `AddExternal` turn açmaz.
- **İptal** `RequestCancelStandalone` ([:170](../../src/Seyir.Core/Flows/FlowMachine.Standalone.cs#L170)):
  `ActivityTaskCancelRequested` yazılır; deneme başlamışsa runner heartbeat'te `cancel_requested` görür ve iptali
  bildirir, başlamamışsa (geri çekilmede olsa da) hemen `ActivityTaskCanceled` ile kapanır. Tekrar işlemsiz.
- **Sonlandırma:** `TerminateRun` → `TerminateStandaloneStep` sonucu `TerminatedFailureInfo` ile yazar.

```mermaid
sequenceDiagram
    participant C as İstemci
    participant M as FlowMachine (kind=1)
    participant L as Activity lane
    participant W as Worker
    C->>M: Start(request.Activity, StartDelay)
    M->>M: ScheduleStep (gecikme varsa StepRetry alarmı)
    M->>L: dispatch(Step)
    W->>M: RecordStepStarted
    W->>M: CompleteStep / FailStep (retry: olay yok)
    M->>M: FinishStep → ActivityTaskStarted+Completed, CloseStandalone
    M-->>C: WorkflowExecutionCompleted + activity_outcome (Poll/Describe)
```

**Durum alanları.** `FlowInfo.kind`, `activity_outcome`, `activity_step`, `activity_canceled_reason`;
`StepInfo.start_delay`.

**Kenar durumları.** Başlangıç gecikmesi bir geri çekilme alarmıyla tutulur (`InStartDelay`: deneme 1, hata yok,
`RetryAt` dolu); retry politikası değişikliği bunu kısaltmaz, `ResetSteps` gecikmenin sonunu bekler, `UpdateStepOptions`
`start_delay` yolu yalnızca standalone'da kabul edilir ve dağıtımı yeni zamana kaydırır (`ApplyStartDelay`).

**Bilinen eksikler** (README "Standalone activity"): tamamlanma callback'leri (`completion_callbacks`); listede ve
sayımda `PAUSED` durumu (Describe verir, liste `RUNNING` gösterir); Describe uzun beklemesi seçenek değişikliğinde
uyanmaz.

---

### 6. Step operasyonları (activity operatör komutları)

**Temporal'da.** Operatörün çalışan bir workflow'un bekleyen activity'lerine dışarıdan müdahalesidir: `PauseActivity`
(yeni deneme dağıtılmaz), `UnpauseActivity`, `ResetActivity` (deneme sayısını 1'e döndür, hemen yeniden dene) ve
`UpdateActivityOptions` (zaman aşımları, retry politikası, task queue, öncelik). Hedef activity id, activity türü ya da
hepsi olabilir. Hiçbiri history'ye olay yazmaz; worker bunları heartbeat yanıtındaki `activity_paused`/`activity_reset`
işaretleriyle öğrenir.

**Seyir'de modelleme.** [FlowMachine.StepOperations.cs](../../src/Seyir.Core/Flows/FlowMachine.StepOperations.cs). Ortak
kural: **journal'a olay yazılmaz**, yalnızca step kaydı ve işleri (dispatch, alarm) değişir; **çalışan denemeye
dokunulmaz** (görev jetonu denemeye bağlı), istekler deneme bitince uygulanır.

| Metot | Başlamamış deneme | Çalışan deneme |
| --- | --- | --- |
| `PauseSteps` ([:40](../../src/Seyir.Core/Flows/FlowMachine.StepOperations.cs#L40)) | `Paused=true`, `PauseInfo`; dağıtılmaz, lane'deki görev bayatlar (`RecordStepStarted` duraklatılmış başlamamış step'i Stale sayar) | Sürer; heartbeat'te `Paused`; başarısız olursa sonraki deneme duraklatma kalkana kadar bekler (`RetryStep` dağıtmaz). ScheduleToClose işlemeye devam eder. |
| `UnpauseSteps` ([:69](../../src/Seyir.Core/Flows/FlowMachine.StepOperations.cs#L70)) | Jitter kadar rastgele gecikmeyle hemen (geri çekilmedeyse kendi zamanında; `resetAttempts` ise hemen) yeniden dağıtılır | `ResetAttemptRequested` / `ResetHeartbeatRequested` işaretlenir |
| `ResetSteps` ([:108](../../src/Seyir.Core/Flows/FlowMachine.StepOperations.cs#L111)) | Deneme 1, (keepPaused değilse) duraklatma kalkar, hemen dağıtılır; `restoreOriginal` seçenekleri geri alır | `ResetRequested` (heartbeat'te `activity_reset`), deneme başarısız/zaman aşımıyla bitince `ApplyPendingStepReset` sayacı sıfırlar; sonraki deneme workflow activity'sinde 2 (Temporal'daki gibi), standalone activity'de geri çekilmesiz ve yeniden deneme hakkına bakılmadan 1 (`RetryStateAfterAttempt`; iptal istendiyse yok) |
| `UpdateStepOptions` ([:163](../../src/Seyir.Core/Flows/FlowMachine.StepOperations.cs#L168)) | Maske yolları uygulanır (öncelikte `priority` ya da alan alan `priority.priority_key`, `priority.fairness_key`, `priority.fairness_weight`; alt yol istekte öncelik ister); task queue ya da öncelik değiştiyse yeniden dağıtılır (Temporal: seçenek değişince görev yeniden üretilir; ilk başlatılan kopya geçerli, öbürü bayat); geri çekilmedeyken retry politikası kısaldıysa deneme öne alınır | Süren zaman aşımları yeni son tarihlerine kurulur (`RearmStepTimeouts`) |

`UpdateStepOptions` önce **bütün** eşleşen step'leri doğrular, sonra uygular (geçersiz istek hiçbir step'i değiştirmez).
Maske yolları snake_case ya da camelCase (`NormalizePath`), bilinmeyen yol `Invalid`. İlk değişiklikte zamanlamadaki hâl
`original_scheduled`'a (input/header olmadan, `WithoutPayloads`) saklanır.

**Zaman aşımı alarmlarının yeniden denetimi.** Seçenek değişikliği, duraklatma ve sıfırlama aynı deneme numarasıyla son
tarihi kaydırabilir. Bu yüzden eski alarmlar bayat sayılmak yerine ateşlendiklerinde `RecheckStepDeadline`
([:522](../../src/Seyir.Core/Flows/FlowMachine.StepOperations.cs#L535)) ile son tarihi güncel seçeneklerden yeniden
hesaplar: süre kalktıysa Stale, uzadıysa yeni son tarihe ertelenir. Heartbeat alarmı kendi zamanını taşır
(`HeartbeatTimeoutTime`); süre kaldırılınca alan temizlenip bekleyen alarm bayatlar.

```mermaid
sequenceDiagram
    participant O as Operatör (ResetActivity)
    participant M as FlowMachine
    participant W as Worker (çalışan deneme)
    O->>M: ResetSteps(selector)
    M->>M: step.ResetRequested = ResetAttemptRequested = true (olay yok)
    W->>M: RecordStepHeartbeat
    M-->>W: StepHeartbeatSignal(Reset=true) → activity_reset
    W->>M: FailStep
    M->>M: RetryStateAfterAttempt → ApplyPendingStepReset (Attempt=1)
    alt workflow activity'si
        M->>M: RetryStateFor, geri çekilme, sonraki deneme 2
    else standalone activity
        M->>M: hemen, sonraki deneme 1
    end
```

**Durum alanları** (`StepInfo`): `paused`, `pause_info`, `reset_requested`, `reset_attempt_requested`,
`reset_heartbeat_requested`, `original_scheduled`, `start_delay`, `retry_at`, `heartbeat_timeout_time`. Seçenek
değişikliği `MarkInputChanged` ile step'in zamanlama özniteliklerini (ayrı parça) yeniden yazdırır; heartbeat yazmaz.

**Kenar durumları.** Eşleşen step yoksa `Stale`, boş seçici `Invalid`, kapalı run `Closed`. Terminal sonuç olayı sıfırlama
sonrası da gerçek deneme numarasını taşır (`attempt0`). Kimlikle tamamlama (`CompleteStep(forceStart)`) duraklatılmış
step'i de tamamlar (Temporal yalnızca başlamış olmasına bakar). Standalone activity uçları aynı metotları
`StepSelector(All: true)` ile çağırır.

**Bilinen eksikler.** Bu partial'a özgü README eksikliği yok. Workflow düzeyinde `UpdateWorkflowExecutionOptions` yok
(README "Eksik özellikler"). Workflow pause/unpause için bkz. §10.

---

### 7. Dispatch retry

**Temporal'da.** Sunucu bir workflow/activity task'ını matching servisine (task queue'ya) eklerken hata alırsa transfer
task kendi geri çekilmesiyle yeniden denenir. SDK kullanıcısı bunu yalnızca gecikme olarak görür.

**Seyir'de modelleme.** Cell'in dispatch kuyruğu sırayla işlenir; bir task queue'nun sahip düğümüne ulaşılamazsa iş
kuyruğu tıkamasın diye **run'ın kaydına bir alarmla ertelenir**
([FlowMachine.DispatchRetry.cs](../../src/Seyir.Core/Flows/FlowMachine.DispatchRetry.cs)).
- `DispatchProcessor.DispatchAsync` teslim edemezse `FlowEngine.DeferDispatchAsync`
  ([FlowEngine.cs:1863](../../src/Seyir.Core/Flows/FlowEngine.cs#L1934)) → `FlowMachine.DeferDispatch`
  ([DispatchRetry.cs:15](../../src/Seyir.Core/Flows/FlowMachine.DispatchRetry.cs#L15)): kaydın kopyası `defer_attempt+1`
  ile `DispatchRetry` alarmına konur; bekleme `RelayBackoff` (1 sn → 2 → 4 … en çok 1 dk) + %0–20 jitter.
- Alarm ateşlenince `RetryDispatch` işi dispatch kuyruğuna yeniden koyar.
- Her iki adımda `AwaitsDispatch` ([:49](../../src/Seyir.Core/Flows/FlowMachine.DispatchRetry.cs#L49)): turn için
  spekülatif olmayan, başlamamış, aynı scheduled id ve (verilmişse) aynı deneme; step için başlamamış, geri çekilmede
  olmayan, **duraklatılmamış**, aynı deneme. Değilse `Stale` → kayıt düşer. Tanınmayan iş türü buraya ulaşmamalı
  (işleyici ve `DeferDispatchAsync` erteler, alarm işleyicisi iç kaydı tanınmayan `DispatchRetry`'ı makineye vermez);
  ulaşırsa `InvalidOperationException` (sessiz kayıp yerine görünür hata).
- İşleyici tarafı (bkz. [04-cell-kuyruklar.md](04-cell-kuyruklar.md)): ulaşılamayan `(realm, task queue, tür)` 5 sn'den
  başlayan, ikiye katlanan (en çok 5 dk; yanıt vermeyen sahipte en az başarısız denemenin iki katı) bir soğuma süresine
  alınır; o sürede aynı kuyruğun işleri denenmeden ertelenir. `LaneBusyException` yalnızca o işi erteler.

```mermaid
sequenceDiagram
    participant D as DispatchProcessor
    participant E as FlowEngine
    participant M as FlowMachine
    participant A as Alarm kuyruğu
    D->>D: TryOffer → LaneUnavailable (sahip bilinmiyor/yanıt yok)
    D->>E: DeferDispatchAsync(record)
    E->>M: DeferDispatch → AwaitsDispatch?
    M->>A: DispatchRetry{record, defer_attempt+1} @ now+backoff
    A->>M: FireAlarm → RetryDispatch → AwaitsDispatch?
    M->>D: dispatch kuyruğuna yeniden
```

**Kalıcılık.** `AlarmRecord.dispatch_retry` (`DispatchRetry { DispatchRecord record }`), `DispatchRecord.defer_attempt`.
Alarm run'ın yazısıyla commit edilir.

**Kenar durumları.** Sticky kayıt sahibine ulaşılamazsa önce normal kuyruğa düşürülür (sticky kuyruk da soğumaya
alınır). `DeferDispatchAsync` `Invalid/Stale/Closed/NotFound`'u "artık gerekmiyor" sayar, `CellLost` false döner,
diğerleri istisna (aralık yeniden işlenir).

**Bilinen eksikler** (README "Dispatch sırası"): yanıt vermeyen sahip yine de denenen her işte döngüyü peer zaman aşımı
(30 sn) kadar tutar; her task queue tek bölüm.

---

### 8. Relay (flow'lar ve düğümler arası signal, cancel, child başlatma iletimi)

**Temporal'da.** Workflow'un başka bir workflow'u etkileyen komutları — `SignalExternalWorkflowExecution`,
`RequestCancelExternalWorkflowExecution`, `StartChildWorkflowExecution` — ve run kapanınca ebeveyne bildirim / child'lara
kapanış politikası, sunucuda *transfer task*'larla hedef shard'a iletilir. Sonuç kaynak workflow'un geçmişine olay olarak
döner (`ExternalWorkflowExecutionSignaled`, `ChildWorkflowExecutionStarted`, …). SDK kullanıcısı için bunlar
`GetExternalWorkflowHandle(...).SignalAsync()`, `CancelAsync()` ve `StartChildWorkflowAsync()` çağrılarıdır.

**Seyir'de modelleme.** Gönderen ve hedef iki ayrı yerdedir:

- **Gönderen (kaynak run):** komut işlenirken başlatan olay yazılır ve `AddLink`
  ([FlowMachine.cs:2045](../../src/Seyir.Core/Flows/FlowMachine.cs#L2089)) bir `LinkInfo` (flow parçası) ve relay kuyruğuna
  bir `RelayRecord` ekler — ikisi aynı yazıda. Run kapanınca `AddCloseLink` ([FlowMachine.cs:2365](../../src/Seyir.Core/Flows/FlowMachine.cs#L2413))
  `LinkKind.Close` kaydı ekler (ebeveyne bildirim, close watcher'a bildirim, child'lara kapanış politikası).
- **İşleyici:** `FlowRelayHandler.HandleAsync` ([QueueProcessors.cs:1332](../../src/Seyir.Core/Queues/QueueProcessors.cs#L1681))
  kaynak run'dan kilit altında anlık görüntü (`Work`) alır; kaynak kapandıysa Close dışındaki işleri atar; başlatan olayı
  journal'dan okur (aynı yazının diğer işleri için önbellek); `Delivery` kurup `IRelayTransport.DeliverAsync` ile gönderir;
  sonucu kaynak run'a yazar (`RecordLinkOutcome`, `RecordChildStarted`).
- **Taşıma:** `SeyirNode` hedef cell bu düğümdeyse yerel motorla, değilse sahibine iç RPC (`NodeService/Deliver`) ile
  `RelayTarget.ApplyAsync`'i çalıştırır ([SeyirNode.cs:385](../../src/Seyir.Features/Node/SeyirNode.cs#L678)).
  Devralınmakta olan ya da sahibi bilinmeyen cell → `RelayUnavailableException`.
- **Hedef:** `RelayTarget.ApplyAsync` ([FlowRelay.cs:39](../../src/Seyir.Core/Flows/FlowRelay.cs#L39)) teslimi hedef flow'a
  `history-service` kimliğiyle uygular: `Signal`, `Cancel`, `Terminate`, `ChildClosed`, `WatchedClosed`, `Start`
  (child), `ScheduledStart` (schedule, bkz. [09-schedule.md](09-schedule.md)), `VerifyChild`, `NexusCompletion` (eşzamansız Nexus işleminin sonucu, [19](19-nexus.md) §5).

```mermaid
sequenceDiagram
    participant P as Kaynak run (cell A)
    participant Q as Relay kuyruğu (cell A)
    participant H as FlowRelayHandler
    participant T as IRelayTransport
    participant R as RelayTarget (cell B'nin motoru)
    P->>P: SignalExternal → Initiated olayı + LinkInfo{RequestId="runId:eventId"}
    P->>Q: RelayRecord (aynı yazı)
    Q->>H: HandleAsync
    H->>P: ReadAsync → Snapshot (link hâlâ bekliyor mu?)
    H->>H: başlatan olayı journal'dan oku
    H->>T: DeliverAsync(Delivery)
    alt hedefe ulaşılamıyor
        T-->>H: RelayUnavailableException
        H->>P: DeferLink → RelayRetry alarmı (1sn..1dk)
    else teslim
        T->>R: ApplyAsync (yerel ya da NodeService/Deliver)
        R->>R: IsSignalAccepted(RequestId)? → Ok (tekrar)
        R->>R: m.Signal(..., RequestId) → SignalRequestIds'e ekle
        R-->>H: DeliverOutcome (Delivered/NotFound/SignalLimitExceeded/AlreadyStarted/Blocked)
        H->>P: RecordLinkOutcome → ExternalWorkflowExecutionSignaled / ...Failed
    end
```

**Durum alanları.** Kaynak: `LinkInfo` (`request_id`, `kind`, `execution`, `attempt`, `initiated_event_batch_id`;
child için `started_run_id`, `started_event_id`, `parent_close_policy`; close için `notify_parent`, `notify_watcher`,
`spare_children_before_event_id`). Hedef: `FlowInfo.signal_request_ids`, `parent_*`, `parent_original_run_id`,
`original_run_id`, `previous_run_id`, `close_watcher`.

**Idempotency kimlikleri.**
- Her dış işin istek kimliği **`"{runId}:{initiatedEventId}"`** (`NewLink`, [FlowMachine.cs:2058](../../src/Seyir.Core/Flows/FlowMachine.cs#L2102)):
  aynı iş her yeniden denemede aynı kimlikle gider. Run'a bağlı olduğu için reset'in yeni run'ı yeniden teslim eder
  (Temporal da yeni kimlik üretir). Close kaydı da aynı biçimde; watcher bildirimi `+":watch"`, child doğrulaması
  `+":verify"` son ekini alır.
- **Signal:** hedefte `SignalRequestIds` kümesiyle; `Signal` bu denetimi **kapanış denetiminden önce** yapar, böylece
  teslim edilmiş signal'ın tekrarı hedef kapandıktan sonra da `Delivered` döner, "bulunamadı"ya dönmez
  ([FlowMachine.cs:1120](../../src/Seyir.Core/Flows/FlowMachine.cs#L1145)).
- **Kimlik silinmez:** Temporal teslim yazıldıktan sonra hedefteki kimliği siler (`RemoveSignalMutableState`). Seyir
  silmez ([QueueProcessors.cs:1452](../../src/Seyir.Core/Queues/QueueProcessors.cs#L1780)): kira kaybını geç fark eden eski
  sahip kaydı bayat önbellekten okuyup sonradan teslim edebilir; kimlik silinmiş olsaydı signal ikinci kez yazılırdı. Eski
  sürüm göndericilerin `ForgetSignal` isteği yok sayılır. Kimlikler run başına signal sınırıyla (10 000) sınırlıdır.
- **İptal:** hedefte `CancelRequested` zaten doğruysa ikinci istek olay yazmaz; kapanmış hedefe iptal/sonlandırma
  başarılı sayılır.
- **Child başlatma:** istek kimliği başlatmanın `RequestId`'si olur; `StartChildAsync` ([FlowRelay.cs:298](../../src/Seyir.Core/Flows/FlowRelay.cs#L299))
  önce güncel run'ın bu ebeveynin bu başlatan olayının zinciri olup olmadığına bakar (`IsChildOf` +
  `ParentInitiatedEventId`; kapanmış olsa da) ve öyleyse yeni child başlatmadan ona **bağlanır**; güncel run yoksa
  (olağan yol) `FlowEngine.StartAbsentAsync` ile başlatır: aynı okuma yinelenmez, arada doğan bir run'ı yazının koşulu yakalar; `AlreadyRunning/ReuseRejected`
  sonucu da aynı denetimden geçer. Böylece yanıtı kaybolan ya da eski sahibin geç teslimi, child arada ardıl run'la
  kapanmış olsa bile ikinci bir child başlatmaz. Kaynak tarafta başlama zaten yazıldıysa (`started_run_id` dolu) her sonuç
  tekrardır (`RecordChildStartOutcome` → Stale). Child'ın önceliği Temporal'daki gibi `Priorities.Merge(ebeveyn, child)`'dır:
  ebeveynin teslim anındaki önceliği `DeliverStart.parent_priority` ile taşınır (eski göndericide yok: yalnızca child'ınki);
  başlatma olayında child komutunun kendi önceliği kalır, birleştirilmiş değer child'ın `FlowInfo.priority`'sine yazılır.

**Continue-as-new sonrası geç gelen signal'lar.** Run ID'siz signal güncel run'a gider. Signal ilk run'a teslim edilmiş,
hedef sonra continue-as-new yapmışsa, geç teslim (yanıtı kaybolan deneme ya da eski sahip) yeni run'a gider ve orada kimlik
yoktur. Temporal'da tekilleştirme run başınadır (tekrar yeni run'a yazılabilir); Seyir bunu kapatır
([FlowRelay.cs:70](../../src/Seyir.Core/Flows/FlowRelay.cs#L70)–[126](../../src/Seyir.Core/Flows/FlowRelay.cs#L131)):
1. `Op` içinde, güncel run'da kimlik yoksa ve run başlatan olaydan sonra başlamışsa (`StartedAfterSource`: run'ın
   `StartTime`'ı > başlatan olayın zamanı (`Delivery.SourceEventTime`) − 10 sn saat kayması payı, ve `PreviousRunId` dolu)
   yazı yapılmadan `Stale` dönülür ve `lookBack = PreviousRunId` işaretlenir.
2. `AcceptedByEarlierRunAsync` zincirde geriye, başlatan olaydan (kayma payıyla) önce başlamış ilk run'a kadar (o dahil,
   en çok `MaxLookBackRuns` = 8 run) kimliği arar. Bulursa `Delivered`, olay yazılmaz.
3. Bulamazsa `verified = lookFrom` (aynı run bir daha taranmaz) ve teslim güncel run'a yeniden uygulanır. Tarama ile yazı
   arasında hedef yeniden continue-as-new yaparsa tarama yeni güncel run için tekrarlanır; `MaxLookBackAttempts` (3) aşılırsa
   `RelayUnavailableException` (teslim geri çekilip yeniden denenir).
4. Güncel run **kapalı** olsa bile bu tarama Guard'dan önce yapıldığı için geç teslim "bulunamadı" değil "teslim edildi"
   döner (test: `A_late_delivery_is_deduplicated_several_runs_back_and_when_the_current_run_is_closed`).

Tarama yalnızca `Signal` türünde ve `SourceEventTime` taşıyan teslimlerde yapılır; aksi halde ek okuma yoktur.

**Diğer kenar durumları.**
- **Kendine signal/iptal:** hedefe gitmeden `NotFound` (run ID farklı olsa bile) — Temporal ile aynı.
- **`child_workflow_only`:** hedef gönderenin child'ı değilse `NotFound`. Ebeveyn reset'lendiyse `IsChildOf` soyu
  (`ParentOriginalRunId`) da kabul eder.
- **Kapanış politikası teslimleri** `FirstRunId` ile sınırlıdır (continue-as-new yapmış child'ın güncel run'ı da
  hedeflenir ama ID'si yeniden kullanılmış yabancı bir workflow korunur), 16'lık paralellikle gönderilir; kapanış işleri
  kapanmış run'da da ertelenip yeniden denenir (`DeferLink`/`RequeueLink` Close'u kapanıştan sonra da işler).
- **Child kapanışı reset'lenmiş ebeveyne:** kayıtlı ebeveyn run'ı kapanmış ya da yoksa ve child reset noktasından önce
  başlatılmışsa, kapanış aynı soydan güncel run'a yönlendirilir ([FlowRelay.cs:132](../../src/Seyir.Core/Flows/FlowRelay.cs#L132)).
- **Reset run'ının devraldığı başlamış child:** `VerifyChild` teslimi zincirin durumunu sorar, kapandıysa kapanış olayını
  döner ve yeni run'a yazılır (`VerifyChildAsync`, [FlowRelay.cs:372](../../src/Seyir.Core/Flows/FlowRelay.cs#L375) ve
  [QueueProcessors.cs:1462](../../src/Seyir.Core/Queues/QueueProcessors.cs#L1861)).
- **Sonuç eşlemesi:** hedefte `Invalid` signal için `SignalLimitExceeded` (Temporal: `SignalCountLimitExceeded`),
  diğerleri için `NotFound`; `LimitExceeded`/`CellLost`/`Conflict` geçici → `RelayUnavailableException` → `DeferLink`
  (1 sn → 1 dk, `RelayBackoff`, [FlowMachine.cs:2449](../../src/Seyir.Core/Flows/FlowMachine.cs#L2497)). Kaynak run'a
  yazı çakışırsa aralık yeniden işlenir; hedefte istek kimliği tekrarı engeller.

**Kalıcılık.** `LinkInfo` flow parçası (kind = Link), `RelayRecord` relay kuyruğunda, `RelayRetry` alarmı. Hepsi kaynak
run'ın yazısıyla aynı transaction'da. Relay kuyruğu dispatch'le aynı okuma sınırını ama ayrı döngüyü kullanır
([04-cell-kuyruklar.md](04-cell-kuyruklar.md)).

**Bilinen eksikler** (README "Dış signal ve dış iptal", "Child workflow", "Trace'ler"): `Relay` kuyruk türü eski sürüm
düğümlerce işlenmez (karışık sürümlü kümede kullanılmamalı); başka realm'i hedefleyen komutlar varsayılan olarak reddedilir
(`AllowCrossRealmCommands`); aynı turn'de signal gönderip kapanan workflow'un signal'ı teslim edilmez (Temporal ile aynı);
relay span'ları tek adla (`OutboundTask`). Geç signal taraması 8 run ve 10 sn saat kayması varsayımıyla sınırlıdır: düğüm saatleri
arasındaki kayma 10 sn'yi aşarsa ya da hedef başlatan olaydan sonra 8'den fazla continue-as-new yaptıysa geç teslim yeni
run'a ikinci kez yazılabilir (koddan çıkarım; testle doğrulanmadı). Eski sürüm göndericiler `SourceEventTime` doldurmazsa
tarama yapılmaz.

---

### 9. Cron (workflow `CronSchedule`)

**Temporal'da.** Workflow başlatılırken bir cron ifadesi verilirse workflow her zamanlamada yeni bir run olarak çalışır:
ilk run sonraki zamanlamada başlar; her run kapanınca (tamamlanma, retry'lar bittikten sonra başarısızlık ya da zaman
aşımı) sıradakini zamanlar. İptal ve sonlandırma cron'u durdurur. SDK'da `WorkflowOptions.CronSchedule`; workflow kodu
önceki run'ın sonucunu `LastCompletionResult` olarak görebilir. (Yeni kodda Schedules önerilir; bkz. [09-schedule.md](09-schedule.md).)

**Seyir'de modelleme.**
- **Ayrıştırma** `WorkflowCron.Parse` ([WorkflowCron.cs:31](../../src/Seyir.Core/Flows/WorkflowCron.cs#L31)): robfig
  `ParseStandard` kuralları — beş alan, `@yearly/@monthly/@weekly/@daily/@midnight/@hourly`, `@every <Go süresi>`
  (saniyeye yuvarlanır, en az 1 sn, en çok 100 yıl), isteğe bağlı `CRON_TZ=`/`TZ=` öneki (sistem tz veritabanından); saat
  dilimi yoksa UTC; en uzun 1000 karakter. robfig gün-ay ve gün-hafta ikisi de kısıtlıysa **VEYA** uygular, Cronos **VE**
  uygular: ifade iki Cronos ifadesine bölünür ve `Next` erken olanı alır ([:89](../../src/Seyir.Core/Flows/WorkflowCron.cs#L89)).
- **Doğrulama** `CronValidation.Validate` (başlatma, child ve continue-as-new komutları): ayrışmayan ya da hiç tetiklenmeyen
  ifade reddedilir.
- **İlk run:** `FlowMachine.Start` cron varsa ve devam (continuation) değilse ilk turn gecikmesini sonraki zamanlamaya
  kadar ayarlar ([FlowMachine.cs:538](../../src/Seyir.Core/Flows/FlowMachine.cs#L548)); `FirstTurn` alarmı ile açılır.
- **Ardıl:** `CronSuccessor` ([FlowMachine.cs:1836](../../src/Seyir.Core/Flows/FlowMachine.cs#L1880)) tamamlanmada
  (`CompleteWorkflowExecution`, sonuç `LastCompletionResult` olur), başarısızlık/zaman aşımında retry politikası izin
  vermediyse (`SuccessorAfterFailure`; önce retry) çağrılır; `ContinueAsNewInitiator.CronSchedule`, deneme 1,
  gecikme = sonraki zaman − şimdi (sıkı döngü koruması `MinRunBackoff` ile en az 1 sn ömür). Ardıl kapanışla aynı yazıda
  doğar; kapanış olayı `NewExecutionRunId` taşır. Girdi, header ve search attribute'lar motor tarafından önceki run'ın
  başlangıç olayından kopyalanır (`CompleteSuccessorAsync`).
- Continue-as-new komutunda cron boşsa zincirinki sürer ([FlowMachine.cs:3504](../../src/Seyir.Core/Flows/FlowMachine.cs#L3568)).

```mermaid
sequenceDiagram
    participant C as İstemci
    participant M1 as Run 1
    participant M2 as Run 2
    C->>M1: Start(CronSchedule="0 * * * *")
    M1->>M1: FirstTurnTime = Next(now), FirstTurn alarmı
    Note over M1: zamanı gelince ilk turn
    M1->>M1: CompleteWorkflowExecution(result)
    M1->>M1: CronSuccessor: Next(now) ≤ zincir bitişi?
    M1->>M2: aynı yazıda ardıl (Initiator=CronSchedule, FirstTurnDelay, LastCompletionResult)
    Note over M2: sonraki zamanlamada ilk turn
```

**Durum alanları.** `FlowInfo.cron_schedule` (her `WorkflowExecutionStarted` olayına da yazılır), `first_turn_time`,
`execution_expiration_time`.

**Kenar durumları.** Sıradaki zamanlama zincirin bitişini (execution timeout) aşıyorsa ardıl doğmaz.
`SignalFromStart` cron'lu run'ın ilk turn gecikmesini erkene almaz (yalnızca başlatma gecikmesinde). `@every` robfig gibi
saniyeye yuvarlanmış an + süre olarak hesaplanır.

**Bilinen eksikler** (README "Cron"): Cronos'un robfig'de olmayan sözdizimi (`L`, `W`, `#`, gün-hafta `7`) kabul edilir;
`CRON_TZ` ile yaz saati geçişinde atlanan an robfig gibi atlanmaz, sonraki geçerli ana kayar; `WorkflowStartDelay` ile
birlikte kullanılamaz.

---

### 10. Workflow duraklatma (pause/unpause)

**Temporal'da.** `PauseWorkflowExecution` çalışan bir workflow'u duraklatır: yeni workflow task açılmaz, bekleyen
activity'ler dağıtılmaz; timer'lar ateşlenir, signal'lar ve iptal istekleri geçmişe yazılır ama workflow kodu onları
duraklatma kalkınca (`UnpauseWorkflowExecution`) görür. Geçmişe `WorkflowExecutionPaused`/`Unpaused` olayları yazılır
(worker'ın yok sayabileceği türden). Durum dışarıda `PAUSED` görünür (describe, görünürlük); içeride run açıktır.
Davranış Temporal sunucu kaynağından doğrulandı (`service/history/api/pauseworkflow`, `unpauseworkflow`).

**Seyir'de** ([FlowMachine.Pause.cs](../../src/Seyir.Core/Flows/FlowMachine.Pause.cs)):

- Durum `FlowInfo.pause`'tadır (`FlowPause`: zaman, kimlik, gerekçe, istek kimliği). `Info.Status` `Running` kalır
  (`IsRunning` doğru); [`FlowExecutionInfo.Of`](../../src/Seyir.Core/Flows/FlowExecutionInfo.cs) dışarıya `Paused`
  verir. Katalog kaydının durumu da `Paused`'tur (`CatalogEntries.Of`), böylece `ExecutionStatus = 'Paused'` sorgusu ve
  arayüz listesi onu bulur; `ExecutionStatus = 'Running'` onu saymaz (Temporal'daki gibi).
- [`PauseWorkflow`](../../src/Seyir.Core/Flows/FlowMachine.Pause.cs#L29): kapalı run `Closed`; zaten duraklatılmışsa aynı
  `request_id` `Ok` (işlemsiz), başkası `Stale`. Olay, turn sürüyorsa inbox'a, değilse doğrudan yazılır.
- **Zamanlanmış ama başlamamış turn** ([`FailTurnForPause`](../../src/Seyir.Core/Flows/FlowMachine.Pause.cs#L75)): Temporal'daki
  gibi aynı yazıda başarısız sayılır (`ApplyWorkflowExecutionPausedEvent` → `failWorkflowTask`). Geçmiş Temporal 1.32.3
  ile birebirdir (CLI 1.10.2'nin dev sunucusunda denendi): `WorkflowTaskFailed` (neden 39
  `WORKFLOW_PAUSE_REQUESTED_BEFORE_TASK_STARTED`, kimlik `history-service`, `started_event_id` 0), **ardından**
  `WorkflowExecutionPaused`. Spekülatif turn (update için açılmış, yazılmamış) önce `WorkflowTaskScheduled`, sonra
  sentezlenmiş bir `WorkflowTaskStarted` (olay zamanı Unix 0, kimlik `history-service`, istek kimliği `emptyUuid`) ile
  yazılır ve `WorkflowTaskFailed` bu Started'ı gösterir (Temporal'ın `AddWorkflowTaskFailedEvent`'i spekülatif task için
  aynısını yapar). Sticky kapanır, `Info.Turn` boşalır; kuyruktaki görev, geri çekilme (`TurnRetry`) ve sticky
  ScheduleToStart alarmları turn'ü bulamayıp bayatlar. Başlamış turn'e dokunulmaz (aşağıda).
- [`UnpauseWorkflow`](../../src/Seyir.Core/Flows/FlowMachine.Pause.cs#L112): duraklatılmamışsa `Stale`; kaldırınca turn
  yoksa ilk turn gecikmesi bitmişse ilk turn'ü, gecikme yoksa her zaman 1. denemeyle yeni bir turn açar (Temporal: unpause
  `CreateWorkflowTask: true`, deneme sayacı duraklatmada 1'e döner). Geçmiş: `WorkflowExecutionUnpaused`,
  `WorkflowTaskScheduled` (attempt 1). Duraklatılmışken yalnızca başlamış turn kalabilir; o turn bitince gelen
  kutusundaki olay yeni turn açar. Önceki sürümün (bu değişiklikten önce) duraklattığı run'da kalmış başlamamış turn
  yeniden dağıtılır. Başlamamış, duraklatılmamış, geri çekilmede olmayan step'lerin görevlerini yeniden
  verir (`AddStepDispatchTask`; süreleri yeniden kurmaz). Duraklatmadan önce verilmiş ama alınmamış görev ikinci kez
  verilir; ikincisi bayat bulunur (zararsız, backlog büyür).
- **`TemporalPauseInfo` arama özniteliği** ([`RefreshPauseInfoAttribute`](../../src/Seyir.Core/Flows/FlowMachine.Pause.cs#L197);
  Temporal: `updatePauseInfoSearchAttribute`): `Info.SearchAttributes`'a yazılan KeywordList. Değerler Temporal'ınkiyle
  aynı biçimdedir: run duraklatılmışsa `Workflow:<workflow id>` ve gerekçe boş değilse `Reason:<gerekçe>`; duraklatılmış
  (`StepInfo.paused`, elle ya da workflow kuralıyla) her bekleyen activity türü için bir kez
  `property:activityType=<tür>`. Liste boşalınca attribute silinir. Yeniden hesaplandığı yerler: pause/unpause,
  `PauseSteps`/`UnpauseSteps`/`ResetSteps`, kuralla duraklatma (`PauseStepByRule`) ve duraklatılmış step'in bekleyenlerden
  çıkması. Değer değişmediyse görünürlük yazılmaz. Describe'da, `ListWorkflowExecutions`/`Count` sorgusunda
  (`TemporalPauseInfo = 'Workflow:x'`) ve `GetSearchAttributes`'ta sistem özniteliği olarak görünür ([08](08-gorunurluk-namespace.md)).
  Workflow olmayan flow'da (standalone activity) yazılmaz. Önceki sürümde duraklatılmış run ve activity'ler için geriye
  dönük doldurma yoktur: attribute bir sonraki pause durum değişikliğinde yazılır. Continue-as-new, retry/cron ve reset yeni run'a taşımaz
  (yeni run'ın öznitelikleri komuttan ya da Started olayından gelir).
- **Kapılar** (duraklatılmışken): `ScheduleTurn` turn zamanlamaz, `AddTurnDispatch` dağıtmaz; `AddStepDispatchTask` (bütün step
  dağıtımları buradan geçer) görev yazmaz ama `ScheduleToStart` süresi kurulur; `RecordTurnStarted` başlamamış turn için
  (savunma; duraklatmada böyle turn kalmaz), `RecordStepStarted` her step için `Stale` döner (lane'deki görev bayatlar); `AddExternal` (signal, timer, iptal…) olayı
  yazar ama turn açmaz; `CompleteTurn` sonrası yeni turn, spekülatif turn ve eager activity açılmaz
  (`CanOpenSpeculative`); turn heartbeat'i (`ForceCreateNewWorkflowTask`) durum değişmeden `FlowOpResult.Paused` ile
  reddedilir (`FailedPrecondition` "Workflow is paused and force create new workflow task is not allowed."). Step
  `ScheduleToStart` ve `ScheduleToClose` süreleri Temporal'daki gibi işlemeye devam eder (zaman aşımı olayı yazılır, turn
  duraklatma kalkınca açılır). Sürmekte olan turn ve activity denemeleri biter; heartbeat'in `activity_paused`'ı `false`
  kalır. Sürmekte olan turn workflow'u kapatmak isterse inbox'taki duraklatma olayı yüzünden `UnhandledCommand` ile
  başarısız olur ve yeni turn duraklatma kalkınca açılır (Temporal'da da tamponlanmış olay aynı sonucu verir).
- Motor: update `UpdateAdmissionKind.Paused` → `FailedPrecondition` ("Workflow is paused. Cannot update the
  workflow."); query `QueryRejected{Status: PAUSED}`. Sonlandırma ve run zaman aşımı çalışır. Reset yeni run'a
  duraklatmayı taşımaz.
- `WaitReason.Paused` teşhis ([07](07-lanes-workers.md)) ve arayüzde ([12](12-host-gozlem-ui.md)) görünür.

**Temporal'dan farklar.**

| Konu | Temporal | Seyir |
| --- | --- | --- |
| Duraklatılmışken başarısız olan activity'nin yeniden denemesi | Dağıtılıyor görünüyor (doğrulanmadı) | Dağıtılmaz, kalkınca dağıtılır |
| Özellik bayrağı | `frontend.WorkflowPauseEnabled` (varsayılan kapalı) | Her zaman açık |
| Duraklatılmış activity bekleyenlerden çıkınca (`TemporalPauseInfo`) | `property:activityType=…` bayat kalır, run kapanınca da (1.32.3'te denendi) | Tür listeden düşer; kapanan run'ın değeri kapanış anındaki gibi kalır |
| `TemporalPauseInfo`'daki activity türlerinin sırası | Go map sırası (belirsiz) | Sıralı (ordinal) |
| Başarısızlık sonrası (2.+ deneme) bekleyen turn'ün duraklatmada başarısızlığı | Transient task'ın `WorkflowTaskFailed`'ı yazılmaz (kaynaktan; denenmedi) | Seyir her denemeyi yazdığı için `WorkflowTaskFailed` yazılır (05 §4.3) |
| Spekülatif turn'ün Scheduled olayı geçmiş okumasında | Duraklatmadan önce de `GetWorkflowExecutionHistory`'de görünür | Yazılana kadar görünmez (duraklatmada Temporal'la aynı olaylar yazılır) |
| Toplu pause/unpause | `StartBatchOperation`'da yok | Yok |
| İlk turn gecikmesindeyken unpause | Hemen workflow task zamanlar | Gecikmenin bitmesini bekler |
| Duraklatılmışken başarısız olan (başlamış) turn | Deneme sayısı sürer (kaynaktan; denenmedi) | Yeni turn duraklatma kalkınca 1. denemeyle açılır |
| Var olan kimlikli update | `FailedPrecondition` (duraklatma denetimi önce) | Var olan update'e bağlanır (tekilleştirme önce) |
| `GetWorkflowExecutionHistory` `CloseEvent` + `WaitNewEvent` duraklatılmış run'da | Hemen son olayı döner (yalnızca `RUNNING` çalışıyor sayılır) | Kapanışı bekler (SDK sonuç beklemesi sürer); beklemesiz istekte Temporal gibi son olay döner ([11](11-api.md)) |
| Kapanan run'ın `pause_info`'su | Doğrulanmadı | Describe'da kalır (durum kapanış durumudur) |

Hata kodları Temporal'ınki gibidir: ikinci duraklatma ve duraklatılmamışa unpause `FailedPrecondition`, kapalı ya da
olmayan workflow `NotFound`, 1000 bayttan uzun kimlik/gerekçe/istek kimliği `InvalidArgument`
([11](11-api.md)).

---

## Durum, invariant'lar ve eşzamanlılık

- **Tek yazar:** `FlowMachine` yalnızca `FlowEngine.UpdateAsync` içinde, flow'un `Entry.Lock` semaforu altında çağrılır.
  `FlowUpdates`'in kendi `Lock`'u vardır: hem API isteklerinden (Admit, Find) hem turn başlatma/tamamlamadan
  erişilir; `FlowUpdate.Stage` yalnızca o kilit altında değişir.
- **Bekleyenlere sonuç commit'ten sonra:** update sonuçları (`ApplyTurn`, `AfterCommit`) yalnızca yazı commit edilince
  verilir (`committed` geri çağrısı kilit bırakılmadan çalışır). Yazı istisna atarsa sonuç bilinmediği için kayıtlar
  `Cleared` ile temizlenir.
- **Spekülatif turn asla kalıcı değil:** `Append` ve `TakeChanges` → `Materialize`. `Materialize`'ın kimlik invariant'ı
  (ayrılmış kimlik = yazılan kimlik) bozulursa `InvalidOperationException`.
- **Spekülatif teslim ve zamanlayıcılar kilit bırakıldıktan sonra** kurulur (`finally` içinde `ScheduleSpeculative`):
  eşleşen poller turn'ü başlatmak için aynı kilidi ister.
- **Reset'in rebuild'i kilit dışında** (ilk deneme) yapılır; tutarlılık Op içindeki uç denetimiyle sağlanır.
- **Relay idempotency'si hedefte:** gönderen tarafta sonuç yazılamazsa iş yeniden teslim edilir; doğruluk hedefteki
  istek kimliği/child zinciri denetimine dayanır.
- **Olaysız işlemler:** `ResetSticky` hiçbir şey yazmaz; step operasyonları olay yazmaz ama step kaydını yazar.

## Kalıcılık / diğer alanlarla sınırlar

| Özellik | Kalıcı | Yalnızca bellek |
| --- | --- | --- |
| Update | `FlowInfo.updates`, Accepted/Completed/Admitted olayları | `FlowUpdates` kaydı (kabul edilmemiş istekler, bekleyenler) |
| Spekülatif turn | — (çevrilince normal turn) | turn, sentezlenmiş olaylar, doğrudan teslim, zaman aşımı `ITimer`'ları |
| Sticky | `sticky_task_queue`, `TurnInfo.sticky`, ScheduleToStart alarmı | sticky lane'ler; `ResetSticky` sonraki yazıya kadar |
| Reset | yeni run kaydı + dal, kapanış, `reset_run_id` (tek yazı) | `_resetSuccessor` (işlem süresince) |
| Standalone | `kind`, `activity_outcome`, `activity_step` | — |
| Step operasyonları | `StepInfo` alanları, dispatch/alarm görevleri | — |
| Dispatch retry | `DispatchRetry` alarmı | `DispatchProcessor._unreachable` soğuma tablosu |
| Relay | `LinkInfo`, `RelayRecord`, `RelayRetry`, hedefte `signal_request_ids` | işleyicinin journal önbelleği (`_batch`) |
| Cron | `cron_schedule`, `FirstTurn` alarmı, ardıl run | — |

Kim çağırır: `WorkflowServiceEndpoint.Update/ActivityOperations/StandaloneActivity/Query` ve `ResetWorkflowExecution`
([11-api.md](11-api.md)); `FlowTaskStarter` (`SendUpdates`, `SpeculativeEvents`; [07-lanes-workers.md](07-lanes-workers.md));
`DispatchProcessor`/`FlowRelayHandler`/`FlowAlarmHandler` ([04-cell-kuyruklar.md](04-cell-kuyruklar.md)); `SeyirNode` ve
`NodeServiceEndpoint` (relay taşıması; [03-node-kume.md](03-node-kume.md)). Store portları: `IFlowStore`, `IJournalStore`
([10-persistence.md](10-persistence.md)).

## Yapılandırma ve sınırlar

| Ayar / sabit | Varsayılan | Yer |
| --- | --- | --- |
| `FlowMachineLimits.MaxInFlightUpdates` | 10 | [FlowMachine.cs:355](../../src/Seyir.Core/Flows/FlowMachine.cs#L365) |
| `MaxInFlightUpdateBytes` | 20 MB | [FlowMachine.cs:358](../../src/Seyir.Core/Flows/FlowMachine.cs#L368) |
| `MaxUpdatesPerRun` | 2000 | [FlowMachine.cs:352](../../src/Seyir.Core/Flows/FlowMachine.cs#L362) |
| `MaxSignalsPerRun` | 10 000 | [FlowMachine.cs:325](../../src/Seyir.Core/Flows/FlowMachine.cs#L335) |
| `AllowCrossRealmCommands` | false | [FlowMachine.cs:289](../../src/Seyir.Core/Flows/FlowMachine.cs#L299) |
| `SpeculativeScheduleToStart` | 5 sn | Speculative.cs:30 |
| `MaxDiscardedSpeculativeEvents` | 10 | Speculative.cs:241 |
| `DefaultStickyScheduleToStart` / `MaxStickyScheduleToStart` | 10 sn / 30 sn | Sticky.cs:17, :23 |
| `MaxReapplyChain` | 100 run | FlowEngine.Reset.cs:25 |
| `RelayBackoff` (relay ve dispatch ertelemesi) | 1 sn → 1 dk | FlowMachine.cs:2348 |
| `DispatchProcessor.UnreachableCooldown` / `Max…` | 5 sn / 5 dk | QueueProcessors.cs:140 |
| `RelayTarget.ClockSkew` / `MaxLookBackRuns` / `MaxLookBackAttempts` | 10 sn / 8 / 3 | FlowRelay.cs:219–225 |
| `WorkflowCron.MaxLength` | 1000 | WorkflowCron.cs:14 |
| `FlowEngineOptions.MaxConditionRetries` | 3 | FlowEngine.cs:27 |
| `Seyir:StickyExecution` | true | README / [12-host-gozlem-ui.md](12-host-gozlem-ui.md) |
| `Seyir:EagerActivityExecution` | true | README / [12-host-gozlem-ui.md](12-host-gozlem-ui.md), [05 §4.3](05-flow-cekirdek.md) |

## Testler

| Alan | Dosyalar |
| --- | --- |
| Update | `tests/Seyir.Core.Tests/FlowMachineUpdateTests.cs`, `tests/Seyir.Engine.Tests/FlowUpdateTests.cs`, `tests/Seyir.Sdk.Tests/UpdateWithStartTests.cs` |
| Spekülatif turn | `tests/Seyir.Core.Tests/FlowMachineSpeculativeTests.cs` (21 test: atma, çevirme, zaman aşımı nesli, geç tamamlama), `FlowUpdateTests.Speculative_turn_that_is_never_started_times_out_into_a_normal_turn` |
| Sticky | `tests/Seyir.Core.Tests/FlowMachineStickyTests.cs` |
| Reset / rebuild | `tests/Seyir.Core.Tests/FlowMachineRebuildTests.cs` (canlı durumla rebuild durumunun her turn'de eşitliği), `tests/Seyir.Engine.Tests/FlowResetTests.cs`, `tests/Seyir.Sdk.Tests/ResetChildTests.cs`, `ResetUpdateTests.cs`, `UiResetTests.cs`, reset+child senaryoları `tests/Seyir.Engine.Tests/FlowRelayTests.cs` |
| Standalone | `tests/Seyir.Core.Tests/FlowMachineStandaloneTests.cs`, `tests/Seyir.Sdk.Tests/StandaloneActivityTests.cs` |
| Step operasyonları | `tests/Seyir.Core.Tests/FlowMachineStepOperationTests.cs`, `tests/Seyir.Sdk.Tests/ActivityOperationsTests.cs` |
| Dispatch retry | `FlowEngineTests`/`LaneTests` içinde (ayrı dosya yok; doğrulanmadı hangi testlerin kapsadığı) |
| Relay | `tests/Seyir.Core.Tests/FlowMachineExternalTests.cs`, `FlowMachineChildTests.cs`, `tests/Seyir.Engine.Tests/FlowRelayTests.cs` (geç teslim tekilleştirmesi: `A_late_delivery_*`, `Redelivery_after_a_lost_outcome_*`, `Late_child_start_after_the_chain_closed_*`), `tests/Seyir.Sdk.Tests/MultiNodeTests.cs` |
| Cron | `tests/Seyir.Core.Tests/FlowMachineWorkflowRetryTests.cs` (`Cron_*`, `Invalid_cron_expressions_are_rejected`) |
| Workflow duraklatma | `tests/Seyir.Core.Tests/FlowMachinePauseTests.cs`, `tests/Seyir.Sdk.Tests/WorkflowPauseApiTests.cs` |

Çalıştırma: `dotnet test tests/Seyir.Core.Tests --filter "FullyQualifiedName~Speculative"` gibi; SDK testleri gerçek bir
sunucu ayağa kaldırır. Ayrıntı [13-test-altyapi.md](13-test-altyapi.md).

## Değişiklik yaparken dikkat

- **`Append`'den önce `Materialize`:** spekülatif turn varken olay yazan yeni bir yol eklersen `Append`'i kullan; `Pending.NewEvents`'e
  doğrudan ekleme kimlik invariant'ını bozar. Turn'ü bitiren yeni yol `Materialize(withTasks: false)` çağırmalı (kalıcı
  dispatch/alarm gereksiz).
- **`CanOpenSpeculative`/`HasPendingChanges`:** makineye yeni bir değişiklik koleksiyonu eklersen `HasPendingChanges`'e ve
  `TakeChanges`'in boşluk denetimine ekle; yoksa spekülatif turn yazılmamış değişiklikle açılabilir.
- **Update mesajı türü eklemek:** `ValidateMessages` (durum geçişleri) + `ApplyMessage` + `UpdateMessageKind` +
  `FlowUpdates.ApplyTurn`. Run kapanırken davranış `AfterCommit`'te.
- **Rebuild'e yeni olay türü:** canlı yolda kalıcı durum üreten her yeni olay için `Fold`'a bir dal ekle ve
  `FlowMachineRebuildTests.Rebuilt_state_matches_the_live_state_at_every_started_turn`'e senaryo koy. Yeni bekleyen iş türü
  için `RefreshTasks`.
- **Yeniden uygulanacak olay türü:** `FlowEngine.ResetAsync`'in toplama filtresi (`Reapplied`, `IsChildEvent`) +
  `CompleteReset`'in filtresi ve sınır hesabı.
- **Yeni relay iş türü:** proto `Delivery.work` oneof'u, `RelayTarget.ApplyAsync` switch'i ve sonuç eşlemesi,
  `FlowRelayHandler.DeliveryOf`, kaynakta `RecordLinkOutcome`. İstek kimliğini run + olaydan türet; hedefte tekilleştir.
  Karışık sürümlü küme uyarısını unutma.
- **Step operasyonu eklemek:** olay yazma; çalışan denemeyi değiştirme, `*Requested` bayrağı koy ve `ApplyPendingStepReset`'te
  uygula; son tarihi kaydıran her değişiklikte `RearmStepTimeouts` ve `RecheckStepDeadline`'ın kapsadığından emin ol;
  `_unstartedSteps`/`_backoffSteps` sayaçlarını `LeaveBackoff`/`RedispatchStep` ile tutarlı tut.
- **Workflow duraklatma kapıları:** turn ya da step dağıtan, turn açan yeni bir yol `IsPaused`'a bakmalı (ya da var olan
  `ScheduleTurn`/`AddTurnDispatch`/`AddStepDispatch`/`DispatchStep`'ten geçmeli). `UnpauseWorkflow` duraklatma sırasında
  bekletilen her işi yeniden başlatmalı.
- **`HasTurns` denetimi:** workflow'a özgü yeni bir işlem standalone activity ve schedule'da `Stale` dönmeli.
- **Cron:** `Next` null dönebilir (ifade bir daha tetiklenmez); zincir bitişi denetimini koru.

## Bilinen eksikler

README "Bilinen eksikler" ve koddan, bu alana ait olanlar (ayrıntı her özelliğin kendi bölümünde):
- Kabul edilmemiş update'ler ve spekülatif turn bellekte: cell devri/düğüm çökmesi → istemci `Unavailable`, yeniden dener.
- Normal turn sonrası kalan update için spekülatif turn kuyruktan gider (Temporal cevapta döner).
- Sticky kuyruklar bellekte; çökmede sticky süresi kadar bekleme.
- Reset: `PostResetOperations` yok; R sonrası başlatılmış child'lar yeniden başlatılmaz; reset sınırı aşan yeniden
  uygulamada reddedilir (Temporal'dan fark).
- Standalone activity: `completion_callbacks` yok; listede `PAUSED` yok; Describe uzun beklemesi seçenek değişikliğinde
  uyanmaz.
- Dispatch: yanıt vermeyen sahip döngüyü 30 sn tutar; tek bölümlü task queue.
- Relay: karışık sürümlü kümede kullanılmamalı; cross-realm komutlar varsayılan kapalı; tek span adı.
- Cron: Cronos sözdizimi farkları ve DST davranışı; `WorkflowStartDelay` ile birlikte yok.
- Kodda bu dosyalarda `TODO`/`NotSupported`/`FeatureDisabled` işareti görülmedi.
