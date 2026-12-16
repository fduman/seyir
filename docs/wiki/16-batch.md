# 16 — Batch işleri (toplu işlemler)

> **Önce bilinmesi gerekenler.** Temporal'da *batch operation*, bir görünürlük sorgusuna uyan (ya da açıkça listelenen)
> bütün workflow'lara aynı işlemi uygular: "`WorkflowType='Siparis' AND ExecutionStatus='Running'` olanların hepsini
> sonlandır" gibi. Temporal bunu sistemin kendi worker'ında çalışan bir workflow'la (`temporal-sys-batch-workflow`) yapar:
> tek bir uzun activity görünürlüğü sayfa sayfa okur ve her hedef için normal API çağrısını yapar. Temporal UI'nin toplu
> seçim düğmeleri ve CLI'ın `--query` seçenekleri bu API'yi kullanır.

**Durum: B3** — API, küme biçim kapısı ve yürütücü var; 12
işlem türünden 11'i uygulanır (yalnızca `update_workflow_options` yok).

## Özet

Bir batch işi, schedule gibi **turn'süz özel bir flow türüdür** (`FlowInfo.Kind == 3`, `FlowMachine.BatchKind`):
flow kimliği `"\u001Fbatch\u001F" + job_id` (Temporal'da iş kimliği workflow kimliğinin kendisidir; Seyir'de önek,
kullanıcı workflow'larıyla çakışmayı ve workflow API'lerinin batch flow'una dokunmasını önler). Durum (`BatchState`)
flow kaydındadır: isteğin kendisi, toplam tahmini, başarılı/hatalı sayaçları ve yürütücünün ilerlemesi (sayfa jetonu ya da
hedef listesindeki sıra). Görünürlükte `TemporalBatcher` bölümündedir; workflow listesinde çıkmaz.

Hedeflere işlemi uygulamak flow'un işi değildir: işin cell'ini taşıyan düğümdeki **yürütücü** (`BatchRunner`) hedefleri
sayfa sayfa okur, her hedef için düğümün kendi SDK portundaki API'yi çağırır ve her sayfadan sonra ilerlemeyi flow'a
**checkpoint** olarak yazar (Temporal'daki batcher activity'si ve heartbeat'inin karşılığı). Yürütücüyü işin **uyanma
alarmı** (`BatchWake`) başlatır.

## Dosya haritası

| Dosya | Ne |
| --- | --- |
| [FlowMachine.Batch.cs](../../src/Seyir.Core/Flows/FlowMachine.Batch.cs) | `BatchStart`, `BatchProgress`, `BatchKind`, `BatchLease`, flow kimliği öneki, `StartBatch`, `FireBatchWake`, `CheckpointBatch`; `BatchOperationKinds` (işlem dalı → API türü ve Temporal memo adı) |
| [BatchRunner.cs](../../src/Seyir.Features/Batch/BatchRunner.cs) | Yürütücü: sayfalama, hız sınırı, işlem çağrıları, yeniden deneme, checkpoint; belirlenimli istek kimlikleri |
| [IBatchWakes.cs](../../src/Seyir.Features/Node/IBatchWakes.cs) | Cell'in alarm işleyicisinden yürütücüye köprü (`CellHostServices.BatchWakes`) |
| [WorkflowServiceEndpoint.Batch.cs](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Batch.cs) | Start/Describe/Stop/List RPC'leri, doğrulama, eşzamanlılık sınırı |
| [BatchOptions.cs](../../src/Seyir.Features/Node/BatchOptions.cs) | Sınırlar (`Seyir:Batch:*`) |
| [flow.proto `BatchState`](../../protos/seyir/persistence/v1/flow.proto#L299) | Kalıcı durum |
| [CatalogEntries.cs](../../src/Seyir.Core/Flows/CatalogEntries.cs#L70) | Görünürlük kaydı: bölüm, iş kimliği, memo'lar |
| `Schema/0002_contract_format_batch.sql` (iki depo) | Küme biçim düzeyi 2 (şema değişikliği yok) |
| [BatchTests.cs](../../tests/Seyir.Sdk.Tests/BatchTests.cs) | Uçtan uca API testleri |

## Akışlar

### Başlatma (`StartBatchOperation`)

[StartBatchOperationLocalAsync](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Batch.cs#L31):

1. **Kapı:** `RequireFormat(RecordFormats.BatchFlow, ...)`. Kümede batch'i tanımayan (eski sürüm) düğüm varken
   `FailedPrecondition` (bkz. "Kademeli yükseltme").
2. **Doğrulama** (hepsi `InvalidArgument`): `job_id` ve `reason` zorunlu ve boyut sınırlı; işlem dalı seçilmiş olmalı;
   `visibility_query` ile hedef listesinden **tam biri**; eski `executions` ile `target_executions` birlikte verilemez;
   `max_operations_per_second` negatif olamaz; hedef listesi en çok `MaxTargets` (1000); hedef türü işlemle uyumlu
   (workflow işlemleri `EXECUTION_TYPE_WORKFLOW`, standalone activity işlemleri `EXECUTION_TYPE_ACTIVITY`; boş tür
   işlemin türü sayılır). İşleme özgü doğrulama (`ValidateBatchOperation`): signal adı zorunlu; reset'te hedef (ilk/son
   workflow task ya da olay kimliği) zorunlu, `build_id` hedefi ve `post_reset_operations` `Unimplemented`; workflow
   activity işlemlerinde tür ya da `match_all` zorunlu. `update_workflow_options` dalı `Unimplemented`
   (`UpdateWorkflowExecutionOptions` yok).
3. Eski `executions` alanı saklanırken `target_executions`'a çevrilir (yürütücü tek alanı okur).
4. Namespace (`startsWork`), flow kimliği ve motor: istek cell'in sahibine iletilir (yan etkiden önce).
5. **Toplam tahmini:** sorgulu işte `CountAsync` (workflow sorgusu; standalone activity işlemlerinde activity sorgusu,
   `GROUP BY` reddedilir), hedef listesinde liste uzunluğu (Temporal: `TotalEstimate`).
6. **Aynı iş kimliği:** bu kimlikle bir iş (çalışan ya da saklama süresindeki kapanmış) varsa `AlreadyExists`; sınır
   denetiminden önce, böylece yanıtı kaybolmuş başlatmanın yeniden denemesi (arayüz dahil) sınıra takılmaz.
7. **Eşzamanlılık sınırı:** görünürlükte bu namespace'in çalışan batch'leri sayılır; `MaxConcurrentPerNamespace`'e (1)
   ulaşıldıysa `ResourceExhausted` "Max concurrent batch operations is reached" (Temporal ile aynı). Sayım görünürlükten
   olduğu için kısa bir gecikmeyle günceldir: çok yakın iki başlatma sınırı bir kez aşabilir (Temporal'da da).
8. `FlowEngine.StartAsync`: tip `temporal-sys-batch-workflow`, kuyruk `temporal-sys-batcher` (yalnızca kayıt, iş
   dağıtılmaz), `RejectDuplicate` (iş kimliği saklama süresi boyunca tektir), `Fail`. Çakışma ya da yeniden kullanım
   reddi `AlreadyExists` + `WorkflowExecutionAlreadyStartedFailure`. Motorda `FlowMachine.Create` →
   [StartBatch](../../src/Seyir.Core/Flows/FlowMachine.Batch.cs#L35) (`Kind = 3`, `BatchState`); turn zamanlanmaz.

### Describe, Stop, List

- **Describe** ([DescribeBatchOperationLocalAsync](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Batch.cs#L189)):
  güncel run okunur ([BatchDescriptionOf](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Batch.cs#L199)): işlem
  türü (workflow işlemlerinde enum'un kullanımdan kalkmış eski değerleri, ör. `TERMINATE`: Temporal 1.29 da bunları döndürür,
  Temporal CLI yeni `..._WORKFLOW` değerlerini tanımaz; B4'te doğrulandı), durum, başlangıç/kapanış, sayaçlar,
  kimlik (işlem mesajındaki `identity`), neden, sorgu ve hedefler. İş yoksa `NotFound`.
- **Durum eşlemesi** ([BatchStateOf](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Batch.cs#L222)): çalışan →
  `Running`, tamamlanan → `Completed`, öbür kapanışlar (sonlandırılan dahil) → `Failed`. Stop sonrası `Failed` Temporal'dan
  doğrulanmadı (plan B0).
- **Stop** ([StopBatchOperationLocalAsync](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Batch.cs#L233)): `reason`
  zorunlu; iş `Terminate` ile kapatılır. Yalnızca batch flow'una uygulanır (Temporal #12077: aksi halde batch API'si
  herhangi bir workflow'u sonlandırmanın arka kapısı olurdu); önek bunu zaten sağlar, makinede tür de denetlenir. Kapanmış
  iş `NotFound` "batch operation already completed".
- **List** ([ListBatchOperations](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Batch.cs#L250)): istek iletilmez;
  görünürlükte `TemporalBatcher` bölümü (`VisibilityQueries.BatchFilter`), çalışan ve kapanmış işler. İşlem türü kaydın
  `batch_operation_type` memo'sundan okunur. Kısa bir gecikmeyle güncellenir.

### Görünürlük kaydı

[CatalogEntries.Of](../../src/Seyir.Core/Flows/CatalogEntries.cs#L70): `TemporalNamespaceDivision = "TemporalBatcher"`,
kayıt kimliği iş kimliği (önek atılır), memo'lar Temporal'ın adlarıyla: `batch_operation_type` (`terminate`, `signal`, ...),
`batch_operation_reason`, sorgulu işte `batch_operation_visibility_query` (JSON dizesi). Workflow listesi bölüm filtresi
yüzünden batch'leri göstermez ([08](08-gorunurluk-namespace.md)).

### Uyanma ve yürütücünün başlaması

```mermaid
sequenceDiagram
    participant AQ as Alarm kuyruğu (işin cell'i)
    participant H as FlowAlarmHandler
    participant FM as FlowMachine (batch)
    participant R as BatchRunner (düğüm)
    participant API as Bu düğümün SDK portu
    AQ->>H: BatchWake{progress_version}
    H->>FM: FireBatchWake
    FM->>FM: sürüm güncel mi? evet: yeni BatchWake (şimdi + 30 sn)
    FM-->>H: Ok
    H->>R: Wake(engine, flow, cell iptali)
    R->>R: bu iş için çalışmıyorsa başlat
    loop sayfa sayfa
        R->>API: List(Workflow|Activity)Executions (sorgulu iş)
        R->>API: işlemin RPC'si (hız sınırlı; reset'te önce geçmiş okunur)
        R->>FM: CheckpointBatch(sürüm, ilerleme, son mu)
        FM->>FM: sayaçlar, jeton, sürüm++ ve yeni BatchWake (ya da kapanış)
    end
```

- **Başlatma:** [StartBatch](../../src/Seyir.Core/Flows/FlowMachine.Batch.cs#L49) hemen ateşlenecek bir `BatchWake{0}` kurar.
- **Uyanma** ([FireBatchWake](../../src/Seyir.Core/Flows/FlowMachine.Batch.cs#L66)): iş çalışıyor ve alarmın sürümü işin
  `progress_version`'ına eşitse bir sonraki uyanmayı `BatchLease` (30 sn) sonrasına kurar ve `Ok` döner; değilse bayat
  (arada checkpoint yazıldı, o kendi uyanmasını kurdu). `Ok` üzerine [FlowAlarmHandler](../../src/Seyir.Core/Queues/QueueProcessors.cs#L1501)
  düğüme haber verir (`batchWake` geri çağrısı → `IBatchWakes.Wake`). Böylece yürütücü çalışırken de her 30 sn'de bir uyanma
  olur; yürütücü zaten çalışıyorsa bir şey yapılmaz. Düğüm çökerse ya da cell taşınırsa yeni sahipte en geç 30 sn sonra
  bir uyanma yürütücüyü başlatır (Temporal: activity heartbeat zaman aşımı).
- **Yürütücü** ([BatchRunner.Wake](../../src/Seyir.Features/Batch/BatchRunner.cs#L58)): iş başına en çok bir yürütücü (düğüm içi
  sözlük); cell bırakılınca (`CellHost`'un `owned` iptali) durur. Beklenmedik hata `INodeEvents.BatchRunnerFailed` (log 1401)
  ile bildirilir; sonraki uyanma yeniden başlatır.
- **Döngü** ([RunAsync](../../src/Seyir.Features/Batch/BatchRunner.cs#L92)): durumu okur (kapanmışsa biter), sayfayı alır —
  sorgulu işte `ListWorkflowExecutions` (standalone activity işlemlerinde `ListActivityExecutions`) işin sayfa jetonuyla,
  hedef listesinde `next_target`'tan itibaren. Sayfa boyutu `clamp(hız × 20, 1, 1000)`: bir sayfa ≈20 sn sürer, ilerleme kira
  süresi içinde yazılır (Temporal'ın sayfası hep 1000). Her hedeften önce hız sınırı (başlangıçlar eşit aralıkla, `1 / hız`
  sn; hız istekteki değer, 0 ise ayar, ayarla tavanlanır; ikisi de 0 ise tavan yok, bekleme yapılmaz ve sayfa 1000;
  [`RateOf`](../../src/Seyir.Features/Batch/BatchRunner.cs#L232); 10 ms'den kısa beklemeler yapılmaz, birikip sonra beklenir) ve
  saniyede bir "iş hâlâ çalışıyor mu" denetimi (Stop sonrası en çok ~1 sn daha işlem). Sayfanın hedefleri **eşzamanlı**
  işlenir: aynı anda süren işlem sayısı eşzamanlılık penceresiyle sınırlıdır (aşağıda). Sayfa bitince (bütün işlemler
  bitince) `CheckpointBatch`; sonuç `Ok` değilse (iş kapandı, başka yürütücü ilerletti, cell kaybedildi) ya da son sayfaysa
  biter.
- **Eşzamanlılık penceresi** ([BatchWindow](../../src/Seyir.Features/Batch/BatchWindow.cs)): iş başına, AIMD (TCP'nin
  tıkanıklık penceresi gibi). 4'ten başlar, `Seyir:Batch:MaxConcurrentOperations`'ı (32) aşmaz. Pencere kadar işlem
  yavaşlamadan bitince bir artar. Bir işlemin süresi gözlenen en iyi sürenin (taban) iki katını + 2 ms'yi aşarsa ya da
  işlem geçici hatayla yeniden denendiyse dörtte üçüne iner (en çok 250 ms'de bir). Taban 30 sn'de bir gevşetilir (ikiye
  katlanır ya da son süre alınır). Kalıcı hatayla biten işlem (ör. kapanmış hedefin `NotFound`'u) pencereye girmez: çok hızlı
  dönen hata tabanı düşürürse gerçek işlemlerin hepsi yavaş sayılır ve pencere bire iner. Amaç: boş kümede hızlanmak, canlı
  trafik ağırlaşınca geri çekilmek. Temporal'ın batcher'ı hedefleri sabit eşzamanlılıkla işler. İşlemlerden biri beklenmeyen
  bir istisnayla biterse (RPC hatası değil) sayfa bırakılır ve yeniden işlenir; hedef sayılmadan atlanmaz.
- **Yeniden tarama:** yalnızca sorgulu **terminate** işinde. Son sayfa işlenince `RescanDelay` (2 sn, kapanışlar görünürlüğe
  yansısın) beklenir ve `(sorgu) AND ExecutionStatus IN ('Running', 'Paused')` sayılır (duraklatılmış workflow da açıktır,
görünürlükte `Paused`'tır, [06 §10](06-flow-ozellikler.md)). Sıfırdan büyükse iş bitmez: sayfa jetonu boş,
  `BatchState.rescans` bir artmış olarak checkpoint yazılır ve sorgu bu daraltılmış hâliyle baştan taranır (en çok
  `MaxRescans` = 3 kez; bir yeniden tarama hiç hedef bulamazsa durulur). İlk geçişte kaçanlar yakalanır: listeden sonra
  continue-as-new ile yeni run'a geçenler (eski run'a sonlandırma `NotFound`, ilk geçişte hatalı sayılır), sayfalar
  okunurken başlayanlar. Yeniden taramada `NotFound` (görünürlüğün henüz kapanmış görmediği hedef) sayılmaz.
- **İşlem çağrısı** ([ApplyAsync](../../src/Seyir.Features/Batch/BatchRunner.cs#L311)): istekteki `reason`, işlem mesajının
  `identity`'si ve sonlandırmada `details` hedef çağrıya taşınır (Temporal #12077). Çağrılar düğümün kendi SDK portuna
  (`localhost:Seyir:Port`, host'taki `BatchChannel`) gider: yönlendirme, doğrulama, hata eşlemesi ve metrikler normal istekteki
  gibidir (Temporal'da da batcher frontend'i çağırır).
- **İşlemler ve hedef çağrıları:**

  | İşlem | Çağrı | İstek kimliği |
  | --- | --- | --- |
  | `termination` | `TerminateWorkflowExecution` (`reason`, `details`, `identity`) | — |
  | `cancellation` | `RequestCancelWorkflowExecution` | var |
  | `signal` | `SignalWorkflowExecution` (ad, girdi, `header`, `identity`) | var (anahtarda signal adı) |
  | `deletion` | `DeleteWorkflowExecution` | — |
  | `reset` | önce reset noktası ([ResetEventIdAsync](../../src/Seyir.Features/Batch/BatchRunner.cs#L455)), sonra `ResetWorkflowExecution` (yeniden uygulama türü ve hariç tutulanlar) | var |
  | `unpause_activities`, `reset_activities`, `update_activity_options` | `UnpauseActivity`, `ResetActivity`, `UpdateActivityOptions` (türe göre ya da hepsi) | — |
  | `cancel_activities`, `terminate_activities` | `RequestCancelActivityExecution`, `TerminateActivityExecution` (neden: işlemdeki, yoksa işin nedeni) | var |
  | `delete_activities` | `DeleteActivityExecution` | — |

  Türe göre `unpause_activities`'te yürütücünün sorgusu Temporal gibi daraltılır
  ([QueryOf](../../src/Seyir.Features/Batch/BatchRunner.cs#L249); Temporal: `buildUnpauseActivityVisibilityQuery`):
  `TemporalPauseInfo = 'property:activityType=<tür>' AND (<sorgu>)`. Böylece yalnızca o türde duraklatılmış activity'si olan
  workflow'lara istek gider. Başlatmadaki tahmini toplam da daraltılmış sorguyla sayılır; describe ve memo kullanıcının
  sorgusunu gösterir (Temporal'da da memo özgün sorguyu taşır). Kullanıcı sorgusu daraltmadan önce kendi başına ayrıştırılır;
  böylece parantezi kapatıp daraltmayı delen sorgu (`a=1) OR (b=2`) reddedilir. Hedef listesiyle (sorgusuz) verilen işte daraltma yoktur.

  Reset noktası (Temporal'ın `getResetEventIDByType`'ı gibi): olay kimliği verildiyse o; ilk workflow task'ta geçmiş baştan
  okunup ilk `WorkflowTaskCompleted`, son workflow task'ta geçmiş sondan (`GetWorkflowExecutionHistoryReverse`) okunup ilk
  rastlanan `WorkflowTaskCompleted`. Tamamlanmış workflow task yoksa Temporal gibi `WorkflowTaskStarted` seçilir, ama Seyir'in
  reset'i yalnızca turn sonu olaylarını kabul ettiği için o hedef hatalı sayılır. Eski `reset_type`/`reset_reapply_type` alanları
  `BatchOperationKinds.ResetOptionsOf` ile `ResetOptions`'a çevrilir.
- **Yeniden deneme** ([CallAsync](../../src/Seyir.Features/Batch/BatchRunner.cs#L508)): çağrı başına 30 sn süre sınırı;
  `Unavailable`, `DeadlineExceeded`, `ResourceExhausted`, `Aborted`, `Internal`, `Unknown` geçici sayılır, 100 ms'den 5 sn'ye
  geri çekilmeyle en çok 50 deneme. Öbür kodlar (`InvalidArgument`, `NotFound`, `FailedPrecondition` ...) hemen hatalı sayılır
  ve özeti (`hedef: kod: ayrıntı`) işin son hatalarına girer. Temporal da `InvalidArgument`'ı yeniden denemez; öbür kalıcı
  kodları nasıl ele aldığı doğrulanmadı.
- **Checkpoint** ([FlowMachine.CheckpointBatch](../../src/Seyir.Core/Flows/FlowMachine.Batch.cs#L82)):
  beklenen sürüm tutmazsa bayat. Tutarsa sayaçlara artış eklenir, jeton/sıra yazılır, son 10 hata tutulur, sürüm artar ve yeni
  uyanma kurulur. Son sayfada iş `Completed` kapanır (hatalı hedefler işi başarısız yapmaz, Temporal gibi). Sorgu artık
  çalışmıyorsa (liste kalıcı hata verdi) iş `Failed` kapanır.
- **Tekrar güvenliği:** yarıda kalan sayfa sonraki yürütücüde baştan işlenir; sayaçlar yalnızca checkpoint'te eklendiği için
  çift sayılmaz. İptal isteği belirlenimli istek kimliği taşır (`BatchRunner.RequestIdOf`: iş kimliği + hedef türü + kimlik +
  run, UUIDv5; Temporal: SHA-1 UUID) ve hedefte tekilleşir. Sonlandırma ve silme kimlik taşımaz (Temporal gibi); zaten kapanmış
  hedefe ikinci sonlandırma `NotFound` döner ve **hatalı** sayılır. Görünürlük sayfa jetonu keyset olduğu için hedeflerin
  sonuçtan çıkması (ör. sonlandırılınca `Running` sorgusundan düşmesi) okunmamış hedefleri atlatmaz.

## Arayüz

Seyir arayüzünde (B5, [12](12-host-gozlem-ui.md)): yan menüde "Toplu işlemler" (liste ve ayrıntı sayfası, ilerleme, durdurma)
ve workflow listesinde "Toplu işlem" düğmesi (listenin sorgusuna uyanlara sonlandırma, iptal, signal, reset, silme). Arayüz
yalnızca Temporal API'sini kullanır; ek RPC yoktur.

## Kademeli yükseltme

Batch, küme biçim kapısının **ilk kapılı türüdür** ([04](04-cell-kuyruklar.md) §9, [10](10-persistence.md)):
`RecordFormats.FlowKinds[BatchKind]` ve `RecordFormats.Alarms[BatchWake]` = `BatchFlow (2)` ve iki depoda `0002_contract_format_batch.sql` (yalnızca `SELECT 1`).
Contract adımı ancak bütün canlı düğümler sürüm 2'yi bildiğinde uygulanır; o zamana kadar `StartBatchOperation`
`FailedPrecondition` döner. Describe, Stop ve List kapısızdır (yalnızca var olan işleri okur ya da kapatır).

## Yapılandırma ve sınırlar

| Anahtar | Varsayılan | Not |
| --- | --- | --- |
| `Seyir:Batch:MaxConcurrentPerNamespace` | 1 | Temporal: `frontend.MaxConcurrentBatchOperationPerNamespace` |
| `Seyir:Batch:MaxOperationsPerSecond` | 0 (tavan yok) | Küme tavanı; istekteki değer bununla tavanlanır. Temporal'da 50 (`worker.BatcherRPS`) |
| `Seyir:Batch:MaxConcurrentOperations` | 32 | İş başına aynı anda süren en çok işlem; pencere bunun altında uyarlanır. 1: sırayla |
| `BatchWindow.Initial`, `Slack`, `DecreaseEvery`, `FloorAge` | 4, 2 ms, 250 ms, 30 sn | Pencerenin başlangıcı ve AIMD eşikleri |
| `BatchRunner.MaxRescans`, `RescanDelay` | 3, 2 sn | Sorgulu terminate işinin yeniden taraması |
| `FlowMachine.BatchLease` | 30 sn | Uyanma aralığı: yürütücü yoksa en geç bu kadar sonra başlar |
| `BatchRunner.CallTimeout`, `MaxAttempts`, `MaxPageSize` | 30 sn, 50, 1000 | Çağrı süre sınırı, geçici hatada deneme, en büyük sayfa |
| `BatchOptions.MaxTargets` | 1000 | Açık hedef listesinin üst sınırı (ayar anahtarı yok) |

## Testler

[BatchTests.cs](../../tests/Seyir.Sdk.Tests/BatchTests.cs): doğrulama hataları, Describe alanları (eski `executions`
çevirisi dahil), iş kimliği tekliği, liste, eşzamanlılık sınırı, batch flow'unun workflow API'lerinden görünmemesi, Stop ve
sonrası, sorgulu işin toplam tahmini, eski şemada kapının kapalı olması; yürütücü: listeli sonlandırma (neden, kimlik,
ayrıntı; olmayan hedef hatalı), sorgulu iptal ve silme, durdurulan işin durması, düğüm yeniden başlayınca devam ve iptal
isteklerinin tekilleşmesi, istek kimliklerinin UUIDv5 olması, sorgulu terminate'in ilk geçişten sonra başlayanları yeniden
taramada sonlandırması. [BatchWindowTests.cs](../../tests/Seyir.Sdk.Tests/BatchWindowTests.cs): pencerenin büyümesi, yavaşlama ve
yeniden denemede küçülmesi (aralık sınırıyla), tabanın gevşemesi. [BatchOperationsTests.cs](../../tests/Seyir.Sdk.Tests/BatchOperationsTests.cs): işleme özgü doğrulama, sorgulu signal (tek
signal olayı), worker'lı workflow'larda activity sıfırlama, seçenek güncelleme, unpause ve son workflow task'a reset (yeni run,
eski run sonlanmış), standalone activity iptali, sonlandırması ve silmesi. [FlowMachineBatchTests.cs](../../tests/Seyir.Core.Tests/FlowMachineBatchTests.cs):
uyanma, checkpoint, bayat uyanma ve checkpoint, kapanış. Mimari test
[RecordFormatTests](../../tests/Seyir.Architecture.Tests/RecordFormatTests.cs) her kapılı düzeyin iki depoda da contract adımı
olduğunu zorlar.

## Değişiklik yaparken dikkat

- `BatchState`'e alan eklemek de biçim kuralına tabidir: eski düğüm yeni alanı bilmeden kaydı yeniden yazar. Batch kapılı
  olduğu için düzey 2'den sonra eklenen anlamlı bir alan yeni bir contract adımı gerektirebilir.
- Yeni işlem dalı (`StartBatchOperationRequest.operation`) eklenince `BatchOperationKinds.Of`, `FromName`,
  `BatchIdentity`, `StartBatchOperation`'daki desteklenen dallar ve `BatchRunner.ApplyAsync` birlikte güncellenmeli.
- Yürütücünün yaptığı her işlem tekrara dayanıklı olmalı (yarım sayfa yeniden işlenir): hedef istek kimliğini destekliyorsa
  `RequestIdOf` ile verin.
- Yürütücü API'yi kendi SDK portundan çağırır: SDK portuna kimlik doğrulama eklenince yürütücüye iç bir kimlik gerekir.
- `BatchState.rescans` kapısız eklendi: karışık sürümlü kümede eski düğümün yürütücüsü yeniden taramayı bilmez; jetonu boş
  checkpoint'ten devralırsa daraltılmamış sorguyu baştan tarar (kapanmışlara sonlandırma `NotFound`, hatalı sayılır) ve işi
  bitirir. Zararsız ama sayaçlar şişer.
- Pencere ve sayaçlar sayfa içinde paylaşılır: sayaçlar ve hata listesi kilitle güncellenir; checkpoint sayfanın bütün
  işlemleri bitmeden yazılmamalı (yarım sayfa yeniden işlenir varsayımı).

## Bilinen eksikler

- `update_workflow_options` işlemi, reset'te `build_id` hedefi ve `post_reset_operations` yok (`Unimplemented`).
- Başlamamış standalone activity iptal isteğiyle hemen kapanır; aynı hedeflere ardından gelen sonlandırma hatalı sayılır.
- Hedefler cell'e göre gruplanmaz: her işlem düğümün kendi SDK portundan tek tek gider ve sahibi başka düğümse oraya
  iletilir (plan F4'te önerilen iç toplu RPC yapılmadı; tek düğümlü ölçümde etkisi görülemez).
- Yeniden tarama yalnızca terminate işinde; iptal, signal ve silmede yok.
- Varsayılan tavansızdır (Furkan'ın kararı, Aralık 2026; Temporal'da 50/sn, 1,5 milyon hedef ≈8 saat). Canlı trafiği
  korumak gerekirse tavan `Seyir:Batch:MaxOperationsPerSecond` ya da istekteki `max_operations_per_second` ile konur
  (önerilen ≈2.500). Pencere yalnızca batch'in kendi işlem süresine bakar; canlı trafiğin
  gecikmesini görmez. Tek düğümlü PostgreSQL ölçümünde (Aralık 2026, 4 çekirdek Seyir, yük testi PG ayarları):
  sırayla çalışan eski yürütücü ≈1.050–1.175 terminate/sn; pencereyle tavansız ≈5.600/sn ama canlı trafiğin
  (activity 20/sn) workflow p99'u 47 ms'den 62–86 ms'ye çıktı; tavan 2.500/sn iken 2.160/sn ve p99 bozulmadı. Çok
  düğümlü kümede eşikler doğrulanmadı.
- `BatchWake` alarmı span eşlemesinde (`QueueProcessors.TaskTypeOf`) yok (schedule'ın uyanması gibi): span adı `SeyirUnknownTimer`.
- `update_workflow_options` işlemi desteklenmez (`UpdateWorkflowExecutionOptions` yok).
- Stop sonrası durum (`Failed`), hedef listesi üst sınırı ve `executions`/`target_executions` birlikteliğindeki davranış
  Temporal'a karşı doğrulanmadı (plan B4: Temporal'da küçük iş hız sınırına takılmadan bitti, çalışan iş durdurulamadı).
- Hiç çalışmamış workflow'lara reset: Temporal yeni run yaratıp başarılı sayar, Seyir hatalı sayar (plan B4).
- Hız sınırı: Seyir işlemleri eşit aralıkla başlatır (10 ms'ye kadar birikme); Temporal küçük işlerde sınırı fiilen uygulamıyor (plan B4).
- Arayüz yalnızca sorgu tabanlı workflow toplu işlemlerini başlatır (seçili satırlar, activity işlemleri, hız dışında seçenekler
  yok); hangi hedefin neden hatalı olduğu (`BatchState.recent_errors`) Temporal API'sinde taşınmadığı için gösterilmez.
