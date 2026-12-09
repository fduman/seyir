# 16 — Batch işleri (toplu işlemler)

> **Önce bilinmesi gerekenler.** Temporal'da *batch operation*, bir görünürlük sorgusuna uyan (ya da açıkça listelenen)
> bütün workflow'lara aynı işlemi uygular: "`WorkflowType='Siparis' AND ExecutionStatus='Running'` olanların hepsini
> sonlandır" gibi. Temporal bunu sistemin kendi worker'ında çalışan bir workflow'la (`temporal-sys-batch-workflow`) yapar:
> tek bir uzun activity görünürlüğü sayfa sayfa okur ve her hedef için normal API çağrısını yapar. Temporal UI'nin toplu
> seçim düğmeleri ve CLI'ın `--query` seçenekleri bu API'yi kullanır.

Plan ve kararlar: [docs/plan-batch.md](../plan-batch.md). **Durum: B1** — API iskeleti ve küme biçim kapısı var; hedeflere
işlemi uygulayan yürütücü (B2) henüz yok, başlatılan iş `Running` kalır.

## Özet

Bir batch işi, schedule gibi **turn'süz özel bir flow türüdür** (`FlowInfo.Kind == 3`, `FlowMachine.BatchKind`):
flow kimliği `"\u001Fbatch\u001F" + job_id` (Temporal'da iş kimliği workflow kimliğinin kendisidir; Seyir'de önek,
kullanıcı workflow'larıyla çakışmayı ve workflow API'lerinin batch flow'una dokunmasını önler). Durum (`BatchState`)
flow kaydındadır: isteğin kendisi, toplam tahmini, başarılı/hatalı sayaçları ve yürütücünün ilerlemesi (sayfa jetonu ya da
hedef listesindeki sıra). Görünürlükte `TemporalBatcher` bölümündedir; workflow listesinde çıkmaz.

Hedeflere işlemi uygulamak flow'un işi değildir: B2'de gelecek düğüm yürütücüsü var olan API işleyicilerini çağırıp
ilerlemeyi flow'a checkpoint olarak yazacak (Temporal'daki activity + heartbeat'in karşılığı).

## Dosya haritası

| Dosya | Ne |
| --- | --- |
| [FlowMachine.Batch.cs](../../src/Seyir.Core/Flows/FlowMachine.Batch.cs) | `BatchStart`, `BatchKind`, flow kimliği öneki, `StartBatch`; `BatchOperationKinds` (işlem dalı → API türü ve Temporal memo adı) |
| [WorkflowServiceEndpoint.Batch.cs](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Batch.cs) | Start/Describe/Stop/List RPC'leri, doğrulama, eşzamanlılık sınırı |
| [BatchOptions.cs](../../src/Seyir.Features/Node/BatchOptions.cs) | Sınırlar (`Seyir:Batch:*`) |
| [flow.proto `BatchState`](../../protos/seyir/persistence/v1/flow.proto#L290) | Kalıcı durum |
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
   işlemin türü sayılır). `update_workflow_options` dalı `Unimplemented` (`UpdateWorkflowExecutionOptions` yok).
3. Eski `executions` alanı saklanırken `target_executions`'a çevrilir (yürütücü tek alanı okur).
4. Namespace (`startsWork`), flow kimliği ve motor: istek cell'in sahibine iletilir (yan etkiden önce).
5. **Toplam tahmini:** sorgulu işte `CountAsync` (workflow sorgusu; standalone activity işlemlerinde activity sorgusu,
   `GROUP BY` reddedilir), hedef listesinde liste uzunluğu (Temporal: `TotalEstimate`).
6. **Eşzamanlılık sınırı:** görünürlükte bu namespace'in çalışan batch'leri sayılır; `MaxConcurrentPerNamespace`'e (1)
   ulaşıldıysa `ResourceExhausted` "Max concurrent batch operations is reached" (Temporal ile aynı). Sayım görünürlükten
   olduğu için kısa bir gecikmeyle günceldir: çok yakın iki başlatma sınırı bir kez aşabilir (Temporal'da da).
7. `FlowEngine.StartAsync`: tip `temporal-sys-batch-workflow`, kuyruk `temporal-sys-batcher` (yalnızca kayıt, iş
   dağıtılmaz), `RejectDuplicate` (iş kimliği saklama süresi boyunca tektir), `Fail`. Çakışma ya da yeniden kullanım
   reddi `AlreadyExists` + `WorkflowExecutionAlreadyStartedFailure`. Motorda `FlowMachine.Create` →
   [StartBatch](../../src/Seyir.Core/Flows/FlowMachine.Batch.cs#L34) (`Kind = 3`, `BatchState`); turn zamanlanmaz.

### Describe, Stop, List

- **Describe** ([DescribeBatchOperationLocalAsync](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Batch.cs#L138)):
  güncel run okunur ([BatchDescriptionOf](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Batch.cs#L148)): işlem
  türü (API'nin yeni, kullanımdan kalkmamış değerleri, ör. `TERMINATE_WORKFLOW`), durum, başlangıç/kapanış, sayaçlar,
  kimlik (işlem mesajındaki `identity`), neden, sorgu ve hedefler. İş yoksa `NotFound`.
- **Durum eşlemesi** ([BatchStateOf](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Batch.cs#L171)): çalışan →
  `Running`, tamamlanan → `Completed`, öbür kapanışlar (sonlandırılan dahil) → `Failed`. Stop sonrası `Failed` Temporal'dan
  doğrulanmadı (plan B0).
- **Stop** ([StopBatchOperationLocalAsync](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Batch.cs#L182)): `reason`
  zorunlu; iş `Terminate` ile kapatılır. Yalnızca batch flow'una uygulanır (Temporal #12077: aksi halde batch API'si
  herhangi bir workflow'u sonlandırmanın arka kapısı olurdu); önek bunu zaten sağlar, makinede tür de denetlenir. Kapanmış
  iş `NotFound` "batch operation already completed".
- **List** ([ListBatchOperations](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Batch.cs#L199)): istek iletilmez;
  görünürlükte `TemporalBatcher` bölümü (`VisibilityQueries.BatchFilter`), çalışan ve kapanmış işler. İşlem türü kaydın
  `batch_operation_type` memo'sundan okunur. Kısa bir gecikmeyle güncellenir.

### Görünürlük kaydı

[CatalogEntries.Of](../../src/Seyir.Core/Flows/CatalogEntries.cs#L70): `TemporalNamespaceDivision = "TemporalBatcher"`,
kayıt kimliği iş kimliği (önek atılır), memo'lar Temporal'ın adlarıyla: `batch_operation_type` (`terminate`, `signal`, ...),
`batch_operation_reason`, sorgulu işte `batch_operation_visibility_query` (JSON dizesi). Workflow listesi bölüm filtresi
yüzünden batch'leri göstermez ([08](08-gorunurluk-namespace.md)).

## Kademeli yükseltme

Batch, küme biçim kapısının **ilk kapılı türüdür** ([04](04-cell-kuyruklar.md) §9, [10](10-persistence.md)):
`RecordFormats.FlowKinds[BatchKind] = BatchFlow (2)` ve iki depoda `0002_contract_format_batch.sql` (yalnızca `SELECT 1`).
Contract adımı ancak bütün canlı düğümler sürüm 2'yi bildiğinde uygulanır; o zamana kadar `StartBatchOperation`
`FailedPrecondition` döner. Describe, Stop ve List kapısızdır (yalnızca var olan işleri okur ya da kapatır).

## Yapılandırma ve sınırlar

| Anahtar | Varsayılan | Not |
| --- | --- | --- |
| `Seyir:Batch:MaxConcurrentPerNamespace` | 1 | Temporal: `frontend.MaxConcurrentBatchOperationPerNamespace` |
| `Seyir:Batch:MaxOperationsPerSecond` | 50 | Temporal: `worker.BatcherRPS`; istekteki değer bununla tavanlanır (B2'de yürütücü uygular) |
| `BatchOptions.MaxTargets` | 1000 | Açık hedef listesinin üst sınırı (ayar anahtarı yok) |

## Testler

[BatchTests.cs](../../tests/Seyir.Sdk.Tests/BatchTests.cs): doğrulama hataları, Describe alanları (eski `executions`
çevirisi dahil), iş kimliği tekliği, liste, eşzamanlılık sınırı, batch flow'unun workflow API'lerinden görünmemesi, Stop ve
sonrası, sorgulu işin toplam tahmini, eski şemada kapının kapalı olması. Mimari test
[RecordFormatTests](../../tests/Seyir.Architecture.Tests/RecordFormatTests.cs) her kapılı düzeyin iki depoda da contract adımı
olduğunu zorlar.

## Değişiklik yaparken dikkat

- `BatchState`'e alan eklemek de biçim kuralına tabidir: eski düğüm yeni alanı bilmeden kaydı yeniden yazar. Batch kapılı
  olduğu için düzey 2'den sonra eklenen anlamlı bir alan yeni bir contract adımı gerektirebilir.
- Yeni işlem dalı (`StartBatchOperationRequest.operation`) eklenince `BatchOperationKinds.Of`, `FromName` ve
  `BatchIdentity` birlikte güncellenmeli.

## Bilinen eksikler

- Yürütücü yok (B2): iş hedeflere dokunmaz, `Running` kalır; sayaçlar 0.
- `update_workflow_options` işlemi desteklenmez (`UpdateWorkflowExecutionOptions` yok).
- Stop sonrası durum (`Failed`), hedef listesi üst sınırı ve `executions`/`target_executions` birlikteliğindeki davranış
  Temporal'a karşı doğrulanmadı (plan B4).
- Seyir arayüzünde batch ekranı yok (plan B5, ertelendi).
