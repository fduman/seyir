# 04 — Cell ve kuyruklar: CellContext, epoch fencing, okuma sınırları, kuyruk işleyicileri

> **Önce bilinmesi gerekenler (Temporal history servisi, kısaca)**
>
> - **History shard** (Seyir: **Cell**): workflow verisinin sabit sayıda mantıksal bölümü. Bir workflow (Seyir: **Flow**) her zaman aynı shard'a düşer; shard'ı o an tek bir düğüm sahiplenir ve o shard'daki her şeyi (workflow durumları, kuyruklar) yalnızca o yazar.
> - **RangeID** (Seyir: **epoch**): shard kaydındaki sayaç. Shard'ı alan düğüm onu bir artırır; her yazı "shard'ın RangeID'si hâlâ benimki mi" koşuluyla yapılır. Eski sahibin yazıları böylece reddedilir (**fencing**). Task ID'leri de RangeID'den türetilen bloklardan dağıtılır: iki sahip asla aynı ID'yi üretemez.
> - **Mutable state ve history**: workflow'un güncel durumu ve olay geçmişi. Seyir'de flow kaydı (`FlowMachine`'in kalıcı hâli) ve **Journal**. Ayrıntı: [Flow çekirdeği](05-flow-cekirdek.md).
> - **History task kuyrukları**: bir workflow yazısı, "sonra yapılacak işleri" aynı transaction'da kuyruğa ekler (transactional outbox). Temporal'da *transfer* (hemen: matching'e iş gönder, başka workflow'a signal/iptal, child başlat), *timer* (zamanı gelince: kullanıcı timer'ı, zaman aşımları, retry beklemeleri), *visibility* (arama dizinini güncelle) ve başkaları vardır. Kuyruk işleyicisi ("queue processor") bunları okuyup yürütür; işlenenler "ack level" ilerletilerek silinir.
> - **Matching / task queue / poll**: worker'ların long poll ile iş aldığı kuyruklar (Seyir: **Lane**). Dispatch kuyruğundaki iş oraya teslim edilir. **Turn** = workflow task (workflow kodunu bir adım ilerletme işi), **Step** = activity task (yan etkili gerçek iş). **Sticky queue**: worker'ın kendi sürecine özel kuyruğu.
> - **Signal / iptal / child workflow**: bir workflow'un başka bir workflow'a mesaj göndermesi, iptal istemesi ya da alt workflow başlatması. Seyir'de bunlar **Relay** kuyruğuyla teslim edilir.
>
> Düğüm ve sahiplik devri için: [Düğüm ve küme](03-node-kume.md).

## 1. Özet

Bu alan, bir cell'in tek bir düğümde **doğru** yazılmasını ve cell'e bağlı kuyrukların **kayıpsız** işlenmesini sağlar. `CellContext` ([CellContext.cs:43](../../src/Seyir.Core/Cells/CellContext.cs#L46)) Temporal'ın shard context'idir: cell kirasını (epoch + sahip jetonu), epoch'a bağlı task ID bloğunu ve commit'i bekleyen yazıları tutar; üç doğruluk kuralını uygular (dispatch okuma sınırı, alarm okuma sınırı, kira yenileme). `FlowEngine` her yazıdan önce `CellContext`'ten bir **yazı bileti** (`WriteTicket`) alır; bilet ID aralığını ve yazının taşıyacağı epoch koşulunu verir. Kuyruk işleyicileri (`DispatchProcessor`, `AlarmProcessor`, `RelayProcessor`, `CatalogProcessor`) cell'in kuyruklarını okuma sınırlarını aşmadan okur, işler, işlenen aralığı epoch fence'iyle siler; tekrar tekrar işlenemeyen task'ı park kuyruğuna taşır. `CellRouter` flow'u cell'e eşler; `Identity.cs` temel kimlik tiplerini tanımlar.

## 2. Dosya haritası

| Dosya | Satır | Sorumluluk |
| --- | --- | --- |
| `src/Seyir.Core/Cells/CellContext.cs` | 590 | Cell'in süreç içi sahibi: devralma, kira yenileme, yazı biletleri, dispatch ve alarm okuma sınırları, realm kapatma, kayıp tespiti; `WriteTicket` |
| `src/Seyir.Core/Cells/CellRouter.cs` | 70 | Flow → cell eşlemesi (FNV-1a 64, allocation'sız) |
| `src/Seyir.Core/Cells/PendingWriteTracker.cs` | 57 | Commit'i bekleyen yazıların en küçük anahtarlarının sıralı çoklu kümesi (okuma sınırı) |
| `src/Seyir.Core/Queues/QueueKeys.cs` | 124 | `CellQueueKind`, `ParkedQueueKind`, `QueueKey`, `TaskIdBlock`, `QueueRange` |
| `src/Seyir.Core/Queues/RecordFormats.cs` | 105 | Kayıt ve flow türlerinin gerektirdiği küme biçim düzeyi (kapılı tür: batch flow'u, düzey 2) ve lane öncelik biçimi (düzey 5) |
| `src/Seyir.Core/Queues/QueueProcessors.cs` | 1607 | İşleyici arayüzleri ve seçenekleri, `WakeSignal`, dört işleyici, ortak döngü (`ImmediateQueueLoop`), `PageProcessor` (silme/park), geri çekilme, motor tarafı işleyiciler (`FlowAlarmHandler`, `FlowRelayHandler`, `FlowCatalogHandler`, `DiscardCatalogHandler`), `QueueLag` (işleyicinin gerideliği) |
| `src/Seyir.Core/Queues/OutboundProcessor.cs` | 693 | Giden çağrı (Nexus) kuyruğunun kayan pencereli işleyicisi: `OutboundProcessor`, `IOutboundHandler`, `OutboundOptions`, `OutboundResult`, `OutboundDeferral` |
| `src/Seyir.Core/Queues/OutboundBreakers.cs` | 145 | Düğümdeki hedeflerin devre kesicileri (`OutboundBreakers`), `OutboundDestination` |
| `src/Seyir.Core/NodeCounters.cs` | 108 | Düğüm genelinde kümülatif iç sayaçlar (yazı bileti beklemesi, flow cache, SQLite yazarı); küme analizi okur. Kuyruk okuma (`QueueReads`) ve alarm sonuç (`AlarmOutcomes`) sayaçlarını taşır |
| `src/Seyir.Core/Queues/QueueReadCounters.cs` | 94 | Kuyruk okumalarının tür ve nedene göre sayaçları (`QueueReadReason`: `Notified`, `Forced`, `Due`, `NextAlarm`); `seyir_queue_reads*` metrikleri |
| `src/Seyir.Core/Queues/AlarmOutcomeCounters.cs` | 99 | İşlenen alarmların tür, sonuç (`AlarmOutcome`: `Handled`, `Stale`, `Closed`, `NotFound`, `Other`) ve flow kaynağına (`AlarmSource`: önbellek, kapanmış run listesi ya da veritabanı) göre sayaçları ve süreleri; `seyir_alarm_tasks`, `seyir_alarm_task_time` metrikleri |
| `src/Seyir.Core/Ports/CellQueueStore.cs` | 34 | `ICellQueueStore` (oku, aralık sil, park et), `QueuePage` |
| `src/Seyir.Core/Identity.cs` | 53 | `RealmId`, `FlowRef`, `CellId`, `Epoch`, `RealmNames` |

İlgili ama başka dosyada: `ICellLeaseStore`, `CellLease`, `LeaseResult` ([StoreContracts.cs:22](../../src/Seyir.Core/Ports/StoreContracts.cs#L22)); `QueuedTask` ([FlowStore.cs:236](../../src/Seyir.Core/Ports/FlowStore.cs#L274)); `PendingTask` ([FlowMachine.cs:375](../../src/Seyir.Core/Flows/FlowMachine.cs#L382)); `FlowCodec.AssignKeys`/`EarliestAlarm` ([FlowCodec.cs:185](../../src/Seyir.Core/Flows/FlowCodec.cs#L185)).

## 3. Temel tipler ve sorumlulukları

```mermaid
classDiagram
    class CellContext {
      +Cell : CellId
      +Epoch : Epoch
      +Owner : Guid
      +IsOwned : bool
      +Released : Task
      +DispatchReadLimit : QueueKey
      +AcquireAsync()$
      +BeginWriteAsync(count, earliestAlarm)
      +CompleteWriteAsync(ticket, outcomeKnown)
      +AdvanceAlarmReadLimitAsync(now)
      +MarkLostAsync(epoch)
      +AssertOwnedAsync()
      +CloseRealmAsync(realm)
      +NoteQueued(tasks)
      +TakeEarliestAlarm()
      -RenewLockedAsync()
      -_gate : SemaphoreSlim
    }
    class PendingWriteTracker {
      +Begin(minKey)
      +Complete(minKey)
      +ExclusiveReadLimit(nextKey)
    }
    class TaskIdBlock {
      +TryReserve(count)
      +Next
    }
    class WriteTicket {
      Epoch
      Start
      End
      MinKey
      AlarmFloorTicks
      AlarmMinKey
    }
    class ICellLeaseStore {
      <<interface>>
      GetOrCreateAsync
      UpdateAsync
      AssertLeaseAsync
    }
    class ICellQueueStore {
      <<interface>>
      ReadAsync
      RangeCompleteAsync
      ParkAsync
    }
    class FlowEngine
    class ImmediateQueueLoop
    class PageProcessor
    class DispatchProcessor
    class RelayProcessor
    class CatalogProcessor
    class AlarmProcessor
    CellContext --> PendingWriteTracker : dispatch ve alarm için iki tane
    CellContext --> TaskIdBlock
    CellContext --> ICellLeaseStore
    CellContext ..> WriteTicket : üretir
    FlowEngine --> CellContext : bilet alır
    DispatchProcessor --> ImmediateQueueLoop
    RelayProcessor --> ImmediateQueueLoop
    CatalogProcessor --> ImmediateQueueLoop
    ImmediateQueueLoop --> PageProcessor
    AlarmProcessor --> PageProcessor
    PageProcessor --> ICellQueueStore
    PageProcessor --> CellContext : epoch, MarkLost
    ImmediateQueueLoop --> CellContext : DispatchReadLimit
    AlarmProcessor --> CellContext : AdvanceAlarmReadLimitAsync
```

### Kimlikler (`Identity.cs`)

- `RealmId(Guid)` ([Identity.cs:7](../../src/Seyir.Core/Identity.cs#L7)): Temporal namespace'inin karşılığı. `RealmNames.IdOf(name)` addan SHA-256'nın ilk 16 baytıyla varsayılan kimliği türetir ([:46](../../src/Seyir.Core/Identity.cs#L46)); kayıt ve ayarlar `NamespaceRegistry`'dedir ([08](08-gorunurluk-namespace.md)). `temporal-system` Seyir'de kullanılmaz.
- `FlowRef(Realm, FlowId, RunId)`: WorkflowId + RunId.
- `CellId(int)`: 1'den başlar.
- `Epoch(long)` ([:25](../../src/Seyir.Core/Identity.cs#L25)): RangeID. `Next()` `checked` toplama yapar.

### `CellRouter` ([CellRouter.cs:11](../../src/Seyir.Core/Cells/CellRouter.cs#L11))

`Route(realm, flowId)` = FNV-1a 64 (realm'in 16 baytı, `'/'`, flowId'nin UTF-8'i) `% cellCount + 1`. Kısa anahtarlar stack'te, uzunlar `ArrayPool`'dan alınan buffer'da çevrilir; allocation yapmaz (test: `Route_does_not_allocate`). Cell sayısı küme kurulurken sabitlenir ve hash sürüm boyunca değişmemelidir. Cell → düğüm eşlemesi ayrıdır (`CellRing`, [03](03-node-kume.md)).

### `QueueKey`, `TaskIdBlock`, `CellQueueKind` (`QueueKeys.cs`)

- `QueueKey(FireAtTicks, TaskId)` ([QueueKeys.cs:39](../../src/Seyir.Core/Queues/QueueKeys.cs#L39)): önce zaman sonra ID'ye göre sıralı `readonly record struct`. Hemen işlenen kuyruklarda `FireAtTicks = 0`; alarm kuyruğunda UTC tick. Veritabanında `cell_queue (cell_no, queue_kind, fire_at, task_no)` olarak saklanır ve okuma `(fire_at, task_no)` satır karşılaştırmasıyla yapılır ([SqliteJournalAndQueueStores.cs:111](../../src/Seyir.Persistence.Sqlite/SqliteJournalAndQueueStores.cs#L140)).
- `TaskIdBlock` ([:61](../../src/Seyir.Core/Queues/QueueKeys.cs#L61)): bir epoch'un ID aralığı `[epoch << bits, (epoch+1) << bits)`; varsayılan `bits = 20` (epoch başına ~1M ID). İki epoch asla aynı ID'yi üretemez ve sonraki epoch'un ID'leri hep daha büyüktür. Blok bitince kira yenilenip (epoch+1) yeni blok alınır. Bu ID'ler hem kuyruk task'larına hem journal düğümlerinin txn kimliklerine verilir.
- `CellQueueKind` ([:4](../../src/Seyir.Core/Queues/QueueKeys.cs#L4)):

| Tür | Değer | Temporal karşılığı | Sıra | Okuma sınırı | İşleyici |
| --- | --- | --- | --- | --- | --- |
| `Dispatch` | 1 | transfer (matching'e giden kısım) | task_id | `DispatchReadLimit` | `DispatchProcessor` → `IDispatchSink` (lane sahibi) |
| `Alarm` | 2 | timer | (fire_at, task_id) | `AdvanceAlarmReadLimitAsync` | `AlarmProcessor` → `FlowAlarmHandler` |
| `Catalog` | 3 | visibility | task_id | `DispatchReadLimit` | `CatalogProcessor` → `FlowCatalogHandler` |
| `Relay` | 4 | transfer (signal, iptal, child başlatma, kapanış bildirimi); callbacks (tamamlanma geri çağrıları) | task_id | `DispatchReadLimit` | `RelayProcessor` → `FlowRelayHandler` |
| `Outbound` | 5 | outbound (Nexus çağrıları) | task_id | `DispatchReadLimit` | `OutboundProcessor` → `IOutboundHandler` (`NexusOutboundHandler`, [19](19-nexus.md) §4) |

  Dispatch, Relay ve Catalog aynı ID dizisinden beslendikleri için aynı okuma sınırını paylaşır ama **ayrı döngülerdedir**: yavaş bir görünürlük deposu ya da devredilmekte olan bir hedef cell, worker'lara iş dağıtımını bekletmez.
- `ParkedQueueKind.Of(kind)` = `0x40 | kind` ([:28](../../src/Seyir.Core/Queues/QueueKeys.cs#L28)): park edilmiş task asıl türünü korur; okuyucular bu türleri okumaz.
- `QueueRange.Validate` ([:111](../../src/Seyir.Core/Queues/QueueKeys.cs#L111)): üst sınırı `default` ya da `Max` olan (sınırsız) veya boş/ters aralık silmesi reddedilir ("Mongo plugin dersi": hatalı bir çağrı bütün kuyruğu silmesin). Her store aralık silmeden önce çağırır.

### `ICellQueueStore` ([CellQueueStore.cs:9](../../src/Seyir.Core/Ports/CellQueueStore.cs#L9))

Task'lar **flow yazısıyla aynı transaction'da** eklenir (`FlowMutation.Tasks`, `CreateFlowRequest` snapshot'ı, `IFlowStore.EnqueueAsync`); bu port yalnızca okur ve siler:
- `ReadAsync(cell, kind, inclusiveMin, exclusiveMax, batchSize)` → `QueuePage(Tasks, NextKey)`; `NextKey` sayfa doluysa doludur.
- `RangeCompleteAsync(cell, epoch, kind, min, max)`: yalnızca cell kirası hâlâ `epoch` ise siler, değilse `false`. Fence şarttır: cell'i kaybettiğini bilmeyen eski sahip, yeni sahibin yazdığı alarmları kendi bayat durumuna göre "işlendi" sayıp silmemeli.
- `ParkAsync(cell, epoch, kind, key)`: task'ı tek transaction'da park türüne taşır (asıl kuyruktan kalkar, park kuyruğunda kalır); fence'li ve tekrarı zararsız.

### `CellContext` ([CellContext.cs:43](../../src/Seyir.Core/Cells/CellContext.cs#L46))

Tuttuğu durum (hepsi `_gate` = `SemaphoreSlim(1,1)` altında değişir):

| Alan | Anlamı |
| --- | --- |
| `Epoch`, `Owner` | Bellekteki kira: beklenen epoch her zaman budur; `Owner` her devralma ve yenilemede yeni GUID |
| `_taskIds` (`TaskIdBlock`) | Bu epoch'un ID bloğu |
| `_pending` (`PendingWriteTracker`) | Bilet almış ama tamamlanmamış yazıların en küçük dispatch anahtarları |
| `_pendingAlarms` | Bu yazıların en erken alarm anahtarları |
| `_alarmFloorTicks` | Alarm okuyucusunun geçtiği zaman; yeni alarmlar en erken buraya yazılır |
| `_dispatchLimit` | Yayımlanmış dispatch okuma sınırı (volatile okunur) |
| `_ambiguousCount` | Sonucu belirsiz olup fence'lenmeyi bekleyen yazı sayısı |
| `_renewing` | Yenileme sürüyor: yeni bilet verilmez |
| `_state`, `_closedRealms` | Kira kaydındaki durum blob'u (`CellState`, şimdilik kapatılmış realm'ler) |
| `_owned` (volatile), `_released` (TCS) | Sahiplik; bırakılınca `Released` tamamlanır |
| `_queuedHigh[8]`, `_queuedVersion[8]` | Türe göre bu sahiplikte yazılan en yüksek task ID'si ve yazılan task sayacı (Interlocked) |
| `_changed` (TCS) | Değişiklik sinyali: bekleyenler kapıyı bırakıp bunu bekler, sonra koşulu yeniden kontrol eder |

#### Doğruluk kuralları

Kod yorumları kuralları numaralar (planda daha fazlası var; burada geçenler 1, 2, 3 ve "kural 7: sonsuz bekleme yok"):

1. **Dispatch okuma sınırı** ([CellContext.cs:34](../../src/Seyir.Core/Cells/CellContext.cs#L37), [PendingWriteTracker.cs:14](../../src/Seyir.Core/Cells/PendingWriteTracker.cs#L14)): okuyucu, commit'i bekleyen yazıların en küçük anahtarını geçemez. Sınır = min(bekleyen en küçük anahtar, sıradaki ayrılacak ID) (`ExclusiveReadLimit`). *Neden*: task ID'leri bilet alınırken ayrılır ama yazılar farklı sırada commit olur. Okuyucu ID 105'i okuyup işledikten sonra ID 100'lü yazı commit olsaydı, okuyucu konumu 100'ü geçmiş olurdu ve işlenen aralığın silinmesi `[.., 106)` henüz işlenmemiş 100'ü de silerdi: iş kaybı. Temporal karşılığı: `task_key_manager.go`, `getExclusiveReaderHighWatermark`.
   Sonucu **belirsiz** bir yazının anahtarı, kira yenilenip o yazı fence'e takılana kadar sınırı tutar (bkz. Akış 4.3).
2. **Alarm okuma sınırı** ([CellContext.cs:213](../../src/Seyir.Core/Cells/CellContext.cs#L231), [:300](../../src/Seyir.Core/Cells/CellContext.cs#L343)): alarm okuyucusu zamanı gelmiş alarmları okur ama commit'i bekleyen yazıların en erken alarmını geçmez. Sınır (`_alarmFloorTicks`) hiç geri gitmez; okuyucu zaten daha ileri okuduysa yeni yazı alarmlarını bu zemine öteler (`WriteTicket.AlarmFloorTicks`, `FlowCodec.AssignKeys` [FlowCodec.cs:226](../../src/Seyir.Core/Flows/FlowCodec.cs#L226)). Geçmişe yazılan bir alarm kaybolmaz, okuyucunun konumunda ateşlenir.
3. **Kira yenileme** ([CellContext.cs:37](../../src/Seyir.Core/Cells/CellContext.cs#L40), [:355](../../src/Seyir.Core/Cells/CellContext.cs#L398)): beklenen epoch her zaman bellekteki değerdir (kayıttaki değil: yenileme yeni sahipten çalamaz). Yenilemeden önce **sağlıklı** uçuştaki yazılar boşaltılır (eski epoch'u koşul olarak taşıyorlar), yenileme sırasında yeni bilet verilmez. Tutmazsa ya da sonucu çözülemezse cell bırakılır.

#### "Kira" nedir, ne değildir?

`cell_lease` satırı = `(cell_no, epoch, owner_token, state_blob)`; sahip jetonu her alımda ve yenilemede yeni bir UUIDv7'dir. **Süre/TTL yoktur ve periyodik yenilenmez.** Yenileme (epoch+1) yalnızca üç durumda olur: ID bloğu bitti, sonucu belirsiz bir yazı fence'lenmeli, kira durumu değişiyor (realm kapatma). Düğümün canlılığı üyelik TTL'iyle ([03](03-node-kume.md)), sahiplik devri yeni sahibin epoch'u artırmasıyla anlaşılır. Kira kaybını eski sahip ancak bir sonraki fence'li işleminde (yazı, silme, park, `AssertOwnedAsync`) ya da düğüm denetleyicisi host'u durdurunca fark eder.

#### Metotlar

- `AcquireAsync` (statik, [:195](../../src/Seyir.Core/Cells/CellContext.cs#L219)): `GetOrCreateAsync` ile kaydı okur (yoksa epoch 0 ile oluşturur), `expected = kayıttaki epoch`, `next = expected + 1`, yeni `Owner` ile `UpdateResolvingUnknownAsync`. Kayıttaki değeri beklenen olarak kullanan **tek** yer burasıdır: devralma bilinçli olarak eski sahibi fence'ler. Aynı anda başka biri devraldıysa null.
- `BeginWriteAsync(taskCount, earliestAlarm)` ([:218](../../src/Seyir.Core/Cells/CellContext.cs#L242)): kapıyı alır; sahip değilse null; yenileme sürüyorsa bekler; bloktan `taskCount` ardışık ID ayırır, `_pending`'e `(0, start)`, alarm varsa `_pendingAlarms`'a `(max(alarm, floor), 0)` ekler, sınırı yayımlar ve `WriteTicket(Epoch, Start, End, MinKey, AlarmFloorTicks, AlarmMinKey)` döner. Blok yetmezse `RenewLockedAsync` ve yeniden dener. `taskCount` en çok blok boyutu kadar olabilir.
- `CompleteWriteAsync(ticket, outcomeKnown)` ([:269](../../src/Seyir.Core/Cells/CellContext.cs#L312)): **iptal edilemez** (bilet asla açık kalmamalı). `outcomeKnown == false` ise önce `FenceAmbiguousWriteLockedAsync`: bilet bu epoch'la gönderildiyse epoch artana kadar yenileme yapar (başka yenileme sürüyorsa onu bekler). Sonra `_pending`/`_pendingAlarms`'tan çıkarır, sınırı yayımlar, sinyal verir.
- `AdvanceAlarmReadLimitAsync(now)` ([:300](../../src/Seyir.Core/Cells/CellContext.cs#L343)): `limit = _pendingAlarms.ExclusiveReadLimit((now+1 tick, 0))`; ileriyse `_alarmFloorTicks = limit`; `(floor, 0)` döner. Cell bırakıldıysa null.
- `RenewLockedAsync(ct, newState?)` ([:355](../../src/Seyir.Core/Cells/CellContext.cs#L398)): `_renewing = true`; `HealthyInFlight = _pending.Count − _ambiguousCount` sıfırlanana kadar `DrainTimeout` (30 sn) boyunca bekler; süre dolarsa cell'i bırakır. Sonra `UpdateResolvingUnknownAsync(expected = Epoch, next = Epoch+1, yeni Owner, state)`. İstisna → `LeaseRenewalFailed(error)` + bırak; `Lost` → `LeaseRenewalFailed(null)` (başka sahip devraldı) + bırak; `Held` → `Epoch`, `Owner`, gerekirse durum ve yeni blok güncellenir.
- `UpdateResolvingUnknownAsync` ([:422](../../src/Seyir.Core/Cells/CellContext.cs#L465)): kira yazısı `LeaseWriteTimeout` (10 sn) ile ve **çağıranın iptaline bağlı olmadan** yapılır (gönderildikten sonra iptal edilen yazı belirsizlik yaratır). `CommitOutcomeUnknownException` gelirse belirsizliği asla "kayıp" saymaz: `AssertLeaseAsync(next, owner)` ile kayda bakar; `next + owner` bizimse yazı işlemiştir; kayıttaki epoch hâlâ `expected` ise işlememiştir, yeniden denenir; başka bir değerse kira başkasındadır. `MaxLeaseAttempts` (3) biterse kayıp sayılır.
- `MarkLostAsync(epoch | ticket)` ([:513](../../src/Seyir.Core/Cells/CellContext.cs#L556)): store bir fence'li işlemi reddetti. Reddedilen epoch güncel değilse ve hâlâ sahipsek bu bizim kendi yenilememizdir → `false` (çağıran yeni epoch'la yeniden denemeli). Değilse cell bırakılır → `true`.
- `IsFencedByOwnRenewal(ticket)` ([:326](../../src/Seyir.Core/Cells/CellContext.cs#L369)): `IsOwned && ticket.Epoch < Epoch`: store'un "kira kaybı" cevabı aslında kendi yenilememizden.
- `AssertOwnedAsync` ([:537](../../src/Seyir.Core/Cells/CellContext.cs#L580)): Temporal `AssertOwnership`. Yazmayan ama bellekteki duruma dayanan bir sonuç (ör. "bayat") dönülmeden önce store'dan `epoch + owner` doğrulanır; başkasındaysa cell bırakılır. Arada kendi yenilememiz girdiyse bir kez daha dener.
- `CloseRealmAsync(realm)` ([:154](../../src/Seyir.Core/Cells/CellContext.cs#L178)): realm'i kira durumuna (`CellState.ClosedRealms`) ekleyen bir yenilemedir: uçuştaki yazıları bekler, epoch'u artırır; sonraki her sahip devralır. Biletini aldıktan sonra `IsRealmClosed`'a bakan bir yazı, kapanıştan önce başlamış yazıların bittiğinden ve sonrakilerin kapanışı gördüğünden emin olur.
- `NoteQueued(tasks)` ([:113](../../src/Seyir.Core/Cells/CellContext.cs#L119)), `QueuedHigh(kind)`: yazı tamamlandıktan sonra (sonucu ne olursa olsun) ve işleyiciler uyandırılmadan önce çağrılır. İşleyiciler kendi türlerinde konumlarının üstünde task yoksa okumayı atlar (her commit bütün kuyrukları okutmasın). Konumu ilerletmezler; bildirilmemiş bir task (önceki sahip, unutulmuş yazma yolu) boşta bekleme dolunca yine okunur.
- `TakeEarliestAlarm()`: son çağrıdan beri `NoteQueued` ile bildirilen alarmların en erken zamanını alıp sıfırlar (yoksa `NoAlarm`). Yalnızca `AlarmProcessor` çağırır ve kuyruğu okumadan **önce** alır: bildirim commit'ten sonra geldiği için alınmış bir alarm okumada görünür, okuma sırasında commit edilen ise bir sonraki çağrıya kalır. Sonra alınsaydı okumanın görmediği bir alarmın bildirimi silinirdi.
- `EpochFirstTaskId` ([:79](../../src/Seyir.Core/Cells/CellContext.cs#L82)): bu epoch'un ilk ID'si; daha küçük txn kimlikli journal düğümleri önceki bir epoch'a aittir ve o yazının flow kaydı artık commit edilemez (journal scavenger buna dayanır, [05](05-flow-cekirdek.md)).
- `DisposeAsync`: yalnızca bellekte bırakır (veritabanına yazmaz).

### Kuyruk işleyicileri (`QueueProcessors.cs`)

#### `WakeSignal` ([QueueProcessors.cs:110](../../src/Seyir.Core/Queues/QueueProcessors.cs#L133))

Kayıpsız uyandırma: bekleyen yokken gelen `Set()` bir sonraki `WaitAsync`'i hemen bitirir. `WaitAsync(timeout)` true = bildirimle, false = süre doldu. Süre dolması normal yoldur ve istisna fırlatmaz (`ConfigureAwaitOptions.SuppressThrowing`). İptalde, bildirim gelmediyse `OperationCanceledException` fırlatılır; iptal ile bildirim yarışırsa bildirim kazanır (true). **Kesirli süre yukarı, tam milisaniyeye yuvarlanır**: `Task.WaitAsync` süreyi milisaniyeye keser, 1 ms'den kısa süre 0 olur; yuvarlanmasa biriken silmeden önceki son milisaniyede (`CapWait`) döngü uyumadan döner, alarm döngüsü de her alarmdan biraz erken bir kez fazladan uyanır (2026-12-17 ölçümü: activity yükünde 300 workflow/sn'de saniyede ~10 000 boş tur). Testler: `WakeSignalTests`.

#### `ImmediateQueueLoop` ([:380](../../src/Seyir.Core/Queues/QueueProcessors.cs#L439)) — Dispatch, Relay, Catalog'un ortak döngüsü

```mermaid
flowchart TD
    A[from = Min, force = true] --> B{cell.IsOwned ve iptal yok}
    B -- hayır --> Z[FlushOnExitAsync, çık]
    B -- evet --> C[FlushIfDueAsync: biriken silme zamanı geldiyse sil]
    C --> D[limit = DispatchReadLimit]
    D --> E{"limit > from ve<br/>force ya da QueuedHigh >= from"}
    E -- hayır --> W
    E -- evet --> F[ReadAsync from..limit, BatchSize]
    F --> G{task var mı}
    G -- hayır --> H[from = limit] --> W
    G -- evet --> I[PageProcessor.ProcessAsync]
    I --> J{keepGoing}
    J -- hayır --> Z
    J -- evet --> K[force: sayfa doluysa ya da sayfa sonuna gelinmediyse] --> B
    W[WakeSignal.WaitAsync, IdleDelay ya da biriken silme süresi<br/>force = süre doldu ve biriken silme yok] --> B
    I -. istisna .-> X[force = true, QueueProcessorFailed olayı,<br/>Backoff kadar bekle] --> B
```

- `force` (zorunlu okuma): ilk tur (önceki sahibin task'ları), boşta süre dolumu, dolu sayfanın devamı, hata sonrası.
- Okuma konumu (`from`) yalnızca bellektedir; yeniden devralmada `QueueKey.Min`'den başlanır. **Silinmemiş = işlenmemiş**: Temporal'daki gibi ayrı bir ack seviyesi saklanmaz.
- Boş sayfada `from = limit`: sınırın altındaki her şey commit edildi ya da hiç yazılmadı (kural 1 bunu garanti eder).

#### `AlarmProcessor` ([:505](../../src/Seyir.Core/Queues/QueueProcessors.cs#L586))

- Sıradaki alarmın zamanını **bellekte** tutar (`nextDue`): son yoklamanın gördüğü ya da ondan sonra bildirilen (`TakeEarliestAlarm`) en erken zaman. O zamana kadar hiçbir commit kuyruğu okutmaz; yalnızca daha erken bir alarm bildirilirse uyku kısalır. Bildirimler task ID'sine değil zamana bakar, bu yüzden ID sırası dışında tamamlanan yazılar da (düşük ID'li ve erken bir alarm) doğru görülür.
- Veritabanı yoklaması ([`PeekAsync`](../../src/Seyir.Core/Queues/QueueProcessors.cs#L866): sınırsız, tek task) yalnızca şu durumlarda yapılır: ilk tur (önceki sahibin alarmları bellekte bilinmez), zamanı gelmiş alarmlar işlendikten sonra, hata sonrası, `IdleDelay`'de bir (bildirilmemiş alarma karşı güvence). Yoklama `nextDue`'yu yeniden kurar.
- `nextDue` gelince `AdvanceAlarmReadLimitAsync(now)`; null ise (cell bırakıldı) çıkar. `limit > from` ise `[from, limit)` okunur ve işlenir. Dolu sayfanın devamı yoklamasız okunur.
- **Workflow kuralıyla erteleme** ([18](18-workflow-kurallari.md)): `IAlarmHandler.IsHeld` doğru dönen alarm işlenmez ve silinmez; `PageProcessor`'a `keep` olarak verilir. İşleyici ertelenen en küçük anahtarı (`_heldMin`) tutar. `IAlarmHandler.HoldReleases` değişince `from` geri alınmaz: ertelenenlerin bölgesi ayrı bir salıverme geçişine (`ReleaseAsync`, kendi `PageProcessor`'ıyla) verilir ve `IAlarmHandler.TryRelease`'in hız sınırıyla işlenir ([18](18-workflow-kurallari.md)). Varsayılan arayüz üyeleri (`false`, `0`, her zaman jeton) erteleme ve sınır yapmaz.
- Zamanı gelen alarm okunamazsa (bir yazı sınırı tutuyor ya da reddedilen bir yazının alarmı bildirildi) 10 ms sonra (`HeldRetryDelay`) yeniden yoklanır; bekleme en az 1 ms'dir (sıcak döngü olmasın).
- Tracing adları Temporal timer task türlerine eşlenir (`TaskTypeOf`, [:616](../../src/Seyir.Core/Queues/QueueProcessors.cs#L847)): `Timer`→`UserTimer`, `TurnTimeout`→`WorkflowTaskTimeout`, `StepTimeout`→`ActivityTimeout`, `RunTimeout`→`WorkflowRunTimeout`, `StepRetry`→`ActivityRetryTimer`, `FirstTurn`→`WorkflowBackoffTimer`, `Retention`→`DeleteHistoryEvent`, `NexusTimeout`→`NexusOperationTimeout`, `NexusRetry`→`NexusOperationBackoff`; Seyir'e özgüler `Seyir…` önekli (`TurnRetry`, `RelayRetry`, `JournalCleanup`, `DispatchRetry`).

#### `PageProcessor` ([:666](../../src/Seyir.Core/Queues/QueueProcessors.cs#L890)) — işleme, ertelenmiş silme, park

- **Ertelenmiş silme**: işlenmiş ama silinmemiş bitişik aralık `[_pendingFrom, _pendingTo)` bellekte tutulur; `CompleteDelay` (500 ms) dolunca ya da `CompleteBatch` (128) task birikince tek `RangeCompleteAsync` ile silinir (Temporal: ack seviyesinin periyodik yazılması). Dayanıklılığa etkisi yok: silinmeden çökülürse yeni sahip yeniden işler. PostgreSQL silmeyi eşzamansız commit eder: veritabanı çökerse "başarılı" bir silme de kaybolabilir, sonuç aynıdır (sonraki sahip yeniden işler; [10](10-persistence.md) §8). Bu yüzden handler'ların kendi yazıları dayanıklı olmalı. Değişmez: döngünün konumunun altındaki her task işlendi, park edildi ya da hiç yoktu; bu yüzden aralık bitişik silinebilir. `CapWait` boşta beklemeyi silmenin son tarihiyle sınırlar. Döngü biterken `FlushOnExitAsync` (5 sn, cell hâlâ sahipse) denenir.
- **Hata**: bir task hata verirse biriken aralık ve işlenen önek silinir (`FlushAsync`), hata yeniden atılır; döngü eski konumundan okur.
- **Atlanan task** (`keep`, yalnızca sıralı yol; alarm işleyicisi kullanır): işlenmez, silinmez. Biriken aralık onun önünde yazılır ve arkasından yeniden başlar; park denemesi onu da atlar. Değişmez şöyle genişler: konumun altındaki her task işlendi, park edildi, atlandı ya da hiç yoktu; silinen aralıklar atlanan task'ı hiç kapsamaz.
- **Park kararı** ([:682-715](../../src/Seyir.Core/Queues/QueueProcessors.cs#L1019)): `IsTransient` hatalar (`OperationCanceledException`, `TimeoutException`, `CommitOutcomeUnknownException`, `CellLostException`, `LaneLostException`, `LaneUnavailableException`, `TaskStartUnavailableException`, `RelayUnavailableException`, [:854](../../src/Seyir.Core/Queues/QueueProcessors.cs#L1383)) sayılmaz. Diğerlerinde aynı anahtar için sayaç artar (`RecordFailure`); en az `MaxTaskAttempts` (10) kez **ve** ilk hatadan beri en az `MinParkAge` (10 dk) geçmişse sayfadaki **arkadaki** task'lar denenir: biri bile başarılıysa sorun o task'tadır → `ParkAsync` + `TaskParked` olayı; başarılı olanlar tek tek silinir; konum park edilenin hemen arkasına geçer (başarısız arkadakiler kuyrukta kalır, yeniden okunur). Hepsi başarısızsa sorun sistemiktir, kimse park edilmez.
- **Pencereli işleme** (`Concurrency` > 1; dispatch ve relay, düğümde `DispatchConcurrency = 4`, `RelayConcurrency = 4`;
  catalog ve alarm sırayla; plan P9): `ProcessWindowedAsync` sayfanın task'larını sırayla başlatır, en çok N tanesi aynı
  anda işlenir. Sıra anahtarı (`OrderKey`; dispatch'te hedef, relay'de kaynak flow'un `realm/flowId`'si) aynı olan bir
  task, kendinden önceki aynı anahtarlılar bitmeden başlamaz: aynı flow'un dispatch'leri ve bir workflow'un dış komutları
  (ör. aynı hedefe iki signal) sırayla, farklı flow'larınki aynı anda. Silinecek aralık ve döngünün konumu yalnızca baştan
  kesintisiz bitenlerle ilerler (`AdvancePrefix`; değişmez korunur); ileride bitenler `_doneAhead`'de bekler ve hata
  sonrası yeniden okununca işlenmeden atlanır (aynı sahiplikte; en çok `max(1024, 4 × BatchSize)` kayıt). Hata: yeni task
  başlatılmaz, uçuştakiler bitirilir. Aday, en küçük sıradaki **geçici olmayan** hatalı task'tır (hangisinin önce bittiğine
  bakılmaz: iki zehirli task'ın sayaçları birbirini sıfırlamaz); yalnızca geçici hatalar varsa sayılmadan atılır. Park
  kanıtı: aday hata verirken başka anahtarlı bir task başarılı oldu (bu çağrıda ya da önceki turlarda; bitmiş task'lar
  yeniden çalıştırılmaz); başka anahtarlıların yalnızca düştüğü bir çağrı kanıtı siler. Eşik dolunca kanıt yoksa
  başlatılmamış başka anahtarlı task'lar denenir; yine yoksa sistemik. Sıralı yolla bir fark: aday hata verirken başarılı
  olmuş bir task'ın kanıtı, sonradan başlayan genel bir kesintide de geçerli kalabilir (sıralı yol eşik anında yeniden
  dener). Arkasında iş kalmamış tek zehirli task iki yolda da yeni iş gelene kadar park edilmez. Anahtarı çözülemeyen kayıt kendine özgü anahtar alır (işleyici aynı hatayı verir, park kuralına
  girer). Cell kaybında (`false`) ve iptalde yeni task başlatılmaz, uçuştakiler beklenir.
- **Fence'li işlemler** (`FencedAsync`, [:890](../../src/Seyir.Core/Queues/QueueProcessors.cs#L1422)): o anki `cell.Epoch` ile silme/park; reddedilirse `MarkLostAsync(epoch)`: kendi yenilememiz araya girdiyse yeni epoch'la tekrar, değilse `CellLostException` (işleyici durur).

#### Geri çekilme ([:1193](../../src/Seyir.Core/Queues/QueueProcessors.cs#L1493))

`Backoff = ErrorDelay × 2^(failures−1)`, en çok `MaxErrorDelay` (1 dk). `failures` = `PageProcessor.ConsecutiveFailures`, yani **aynı task'ın sayılan (geçici olmayan) ardışık hata sayısı**. Kodda görülen sonuç: geçici hatalar ve sayfa okuma (`ReadAsync`) hataları sayacı artırmadığı için bu durumlarda bekleme sabit `ErrorDelay` (1 sn) kalır; üstel geri çekilme yalnızca aynı task'ın kalıcı hatalarında devreye girer.

#### `DispatchProcessor` ([:148](../../src/Seyir.Core/Queues/QueueProcessors.cs#L180))

- Kaydı çözer; realm kapalıysa (silinen namespace) lane'e yazmadan işlenmiş sayar.
- Tanınmayan iş türü (`WorkCase == None`): sticky ve bekleme süresi denetimlerinden önce doğrudan `defer`'e verilir; motor
  kaydı flow'a dokunmadan `DispatchRetry` alarmıyla erteler (bkz. aşağıda "Tanınmayan kayıt türleri"). `defer` yoksa hata.
- Sticky kayıt: sticky task queue bekleme süresinde değilse önce sticky teslim denenir; olmazsa kayıt "unstick" edilip normal kuyruğa verilir.
- Normal teslim: task queue **bekleme süresindeyse** (yakın zamanda ulaşılamadı) hiç denemeden `defer` (motor alarmla erteler); değilse `TryOfferAsync || defer`. `defer` = `FlowEngine.DeferDispatchAsync` ([FlowEngine.cs:1863](../../src/Seyir.Core/Flows/FlowEngine.cs#L1935)) → `FlowMachine.DeferDispatch` run'a bir `DispatchRetry` alarmı yazar (geri çekilme %0-20 rastgele uzatılır; turn/step artık o dağıtımı beklemiyorsa `Stale` → kayıt düşer, [FlowMachine.DispatchRetry.cs:15](../../src/Seyir.Core/Flows/FlowMachine.DispatchRetry.cs#L15)). Böylece ulaşılamayan bir task queue cell'in öbür task queue'lara giden işlerini bekletmez.
- `TryOfferAsync` ([:242](../../src/Seyir.Core/Queues/QueueProcessors.cs#L274)): `LaneBusyException` → yalnızca bu iş ertelenir, task queue bekleme süresine alınmaz. `LaneUnavailableException` → `(realm, queue, step mi)` anahtarı `UnreachableCooldown` = 5 sn × 2^(hata−1), en az başarısız denemenin süresinin 2 katı, en çok 5 dk bekleme süresine alınır. Sözlük en çok 1024 girdi (dolunca süresi geçenler temizlenir). Durum yalnızca işleyici döngüsünden erişilir (tek iş parçacığı, kilit yok).
- `defer` verilmezse (testler) sink hatası doğrudan yükselir ve aralık yeniden işlenir.

#### `RelayProcessor` ([:318](../../src/Seyir.Core/Queues/QueueProcessors.cs#L353)) ve `CatalogProcessor` ([:354](../../src/Seyir.Core/Queues/QueueProcessors.cs#L392))

İnce sarmalayıcılar: kaydı çözer, `IRelayHandler`/`ICatalogHandler`'a verir (tracing adları `OutboundTask` ve `VisibilityUpsertExecution`).
`CatalogProcessor` ayrıca `ImmediateQueueLoop`'a iki şey verir:
- **Sayfa hazırlığı:** okunan sayfa işlenmeden önce kayıtlar bir kez `ICatalogHandler.PrepareAsync`'e verilir (toplu
  görünürlük yazısı); çözülemeyen kayıt hazırlıktan çıkarılır. Hazırlık isteğe bağlıdır: hatası `QueuePrepareFailed`
  olayıyla bildirilir (`CellLostException` döngüye yükselir), task'lar her durumda tek tek işlenir ve silme, park ve geri
  çekilme kuralları değişmez. `DiscardCatalogHandler` için hazırlık yoktur.
- **Bekleme (linger):** bildirimle gelen okuma `QueueProcessorOptions.CatalogLinger` kadar geciktirilir, sonra okuma sınırı
  yeniden alınır; kısa ömürlü bir run'ın başlangıç ve kapanış task'ı aynı sayfaya düşer. Zorunlu okumalar (ilk tur, dolu
  sayfanın devamı, hata sonrası) beklemez. Düğüm varsayılanı 150 ms (`SeyirNodeOptions.Queues`), testlerde 0.

#### `OutboundProcessor` ([OutboundProcessor.cs](../../src/Seyir.Core/Queues/OutboundProcessor.cs#L90)) — kayan pencere

Nexus çağrısı bir worker'ın cevabını saniyelerce bekler. `PageProcessor` sayfa biçimlidir (sayfa bitmeden sonrakini okumaz, hata
bütün pencereyi boşaltır), bu yüzden bu kuyruğun kendi döngüsü vardır. Okunmuş ve silinmemiş task'lar bellekte durur
(`_span`); çağrılar sürerken okuma devam eder, hata alan task tek başına geri çekilir.

```mermaid
flowchart LR
    Q[(cell_queue, tür 5)] -->|"oku (en çok MaxSpan)"| A[Admit]
    A -->|hedefin sırasında yer var| W[Hedefin sırası]
    A -->|sıra dolu| D[Alarma ertele]
    W -->|kota, bellek bütçesi, kesici izin verdi| C[CallAsync]
    W -->|kesici açık| D
    C -->|sonuç yazıldı| F[Bitti]
    C -->|istisna| R[Geri çekil] --> W
    D --> F
    F -->|baştan kesintisiz önek| X[Aralığı sil]
```

- **Yalıtım:** hedef = (`realm_id`, `endpoint_id`). Hedef başına açık çağrı ve bellekte bekleyen task sınırlıdır; hedefler sırayla
  seçilir. Sırası dolan hedefin yeni task'ları ve kesicisi açılan hedefin bütün bekleyenleri `DeferAsync` ile alarma yazılır, task
  silinir. Yavaş bir hedef böylece pencereyi (`MaxSpan`) tek başına dolduramaz. Sıra garantisi yoktur.
- **Ulaşılamayan lane:** hedefin lane'i doluysa ya da sahibine ulaşılamıyorsa (`LaneUnavailableException`) çağrı pencerede üç kez
  denenir (`UnreachableAttempts`), sonra alarma ertelenir. Pencerede kalsaydı silinen önek ilerlemez, `MaxSpan` dolunca öbür hedefler de
  dururdu. Eşik birden büyüktür: lane'in olağan el değiştirmesi her çağrıya iki yazı ekletmesin.
- **Devre kesici** ([`OutboundBreakers.TryAcquire`](../../src/Seyir.Core/Queues/OutboundBreakers.cs#L59)): düğüm başına tektir, bütün cell'ler paylaşır. Art arda 5'ten çok
  hedef hatasında (`TargetFailed`) 60 sn açılır, sonra tek deneme çağrısı geçer; öbürleri sonucu sırada bekler. İstisna ve
  `NotCalled` sayılmaz: lane'in taşınması hedefin hatası değildir. Kesici durum değiştirdikten sonra gelen eski sonuçlar nesil
  numarasıyla (`permit`) elenir. `IsTripped` durumu yalnızca okur (describe, [19](19-nexus.md) §6.1).
- **Park:** eşik `PageProcessor`'daki gibidir. Kanıt, denemenin başladığı anda alınır: task'ın ilk hatasından sonra başka bir task
  işlenmiş olmalıdır. Kuyrukta başka iş yoksa task park edilmez, en çok `MaxErrorDelay` aralıkla denenir.
- **Silme:** yalnızca baştan kesintisiz bitenler, ertelenip birleştirilerek. En eski çağrı sürerken arkasındakiler silinmez; düğüm
  ölürse yeni sahip onları yeniden okur, işleyici flow durumundan tanıyıp çağırmamalıdır. Pencere dolarsa okuma durur ve `Lag`
  büyür; hedefini bekleyen çağrı geride kalmak sayılmaz.
- **Durma:** açık çağrılar iptal edilir ve beklenir; bu yüzden `CallAsync` iptali gözetmelidir. Beklemeden önce biten çağrılar
  toplanır: döngü, cell'in kaybını bildiren son çağrının uyandırmasını kendisi tüketip çıkmış olabilir. Bekleme ayrıca en çok 1 sn'lik
  parçalarladır (`DrainRecheck`).
- Bütün durum tek döngüye aittir; çağrılar sonuçlarını eşzamanlı bir kuyrukla (`_finished`) verip döngüyü uyandırır, kilit yoktur.

#### Motor tarafı işleyiciler

- `FlowAlarmHandler` ([:1222](../../src/Seyir.Core/Queues/QueueProcessors.cs#L1519)): tanınmayan alarm türü (`WorkCase == None`), iç kaydı tanınmayan `DispatchRetry` ve bağlantı türü tanınmayan `RelayRetry` (bağlantı run'dan okunur) makineye verilmez, `PostponeAsync` ile ertelenir (aşağıda). Makineye verilseler `DispatchRetry` "bayat" sayılıp düşer, `RelayRetry` kapanmış run'da `Closed` ile düşerdi. `Retention` → `DeleteRunAsync`; meşgul ya da zamanı gelmemişse `PostponeDeletion` ile yeni alarm (aralık bekletilmez). `JournalCleanup` → alarm başına en çok 5 silme transaction'ı, kalan için `EnqueueAlarmAsync` ile yeni alarm (büyük ağaç timer'ları tıkamasın). Diğerleri → `engine.FireAlarmAsync` (`machine.FireAlarm`; kapandığı bilinen run'da makine yüklenmez, olumsuz cevaptan önce kira sorulmaz, bkz. [05](05-flow-cekirdek.md) 5.1–5.2); `Ok/Stale/Closed/NotFound/Invalid` → silinebilir, `CellLost` → dur, diğerleri (`Conflict`, `LimitExceeded`…) → `AlarmNotHandledException` (timer kaybolmasın, aralık yeniden işlensin). Her alarm, türü, sonucu (`AlarmOutcome`), flow durumunun nereden geldiği (`AlarmSource`: önbellek, kapanmış run listesi ya da veritabanı; `FlowEngine.SourceOf`) ve süresiyle `NodeCounters.AlarmOutcomes`'a yazılır: alarm kuyruğu geride kaldığında zamanın bayat alarmlara ve veritabanından yüklenen flow'lara mı gittiği buradan görülür (`seyir_alarm_tasks`, `seyir_alarm_task_time`).
- `FlowRelayHandler` tamamlanma geri çağrılarını da teslim eder (`RelayRecord.callback_index` > 0, `HandleCallbackAsync`; [19](19-nexus.md) §5): kaynak run kapalıdır, kapanış olayı son journal
  düğümünden okunur. Hedefe ulaşılamazsa task park edilmez; geri çağrı kendi `RelayRetry` alarmıyla geri çekilir ve cell'in öbür teslimlerini bekletmez.
  Teslimdeki `CellLostException` yalnızca kaynağın kendi cell'i içinse işleyiciyi durdurur. Hedefin cell'inin kaybı geçici teslim
  hatasıdır: `SeyirNode.DeliverAsync` aynı düğümdeki hedefte onu `RelayUnavailableException`'a çevirir.
- `FlowRelayHandler` ([:1332](../../src/Seyir.Core/Queues/QueueProcessors.cs#L1692)): bağlantı türü tanınmıyorsa (`IsKnownKind`) her şeyden önce (kapanmış run'da Close dışını düşürme dahil) `RelayRetry` alarmıyla ertelenir: türü başlatan olaydan çıkarmak eski anlamla teslim edebilirdi. Sonra bekleyen bağlantıyı (link) kaynak run'dan okur, başlatan olayı journal'dan (aynı yazının işleri için önbellekli) alır, hedefe `IRelayTransport.DeliverAsync` ile teslim eder, sonucu kaynak run'a yazar. Hedefe ulaşılamazsa `DeferLink` (geri çekilmeli yeniden kuyruğa); `Conflict`/`LimitExceeded` → `RelayUnavailableException` (geçici); diğer yazı hataları → `RelayNotRecordedException` (park edilebilir). Ayrıntı: [Flow özellikleri](06-flow-ozellikler.md).
- `FlowCatalogHandler` ([:1684](../../src/Seyir.Core/Queues/QueueProcessors.cs#L2130)): run'ın görünürlük kaydını güncel durumundan, sürümlü olarak yazar; sahiplik değiştiyse ya da run kapandıysa yazıdan sonra run'ın hâlâ durduğunu doğrular (kapanmış run'lar sayfa başına tek sorguda, `FlowEngine.FindStoredAsync`; yoksa satırı siler: geç yazı silinmiş kaydı geri getirmesin). `PrepareAsync` sayfadaki farklı run'ların satırlarını okur ve henüz yazılmamış sürümleri tek commit'te yazar (`UpsertManyAsync`); sayfada silme kaydı olan run'lara dokunmaz. Okunan satır, run'ın sayfadaki ilk task'ı işlenirken bir kez task başına yola verilir (tek kullanımlık: hazırlık yarıda kalsa da eski bir okuma kullanılmaz); toplu yazıda yazıldıysa yeniden yazılmaz. İşleyici son yazdığı sürümü run başına hatırlar (en çok 4096 run, dolunca unutur): aynı sürüm yeniden yazılmaz (başlangıç ve kapanış task'ı, yeniden teslim). Şema tazelendikten sonra da tanınmayan bir search attribute adı olan satır hatırlanmaz (ad sonradan kaydedilebilir). `DiscardCatalogHandler`: görünürlük deposu yoksa görevleri işlemeden siler. Ayrıntı: [Görünürlük](08-gorunurluk-namespace.md).

Bütün işleyiciler **en az bir kez** teslim eder; handler'lar tekrara dayanıklı olmalıdır (lane'ler başlamış turn'ün tekrar dispatch'ini düşürür, relay hedefte istek kimliğiyle tekilleşir).

**Gerideliği** ([QueueLag](../../src/Seyir.Core/Queues/QueueProcessors.cs#L1450)): her işleyici, işlenecek bir sayfa okuduğunda (ya da hata alıp geri çekildiğinde) "meşgul" olur; okuma sınırına yetişince (dolu olmayan sayfa) ya da boşa düşünce sıfırlanır, yani sürekli yazı alan ama yetişen işleyici geride sayılmaz; `Behind` meşguliyetin süresidir, alarm işleyicisinde işlenen ilk alarmın zamanından beri geçen süre daha büyükse o. Sağlıklı işleyicide milisaniyelerdir. Yalnızca işleyici döngüsü yazar (iki `Volatile` alan), herkes okur. `CellHost.QueueLags` ve `SeyirNode.WorstQueueLag` bunu yönetim servisinin küme analizine verir (`node.queue_behind`, [API](11-api.md)). Yazı bileti beklemesi: `BeginWriteAsync` hızlı yolda (kapı boş, ID bloğunda yer var) ölçmez; yalnızca gerçekten bekleyen yazıların süresini (kapı, kira yenilemesi) `NodeCounters`'a yazar (`node.write_wait`). `NodeCounters` işlemci başına şeritlidir (128 baytlık şeritler): cell'ler aynı cache satırını paylaşmaz.

**Okuma sayaçları** ([QueueReadCounters](../../src/Seyir.Core/Queues/QueueReadCounters.cs)): her `ReadAsync` sonrasında işleyici okumayı türü ve nedeniyle `CellContext.Counters.QueueReads`'e yazar: `ImmediateQueueLoop` zorunlu okumada (`force`) `Forced`, bildirimle gelen okumada `Notified`; `AlarmProcessor` vadesi gelenler için `Due`, `PeekAsync` yoklaması için `NextAlarm`. Okuma sayısı, hiç task dönmeyen okumalar ve dönen task'lar ayrı sayılır; veritabanı yükünün ne kadarının hangi döngüden ve boş okumalardan geldiğini gösterir (`seyir_queue_reads*`, [Host](12-host-gozlem-ui.md)). Sayaçlar da işlemci başına şeritlidir (şerit başına 512 bayt).

## 4. Akışlar

### 4.1 Bir flow yazısı (FlowEngine ↔ CellContext ↔ store ↔ işleyiciler)

`FlowEngine.TryWriteNewAsync` ([FlowEngine.cs:793](../../src/Seyir.Core/Flows/FlowEngine.cs#L845)) ve güncelleme yolu ([FlowEngine.cs:1618](../../src/Seyir.Core/Flows/FlowEngine.cs#L1686)) aynı kalıbı izler:

```mermaid
sequenceDiagram
    participant E as FlowEngine
    participant C as CellContext
    participant F as IFlowStore
    participant P as İşleyiciler
    E->>C: BeginWriteAsync(journal düğümü + task sayısı, en erken alarm)
    C-->>E: WriteTicket(Epoch, Start, End, MinKey, AlarmFloor)
    E->>C: IsRealmClosed? biletten sonra bakılır
    E->>E: AddJournalAppends, düğümler txn = Start..
    E->>E: FlowCodec.AssignKeys, task'lar sonraki ID'ler, alarmlar >= AlarmFloor
    E->>F: Create/UpdateAsync(cell, ticket.Epoch, mutation + tasks + Journal)
    Note over F: Aynı transaction: cell_lease.epoch = ticket.Epoch mi?<br/>Değilse LeaseLost. Evetse journal + flow + task'lar yazılır
    F-->>E: Committed / LeaseLost / ConditionFailed / istisna
    E->>C: CompleteWriteAsync(ticket, outcomeKnown) finally içinde
    E->>C: NoteQueued(queued)
    E->>P: AfterWrite, Notify x4
    alt LeaseLost ve IsFencedByOwnRenewal
        E->>E: Retry, yeni biletle yeniden dene
    else LeaseLost
        E->>C: MarkLostAsync(ticket), CellLost
    end
```

- Store'dan dönen istisna (`StateTooLargeException` hariç) **belirsiz** sayılır (`outcomeKnown = false`): "sözleşme dışı bir hata da belirsiz sayılır, kural 1 delinmesin" ([FlowEngine.cs:824](../../src/Seyir.Core/Flows/FlowEngine.cs#L877)). SQLite adapter'ı commit sonucunu hep bilir ve `CommitOutcomeUnknownException` atmaz; yine de herhangi bir SQLite hatası bu yolda kira yenilemesi tetikler.
- Realm kapalıysa bilet hemen `outcomeKnown: true` ile kapatılır ve `AfterWrite` çağrılır (bilet okuma sınırını tutuyordu).
- Postgres'te flow yazıları `cell_lease` satırını `FOR SHARE` ile okur ([`AddEpochCheck`](../../src/Seyir.Persistence.Postgres/PostgresFlowStore.cs#L578)); epoch'u artıran `UPDATE` bu yazılar bitene kadar bekler. Böylece "epoch denetlendi ama arada değişti" yarışı olmaz.
- Run'a bağlı olmayan task'lar için `EnqueueAlarmAsync` ([FlowEngine.cs:1910](../../src/Seyir.Core/Flows/FlowEngine.cs#L1982)) aynı bilet kalıbını `IFlowStore.EnqueueAsync` ile kullanır.

### 4.2 ID bloğu tükenince yenileme

```mermaid
sequenceDiagram
    participant W1 as Yazı 1 uçuşta
    participant W2 as Yeni yazı
    participant C as CellContext
    participant L as ICellLeaseStore
    W2->>C: BeginWriteAsync
    C->>C: TryReserve başarısız, RenewLockedAsync, _renewing = true
    Note over C: Yeni biletler bekler. HealthyInFlight > 0
    W1->>C: CompleteWriteAsync, Signal
    C->>L: UpdateAsync(cell, expected=E, next=E+1, yeni owner)
    L-->>C: Held(E+1)
    C->>C: Epoch = E+1, yeni TaskIdBlock, sınır yayımlanır, _renewing = false
    C-->>W2: WriteTicket(E+1, ...)
```

`DrainTimeout` (30 sn) içinde sağlıklı yazılar bitmezse cell bırakılır (sonsuz bekleme yok).

### 4.3 Sonucu belirsiz yazının fence'lenmesi

```mermaid
sequenceDiagram
    participant E as FlowEngine
    participant C as CellContext
    participant DB as Veritabanı
    participant R as Dispatch okuyucusu
    E->>DB: flow yazısı, epoch E, task 100
    DB--xE: zaman aşımı, sonuç bilinmiyor
    Note over R: DispatchReadLimit 100'de takılı, 100 ve sonrası okunmaz
    E->>C: CompleteWriteAsync(ticket, outcomeKnown=false)
    C->>C: _ambiguousCount++, sağlıklı yazılar boşaltılır, bu yazı beklenmez
    C->>DB: kira UpdateAsync E -> E+1
    Note over DB: Geciken yazı ya E+1'den önce commit oldu, görünür<br/>ya da sonra gelirse epoch koşulu tutmaz, reddedilir
    DB-->>C: Held(E+1)
    C->>C: bilet kapanır, _pending'den çıkar, sınır ilerler
    R->>DB: artık 100'ü güvenle okuyabilir ya da yoktur
```

Kira yazısının kendisi de belirsiz kalabilir: `UpdateResolvingUnknownAsync` kayda bakarak çözer (`next + owner` bizimse işlemiş; `expected` hâlâ kayıttaysa işlememiş, yeniden dene; başka değerse kayıp). Üç denemede çözülemezse cell bırakılır. Testler: `Unknown_outcome_bumps_epoch_before_releasing_reader`, `Ambiguous_lease_write_is_resolved_not_reported_as_lost`, `Takeover_during_ambiguous_renewal_is_not_mistaken_for_our_write`.

### 4.4 Alarm yazımı ve okuma sınırı

```mermaid
sequenceDiagram
    participant W as Yazı, alarm t=10
    participant C as CellContext
    participant A as AlarmProcessor
    W->>C: BeginWriteAsync(earliestAlarm=10)
    C->>C: _pendingAlarms += (max(10, floor), 0)
    A->>C: AdvanceAlarmReadLimitAsync(now=12)
    C-->>A: floor = min(10, 12+1) = 10, sınır (10, 0)
    Note over A: t=10'daki ve sonraki alarmlar henüz okunmaz
    W->>C: CompleteWriteAsync
    A->>C: AdvanceAlarmReadLimitAsync(now=12)
    C-->>A: floor = 13, sınır (13, 0)
    A->>A: [from, (13,0)) okunur, t=10 alarmı ateşlenir
    Note over C: Bundan sonra t=11'e alarm yazan bir yazı<br/>alarmını t=13'e öteler (AlarmFloorTicks)
```

### 4.5 Cell kaybının işleyicilere yansıması

1. Bir fence'li işlem reddedilir (flow yazısı `LeaseLost`, `RangeCompleteAsync`/`ParkAsync` `false`, `AssertLeaseAsync` tutmaz) ya da yenileme başarısız olur.
2. `MarkLostAsync`/`ReleaseCell`: `IsOwned = false`, `Released` tamamlanır. Okuma sınırları **donar** (`PublishDispatchLimit` artık yayımlamaz; `AdvanceAlarmReadLimitAsync` null döner).
3. İşleyiciler `IsOwned` false görünce ya da `CellLostException`/`false` dönen handler ile çıkar; `CellHost` `Released`'ı görüp motoru geri çeker ve işleyicileri iptal eder ([03](03-node-kume.md)). Sahiplik sürerken biten işleyici de `CellHost`'un cell'i bırakıp yeniden almasına yol açar: kuyruk okuyansız kalmaz.
4. Eski sahip yeni sahibin task'larını işleyip **silemez**: silme fence'lidir (conformance testi `Queue_deletes_by_a_previous_owner_are_fenced`, motor testi `Stale_owner_cannot_delete_the_alarms_of_the_new_owner`). Bir task'ı iki kez işleyebilir (en az bir kez).

## 5. Durum, invariant'lar ve eşzamanlılık

- **Tek kapı**: `CellContext`'in bütün durumu `_gate` altında değişir. Bekleyenler `WaitForChangeAsync` ile kapıyı bırakıp `_changed` sinyalini bekler, kapıyı geri alıp koşulu yeniden kontrol eder (monitor deseni). `CompleteWriteAsync`, `MarkLostAsync`, `DisposeAsync` kapıyı `CancellationToken.None` ile alır.
- **Kilitsiz okunanlar**: `IsOwned` (volatile), `DispatchReadLimit` (`Volatile.Read`), `QueuedHigh` ve en erken alarm (Interlocked), `_closedRealms` (volatile, değişmez küme değiştirilir). İşleyiciler bunları kapı almadan okur.
- **Bilet invariant'ı**: her `BeginWriteAsync` başarısı için tam bir `CompleteWriteAsync` çağrılmalı (FlowEngine `finally` içinde yapar). Aksi hâlde okuma sınırı sonsuza dek takılır. `PendingWriteTracker.Complete` kayıtsız anahtar için `InvalidOperationException` atar.
- **Epoch monotonluğu**: bellekteki `Epoch` yalnızca başarılı kira yazısıyla artar; `TaskIdBlock` her epoch'ta yeniden kurulur; yeni epoch'un ID'leri eskilerden büyüktür. Bu yüzden `EpochFirstTaskId`'den küçük txn kimlikli journal düğümleri kesin olarak eski epoch'a aittir.
- **Okuma sınırı yalnızca ileri gider**: dispatch sınırı, bilet tamamlandıkça; alarm zemini hiç geri gitmez (test: `Alarm_read_limit_never_moves_back`). Cell bırakıldıktan sonra donar (`Read_limit_freezes_after_the_cell_is_released`).
- **İşleyiciler**: her tür cell başına tek döngüdür; `PageProcessor`'ın durumu yalnızca o döngüden erişilir. Dispatch ve relay task'ları pencereli işlendiği için işleyici fonksiyonları eşzamanlı çağrılır: `DispatchProcessor._unreachable` kilitle korunur ve eşzamanlı task'ların aynı kesintide aldığı hatalar başarısızlık sayacını bir kez artırır (bekleme 5 sn'den başlar); `FlowRelayHandler`'ın journal önbelleği kaynak başına (`_batches`, en çok 32 kaynak; yazının son işi servis edilince çıkar). Child'ın kapanış bildirimi (child kaynağında) parent'ın "child başladı" kaydından (parent kaynağında) önce işlenebilir; bu, farklı cell'lerde zaten mümkündü: `RecordChildClosed` Started ve Closed'ı birlikte yazar, geç gelen `RecordChildStarted` bayat sayılır (Started olayının header'ı o durumda boştur). Dört işleyici birbirinden bağımsız çalışır.
- **İptal ve kira yazısı**: kira yazısı çağıranın iptaline bağlanmaz; `WaitForChangeAsync` süreli beklemede iptal, "süre doldu" sayılıp cell'in bırakılmasına yol açmaz (`Caller_cancellation_does_not_leak_into_the_lease_write`, `Cancelled_begin_does_not_leak_a_pending_write`).

## 6. Kalıcılık / diğer alanlarla sınırlar

| Ne | Nerede | Ne zaman yazılır |
| --- | --- | --- |
| Kira (epoch, owner, `CellState` blob) | `ICellLeaseStore` → `cell_lease` | Devralma, blok tükenmesi, belirsiz yazının fence'lenmesi, realm kapatma |
| Kuyruk task'ları | `cell_queue` | Flow yazısıyla aynı transaction'da (`IFlowStore`); run'sız alarm için `IFlowStore.EnqueueAsync` |
| Kuyruk silme / park | `ICellQueueStore.RangeCompleteAsync` / `ParkAsync` | Ertelenmiş (500 ms / 128 task), epoch fence'li |
| Okuma konumu, okuma sınırları, bekleyen yazılar, `_queuedHigh` | yalnızca bellek | Asla; yeni sahip baştan okur |
| Ulaşılamayan task queue bekleme süreleri | yalnızca bellek (`DispatchProcessor`) | Asla |

Kim kimi çağırır:
- `CellHost` ([03](03-node-kume.md)) `CellContext.AcquireAsync`'i çağırır, `FlowEngine`'i ve dört işleyiciyi kurar, `engine.AfterWrite`'ı işleyicilerin `Notify()`'ına bağlar.
- `FlowEngine` `CellContext`'i bilet, fence ve sahiplik için kullanır: `BeginWriteAsync`/`CompleteWriteAsync`/`NoteQueued`/`MarkLostAsync`/`IsFencedByOwnRenewal`/`AssertOwnedAsync`/`IsRealmClosed`/`CloseRealmAsync`/`EpochFirstTaskId`/`OwnedEpoch` ([FlowEngine.cs:223](../../src/Seyir.Core/Flows/FlowEngine.cs#L236)). Motorun ayrıntısı [05](05-flow-cekirdek.md).
- `IDispatchSink`'i düğüm `RoutedDispatchSink` ile sağlar (yerel lane ya da uzak düğüm); `IRelayTransport`'u düğümün `DeliverAsync`'i ([03](03-node-kume.md)).
- Store uygulamaları: `SqliteCellLeaseStore` (`UPDATE ... WHERE epoch = $expected`, [SqliteCellLeaseStore.cs:38](../../src/Seyir.Persistence.Sqlite/SqliteCellLeaseStore.cs#L38)), `SqliteJournalAndQueueStores` (silme/park öncesi aynı transaction'da `EpochMatchesAsync`), Postgres karşılıkları (`WITH lease AS (... FOR SHARE)`). Ayrıntı [10](10-persistence.md).
- `INodeEvents`: `CellAcquired` (CellHost), `LeaseRenewalFailed`, `QueueProcessorFailed`, `QueuePrepareFailed` (varsayılan arayüz uygulaması boş), `TaskParked`, `CellLost`.

## 7. Yapılandırma ve sınırlar

`CellContextOptions` ([CellContext.cs:7](../../src/Seyir.Core/Cells/CellContext.cs#L7)) — `CellHost` yalnızca `Time` ve `Events`'i verir, gerisi varsayılandır:

| Seçenek | Varsayılan | Anlamı |
| --- | --- | --- |
| `TaskIdBlockBits` | 20 | Epoch başına 2^20 ID (testler 2 bit ile drain yollarını sınar) |
| `DrainTimeout` | 30 sn | Yenilemeden önce sağlıklı yazıları bekleme üst sınırı |
| `MaxLeaseAttempts` | 3 | Belirsiz kira yazısı için deneme |
| `LeaseWriteTimeout` | 10 sn | Tek kira yazısı/sonuç okuması süresi |

`QueueProcessorOptions` ([QueueProcessors.cs:45](../../src/Seyir.Core/Queues/QueueProcessors.cs#L68)):

| Seçenek | Varsayılan | Not |
| --- | --- | --- |
| `BatchSize` | 256 | Sayfa boyutu |
| `IdleDelay` | 1 sn (düğümde **10 sn**, `SeyirNodeOptions.Queues`) | Bildirim kaçarsa güvence okuması; alarmda en uzun uyku |
| `CatalogLinger` | 0 (düğümde **150 ms**) | Catalog kuyruğunda bildirimle gelen okumadan önceki bekleme |
| `DispatchConcurrency` / `RelayConcurrency` | 1 / 1 (düğümde **4 / 4**) | Dispatch ve relay kuyruğunda cell başına aynı anda işlenen task (aynı flow'unkiler sırayla; pencereli işleme yukarıda). Düğümde aynı anda en çok cell × 8 veritabanı işi: bağlantı havuzu buna göre (yük testinde 100; 16 cell × 8 = 128 bekleme yaratabilir) |
| `ErrorDelay` / `MaxErrorDelay` | 1 sn / 1 dk | Geri çekilme (bkz. yukarıdaki not) |
| `MaxTaskAttempts` / `MinParkAge` | 10 / 10 dk | Park eşiği (ikisi birden) |
| `CompleteDelay` / `CompleteBatch` | 500 ms / 128 | Ertelenmiş silme; `CompleteDelay = 0` her sayfadan sonra siler |

Giden çağrı kuyruğu (`QueueProcessorOptions.Outbound`, cell başına):

| `OutboundOptions` | Varsayılan | Anlamı |
| --- | --- | --- |
| `MaxOpen` / `MaxOpenPerDestination` | 256 / 32 | Aynı anda açık çağrı: toplam ve hedef başına |
| `MaxOpenInputBytes` | 64 MB | Açık çağrıların girdileri; daha büyük tek girdi yalnız başına geçer |
| `MaxSpan` | 4 096 | Okunmuş, silinmemiş task |
| `MaxWaitingPerDestination` | 256 | Hedefin bellekte bekleyen task'ı; taşan alarma ertelenir |
| `MaxDeferrals` | 8 | Aynı anda yazılan erteleme |
| `IdleDelay` | 60 sn | Bildirim kaçarsa güvence okuması (Nexus'suz kümede boş okuma az olsun) |

Erteleme gecikmesi (`DeferDelay`): sıra doluysa ya da lane'e ulaşılamıyorsa 1 sn'den, kesici açıksa 60 sn'den başlar, ikiye katlanır, en çok 3 dk (ulaşılamayan lane'de 30 sn); %20'ye kadar yukarı sapma.

Kodda sabit: `DispatchProcessor.UnreachableCooldown` 5 sn, `MaxUnreachableCooldown` 5 dk, 1024 girdi; `FlowAlarmHandler.DeletionRetryDelay` 1 dk, `JournalCleanupBatchesPerAlarm` 5; `FlowRelayHandler` kapanışta child'lara 16 paralel teslim; alarm "zamanı geldi ama tutuluyor" yeniden denemesi 10 ms.

## 8. Testler

| Test dosyası | Kapsam |
| --- | --- |
| `tests/Seyir.Core.Tests/CellContextTests.cs` | Kural 1 ve 3 (bellek içi store + hata enjeksiyonu, deterministik): okuyucu commit'lenmemiş yazıyı geçemez; sessiz devralmayı `AssertOwned` yakalar; realm kapatma; belirsiz sonuç epoch'u artırmadan okuyucuyu bırakmaz; yenileme yeni sahipten çalmaz; belirsiz kira yazısının çözülmesi; deneme bitince bırakma; blok tükenmesi drain'i; yenileme sırasında yeni yazı yok; drain zaman aşımı; farklı epoch'lar ID paylaşmaz; alarm sınırı testleri (kural 2) |
| `tests/Seyir.Core.Tests/CellRouterTests.cs` | Kararlılık, 1 tabanlı aralık, dağılım, uzun ID, allocation yok; `TaskIdBlock` çakışmazlığı; `QueueKey` sırası |
| `tests/Seyir.Core.Tests/NodeCountersTests.cs` | `QueueLag` (meşguliyet süresi, alarmın gecikmesi, sıfırlama), sayaç anlık görüntülerinin farkı, okuma sayaçlarının iş parçacıkları arasında toplanması |
| `tests/Seyir.Core.Tests/QueueRangeTests.cs` | Sınırsız/boş/ters aralık reddi |
| `tests/Seyir.Engine.Tests/FlowEngineTests.cs` | İşleyiciler gerçek SQLite ile: `Dispatch_processor_hands_committed_tasks_to_the_sink_once`, `Unreachable_task_queue_is_deferred_and_does_not_block_other_dispatches`, `A_busy_lane_defers_only_the_rejected_task_without_cooling_the_queue_down`, `Unreachable_sticky_queue_falls_back_to_the_normal_queue_...`, `Unreachable_lane_owner_is_retried_and_never_parks_the_dispatch`, `Queue_processors_do_not_read_on_commits_without_tasks_of_their_kind`, `Alarm_processor_does_not_read_until_the_earliest_noted_alarm_is_due`, `A_noted_alarm_shortens_the_sleep_of_the_alarm_processor`, `An_alarm_committed_while_the_queue_is_being_peeked_is_not_missed`, `An_alarm_that_was_never_noted_is_found_after_the_idle_delay`, `Alarm_processor_fires_due_timers_through_the_engine`, `A_poisoned_alarm_is_parked_instead_of_blocking_the_cell`, `Stale_owner_cannot_delete_the_alarms_of_the_new_owner` (ertelenmiş silme saat ilerleyince fence'e takılır), `Large_journal_tree_is_purged_by_continuation_alarms_...`, `An_alarm_of_an_unknown_kind_is_postponed_with_its_content_instead_of_blocking_or_parking`. Ertelenmiş silme: `Processed_tasks_are_deleted_together_after_the_complete_delay`, `Processed_tasks_are_deleted_without_waiting_once_the_complete_batch_is_reached`, `Tasks_processed_but_not_yet_deleted_are_processed_again_by_the_next_owner`, `Pending_deletes_are_written_when_the_processor_stops`, `Processed_alarms_are_deleted_after_the_complete_delay`, `A_failed_delete_is_retried_without_processing_the_page_again`. Sahte saatli eski testler `CompleteDelay = 0` kullanır; catalog: `Catalog_page_writes_each_run_once_in_a_single_batch`, `Catalog_falls_back_to_single_writes_when_the_batch_fails`, `Catalog_linger_delays_only_notified_reads`, `A_corrupt_catalog_task_does_not_make_a_later_page_reuse_an_earlier_read` |
| `tests/Seyir.Engine.Tests/DispatchConcurrencyTests.cs` | Pencereli dispatch: farklı flow'lar aynı anda, aynı flow sırayla; yalnızca tamamlanmış önekin silinmesi; hata öncesi bitenlerin yeniden işlenmemesi; zehirli task'ın park edilmesi (iki zehirli dahil), çözülemeyen kaydın park edilmesi, sistemik hatada park olmaması; ulaşılamayan task queue'da eşzamanlı hataların tek sayılması; cell kaybında uçuştakilerin beklenmesi |
| `tests/Seyir.Engine.Tests/RelayConcurrencyTests.cs` | Pencereli relay: aynı kaynağın komutları sırayla, kaynaklar aynı anda; sistemik hatada park yok; zehirli komutun yeniden teslimsiz park edilmesi |
| `tests/Seyir.Engine.Tests/OutboundProcessorTests.cs` | Kayan pencere sahte hedeflerle: yavaş hedef hızlıyı bekletmez, hata pencereyi durdurmaz, kota, erteleme, kesici, açıklık ve bellek sınırı, park, ulaşılamayan hedefin ertelenmesi, sahiplik değişimi, cell kaybında işleyicinin bitmesi |
| `tests/Seyir.Engine.Tests/CellHostTests.cs` | Sahiplik sürerken biten işleyici cell'i yeniden aldırır |
| `tests/Seyir.Core.Tests/OutboundBreakersTests.cs` | Kesicinin eşiği, deneme çağrısı, eski sonuçlar; erteleme gecikmesi |
| `tests/Seyir.Engine.Tests/FlowRelayTests.cs` | `Relay_processor_delivers_from_the_queue`, `Unreachable_target_is_deferred_and_does_not_block_the_next_delivery` |
| `tests/Seyir.Persistence.Conformance/StoreSetContract.cs` | Her adapter: task'lar flow ile yazılır, park kaybetmeden taşır, anahtar sırası ve sayfalama, alarm sırası, eski sahibin silmeleri fence'lenir |

Çalıştırma:

```bash
dotnet test --project tests/Seyir.Core.Tests          # saf, hızlı (CellContext, CellRouter, QueueRange)
dotnet test --project tests/Seyir.Engine.Tests        # gerçek SQLite ile işleyiciler
dotnet test --solution Seyir.slnx                     # hepsi
```

## 9. Değişiklik yaparken dikkat

- **Biçim kapısı** ([RecordFormats](../../src/Seyir.Core/Queues/RecordFormats.cs)): her kayıt türünün (alarm, dispatch, `OutboundRecord` ve `Delivery` oneof dalları, `LinkKind` değerleri) gerektirdiği küme biçim düzeyi. Düzey, şemanın en yüksek uygulanmış **contract** adımıdır (`ClusterFormat.Level`): contract adımı ancak bütün canlı düğümler onu bildiğinde uygulanır ve sonra eski sürüm düğümler açılamaz, düzey yalnızca yükselir. Flow türleri de tablodadır (`RecordFormats.FlowKinds`, `FlowInfo.Kind`). Kapılı üç düzey vardır: tamamlanma geri çağrıları (`RecordFormats.NexusCallback = 8`, `0008_contract_format_nexus_callback.sql`: `FlowPartKind.Callback`, relay kaydının ve `RelayRetry`'ın `callback_index` alanı, `NexusCompletion` teslimi; hepsi `completion_callbacks`'li başlatmayla doğar, API düzey gelmeden onu `Unavailable` ile reddeder), Nexus işlemleri (`RecordFormats.NexusOperation = 7`, `0007_contract_format_nexus_operation.sql`: giden kuyruk, `FlowPartKind.NexusOperation`, `NexusTimeout` ve `NexusRetry` alarmları; hepsi `ScheduleNexusOperation` komutuyla doğar, API düzey gelmeden endpoint'leri çözmez ve makine komutu reddeder) ve batch (`RecordFormats.BatchFlow = 2`, `0002_contract_format_batch.sql`): batch flow türü (`Kind = 3`) ve onun uyanma alarmı (`BatchWake`); ikisini de yalnızca `StartBatchOperation` doğurur ve o, düzey desteklenmiyorsa `RequireFormat` ile reddeder ([16](16-batch.md)). Öbür türler `Ungated` (0). Tablonun dışında bir düzey daha var: `RecordFormats.LanePriority = 5`
(`0005_contract_format_lane_priority.sql`) lane işlerinin öncelik seviyesi ve pass'idir; reddedilen istek yoktur, lane
düzey gelene kadar işleri seviye 3'e pass 0 ile yazar ([07](07-lanes-workers.md), [17](17-mongodb.md) §3.10). Motorda düzey denetimi henüz yok (motorun kendiliğinden ürettiği ilk kapılı kayıt türüyle `FlowEngineOptions` üzerinden gelecek). `RecordFormatTests` (mimari test) tablonun her türü listelediğini, fazladan tür içermediğini ve her kapılı düzeyin iki depoda da bir contract adımı olduğunu zorlar. Mevcut bir türe eklenen alan ya da anlam değişikliği, yeni kayıt mesajı, yeni `CellQueueKind` ya da `FlowPartKind` testle yakalanmaz, aynı kurala tabidir. Kapı adımı her store'da aynı sürümle `NNNN_contract_format_<ad>.sql` olarak eklenir ([10](10-persistence.md), [15](15-degisiklik-rehberi.md)).

- **`CellRouter` hash'i ve `TaskIdBlockBits` çalışan kümede değişmez.** Router değişirse flow'lar başka cell'de aranır. Blok bitleri değişirse yeni epoch'un ID'leri eski ID'lerden küçük olabilir (ör. bits azalırsa `epoch << bits` geriye düşer): kuyruk sırası, okuma sınırı ve `EpochFirstTaskId` tabanlı journal scavenger bozulur. (Kodda bunu engelleyen bir denetim görülmedi; seçenek yalnızca testlerde değiştiriliyor.)
- **Bileti her yolda kapat.** Yeni bir yazı yolu eklersen `BeginWriteAsync` → `try { ... } finally { CompleteWriteAsync(t, outcomeKnown); NoteQueued(queued); AfterWrite?.Invoke(); }` kalıbını aynen kullan; store istisnasını `outcomeKnown = false` say. `NoteQueued`'u unutmak iş kaybettirmez ama işleyici bir sonraki boşta okumaya (düğümde 10 sn) kadar geç görür; alarm işleyicisi de yalnızca bildirilen zamana göre uyanır, yani timer o kadar geç ateşlenir.
- **Fence'siz kuyruk silmesi yazma.** Yeni bir silme/taşıma işlemi `ICellQueueStore`'a eklenirse epoch parametresi alıp aynı transaction'da kirayı denetlemeli ve `QueueRange.Validate` çağırmalı; çağıran taraf `FencedAsync` kalıbını kullanmalı.
- **Yeni kuyruk türü eklemek**: `CellQueueKind`'a değer (≤ 7: `_queuedHigh`/`_queuedVersion` dizileri `& 7` ile indekslenir; `0x40` park bayrağıyla çakışmamalı), işleyici sınıfı (`ImmediateQueueLoop` ya da kendi döngüsü), `CellHost.RunOwnedAsync`'te kurulum + `AfterWrite` + `WhenAll` ([CellHost.cs:182](../../src/Seyir.Features/Node/CellHost.cs#L192)), store'ların tür değerini kabul etmesi, metrik `task_category` ve tracing adı (README "Metrikler"). README'nin `Relay` için uyardığı gibi **eski sürüm düğümler yeni türü işlemez**: karışık sürümlü kümede kullanılmamalı ya da `ClusterFormat` ile kapılanmalı.
- **Yeni geçici istisna**: `PageProcessor.IsTransient`'e eklenmezse o hata 10 deneme + 10 dk sonra task'ı park ettirebilir. Düğüm tarafındaki paralel listeler için [03](03-node-kume.md) §9.
- **Handler'lar tekrara dayanıklı olmalı** (en az bir kez). Bir handler `false` dönerse "cell kaybedildi" demektir ve döngü durur; "bu task'ı atla" için `true` dönülür.
- **Alarm handler'ında `true` dönmek alarmı siler.** Timer/timeout'u kaybetmemek için işlenemeyen durumda istisna at (mevcut `AlarmNotHandledException` kalıbı).
- **Tanınmayan kayıt türleri** (karışık sürümlü kümede daha yeni bir düğüm yazdı): sıralı kuyrukta geçici sayılmayan bir istisna, cell'in arkadaki bütün task'larını en az `MinParkAge` (10 dk) bekletir, sonra task park edilir ve bir daha işlenmez; "bayat" saymak ise işi sessizce kaybeder. Bu yüzden her yol tanınmayan kaydı **erteler**: kayıt içeriğiyle (C# protobuf bilinmeyen alanları ayrıştırmada ve yeniden kodlamada korur) `FlowAlarmHandler.PostponeAsync` ile `UnknownAlarmDelay` (1 dk) + en çok 10 sn jitter sonraya bir alarm olarak yazılır (`FlowEngine.EnqueueAlarmAsync`, flow yazısı yok, epoch fence'li), özgün kopya silinir. Alarm (`None`) kendisi, dispatch → `DispatchRetry{record}`, relay → `RelayRetry{initiated_event_id, attempt}`. Eski düğüm ateşlediğinde yeniden erteler; cell yeni sürümlü düğüme geçince yeni sürüm işler. Kopya yazılıp özgün silinmeden çökülürse en çok bir fazladan kopya oluşur (işleyiciler tekrara dayanıklı). Erteleme sayısı sınırsız, metrik yok. Lane tarafı ve düğümler arası RPC'ler için [07](07-lanes-workers.md), [03](03-node-kume.md). Kalan: blob biçim sürümü > 1 (`UnsupportedBlobFormatException`) tıkar ve park edilir (biçim kapısına bırakılmış); flow parçalarındaki yeni alan ya da değerleri yalnızca biçim kapısı korur. `RelayNotRecordedException` geçici değildir (park edilebilir).

## 10. Bilinen eksikler

- Park edilen task'ları inceleyip yeniden kuyruğa koyan araç yok; kod yorumu "UI ve operatör araçları (Faz 5)" der ([QueueKeys.cs:26](../../src/Seyir.Core/Queues/QueueKeys.cs#L26)). Park kuyruğu türleri yalnızca store'larda anılıyor.
- **Dispatch sırası** (README): cell başına dispatch kuyruğu sırayla işlenir; ulaşılamayan task queue'nun işleri alarmla ertelenir (1 sn'den 1 dk'ya), aynı task queue'nun sonraki işleri bekleme süresince denenmez (5 sn → 5 dk). Yanıt vermeyen sahip yine de denediği her işte döngüyü peer zaman aşımı (30 sn) kadar tutar.
- **Relay** kuyruk türü eski sürüm düğümlerce işlenmez (README).
- Saklama ve journal temizliği zamanlayıcılarla aynı alarm kuyruğunda işlenir: aynı anda çok run'ın süresi dolarsa o cell'in timer'ları gecikebilir (README).
- Geçici hatalarda ve okuma hatalarında üstel geri çekilme yok; sabit 1 sn (bkz. §3 Geri çekilme).
