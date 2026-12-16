# 09 — Schedule'lar

> Kapsam: `src/Seyir.Core/Schedules/*` (takvim motoru), `src/Seyir.Core/Flows/FlowMachine.Schedule.cs` (schedule durum makinesi),
> `src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Schedules.cs` (gRPC uç noktaları) ve bunların relay, alarm ve
> görünürlük katmanıyla bağlantıları. Workflow'un kendi `CronSchedule` alanı **bu sayfanın konusu değildir**; o ayrı bir
> motordur (bkz. [Cron ile farkı](#workflow-cronschedule-ile-farkı)).

## Önce bilinmesi gerekenler

Bu kutu Temporal'ın schedule kavramını Seyir koduna girmeden anlatır. Genel Temporal sözlüğü için [01-genel-bakis.md](01-genel-bakis.md).

**Seyir terimlerinin Temporal karşılıkları (bu sayfada geçenler):** Flow = workflow execution (bir run), Turn = workflow task,
Realm = namespace, Cell = history shard, Journal = history (olay geçmişi), Relay = bir flow'dan başka bir flow'a teslim
edilen iş (Temporal: transfer/outbound task), alarm = cell'in zamanlı görev kuyruğu (Temporal: timer task), Lane = task
queue bölümü.

**Schedule nedir?** Temporal'da bir *schedule*, belirli zamanlarda bir **eylem** (action) çalıştıran sunucu tarafı nesnedir.
Bugün tek eylem türü vardır: `StartWorkflow` — yani "şu tip workflow'u şu task queue'da şu girdiyle başlat". SDK tarafında
`client.CreateScheduleAsync(...)` ile oluşturulur, `ScheduleHandle` ile yönetilir (describe, update, pause, trigger,
backfill, delete). Worker tarafında hiçbir şey değişmez: schedule'ın başlattığı workflow sıradan bir workflow'dur, worker
onu normal task queue'sundan poll eder.

| Kavram | Anlamı | SDK/istemci açısından |
| --- | --- | --- |
| **Spec** (`ScheduleSpec`) | *Ne zaman* çalışılacağı. Şunların birleşimi: yapılandırılmış takvimler (`StructuredCalendarSpec`: saniye/dakika/saat/ay günü/ay/yıl/hafta günü aralıkları), metin takvimler (`CalendarSpec`), **interval**'ler (`every` + `phase`, ör. her 1 saatte bir, :15'te), **cron dizeleri**, **hariç tutulan** takvimler, başlangıç/bitiş zamanı, saat dilimi ve **jitter**. Sonraki an = bütün takvim ve interval'lerin en yakını, hariç tutulanlar atlanır. | `ScheduleSpec { Calendars, Intervals, CronExpressions, Skip, StartAt, EndAt, Jitter, TimeZoneName }` |
| **Jitter** | Her çalışmaya eklenen `[0, jitter)` arası rastgele görünen gecikme (aynı dakikada binlerce schedule'ın aynı anda başlamasını önler). Temporal'da **deterministiktir**: değer schedule kimliğinden ve nominal andan hash'lenir, böylece aynı schedule hep aynı anlarda çalışır ve "gelecek çalışma zamanları" tutarlı listelenebilir. | `Jitter` |
| **Nominal / actual time** | Nominal: takvimdeki an (ör. 09:00:00). Actual (Seyir'de `Next`): jitter eklenmiş an. Başlatılan workflow'un kimliği nominal anı taşır. | `ScheduleActionResult.ScheduleTime` / `ActualTime` |
| **Overlap policy** | Yeni bir an geldiğinde önceki çalışma hâlâ sürüyorsa ne yapılacağı: `Skip` (atla; varsayılan), `BufferOne` (bir tanesini beklet), `BufferAll` (hepsini beklet), `CancelOther` (çalışanı iptal et, bitince yenisini başlat), `TerminateOther` (çalışanı sonlandır, yenisini başlat), `AllowAll` (izleme yok, hepsini hemen başlat). | `SchedulePolicy.Overlap` |
| **Catchup window** | Sunucu bir süre çalışmadıysa (kesinti, geç uyanma) kaçırılan anlardan hangilerinin **telafi** edileceği: şu andan en çok bu kadar eski anlar başlatılır, daha eskiler sayılıp atılır. Varsayılan 1 yıl, en az 10 sn. | `SchedulePolicy.CatchupWindow` |
| **Pause on failure** | Başlatılan workflow başarısız olur ya da zaman aşımına uğrarsa schedule kendini duraklatır. | `SchedulePolicy.PauseOnFailure` |
| **Pause / unpause** | Schedule'ı notla durdurma/sürdürme. Duraklatılmışken geçen anlar **telafi edilmez**. | `handle.PauseAsync(note)` |
| **Limited actions** | "Toplam N kez çalış" (`RemainingActions`). | `ScheduleState.RemainingActions` |
| **Trigger immediately** | Takvimi beklemeden şimdi bir kez çalıştır (duraklatılmışken de). | `handle.TriggerAsync()` |
| **Backfill** | Geçmiş bir zaman aralığındaki takvim anlarını sonradan çalıştırma (ör. "geçen haftanın gece işleri"). Catchup window ve pause'dan etkilenmez. | `handle.BackfillAsync(...)` |
| **Conflict token** | İyimser kilit: Describe'ın döndürdüğü belirteçle Update yapılırsa araya başka bir değişiklik girmişse güncelleme reddedilir. | `handle.UpdateAsync(...)` (SDK otomatik kullanır) |
| **Memo / search attributes** | Schedule'ın kendi memo'su ve görünürlük attribute'ları (listeleme ve sorgu için). Eylemin içindeki memo/attribute'lar başlatılan workflow'a gider. | `CreateScheduleRequest.Memo`, `.SearchAttributes` |

**Temporal sunucusu bunu nasıl yapar?** İki kuşak vardır:
- **V1:** her schedule, `temporal-sys-scheduler` task queue'sunda çalışan sistem workflow'u (`temporal-sys-scheduler-workflow`)
  olarak modellenir. Bu workflow her adımı geçmişine olay olarak yazar; geçmiş büyüdükçe periyodik continue-as-new yapar.
- **V2 (CHASM):** schedule, olay geçmişi olmayan, durum tabanlı bir bileşendir (Generator: takvim anlarını üretir; Invoker:
  bekleyenleri başlatır; Backfiller: backfill'leri parça parça işler). Geçmiş sınırı sorunu yoktur.

Seyir V2'nin yaklaşımını seçmiştir (proje kararı; README "Bilinen eksikler → Schedule'lar" bölümü de bunu söyler).

## Özet

Seyir'de bir schedule, **turn'süz özel bir flow türüdür** (`FlowInfo.Kind == 2`, `FlowMachine.ScheduleKind`): aynı cell,
aynı flow store'u, aynı alarm ve relay kuyrukları kullanılır, ama worker'a hiçbir workflow task dağıtılmaz ve **journal'a
olay yazılmaz**. Bütün schedule durumu (`ScheduleState` protosu) flow kaydının içinde tutulur ve her değişiklikte flow
yazısıyla birlikte kalıcılaşır. Takvim motoru (`CompiledScheduleSpec`, `ScheduleCalendar`, `FarmHash`) Temporal'ın Go
kodundan (`service/worker/scheduler/spec.go`, `calendar.go`, MIT) birebir port edilmiştir; amaç, aynı tanımın Temporal'la
**aynı anlarda** (jitter dahil) çalışmasıdır. Takvim anları bir uyanma alarmıyla (`ScheduleWake`) işlenir, bekleyen
başlatmalar örtüşme politikasına göre olaysız relay bağlantılarıyla (`LinkKind.ScheduledStart`) hedef workflow'un cell'inde
başlatılır; başlatılan zincir kapanınca kapanış "close watcher" mekanizmasıyla schedule'a geri bildirilir. gRPC katmanı
(`WorkflowServiceEndpoint.Schedules.cs`) yalnızca doğrulama, namespace/attribute çözümleme ve hata eşlemesi yapar.

## Dosya haritası

| Dosya | Satır | Sorumluluk |
| --- | ---: | --- |
| [ScheduleSpecs.cs](../../src/Seyir.Core/Schedules/ScheduleSpecs.cs) | 331 | `CompiledScheduleSpec`: spec'in kanonik (yapılandırılmış) biçime çevrilmesi, doğrulama, saat dilimi, `GetNextTime` (sonraki nominal + jitter'lı an), deterministik jitter. `ScheduleTime` record'u. |
| [ScheduleCalendar.cs](../../src/Seyir.Core/Schedules/ScheduleCalendar.cs) | 601 | `ScheduleCalendar`: tek takvimin bit maskeleri, `Matches`, `Next` (yaz saati kuralları dahil); metin takvim ve cron ayrıştırıcısı (`Parse`, `ParseCron`, `ParseDuration`); `Zones` (Go `time.Date` davranışıyla yerel saat ↔ unix); `ScheduleSpecException`. |
| [FarmHash.cs](../../src/Seyir.Core/Schedules/FarmHash.cs) | 129 | FarmHash `Fingerprint32` (go-farm portu) — yalnızca jitter için. |
| [FlowMachine.Schedule.cs](../../src/Seyir.Core/Flows/FlowMachine.Schedule.cs) | 779 | Schedule durum makinesi: normalleştirme, uyanma, takvim işleme, tampon (buffer), örtüşme politikaları, backfill, başlatma/kapanış kaydı, Update/Patch. |
| [WorkflowServiceEndpoint.Schedules.cs](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Schedules.cs) | 380 | `CreateSchedule`, `DescribeSchedule`, `UpdateSchedule`, `PatchSchedule`, `DeleteSchedule`, `ListScheduleMatchingTimes`, `ListSchedules`, `CountSchedules`. |
| İlgili: [FlowRelay.cs](../../src/Seyir.Core/Flows/FlowRelay.cs) | 362 | `RelayTarget.StartScheduledAsync` (hedef cell'de başlatma), scheduler kimliğiyle iptal/sonlandırma, `WatchedClosed` teslimi. |
| İlgili: [QueueProcessors.cs](../../src/Seyir.Core/Queues/QueueProcessors.cs#L1681) | 1253 | `FlowRelayHandler`: olaysız bağlantı için "başlatan olay"ın durumdan kurulması, `DeliverScheduledStart`/`DeliverWatchedClosed` üretimi. |
| İlgili: [CatalogEntries.cs](../../src/Seyir.Core/Flows/CatalogEntries.cs) | 157 | Görünürlük kaydı: `TemporalScheduler` bölümü, `TemporalSchedulePaused`, `__temporal_schedule_info` memo'su. |
| İlgili: [VisibilityQuery.cs](../../src/Seyir.Core/Visibility/VisibilityQuery.cs#L104) | 642 | `ParseScheduleQuery`: `ScheduleId` takma adı, bölüm ve `Running` filtresi. |
| İlgili: [flow.proto](../../protos/seyir/persistence/v1/flow.proto#L432) | 506 | `ScheduleState`, `ScheduleBufferedStart`, `ScheduleRunningStart`, `ScheduleBackfill`, `ScheduleWake`, `CloseWatcher`, `LinkKind.SCHEDULED_START`. |
| İlgili: [node.proto](../../protos/seyir/node/v1/node.proto#L150) | 279 | `DeliverScheduledStart`, `DeliverWatchedClosed`. |
| Ayrı motor: [WorkflowCron.cs](../../src/Seyir.Core/Flows/WorkflowCron.cs) | 184 | Workflow `CronSchedule` (Cronos üzerinde) — schedule'larla kod paylaşmaz. |

## Temel tipler ve sorumlulukları

```mermaid
classDiagram
    class WorkflowServiceEndpoint {
        CreateSchedule / Describe / Update / Patch / Delete
        ListScheduleMatchingTimes / ListSchedules / CountSchedules
        -Normalize() -ValidatePatch() -ScheduleFlowAsync()
    }
    class FlowMachine {
        +ScheduleKind = 2
        +NormalizeSchedule(Schedule)$
        -StartSchedule() -ProcessSchedule()
        -ProcessBackfills() -ProcessBuffer() -StopRunning()
        +FireScheduleWake() +RecordScheduledStart()
        +RecordWatchedClosed() +UpdateSchedule() +PatchSchedule()
        +ScheduleLinkEvent(id) +ScheduledStartInputs(id)
        +CompiledSpec
    }
    class ScheduleState {
        schedule, info, conflict_token
        last_processed_time, wake_time
        buffered[], running[], backfills[]
        last_completion_result, continued_failure
        start_sequence
    }
    class CompiledScheduleSpec {
        +Canonical : ScheduleSpec
        +Compile(spec)$
        +GetNextTime(seed, after) ScheduleTime?
        ~Jitter(seed, nominal, max)$
    }
    class ScheduleCalendar {
        +Matches(unix) +Next(unix)
        +Parse(CalendarSpec)$ +ParseCron(text)$
    }
    class FarmHash { +Fingerprint32(bytes)$ }
    class Zones { +Local() +Unix() }
    class RelayTarget { -StartScheduledAsync() }
    class FlowRelayHandler { +HandleAsync(RelayRecord) }
    WorkflowServiceEndpoint --> FlowMachine : engine.StartAsync / UpdateAsync / ReadAsync
    FlowMachine *-- ScheduleState : Info.Schedule
    FlowMachine --> CompiledScheduleSpec : önbellekli
    CompiledScheduleSpec *-- ScheduleCalendar : takvimler + hariçler
    CompiledScheduleSpec ..> FarmHash : jitter
    ScheduleCalendar ..> Zones
    FlowRelayHandler --> FlowMachine : ScheduleLinkEvent / RecordScheduledStart
    FlowRelayHandler --> RelayTarget : IRelayTransport (yerel ya da NodeService.Deliver)
    RelayTarget --> FlowMachine : hedefte StartAsync, RecordWatchedClosed
```

### `CompiledScheduleSpec` ([ScheduleSpecs.cs:18](../../src/Seyir.Core/Schedules/ScheduleSpecs.cs#L18))
- `Compile(spec)` ([:58](../../src/Seyir.Core/Schedules/ScheduleSpecs.cs#L58)) önce `Canonicalize` eder ([:95](../../src/Seyir.Core/Schedules/ScheduleSpecs.cs#L95)):
  metin takvimler (`calendar`, eski `exclude_calendar`) ve cron dizeleri yapılandırılmış takvime/interval'e çevrilir ve
  kaynak listeler temizlenir. Bu yüzden **Describe her zaman yapılandırılmış takvim döner**, kullanıcının yazdığı cron dizesini
  değil (Temporal ile aynı). Cron dizesindeki `CRON_TZ=`/`TZ=` dilimi `TimezoneName`'e taşınır; farklı dilimler ya da
  `TimezoneName` ile çakışma `conflicting timezone names` hatasıdır.
- Doğrulama ([:151](../../src/Seyir.Core/Schedules/ScheduleSpecs.cs#L151), [:189](../../src/Seyir.Core/Schedules/ScheduleSpecs.cs#L189)):
  alan aralıkları (yıl 2000–2100), yorum ≤ 200 bayt, interval ≥ 1 sn, faz ≥ 0 ve < interval. Hata mesajları Temporal'ınkiyle aynı metinlerdir.
- Saat dilimi ([`LoadZone`, :208](../../src/Seyir.Core/Schedules/ScheduleSpecs.cs#L208)): boş ya da `UTC` → UTC; aksi halde
  yalnızca **IANA** adları (`TimeZoneInfo.TryFindSystemTimeZoneById` + `HasIanaId`), `Local` reddedilir, `timezone_data` (ham
  tzdata) desteklenmez. Çözülen dilimler en çok 1000 girdilik süreç çapında bir `ConcurrentDictionary`'de önbelleklenir.
  Dilim **düğümün işletim sistemi tz veritabanından** gelir (README bunu eksik olarak listeler).
- Kurucu ([:36](../../src/Seyir.Core/Schedules/ScheduleSpecs.cs#L36)) her takvimi bir `ScheduleCalendar`'a, interval'leri `(saniye, faz)` çiftlerine çevirir.
  Çözünürlük **saniyedir**: interval/phase/jitter'ın nanosaniyeleri (jitter hariç) atılır.
- `Clean(spec)` ([:66](../../src/Seyir.Core/Schedules/ScheduleSpecs.cs#L66)) Temporal'ın `CleanSpec` portudur ama **kodda hiçbir yerden çağrılmıyor** (doğrulandı: `grep`); `Values()` zaten `End < Start`'ı ve `Step <= 0`'ı kendi düzeltiyor.

### `ScheduleCalendar` ([ScheduleCalendar.cs:29](../../src/Seyir.Core/Schedules/ScheduleCalendar.cs#L29))
- Her alan bir `ulong` bit maskesidir (`Bits`, [:523](../../src/Seyir.Core/Schedules/ScheduleCalendar.cs#L523)); yıl için ayrı bir küme (`YearMatcher`; boş liste = her yıl).
  Bütün alanlar **VE** ile birleşir: ay günü ve hafta günü ikisi de kısıtlıysa ikisi birden uymalıdır
  ([:144](../../src/Seyir.Core/Schedules/ScheduleCalendar.cs#L144)). Bu, robfig/cron'un VEYA kuralından farklıdır (workflow cron'u VEYA uygular — bkz. `WorkflowCron`'un yorumu).
- `Next(unix)` ([:75](../../src/Seyir.Core/Schedules/ScheduleCalendar.cs#L75)) Temporal'ın `calendar.go` döngüsünün portudur: yerel takvim
  alanlarını sırayla ilerletir; yaz saati geçişinde **tekrarlanan saat** iki kez (ofsetli ikinci kopya, `dstOffset = 3600`),
  **atlanan saat** ise bir sonraki geçerli saate kayar. Yerel ↔ unix dönüşümü `Zones` ([:576](../../src/Seyir.Core/Schedules/ScheduleCalendar.cs#L576))
  Go'nun `time.Date` algoritmasını taklit eder (.NET'in `TimeZoneInfo` varsayılanlarından farklı sonuç verir; testler Go çıktılarıyla karşılaştırır).
- `ParseCron` ([:254](../../src/Seyir.Core/Schedules/ScheduleCalendar.cs#L254)): `CRON_TZ=`/`TZ=` öneki, `#` sonrası yorum, `@every 5h/15m` (interval/faz),
  `@yearly`…`@hourly` kısaltmaları, **5–7 alan** (5: dk saat gün ay hgünü; 6: + yıl; 7: saniye + … + yıl). Alan sözdizimi
  (`MakeRange`, [:393](../../src/Seyir.Core/Schedules/ScheduleCalendar.cs#L393)): `*`, `x`, `x-z`, `x-z/y`, `x/y`, virgül, ay/gün adları; hafta günü 7 = Pazar.
- `ParseDuration` ([:330](../../src/Seyir.Core/Schedules/ScheduleCalendar.cs#L330)): Go süre biçimi + `d` (gün) birimi.

### `FarmHash` ve jitter — neden var?
Temporal jitter'ı rastgele üretmez; `addJitter` nominal anı Go'nun `time.MarshalBinary` biçiminde baytlara çevirir, sonuna
tohumu (`<namespace id>-<schedule id>`) ekler, bunun **FarmHash Fingerprint32**'sini alır ve `fp * maxJitterMs >> 32` ile
`[0, maxJitter)` aralığına ölçekler. Seyir aynısını yapar ([`Jitter`, ScheduleSpecs.cs:313](../../src/Seyir.Core/Schedules/ScheduleSpecs.cs#L313)):
15 baytlık Go zaman kodlaması (sürüm 1, yıl 1'den saniye, nanosaniye 0, ofset −1) + UTF-8 tohum → `FarmHash.Fingerprint32`.
.NET'te hazır bir FarmHash yoktur ve `System.HashCode` süreç başına rastgele tohumludur; Temporal ile **bit düzeyinde aynı**
jitter elde etmek için go-farm'ın `Fingerprint32`'si birebir taşınmıştır ([FarmHash.cs](../../src/Seyir.Core/Schedules/FarmHash.cs)).
Böylece:
- aynı schedule Temporal'dan Seyir'e taşındığında aynı anlarda çalışır,
- `temporalio/features` `schedule/*` senaryolarındaki beklenen zamanlar tutar,
- `FutureActionTimes`, `ListScheduleMatchingTimes` ve liste özeti, alarmın gerçekte ateşleyeceği anlarla aynıdır (her hesap aynı deterministik fonksiyonu çağırır).

Tohum `FlowMachine.JitterSeedOf` ([FlowMachine.Schedule.cs:68](../../src/Seyir.Core/Flows/FlowMachine.Schedule.cs#L68)) ile
kurulur: realm kimliği (32 haneli `N` biçiminden Temporal'ın tireli UUID biçimine çevrilir) + `-` + schedule kimliği. Jitter
ayrıca bir sonraki nominal anı geçemeyecek şekilde kırpılır ([ScheduleSpecs.cs:266](../../src/Seyir.Core/Schedules/ScheduleSpecs.cs#L266)).

### `GetNextTime` — sonraki çalışma zamanı ([ScheduleSpecs.cs:240](../../src/Seyir.Core/Schedules/ScheduleSpecs.cs#L240))
1. `after`'ı unix saniyesine çevir (negatifse 0). `StartTime` varsa `max(after, start − 1)` (başlangıç saniyesi de eşleşebilsin).
2. Döngü: `RawNextTime(after)` = bütün takvimlerin `Next`'i ve interval'lerin `((after − phase) / interval + 1) * interval + phase`
   formülünün en küçüğü ([:275](../../src/Seyir.Core/Schedules/ScheduleSpecs.cs#L275)); bölme Go gibi sıfıra doğru keser. Sonuç
   hariç tutulan bir takvime uyuyorsa ondan sonrası aranır; en çok `MaxIterations = 100 000` deneme (aşılırsa "too many exclusions" `ScheduleSpecException`).
3. Bitiş zamanını ya da 2101-01-01'i geçen an → `null` (artık çalışma yok).
4. Jitter: `RawNextTime(nominal)`'a kadar olan aralıkla sınırlanır, `ScheduleTime(Nominal, Next)` döner.

Çağıranlar (hepsi aynı tohumla): `ProcessSchedule`, `ProcessBackfills`, `ScheduleTimes` (Describe/`ListScheduleMatchingTimes`),
`CatalogEntries.ScheduleListInfoOf`. Ardışık anlar aranırken bir sonraki arama **jitter'lı** an (`Next`) üzerinden yapılır
(`t = next.Next`), nominal üzerinden değil.

### `ScheduleState` ([flow.proto:289](../../protos/seyir/persistence/v1/flow.proto#L433))

| Alan | Anlam |
| --- | --- |
| `schedule` | Normalleştirilmiş tanım (spec kanonik), eylem, politikalar, `state` (paused, notes, limited/remaining actions). Describe'ın döndürdüğü. |
| `info` | Temporal `ScheduleInfo`: `action_count`, `missed_catchup_window`, `overlap_skipped`, `buffer_dropped`, `buffer_size`, son 10 çalışma (`recent_actions`), create/update time. Gelecek zamanlar ve çalışanlar **saklanmaz**, Describe'da hesaplanır. |
| `conflict_token` | Her kullanıcı görünür değişiklikte artar (update, pause/unpause, remaining_actions azalması, pause_on_failure). Telde 8 baytlık big-endian. |
| `last_processed_time` | Takvimde işlenmiş son (jitter'lı) an; sonraki anlar bundan sonra aranır. |
| `wake_time` | Kurulu uyanma alarmının zamanı; alarm bu alanla eşleşmiyorsa bayattır. |
| `buffered[]` | Örtüşme yüzünden bekleyen başlatmalar (nominal, actual, çözülmüş politika, `manual`). En çok 1000. |
| `running[]` | Başlatılmış ya da başlatılmakta olan, izlenen çalışmalar (`request_id` = close watcher anahtarı, `initiated_event_id` = negatif bağlantı kimliği, `started`, `stop_requested`, politika). |
| `backfills[]` | Süren backfill'ler ve imleçleri. |
| `last_completion_result`, `continued_failure` | Son başarılı sonucun ve son hatanın sonraki başlatmaya devri (Temporal `LastCompletionResult` / `ContinuedFailure`). |
| `start_sequence` | Olaysız relay bağlantı kimliklerinin sayacı (`id = -sıra`); **asla sıfırlanmamalı**. |
| `rule_blocked_count`, `last_blocking_rule` | Bir workflow kuralının engellediği (atlanan) çalışmalar ve sonuncusunun kuralı ([18](18-workflow-kurallari.md)). Describe'da görünmez. |

## Akışlar

### Oluşturma ve ilk uyanma

```mermaid
sequenceDiagram
    participant SDK as İstemci (SDK)
    participant EP as WorkflowServiceEndpoint
    participant FE as FlowEngine (schedule'ın cell'i)
    participant FM as FlowMachine (schedule)
    participant AQ as Alarm kuyruğu
    SDK->>EP: CreateSchedule(id, schedule, initial_patch, request_id)
    EP->>EP: Require(...) / NormalizeSchedule / ValidatePatch / ScheduleMemo
    EP->>EP: RealmAsync(startsWork) / attribute tiplendirme / EngineAsync (gerekirse sahibe ilet)
    EP->>FE: StartAsync(FlowStartRequest{ FlowId="\u001Fschedule\u001F"+id, Schedule=ScheduleStart })
    FE->>FM: Create → StartSchedule(now)
    FM->>FM: Kind=2, ScheduleState{ConflictToken=1, LastProcessedTime=now}
    FM->>FM: ApplyPatch(initial) → ProcessSchedule(now)
    FM->>AQ: AddAlarmTask(next.Next, ScheduleWake{fire_time})
    FE-->>EP: Ok (aynı request_id tekrarıysa Started=false)
    EP-->>SDK: CreateScheduleResponse{conflict_token}
```

- Uç nokta: [WorkflowServiceEndpoint.Schedules.cs:36](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Schedules.cs#L36).
  Flow tipi `temporal-sys-scheduler-workflow`, kuyruğu `temporal-sys-scheduler` (yalnızca kayıt; iş dağıtılmaz), `TurnTimeout = 0`,
  `ReusePolicy = AllowDuplicate` (silinmiş schedule'ın kimliği yeniden kullanılabilir), `ConflictPolicy = Fail`. Çalışan bir
  schedule'la aynı kimlik `AlreadyExists` + `WorkflowExecutionAlreadyStartedFailure` ayrıntısı döner (SDK'nın "schedule already
  running" hatası buna bakar; `features` `schedule/duplicate_error`).
- Aynı `request_id` ile tekrar: motor `Started=false` döner, uç nokta güncel conflict token'ı okuyup başarı döner (yanıtı
  kaybolan istemci yeniden denemesi idempotenttir).
- Motor tarafı: [FlowMachine.cs:661](../../src/Seyir.Core/Flows/FlowMachine.cs#L674) `request.Schedule` varsa
  `StartSchedule` ([FlowMachine.Schedule.cs:141](../../src/Seyir.Core/Flows/FlowMachine.Schedule.cs#L141)) çağrılır;
  turn zamanlanmaz.

### Uyanma ve takvim işleme (`ProcessSchedule`)

Alarm kuyruğu (`AlarmProcessor` → `FlowAlarmHandler`) zamanı gelen `ScheduleWake` kaydını motorun `UpdateAsync`'iyle
`FlowMachine.FireAlarm`'a verir ([FlowMachine.cs:1327](../../src/Seyir.Core/Flows/FlowMachine.cs#L1362)) →
`FireScheduleWake` ([:209](../../src/Seyir.Core/Flows/FlowMachine.Schedule.cs#L209)). Alarmın `fire_time`'ı
`ScheduleData.WakeTime`'la eşleşmiyorsa `Stale` (eski/yinelenen alarm hiçbir şey yapmaz); eşleşiyorsa `WakeTime` temizlenip
`ProcessSchedule(now)` ([:221](../../src/Seyir.Core/Flows/FlowMachine.Schedule.cs#L221)) çalışır:

```mermaid
flowchart TD
    A[t = LastProcessedTime] --> B{GetNextTime t<br/>var ve Next ≤ now?}
    B -- hayır --> F
    B -- evet --> C{bu uyanmada<br/>≥1000 an işlendi?}
    C -- evet --> C1[more = true] --> F
    C -- hayır --> D[t = Next]
    D --> E{paused ya da<br/>remaining=0?}
    E -- evet --> B
    E -- hayır --> E2{now − Next ><br/>catchup window?}
    E2 -- evet --> E3[MissedCatchupWindow++] --> B
    E2 -- hayır --> E4[Buffer nominal, Next, politika, manual=false] --> B
    F[LastProcessedTime = t] --> G[ProcessBackfills now]
    G --> H[ProcessBuffer now]
    H --> I{more ya da backfill ilerleyebilir?}
    I -- evet --> J[wake = now]
    I -- hayır --> K[wake = GetNextTime t .Next]
    J --> L{wake ≠ WakeTime?}
    K --> L
    L -- evet --> M[WakeTime = wake<br/>AddAlarmTask ScheduleWake]
    L -- hayır --> N[catalogChanged; UpdateWaitReasons]
    M --> N
```

Notlar:
- Duraklatılmışken de uyanılır ve `LastProcessedTime` ilerler; geçen anlar sayılmadan atlanır (Temporal: duraklatılmışken
  geçen anlar telafi edilmez). Uyanmaya devam edilmesinin nedeni listedeki gelecek zamanların tazelenmesidir.
- Bir uyanmada en çok 1000 an işlenir (`ScheduleMaxTimesPerWake`); fazlası için uyanma hemen (`now`) yeniden kurulur. Böylece
  uzun bir kesintiden sonra (ör. `@every 1s` + 1 günlük kesinti) tek bir yazı sınırsız büyümez.
- `WakeTime` geçmişte kalmışsa (`armed ≤ now`) temizlenip yeniden kurulur ([:260](../../src/Seyir.Core/Flows/FlowMachine.Schedule.cs#L260));
  "kayıp alarm" (ör. ateşlenmiş ama işlenmemiş) senaryosuna karşı güvence. Fazladan kurulan alarm `FireScheduleWake`'te elenir.
- `_catalogChanged = true`: her işlemde görünürlük kaydı (liste özeti, gelecek zamanlar) yenilenir.

**Alarm kuyruğuyla ilişki:** schedule'ın kendi zamanlayıcısı yoktur; tek bir bekleyen `ScheduleWake` alarm kaydı vardır ve o
kayıt cell'in genel alarm kuyruğunda (timer'lar, zaman aşımları, saklama süresi silmeleriyle aynı sırada) işlenir. Alarm
kaydı flow yazısıyla aynı transaction'da yazılır (`AddAlarmTask`), bu yüzden durum ve alarm tutarlıdır. Cell başka düğüme
geçerse yeni sahip kuyruğu okuyup aynı alarmı ateşler. Eski sürüm bir düğüm `ScheduleWake` türünü tanımaz
(`FlowAlarmHandler` tanımadığı alarmı içeriğiyle yaklaşık 1 dk erteler, [QueueProcessors.cs:1249](../../src/Seyir.Core/Queues/QueueProcessors.cs#L1585); kuyruk tıkanmaz ama alarm, cell yeni sürümlü düğüme geçene kadar ateşlenmez) —
README "kümede schedule oluşturmadan önce bütün düğümler bu sürüme yükseltilmiş olmalı" der.

### Bekleyenlerin başlatılması ve örtüşme politikaları (`ProcessBuffer`)

[FlowMachine.Schedule.cs:331](../../src/Seyir.Core/Flows/FlowMachine.Schedule.cs#L331). `runningOrStarting` = `Running` içinde
`AllowAll` olmayan bir kayıt var mı (henüz başlama sonucu gelmemiş, "başlatılmakta olan" kayıtlar da sayılır). Her bekleyen için:

- **Çalışan yoksa ya da politika `AllowAll` ise → başlat.** Ancak zamanlanmış (manual olmayan) başlatma için başlatma anında
  yeniden bakılır: paused ya da `remaining_actions = 0` ise bekleyen **sessizce atılır** (Temporal davranışı; test:
  `Pausing_drops_a_buffered_scheduled_start`). `LimitedActions` ise `RemainingActions--` ve `ConflictToken++`. Elle tetikleme ve
  backfill (`manual = true`) bu denetimlerden muaftır.
- Çalışan varsa politika:

| Politika | Davranış (Seyir kodu) |
| --- | --- |
| `Skip` (varsayılan) | Atılır, `OverlapSkipped++`. |
| `BufferOne` | Tamponda zaten bir `BufferOne` varsa atılır (`OverlapSkipped++`), yoksa tutulur. Çalışan kapanınca başlatılır. |
| `BufferAll` | Hepsi tutulur (tampon sınırı 1000; aşan `Buffer()` çağrısı `BufferDropped++`). Çalışan kapandıkça sırayla birer birer başlar. |
| `CancelOther` | `StopRunning`: her başlamış, durdurulması istenmemiş, `AllowAll` olmayan çalışana **bir kez** iptal bağlantısı açılır (`StopRequested = true`). Aynı politikadaki daha eski bekleyenler atılır, yalnızca en yenisi tutulur. Çalışan iptali işleyip kapanınca yeni çalışma başlar. |
| `TerminateOther` | `CancelOther` ile aynı akış, bağlantı `TerminateMarker` işaretlidir; relay teslimi bunu sonlandırmaya çevirir ([QueueProcessors.cs:1671](../../src/Seyir.Core/Queues/QueueProcessors.cs#L2074)). |
| `AllowAll` | Her zaman hemen başlar; örtüşmeye katılmaz. Başladıktan sonra `Running`'den çıkarılır (izlenmez; `RecordScheduledStart` [:553](../../src/Seyir.Core/Flows/FlowMachine.Schedule.cs#L556)), son sonuç/hata devrine ve `pause_on_failure`'a katılmaz; Describe'ın `running_workflows`'unda görünmez. Kapanışı yalnızca son çalışmalardaki durumu günceller (Temporal: `DontTrackOverlapping`). |

`StopRunning` ([:390](../../src/Seyir.Core/Flows/FlowMachine.Schedule.cs#L390)) iptal/sonlandırmayı workflow kimliğiyle ve
**run kimliği olmadan** hedefler; `StartedRunId = running.Execution.RunId` relay teslimine `FirstRunId` olarak gider. Böylece
continue-as-new/retry yapmış zincirin **güncel run'ı** hedeflenir ama aynı kimlikle başka bir zincir yanlışlıkla
durdurulmaz (Temporal: `FirstExecutionRunId`). Hedefte iptal/sonlandırma `temporal-scheduler-<namespace>-<schedule id>`
kimliğiyle yazılır ve dış kaynak alanları doldurulmaz ([FlowRelay.cs:99](../../src/Seyir.Core/Flows/FlowRelay.cs#L99)); iptal
gerekçesi `cancelled by schedule overlap policy`.

### Workflow'un başlatılması (olaysız relay)

```mermaid
sequenceDiagram
    participant FM as FlowMachine (schedule)
    participant RQ as Relay kuyruğu (schedule'ın cell'i)
    participant RH as FlowRelayHandler
    participant T as IRelayTransport
    participant RT as RelayTarget (hedef cell)
    participant W as Yeni workflow flow'u
    FM->>FM: StartScheduledWorkflow: id = -(++StartSequence)<br/>AddLink(ScheduledStart, id) + Running.Add
    FM->>RQ: relay task (flow yazısıyla aynı transaction)
    RQ->>RH: HandleAsync(record)
    RH->>FM: ReadAsync → Snapshot: ScheduleLinkEvent(id), ScheduledStartInputs(id)
    Note over RH: id < 0: başlatan olay journal'dan okunmaz,<br/>güncel tanımdan sentezlenir
    RH->>T: DeliverAsync(Delivery{ScheduledStart})
    T->>RT: yerel motor ya da NodeService.Deliver (sahip başka düğümde)
    RT->>W: StartAsync(..., Watcher=CloseWatcher{schedule, key=request_id},<br/>ReusePolicy=RejectDuplicate/AllowDuplicate, ConflictPolicy=Fail)
    RT-->>RH: Delivered(runId) / AlreadyStarted / NotFound / Blocked
    RH->>FM: UpdateAsync → RecordScheduledStart(id, outcome, runId)
    FM->>FM: Started=true, RecordAction (ActionCount++, RecentActions) → ProcessBuffer
```

- `StartScheduledWorkflow` ([:429](../../src/Seyir.Core/Flows/FlowMachine.Schedule.cs#L429)): workflow kimliği
  `<action.workflow_id>-<nominal UTC, yyyy-MM-ddTHH:mm:ssZ>` (`KeepOriginalWorkflowId` politikasında değiştirilmez). Bağlantının
  istek kimliği `"<schedule run id>:<negatif id>"` (`NewLink`, [FlowMachine.cs:2050](../../src/Seyir.Core/Flows/FlowMachine.cs#L2094)) —
  hedefte tekrar engelleme ve close watcher anahtarı budur.
- **Neden olaysız?** Normal workflow'da relay işinin girdisi, journal'daki "başlatan olay"dan (ör. `StartChildWorkflowExecutionInitiated`)
  okunur. Schedule journal'a yazmadığı için bağlantılar negatif kimlikle anahtarlanır (`IsScheduleLinkId(id) => id < 0`) ve
  teslim anında `ScheduleLinkEvent` ([:457](../../src/Seyir.Core/Flows/FlowMachine.Schedule.cs#L457)) bellek içinde bir
  `StartChildWorkflowExecutionInitiated` (ya da iptal için `RequestCancelExternalWorkflowExecutionInitiated`) olayı sentezler.
  Başlatma **teslim anındaki güncel eylemden** kurulur (Temporal V2: Invoker o anki eylemi kullanır); yani başlatma kuyruktayken
  yapılan `UpdateSchedule` yeni eylemi uygular. Olay `Clone` ile kurulur: aynı düğümde teslim serileştirilmediği için başlatılan
  workflow'un nesneleri schedule'ın durumunu paylaşmamalıdır (test: `Delivery_uses_the_current_action_and_does_not_share_its_objects`).
- Sentezlenen olaya `TemporalScheduledStartTime` (nominal an, Datetime) ve `TemporalScheduledById` (schedule kimliği, Keyword)
  search attribute'ları eklenir.
- Reuse policy: zamanlanmış başlatmada `RejectDuplicate` (aynı nominal anın iki kez başlamasına karşı), elle başlatmada
  `AllowDuplicate` (Temporal ile aynı). Eylemde `WorkflowIdReusePolicy` ve `CronSchedule` verilmesi `NormalizeSchedule`'da reddedilir.
- `ScheduledStartInputs` ([:514](../../src/Seyir.Core/Flows/FlowMachine.Schedule.cs#L514)): `AllowAll` dışındaki başlatmalara
  `LastCompletionResult` ve `ContinuedFailure` devredilir (`DeliverScheduledStart` alanları).
- `RelayTarget.StartScheduledAsync` ([FlowRelay.cs:205](../../src/Seyir.Core/Flows/FlowRelay.cs#L205)): parent yok; `Watcher` alanı
  yeni run'ın `FlowInfo.CloseWatcher`'ına yazılır ve continue-as-new/retry/cron ardıllarına devredilir
  ([FlowMachine.cs:1861](../../src/Seyir.Core/Flows/FlowMachine.cs#L1905)). `AlreadyRunning/ReuseRejected` gelirse güncel run'ın
  close watcher'ı bu schedule + bu anahtarsa "bu başlatmanın kendisi" sayılır (yanıtı kaybolmuş yeniden deneme) ve `Delivered` döner;
  değilse `AlreadyStarted`. Geçici hatalar (`LimitExceeded`, `CellLost`, `Conflict`) `RelayUnavailableException` → relay işi geri
  çekilmeyle (`DeferLink`) yeniden denenir. Kalıcı hatalar (geçersiz istek, namespace yok) `NotFound` → başlatma atlanır, çalışanlar
  listesi tıkanmaz.
- `RecordScheduledStart` ([:534](../../src/Seyir.Core/Flows/FlowMachine.Schedule.cs#L534)): bağlantı kapatılır; `Delivered` ise
  `Started = true`, run kimliği yazılır, `RecordAction` (`ActionCount++`, son 10 çalışma) — sayaç ve son çalışma birlikte yazılır.
  `AlreadyStarted`/`NotFound` ise çalışan kaydı çıkarılır (Temporal: başlatma atlanır). `Blocked` (başlatmayı bir workflow
  kuralı engelledi, [18](18-workflow-kurallari.md)) da atlanır; `rule_blocked_count` artar, kural `last_blocking_rule`'a
  yazılır. Kural kalkınca atlanan çalışmalar telafi edilmez. Sonra `ProcessBuffer` tekrar çalışır.
- Kenar durum: kapanış bildirimi başlatma sonucundan **önce** gelebilir (hedef çok hızlı bitti). `RecordWatchedClosed` başlatmayı
  kendisi kaydeder ve çalışan kaydını siler; geç gelen başlatma sonucu bağlantıyı kapatıp `Ok` döner
  ([:546](../../src/Seyir.Core/Flows/FlowMachine.Schedule.cs#L549)). Relay işlenirken çalışan kaydı yoksa `ScheduleLinkEvent` null
  döner ve `FlowRelayHandler` bağlantıyı `DropScheduleLink` ile kapatır ([QueueProcessors.cs:1417](../../src/Seyir.Core/Queues/QueueProcessors.cs#L1745)).

### Kapanışın schedule'a dönmesi (close watcher)

Başlatılan zincir bittiğinde (continue-as-new, retry ve cron ardıllarında değil; reset'in sonlandırdığı run'da da değil)
`AddCloseLink` `NotifyWatcher = true` olan bir `Close` bağlantısı ekler ([FlowMachine.cs:2361](../../src/Seyir.Core/Flows/FlowMachine.cs#L2409)).
Relay işleyicisi `CloseAsync` içinde `DeliverWatchedClosed{key, first_run_id, close_event}`'i schedule'ın run'ına teslim eder
([QueueProcessors.cs:1550](../../src/Seyir.Core/Queues/QueueProcessors.cs#L1945)); hedefte `RecordWatchedClosed`
([FlowMachine.Schedule.cs:591](../../src/Seyir.Core/Flows/FlowMachine.Schedule.cs#L599)) çalışır:

1. Anahtarla `Running` kaydı bulunamazsa (izlenmeyen `AllowAll`): yalnızca `RecentActions`'taki durum güncellenir (zincirin ilk run kimliğiyle eşleştirilir).
2. Bulunursa: kayıt silinir, son çalışmaların durumu kapanış türüne göre güncellenir.
3. `AllowAll` değilse: `Completed` → `LastCompletionResult` yazılır, `ContinuedFailure` temizlenir; `Failed` → `ContinuedFailure`
   yazılır (son sonuç korunur). `Failed`/`TimedOut` + `PauseOnFailure` → schedule duraklatılır, not
   `paused due to workflow failure: <id>: <mesaj>` ya da `... timeout: <id>` (≤ 1000 karakter), `ConflictToken++`.
4. `ProcessSchedule(now)`: tampondaki bekleyenler (BufferOne/BufferAll/CancelOther/TerminateOther) şimdi başlatılabilir.

Schedule silinmiş ya da kapanmışsa teslim `Closed` → `NotFound` olur ve bildirim atılır ([FlowRelay.cs:153](../../src/Seyir.Core/Flows/FlowRelay.cs#L153)).

### Update, Patch (trigger, backfill, pause/unpause)

- `UpdateSchedule` ([:671](../../src/Seyir.Core/Flows/FlowMachine.Schedule.cs#L679)): conflict token verilip uyuşmuyorsa `Rejected`
  (uç noktada `FailedPrecondition "mismatched conflict token"`). Önce **eski tanımla** `ProcessSchedule(now)` (geç kalmış uyanma
  kaybolmasın), sonra tanım değiştirilir, `ConflictToken++`, `UpdateTime`, memo/attribute (verildiyse) güncellenir;
  `LastProcessedTime = max(LastProcessedTime, now)` (güncellemeden önceki anlar yeni tanımla yeniden üretilmez), `WakeTime = null`,
  tekrar `ProcessSchedule`. Önbellekli `CompiledSpec` tanım nesnesinin **referansına** bağlıdır
  ([:165](../../src/Seyir.Core/Flows/FlowMachine.Schedule.cs#L165)); yeni nesne atanınca yeniden derlenir.
- `PatchSchedule` ([:710](../../src/Seyir.Core/Flows/FlowMachine.Schedule.cs#L718)): `ProcessSchedule` → `ApplyPatch` → `ProcessSchedule`.
  `ApplyPatch` ([:728](../../src/Seyir.Core/Flows/FlowMachine.Schedule.cs#L736)) Temporal'ın `processPatch` sırasını izler:
  1. **Trigger immediately:** `Buffer(at = scheduled_time ?? now, actual = now, politika = istekteki ?? schedule'ınki, manual: true)`.
     Duraklatılmışken de başlar (test: `Trigger_immediately_starts_even_when_paused`).
  2. **Backfill'ler:** başlangıç ve bitişi olan her istek bir `ScheduleBackfill` kaydı olur; imleç başlangıcın 1 ms öncesidir
     (başlangıç anı dahil — Temporal 1.24+). 1000'den fazla bekleyen backfill isteği `BufferDropped++` ile atılır.
  3. **Pause** (not boş değilse): `Paused = true`, not, `WakeTime = null`, `ConflictToken++`.
  4. **Unpause** (not boş değilse): duraklatılmışsa `LastProcessedTime = now` (aradaki anlar telafi edilmez), `Paused = false`, not, `ConflictToken++`.
- **Backfill işleme** (`ProcessBackfills`, [:296](../../src/Seyir.Core/Flows/FlowMachine.Schedule.cs#L296)): her uyanmada toplam en
  çok 10 an (`ScheduleBackfillsPerWake`, Temporal `BackfillsPerIteration`) ve yalnızca tampon yarıdan azsa (< 500). İmleçten
  sonraki takvim anları `next.Next ≤ end` olduğu sürece (bitiş **dahil**) `manual: true` olarak tampona eklenir; bitince kayıt
  silinir. Kalan varsa uyanma hemen (`now`) yeniden kurulur. Backfill anları catchup window'a, pause'a ve remaining actions'a
  tabi değildir; örtüşme politikasına tabidir (istekte verilmediyse schedule'ınki). Çok büyük bir backfill böylece birçok küçük
  yazıya bölünür; tek yazı büyümez.

### Describe, liste ve sayım

- `DescribeSchedule` ([Schedules.cs:181](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Schedules.cs#L181)):
  `engine.ReadAsync` ile kilit altında `DescribeOf` — saklı `info`'nun kopyası + hesaplanan `running_workflows` (başlamış ve
  `AllowAll` olmayanlar), `future_action_times` (`FutureActionTimes`: en çok 10, kalan çalışmayla sınırlı, duraklatılmışken de),
  `buffer_size`, memo, attribute'lar, conflict token.
- `ListScheduleMatchingTimes`: `ScheduleTimes(start, 1000, end)` — en çok 1000 an.
- `ListSchedules`/`CountSchedules` istek iletmez; paylaşılan görünürlük deposundan (`ICatalogStore`) okur. Sorgu workflow
  sorgu dilidir, `ScheduleId` takma adı `WorkflowId` sütunudur; filtreye her zaman `TemporalNamespaceDivision = 'TemporalScheduler'`
  ve `ExecutionStatus = 'Running'` eklenir ([VisibilityQuery.cs:91](../../src/Seyir.Core/Visibility/VisibilityQuery.cs#L104)).
  Liste girdisinin `info`'su görünürlük kaydındaki `__temporal_schedule_info` memo'sundan (binary/protobuf `ScheduleListInfo`)
  çözülür; bu memo ve `TemporalSchedulePaused` attribute'u yanıttan çıkarılır. Özet `CatalogEntries.ScheduleListInfoOf`
  ([CatalogEntries.cs:124](../../src/Seyir.Core/Flows/CatalogEntries.cs#L163)) ile kayıt yazılırken üretilir: spec listeleri 10'a
  kısaltılmış, son 5 çalışma, 5 gelecek zaman. Liste görünürlük kuyruğu yüzünden **kısa bir gecikmeyle** güncellenir.
- `DeleteSchedule`: schedule çalışıyorsa `DeleteFlowAsync` → `RequestDeletion` (önce sonlandırma, sonra silme alarmı;
  bkz. [05-flow-cekirdek.md](05-flow-cekirdek.md)). Başlattığı workflow'lar **çalışmaya devam eder** (bağlantılar `Child`
  değildir, kapanış politikası uygulanmaz).

## Durum, invariant'lar ve eşzamanlılık

- **Tek yazar:** bütün schedule işlemleri `FlowEngine.UpdateAsync`/`ReadAsync` üzerinden flow'un kilidi altında, flow'un cell'inin
  sahibi düğümde çalışır (bkz. [05-flow-cekirdek.md](05-flow-cekirdek.md)). `FlowMachine.Schedule.cs` kendi kilidini tutmaz.
- **Journal'a olay yazılmaz:** schedule'ın `NextEventId`'si başlangıçtakinden ilerlemez (`RecordLinkOutcome` schedule için olay
  yazmadan döner, [FlowMachine.cs:1968](../../src/Seyir.Core/Flows/FlowMachine.cs#L2012)). Bu yüzden geçmiş sınırı (51 200 olay)
  ve continue-as-new gerekmez (test: `Many_actions_and_stops_do_not_grow_the_history`). Bedeli: her değişiklik bütün
  `ScheduleState`'i yeniden yazar; durum `RecentActions ≤ 10`, `Buffered ≤ 1000`, `Backfills ≤ 1000` ile sınırlıdır.
- **Bağlantı kimlikleri:** schedule bağlantıları `< 0`, normal olay kimlikleri `> 0`; `StartSequence` yalnızca artar. Sıfırlanırsa
  istek kimlikleri (`<run>:<id>`) tekrarlanır ve hedefteki tekilleştirme yeni başlatmaları "zaten teslim edildi" sayabilir.
- **Uyanma:** her an en çok bir "geçerli" alarm vardır (`WakeTime` ile eşleşen). Fazladan alarmlar zararsızdır (`Stale`).
- **Örtüşme:** `Running` listesi `AllowAll` dışındaki başlamış ve başlatılmakta olan çalışmaları tutar; `StopRequested` aynı
  çalışana iptal/sonlandırmanın bir kez gönderilmesini sağlar.
- **Workflow RPC'leri schedule'a dokunamaz:** `IsSystemFlowId` ([:63](../../src/Seyir.Core/Flows/FlowMachine.Schedule.cs#L63))
  ön eki `"\u001Fschedule\u001F"` olan flow'ları workflow RPC'lerinden saklar (Describe/Query/Update/Reset/Delete/Cancel/Terminate
  `NotFound`; signal uç noktada denetlenmez, çekirdekte `HasTurns == false` yüzünden `Stale` olur ve `Internal`'a eşlenir — bkz. [11-api.md](11-api.md)). Başlatma isteğinde bu önek ve `TemporalNamespaceDivision = TemporalScheduler` reddedilir.
- **Saat:** `now` motorun `TimeProvider`'ından gelir (testlerde sahte saat).

## Kalıcılık / diğer alanlarla sınırlar

| Sınır | Nasıl |
| --- | --- |
| Flow store | `ScheduleState`, `FlowInfo.schedule` (alan 56) içinde, flow yazısıyla. Ayrı tablo yok. |
| Alarm kuyruğu | `AlarmRecord.schedule_wake` (alan 20); bkz. [04-cell-kuyruklar.md](04-cell-kuyruklar.md). |
| Relay kuyruğu | `LinkKind.SCHEDULED_START` (başlatma) ve `LinkKind.CANCEL` (CancelOther/TerminateOther; `control` alanında işaret). Düğümler arası: `NodeService.Deliver` ile `DeliverScheduledStart`, `DeliverCancel`/`DeliverTerminate`, `DeliverWatchedClosed`. |
| Görünürlük | `CatalogEntries`: bölüm, `TemporalSchedulePaused`, liste özeti memo'su; kimlik sütununa schedule kimliği (önek olmadan) yazılır. Bkz. [08-gorunurluk-namespace.md](08-gorunurluk-namespace.md). |
| Namespace | `RealmAsync(startsWork: true)`: Deprecated namespace'te schedule oluşturulamaz. Silinen namespace'te schedule flow'u da diğer flow'lar gibi temizlenir. |
| Search attribute şeması | `TypedScheduleAttributesAsync`: hem schedule'ın kendi attribute'ları hem eylemin attribute'ları doğrulanır ve **tip metadata'sıyla** saklanır (Temporal 1.24+). |

## Yapılandırma ve sınırlar

Schedule'a özgü bir options sınıfı yoktur; sabitler `FlowMachine` üzerindedir ([FlowMachine.Schedule.cs:26–51](../../src/Seyir.Core/Flows/FlowMachine.Schedule.cs#L26)):

| Sabit | Değer | Kaynak |
| --- | --- | --- |
| `ScheduleRecentActions` / `ScheduleFutureActions` | 10 / 10 | Temporal |
| `ScheduleMaxBuffer` | 1000 | Temporal `MaxBufferSize` |
| `ScheduleMaxTimesPerWake` | 1000 | Seyir |
| `ScheduleBackfillsPerWake` | 10 | Temporal `BackfillsPerIteration` |
| `ScheduleNotesLimit` | 1000 karakter | Temporal |
| `DefaultCatchupWindow` / `MinCatchupWindow` | 365 gün / 10 sn | Temporal |
| `MaxMatchingTimes` (uç nokta) | 1000 | Temporal |
| `CompiledScheduleSpec.MaxIterations` | 100 000 | Temporal |
| Takvim yılları | 2000–2100 | Temporal |

Ayrıca `FlowMachineLimits` (`MaxIdBytes` schedule kimliği için, `MaxPayloadBytes` eylemin input+memo+header toplamı ve memo için,
retry politikası doğrulaması) kullanılır. `NormalizeSchedule` ([:78](../../src/Seyir.Core/Flows/FlowMachine.Schedule.cs#L78))
varsayılanları doldurur: politika `Skip`, catchup 1 yıl (en az 10 sn), eylemde retry politikası normalleştirilir.

## Testler

| Test dosyası | Kapsam |
| --- | --- |
| [tests/Seyir.Core.Tests/Schedules/ScheduleSpecTests.cs](../../tests/Seyir.Core.Tests/Schedules/ScheduleSpecTests.cs) (524 satır) | Kanonikleştirme, interval/takvim/cron, hariç tutma, başlangıç/bitiş ve **Temporal'la aynı jitter**, yaz saati (Go `time.Date` sonuçlarıyla), aralık ayrıştırma hataları, Go süre biçimi, FarmHash'in Go çıktılarıyla eşleşmesi, haftanın günü 1–7. |
| [tests/Seyir.Core.Tests/FlowMachineScheduleTests.cs](../../tests/Seyir.Core.Tests/FlowMachineScheduleTests.cs) (359 satır) | Durum makinesi (saf, store'suz): ilk uyanma, workflow kimliği soneki ve attribute'lar, Skip/BufferOne/AllowAll/CancelOther, pause/unpause/trigger, backfill uçları, conflict token, limited actions, pause_on_failure, kapanışın başlatma sonucundan önce gelmesi, olaysız büyüme, düşen bağlantı, geçmiş uyanmanın yeniden kurulması. |
| [tests/Seyir.Sdk.Tests/ScheduleTests.cs](../../tests/Seyir.Sdk.Tests/ScheduleTests.cs) (129 satır) | Gerçek sunucuya gRPC ile: TerminateOther'ın çalışan workflow'u sonlandırıp kapanışın schedule'a ulaşması (scheduler kimliği, geçmiş), CancelOther. |
| `eng/features/` | `temporalio/features` `schedule/*` senaryoları: Go (`backfill basic cron duplicate_error pause trigger`), Python ve .NET (`cron`, `duplicate_error`); Docker'da çalışan bir Seyir'e karşı. |

Çalıştırma: `dotnet test tests/Seyir.Core.Tests --filter "FullyQualifiedName~Schedule"` ve
`dotnet test tests/Seyir.Sdk.Tests --filter "FullyQualifiedName~ScheduleTests"`.

## Değişiklik yaparken dikkat

- **Takvim motoruna dokunmak Temporal uyumunu bozabilir.** `ScheduleCalendar.Next`, `Zones.Unix`, `RawNextTime`'daki bölme ve
  `Jitter`'daki bayt düzeni Go kodunun birebir portudur; "daha .NET'çe" yeniden yazmak (ör. `TimeZoneInfo.ConvertTimeToUtc`,
  `Math.Floor` bölmesi, `HashCode`) sonuçları sessizce değiştirir. Değişiklikten sonra `ScheduleSpecTests` ve features `schedule/*` koşulmalı.
- **Jitter tohumu** (`JitterSeedOf`) değişirse var olan bütün schedule'ların çalışma anları kayar.
- **Yeni bir eylem ya da alan** eklerken: `ScheduleLinkEvent` (sentezlenen başlatma olayı) + `RelayTarget.StartScheduledAsync`
  (motor isteği) birlikte güncellenmeli; `DeliverScheduledStart` protosu düğümler arası sözleşmedir (alan numarası yeniden kullanılmaz).
- **Yeni bir `ScheduleState` alanı** eklerken: flow.proto'ya ekle; Describe'a gidecekse `DescribeOf`'u, listede görünecekse
  `ScheduleListInfoOf`'u güncelle. Kullanıcıya görünen her değişiklikte `ConflictToken++` unutulmamalı.
- **Yeni bir örtüşme politikası** Temporal enum'unda gelirse `NormalizeSchedule` `Enum.IsDefined` ile kabul eder ama
  `ProcessBuffer`'ın `default` dalı onu `BufferAll` gibi işler — açıkça ele alınmalı.
- Olaysız bağlantılar için `FlowRelayHandler.HandleAsync`'teki `IsScheduleLinkId` dalları ve `RecordLinkOutcome`'daki `IsSchedule`
  kısa devresi birlikte çalışır; normal bağlantı koduna yapılan değişiklik (ör. sonucu olaya yazma) schedule'da olay
  yazdırmaya başlamamalı.
- `ScheduleCalendar.cs:326–327`'de iki ardışık `<summary>` var: ilki (`ParseDuration`'ın açıklaması) yanlışlıkla
  `MaxDurationTicks` sabitinin üstünde kalmış. Kozmetik.
- `CompiledScheduleSpec.Clean` ölü kod; ya kaldırılmalı ya da Temporal gibi oluşturma/güncellemede çağrılmalı (çağrılırsa
  Describe'ın döndürdüğü aralıklar değişir).

## Workflow `CronSchedule` ile farkı

İki ayrı "cron" vardır ve **kod paylaşmazlar**:

| | Schedule (`ScheduleSpec.cron_string`) | Workflow `CronSchedule` |
| --- | --- | --- |
| Motor | Temporal'ın `calendar.go` portu (`ScheduleCalendar.ParseCron`) → yapılandırılmış takvim | [WorkflowCron.cs](../../src/Seyir.Core/Flows/WorkflowCron.cs) — [Cronos](https://github.com/HangfireIO/Cronos) paketi üzerinde (proje kararı) |
| Alanlar | 5–7 (saniye ve yıl isteğe bağlı) | 5 alan (robfig `ParseStandard`), `@every`, `CRON_TZ=` |
| Gün kuralı | Ay günü VE hafta günü | robfig gibi VEYA (Cronos VE uyguladığı için iki ifadeye bölünür) |
| Nerede | Schedule flow'u başlatır | Workflow'un kendi zinciri, her run bitince sıradaki ana yeni run |
| Jitter, overlap, backfill | Var | Yok |

Schedule'ın eyleminde `CronSchedule` verilmesi reddedilir (`Scheduled workflow must not contain CronSchedule`). Workflow cron'u
için bkz. [06-flow-ozellikler.md](06-flow-ozellikler.md).

## Bilinen eksikler

README ("Bilinen eksikler → Schedule'lar") ve koddan:
- Çalışma hakkı bitmiş ya da gelecek zamanı kalmamış schedule, Temporal gibi 7 gün sonra **kendiliğinden kapanmaz**; flow çalışır durumda
  kalır (gelecek zamanı kalmayanda uyanma kurulmaz; çalışma hakkı bitende `ProcessSchedule` takvim anlarında uyanmayı sürdürür,
  anlar yalnızca atlanır).
- `ScheduleInfo.invalid_schedule_error` yazılmaz (kayıtlı tanım sonradan çözülemezse — ör. tz verisi yok — liste özeti gelecek
  zamanları boş bırakır, `CatalogEntries.cs:150`; motor tarafında `CompiledSpec` istisnası işlemi düşürür — kodda ayrıca ele alınmıyor).
- Saat dilimleri düğümün tz veritabanından çözülür; düğümler arasında tzdata sürümü farklıysa anlar farklılaşabilir. `timezone_data` desteklenmez.
- Karışık sürümlü kümede kullanılmamalı: eski düğüm `ScheduleWake` alarmını ve `ScheduledStart`/`WatchedClosed` teslimlerini tanımaz.
- `AllowAll` çalışmaları izlenmediğinden Describe'da çalışanlar listesinde görünmez (Temporal ile aynı, bilinçli).
