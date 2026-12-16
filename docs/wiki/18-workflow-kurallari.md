# 18 — Workflow kuralları

> **Önce bilinmesi gerekenler.** Bir kaza sonucu yüz binlerce workflow aynı anda başladığında onları sonlandırmak,
> bu sırada worker'lara iş dağıtılmaya devam ettiği için yavaştır: her workflow hem çalışıp geçmişini büyütür hem de
> sonlandırma yazılarıyla yarışır. *Workflow kuralı*, bir sorguya uyan **çalışan workflow'ları durdurur** (hold): tek tek
> workflow'lara dokunmadan, yalnızca işlerini dağıtmayarak. Küme rahatlar, sonra toplu sonlandırma
> ([16 — Batch işleri](16-batch.md)) çalıştırılır. Temporal'ın aynı adlı *workflow rule* RPC'leri başka bir iş görür:
> koşula uyan activity'yi başlarken duraklatır. Seyir onları da destekler ve aynı depoda tutar
> ([Temporal workflow rule'ları](#temporal-workflow-ruleları-activity-duraklatma)).

**Durum:** kural altyapısı, yönetim API'si, `HOLD`, `BLOCK_START`, Temporal'ın `WorkflowService` workflow rule RPC'leri
(activity duraklatma) ve arayüz (sihirbaz ve kurallar sayfası) var.

## Özet

Bir kural kimlik, namespace, sorgu, eylemler, bitiş ve gerekçeden oluşur; workflow'lara hiçbir şey
yazılmaz. Kümenin bütün kuralları küme ayarlarında **tek bir kayıttadır** (`workflow_rules`) ve bir sürüm numarası taşır.
Her düğüm kaydı okuyup bellekte değişmez bir görüntüye çevirir (`WorkflowRuleBook`) ve uyguladığı sürümü bildirir.

İki eylem var: `HOLD` uyan çalışan workflow'ları durdurur, `BLOCK_START` uyan yeni başlatmaları reddeder ve reddedilemeyen
yeni run'ları (child, continue-as-new, cron, retry) durdurulmuş doğurur. İkisi birlikte "önce durdur, sonra sonlandır"
akışının kümeyi rahatlatan yarısıdır: sonlandırma sürerken aynı tipte yeni workflow gelmez.

Durdurma, kuyruk kayıtlarının üstünde uygulanır: her dispatch ve (ertelenebilen) alarm kaydı workflow'un tipini, task
queue'sunu, zincir ve run başlangıcını taşır (`HoldFacts`). Lane ve alarm işleyicisi kurala flow'u yüklemeden bu bilgiyle karar
verir. Kural eklemek ya da kaldırmak hiçbir run'a yazı yapmaz; 1,5 milyon workflow'u durdurmak tek bir ayar yazısıdır.

## Dosya haritası

| Dosya | Ne |
| --- | --- |
| [RuleMatcher.cs](../../src/Seyir.Core/Rules/RuleMatcher.cs) | Kısıtlı sorgu → bellekteki koşul (`RuleSubject` üzerinde) |
| [WorkflowRuleBook.cs](../../src/Seyir.Core/Rules/WorkflowRuleBook.cs) | Düğümde yürürlükteki kurallar: kilitsiz okunan görüntü, bırakma sayacı (`Releases`) ve olayı (`Released`) |
| [WorkflowRuleStore.cs](../../src/Seyir.Core/Rules/WorkflowRuleStore.cs) | Saklama ve doğrulama: oluştur, uzat, sil (karşılaştır-ve-yaz) |
| [SeyirNode.cs](../../src/Seyir.Features/Node/SeyirNode.cs) | `WatchRulesAsync` (okuma döngüsü), `RulesChangedAsync` (yayma) |
| [AdminServiceEndpoint.Rules.cs](../../src/Seyir.Features/WorkflowApi/AdminServiceEndpoint.Rules.cs) | Yönetim RPC'leri |
| [HoldGate.cs](../../src/Seyir.Core/Rules/HoldGate.cs) | Kayıttaki `HoldFacts`'ten karar: dağıtım durduruluyor mu, alarm türü ertelenir mi |
| [FlowMachine.Hold.cs](../../src/Seyir.Core/Flows/FlowMachine.Hold.cs) | Makinenin payı: `HeldBy`, kayıtlara bilgi, signal'da ertelenen turn, iptalin delmesi, kuyruk süresinin uzaması |
| [Lane.cs](../../src/Seyir.Core/Lanes/Lane.cs) | Park etme (`ParkLocked`) ve kural kalkınca yeniden okuma (`ReleaseParked`) |
| [QueueProcessors.cs](../../src/Seyir.Core/Queues/QueueProcessors.cs) | Alarm işleyicisinin ertelediği alarmları atlaması (`keep`) ve yeniden okuması |
| [FlowTaskStarter.cs](../../src/Seyir.Core/Lanes/FlowTaskStarter.cs) | Kesin kapı: bilgisi olmayan kayıtta flow'a bakar (`TaskHeldException`) |
| [ActivityRuleMatcher.cs](../../src/Seyir.Core/Rules/ActivityRuleMatcher.cs) | Temporal activity koşulu → bellekteki koşul (`ActivitySubject` üzerinde) |
| [FlowMachine.Pause.cs](../../src/Seyir.Core/Flows/FlowMachine.Pause.cs) | Activity kuralının makinedeki payı (`PauseByActivityRule`, `TriggerActivityRule`); workflow duraklatma ([06](06-flow-ozellikler.md)) |
| [WorkflowServiceEndpoint.Rules.cs](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Rules.cs) | Temporal'ın workflow rule RPC'leri |

## Koşul dili

Görünürlük sorgu dilinin kendisidir (`VisibilityQueries.Parse`, [08](08-gorunurluk-namespace.md)); çıkan `CatalogFilter`
ağacı `RuleMatcher.Compile` ile bellekteki bir koşula çevrilir. Böylece aynı sorgu görünürlükte sayıldığında ya da batch'e
verildiğinde aynı workflow'ları bulur.

- Alanlar: `WorkflowType`, `WorkflowId`, `StartTime`, `TaskQueue`, `ExecutionStatus`. Yalnızca bunlar, çünkü koşula
  workflow'un durumunu okumadan karar verilebilmelidir.
- `ExecutionStatus` her zaman `Running`'dir (kapanmış workflow'a sorulmaz). Boş sorgu, `GROUP BY` ve başka alanlar reddedilir.
- `StartTime` zincirin ilk run'ınınkidir.
- `NOW()` kuralın **oluşturulduğu** andır; her düğümde ve yeniden başlatmadan sonra aynı değeri verir.
- Saklanmış bir kural değerlendirilemezse (daha yeni bir sürüm yazdı) hiçbir workflow'a uymaz ve uyarı loglanır.

## Saklama ve sürüm

Kayıt `WorkflowRuleSet` ([flow.proto](../../protos/seyir/persistence/v1/flow.proto)) baytlarının base64'üdür. Her değişiklik
kaydı okur, sürümü bir artırır ve `IClusterSettingsStore.CompareAndSetAsync` ile yazar; araya başka bir yazan girdiyse
baştan dener. Sınırlar: 100 kural, 4096 karakter sorgu, 1 sn – 30 gün süre. **Süre zorunludur:** unutulan bir kural
kümeyi sonsuza dek durdurmasın. Süresi dolan kural okunurken görünmez, bir sonraki yazıda kayıttan düşer.

**Çözülemeyen kural kümeyi durdurmaz.** [`Decode`](../../src/Seyir.Core/Rules/WorkflowRuleStore.cs#L239) kaydı protobuf
alanlarını tek tek yürüyerek okur: her kural girdisi ayrı çözülür ve denetlenir (kimlik, namespace kimliği, oluşturma ve
bitiş zamanı, bu sürümün derleyebildiği sorgu). Çözülemeyen girdi (bozulma ya da daha yeni bir sürümün yazdığı kural)
atlanır ve `WorkflowRuleSet.broken_rules`'a konur: kimliği okunabildiyse o, okunamadıysa `broken-` + baytların özeti.
Diğer kurallar yürürlüğe girer, düğüm cell almaya devam eder. Bozuk girdi hiçbir workflow'a uygulanmaz, süresi dolmaz;
[`Encode`](../../src/Seyir.Core/Rules/WorkflowRuleStore.cs#L275) onu sonraki yazılarda ham baytlarıyla geri yazar (yeni
sürümün kuralı kaybolmasın). Yalnızca silinebilir; uzatma `InvalidArgument` döner, aynı kimlikte (ve okunabildiyse aynı namespace'te) yeni kural `AlreadyExists`.
100 kural sınırına sayılır. Düğüm her bozuk girdiyi bir kez bildirir
([`SeyirNode.Apply`](../../src/Seyir.Features/Node/SeyirNode.cs#L323)): `Error` log (olay 1306) ve
`seyir_rule_decode_failures` sayacı. Kaydın kendisi okunamazsa (depo hatası, base64 ya da üst düzey alanlar bozuk) eski
davranış sürer: okuma hata verir, son bilinen kurallar yürürlükte kalır ve düğüm yeniden dener; hiç okuyamamış düğüm cell
almaz.

**Yinelenen oluşturma:** [`CreateAsync`](../../src/Seyir.Core/Rules/WorkflowRuleStore.cs#L51) `request_id` alır. Aynı
namespace'te bu istek kimliğiyle konmuş canlı bir kural varsa (kimlik verilmişse aynı kimlikte) hiçbir şey yazmadan o kural
döner; kimliksiz istek yinelense de ikinci kural doğmaz.

**Namespace denetimi:** `Describe`, `Delete` ve `Extend` isteğin namespace'indeki (boşsa `default`) kuralı arar
(`Find(set, realm, id)`). Başka namespace'in kuralı `NotFound` döner. Namespace'i okunamayan bozuk kural her
namespace'ten görünür ve silinir.

## Yayılma

```mermaid
sequenceDiagram
    participant O as Operatör
    participant A as Düğüm A (AdminService)
    participant S as IClusterSettingsStore
    participant B as Düğüm B
    O->>A: CreateWorkflowRule
    A->>S: CompareAndSet (sürüm N+1)
    A->>A: WorkflowRuleBook.Apply (hemen)
    A->>B: RefreshMembership (dürtü)
    A-->>O: kural, sürüm N+1
    B->>S: GetAsync
    B->>B: WorkflowRuleBook.Apply
    Note over B: dürtü kaçarsa en geç RulePollInterval (5 sn) sonra okur
```

- Dürtü, var olan `RefreshMembership` iç RPC'sidir: ayrı bir RPC eski sürüm düğümlerde olmazdı.
- Düğüm kuralları **en az bir kez okumadan cell sahiplenmez** (`ShouldOwn`): yeniden başlayan düğüm durdurulmuş işi
  kaçırmasın. Sonraki okuma hatalarında son bilinen kurallar yürürlükte kalır.
- Bitiş her düğümün kendi saatiyle uygulanır. Döngü ilk bitişe kadar bekler, kuralı düşürür ve `Releases`'i artırır.
- Hangi düğümün hangi sürümü uyguladığı `DescribeCluster`'da: `MemberInfo.rules_version`.
- Eski sürüm düğümler kuralları tanımaz: karışık sürümlü kümede onların sahiplendiği workflow'lar durmaz.

## Durdurma (HOLD) nasıl uygulanır

Bir workflow **durduruluyor** demek: çalışıyor, iptali istenmemiş, workflow (standalone activity, schedule ya da batch
değil) ve bir `HOLD` kuralına ya da oluşturulmasından sonra doğmuşsa bir `BLOCK_START` kuralına uyuyor demektir
([`FlowMachine.HeldBy`](../../src/Seyir.Core/Flows/FlowMachine.Hold.cs#L35)). Ne olur:

| Ne | Davranış |
| --- | --- |
| Workflow ve activity task'ları | Dağıtılmaz: lane'de park edilir, store'da kalır |
| Timer, activity ve turn yeniden denemeleri, ilk turn, ertelenmiş dağıtım | Alarm ertelenir: kuyrukta kalır, kural kalkınca ateşlenir |
| Activity'nin kuyrukta bekleme süreleri (`ScheduleToStart`, başlamamış step'in `ScheduleToClose`'u) | Ertelenir; kural kalkınca durdurulduğu süre kadar uzar |
| Run ve execution süresi (`RunTimeout`), çalışan işin `StartToClose` ve `Heartbeat` süreleri | Normal ateşlenir (worker ölmüş olabilir). Activity denemesi böyle biterse deneme hakkı tüketmez, yeniden deneme ertelenir (aşağıda) |
| Çalışan activity | Tamamlanması ve heartbeat kabul edilir; heartbeat yanıtı `activity_paused = true` taşır |
| Signal | Geçmişe yazılır, turn açılmaz |
| Update ve query | `FailedPrecondition` (`WorkflowNotReady` ayrıntısı, mesajda kural kimliği) |
| Terminate, cancel, delete | Kuralı deler (aşağıda) |
| Continue-as-new, retry, cron ve reset ardılları | Durdurulur: `StartTime` zincirin ilk run'ınınkidir |

### Kayıttaki bilgi

`HoldFacts` ([flow.proto](../../protos/seyir/persistence/v1/flow.proto)): `workflow_type`, `task_queue` (run'ın normal
kuyruğu), `chain_start_time`, `exempt`, `run_start_time` (bu run'ın başlangıcı; `BLOCK_START` için). Makine onu her dispatch kaydına ve yalnızca ertelenebilen alarm türlerine
([`HoldGate.Defers`](../../src/Seyir.Core/Rules/HoldGate.cs#L28)) yazar. `exempt`, kaydın iptal istendikten sonra
yazıldığını söyler: o kayda kural uygulanmaz. Zincir başlangıcı `FlowInfo.chain_start_time`'dadır (alan 64); ardıl run'lar
onu `FlowContinuation.ChainStart` ile, reset run'ı base'den devralır. Alan yoksa run'ın başlangıcıdır
([`ChainStartOf`](../../src/Seyir.Core/Flows/FlowMachine.Hold.cs#L21)).

Eski sürümün yazdığı, bilgisi olmayan kayıtlar lane ve alarm kapısında durdurulmaz. İki yedek kapı onları yakalar:
başlatıcı flow'a bakar (`TaskHeldException`), alarm işleyicisi ertelenebilen bir alarmı bilgiyle yeniden yazar.

### Lane: park etme

```mermaid
flowchart LR
    D[DispatchProcessor] --> O["Lane.OfferAsync"]
    O -->|"kayıt durduruluyor"| A["backlog'a yaz, poller uyandırma"]
    O -->|değil| M[senkron eşleşme ya da backlog]
    A --> L["okuma: AddLoaded"]
    M --> L
    L -->|durduruluyor| P["ParkLocked: say, en küçüğünü tut"]
    L -->|değil| B[bellekteki backlog]
    B --> Q["poll: kural sonradan eklendiyse park"]
    R["Released"] --> X["ReleaseParked: en küçük park edilenden yeniden oku"]
```

- Park edilen iş bellekte tutulmaz: yalnızca sayısı (`ParkedCount`) ve seviye başına en küçük konumu (`ParkedMin`). Okuma
  konumu (seviyenin `LoadedUpTo`'su)
  onu geçer, bu yüzden her poll'da yeniden taranmaz ve arkasındaki işleri tıkamaz. Durdurulan 1,5 milyon iş bir kez taranır
  (sayfa sayfa; poll süresi dolarsa poll boş döner, sonraki devam eder).
- Karar kilit altında, önceden çözülmüş kayıtla verilir ([`AddLoaded`](../../src/Seyir.Core/Lanes/Lane.cs#L1473),
  [`AddAppended`](../../src/Seyir.Core/Lanes/Lane.cs#L1548)). Kural poll'un aldığı işe sonradan uyarsa poll onu park eder.
- [`ReleaseParked`](../../src/Seyir.Core/Lanes/Lane.cs#L1890): bir kural kalkınca (`WorkflowRuleBook.Released`,
  `LaneRegistry` bütün lane'lere iletir) bellekteki backlog atılır, her seviyede konum o seviyenin en küçük park edilen ya
  da bellekte bekleyen işinin hemen öncesine geri alınır ve store
  yeniden okunur; hâlâ durdurulanlar yeniden park edilir. `_releases` sayacı, o sırada süren bir okumanın park bilgisini
  ezmesini önler: eski kurallarla değerlendirilmiş okuma atılır.
- Sahiplik kaybında (`ResetIo`) park bilgisi de sıfırlanır; store'dan yeniden okunur.
- Backlog'a yeni yazılan işin park kararı verilirken bir kural kalkarsa (`_releases` değişti) iş park edilmez: poll
  yeniden bakar ([`AddAppended`](../../src/Seyir.Core/Lanes/Lane.cs#L1548)).

### Başlatıcı: kesin kapı

Lane'in kararı kayıttaki bilgiye ve kendi düğümünün kurallarına dayanır; bilgi eski kayıtlarda yoktur ve lane'in düğümü
kuralları birkaç saniye geriden görebilir. Düğümde bir `HOLD` kuralı varsa
[`FlowTaskStarter.ThrowIfHeldAsync`](../../src/Seyir.Core/Lanes/FlowTaskStarter.cs#L112) flow'u okur; durduruluyorsa
`TaskHeldException` atar (aynı poll'a zaten başlatılmış turn ya da step yeniden verilir). Lane işi park eder; uzak
başlatmada sahip `Unavailable` ile `seyir-held` trailer'ını döner, `PeerClients` onu yeniden `TaskHeldException`'a çevirir.
Kural yokken bu okuma yapılmaz.

Lane'in park edilen işi yeniden okuması kendi düğümünün `Released` olayına bağlıdır. Sahip işi durdurulmuş bulduğu halde
lane düğümünün kuralları durdurmuyorsa (kural lane düğümünde önce kalktı, lane düğümüne hiç ulaşmadı ya da süre dolumu
saat farkıyla ayrıştı) o düğümde bir `Released` gelmeyecektir. Bu durumda lane
[`RecheckOwnerHold`](../../src/Seyir.Core/Lanes/Lane.cs#L1848) ile `LaneOptions.OwnerHoldRecheck` (varsayılan 5 sn)
sonra `ReleaseParked`'ı kendisi çağırır; hâlâ durdurulanlar yeniden park edilir.

### Alarmlar: erteleme

`AlarmProcessor`, `IAlarmHandler.IsHeld` doğru dönen alarmı işlemez ve silmez
([`Keep`](../../src/Seyir.Core/Queues/QueueProcessors.cs#L622)). `PageProcessor` biriken silme aralığını ertelenen alarmın
önünde yazar ve arkasından yeniden başlatır: silinen aralık ertelenen alarmı hiçbir zaman kapsamaz. İşleyici ertelenen en
küçük anahtarı hatırlar. `CellHost`, `Released` olayında işleyiciyi dürter. Cell el değiştirirse yeni sahip kuyruğu
baştan okur.

### Kademeli salıverme

Kalkan bir kural yüz binlerce workflow'u durdurmuş olabilir. Ertelenen alarmların hepsi aynı anda ateşlenirse (her biri bir
turn açar, worker'lara gider) canlı trafik yavaşlar: 100K durdurulmuş ve askıdayken signal almış workflow, kural kalkınca
196 sn'de işlendi ve canlı workflow p99'u 40 ms'den 135 ms'ye çıktı. Bu yüzden salıverme hız sınırlıdır:

- `HoldReleases` değişince `AlarmProcessor` okuma konumunu geri almaz. Ertelenen alarmların bölgesi (en küçük ertelenenden
  o anki konuma kadar) ayrı bir **salıverme geçişine** verilir
  ([`ReleaseAsync`](../../src/Seyir.Core/Queues/QueueProcessors.cs#L764)). Geçişin kendi konumu (`_releaseFrom`) ve kendi
  silme aralığı (`_releasePages`) vardır. Ana konum yeni alarmları okumaya devam eder: salıverme sürerken kurulan timer
  sırasını beklemez.
- Geçiş bölgeden sayfa okur. Hâlâ durdurulan alarm yine atlanır (`_heldMin`'e girer). Diğerleri için
  [`WorkflowRuleBook.TryRelease`](../../src/Seyir.Core/Rules/WorkflowRuleBook.cs#L128) jeton ister: jeton varsa alarm
  işlenir; yoksa sayfa orada kesilir, geçiş bir sonraki jetona kadar bekler (`_releaseAt`) ve kaldığı yerden sürer. Bölge
  bitince geçiş kapanır (`IsReleasing`). Geçiş sayfa okumadan önce jeton olup olmadığına harcamadan bakar
  ([`WorkflowRuleBook.ReleaseWait`](../../src/Seyir.Core/Rules/WorkflowRuleBook.cs#L134)); jeton yoksa okumaz, bekler.
  Kova düğümün bütün cell'lerince paylaşıldığından, aksi halde her cell jetonsuz kaldıkça 10 ms'de bir tam sayfa okurdu.
- Jeton kovası düğüm başınadır, bütün cell'ler paylaşır: saniyede `ReleasesPerSecond` (`Seyir:Rules:ReleasesPerSecond`,
  varsayılan 500), en çok 100 ms'lik birikim. Sıfır ya da eksi değer sınırı kaldırır (eski davranış).
- Salıverme sürerken başka bir kural kalkarsa yeni bölge sürenle birleşir (en küçük başlangıç, yeni konum). Bölge
  kurulmadan önce iki `PageProcessor`'ın bekleyen silme aralıkları yazılır: geçiş geriye (`_heldMin`'e) dönünce eski aralık
  yeni başlangıçla bitişik sayılırsa geri dönülen alarm işlenip silinmeden kalırdı; ana konumun işlenmiş ama silinmemiş
  alarmları da bölgede yeniden işlenip jeton harcardı.
- Lane'de park edilen işler hız sınırına girmez: kural kalkınca store'dan yeniden okunurlar ama yalnızca poll geldikçe
  (sayfa sayfa) worker'lara verilirler. Bunlar kural konduğunda kuyrukta bekleyen işlerdir; durdurulan workflow'ların
  sonraki işleri (signal'la açılan turn, timer) ertelenen alarm olarak bekler ve hız sınırından geçer.

Bilgisi olmayan ertelenebilir alarm, düğümde kural varken işlenirken flow okunur; durduruluyorsa alarm bilgiyle yeniden
yazılır ve bu kopya silinir (alarm başına bir kez).

### Makine: signal, update, query, heartbeat

- Boştaki durdurulan run'a dış olay (signal, child kapanışı vb.) gelince turn açılmaz:
  [`DeferTurnWhileHeld`](../../src/Seyir.Core/Flows/FlowMachine.Hold.cs#L61) `FirstTurnTime`'ı şimdiye kurar ve hemen
  ateşlenen bir `FirstTurn` alarmı yazar. Bu başlatma gecikmesinin yoludur; alarm ertelenir, kural kalkınca turn'ü açar.
  Sonraki olaylar o kayda eklenir: yeni kuyruk kaydı yazılmaz. Kural kalkıp alarm (hız sınırıyla) ateşlenmeden gelen
  signal-with-start bunu başlatma gecikmesi sayar ve turn'ü hemen açar, ama `ExecutionTime`'a dokunmaz: yalnızca gecikme
  ileri bir başlangıcı gösteriyorsa (`ExecutionTime > now`) şimdiye çekilir
  ([`SignalFromStart`](../../src/Seyir.Core/Flows/FlowMachine.cs#L1254)).
- Durdurulan run'da eager activity, aynı yazıda başlatılan sonraki turn (`ReturnNewTurn`) ve eager başlatma kapalıdır.
- `FlowEngine.Admit`, bekleyen ya da kayıtlı olmayan yeni update'i `UpdateAdmissionKind.Held` ile reddeder
  ([FlowEngine.cs](../../src/Seyir.Core/Flows/FlowEngine.cs#L1378)); `PlanQuery` `NotReady` döner (#L1427).
- `RecordStepHeartbeat` durdurulan run'da `Paused` döner: SDK denemeyi bırakır, sonuç gelmezse `StartToClose` ateşlenir.
- Durdurulmuşken biten activity denemesi (worker hatası, SDK'nın "duraklatıldı" üzerine bıraktığı denemenin iptal hatası,
  `StartToClose` ya da `Heartbeat` zaman aşımı) deneme hakkı tüketmez
  ([`RetryWhileHeld`](../../src/Seyir.Core/Flows/FlowMachine.Hold.cs#L138)): step `held_attempts`'ı bir artar, sonraki
  deneme hemen ateşlenen bir geri çekilme alarmıyla kurulur. Alarm ertelendiği için askıda yeni deneme başlamaz (en çok bir
  zaman aşımı döngüsü); kural kalkınca (hız sınırıyla) dağıtılır. Deneme sayısı o denemede artar, ama retry politikasının
  en çok deneme sınırı `attempt - held_attempts`'a bakar. Kalıcı (non-retryable) hata, iptal istenmiş step, retry
  politikası olmayan step ve `ScheduleToClose`'u dolmuş step her zamanki gibi kapanır. Temporal'ın `PauseActivity`'sinde de
  duraklatılmış activity'nin biten denemesi duraklatma kalkana kadar yeniden denenmez; Temporal deneme sayısını o denemede
  artırır ve sınıra sayar (doğrulanmadı), Seyir saymaz. Activity sıfırlanınca (`ResetActivity`) sayaç da sıfırlanır.
- `CurrentWaitReasons`, `WaitReason.Held`'i okurken ekler; kalıcı yazılmaz.

### Delenler

- **Terminate ve delete** her zamanki gibi çalışır; turn ya da alarm beklemezler.
- **Cancel:** `RequestCancel` `CancelRequested`'ı kurar; bundan sonra `HeldBy` null'dır.
  [`ResumeTurnAfterCancel`](../../src/Seyir.Core/Flows/FlowMachine.Hold.cs#L72), ertelenen işleri `exempt` bilgisiyle
  yeniden kurar: bekleyen ilk turn hemen açılır, kuyruktaki ya da geri çekilmedeki turn yeniden dağıtılır, timer
  alarmları, step geri çekilmeleri ve başlamamış step dağıtımları yeniden yazılır. Eski kayıtlar kural kalkınca ateşlenir ve
  bayat bulunur.

### Kuyrukta bekleme süresinin uzaması

`WorkflowRuleBook` kalkan kuralları (koşul ve yürürlük aralığı; en çok 256, 7 gün) bellekte hatırlar.
[`HeldDuring`](../../src/Seyir.Core/Rules/WorkflowRuleBook.cs#L214) bir workflow'un bir aralıkta kalkmış kurallarca
durdurulduğu toplam süreyi verir. Başlamamış step'in `ScheduleToStart` ya da `ScheduleToClose` alarmı ateşlenince
[`ExtendStepTimeoutForHold`](../../src/Seyir.Core/Flows/FlowMachine.Hold.cs#L112) son tarihi bu kadar uzatır ve
gelecekteyse alarmı yeniden kurar. Bellekte tutulduğu için düğüm yeniden başlarsa unutulur: o zaman zaman aşımı yazılır ve
activity retry politikasına göre yeniden denenir.

### Gözlem

- `seyir_held_tasks`: düğümün lane'lerinde park edilmiş task'lar.
- `seyir_rule_decode_failures`: düğümün çözemeyip atladığı kural girdileri (her biri bir kez; yukarıda).
- `seyir_held_workflows`: çalışan ve bir `HOLD` kuralına uyan workflow'lar (`BLOCK_START` kuralında yalnızca kuraldan sonra
  başlamış olanlar: `StartTime > CreatedAt`, kural kitabıyla aynı sınır). İlk cell'in sahibi dakikada bir görünürlük
  deposunda sayar ([`CountHeldWorkflowsAsync`](../../src/Seyir.Features/Node/SeyirNode.cs#L398)); diğer düğümler yazmaz.
  Yaklaşıktır: örtüşen kurallar iki kez sayılır, continue-as-new run'ları kendi başlangıcıyla eşleşir.
- `DescribeWorkflowRule.running_workflows`: kurala uyan açık workflow sayısı (`ExecutionStatus IN ('Running', 'Paused')`:
  duraklatılmış workflow görünürlükte `Paused`'tır ama açıktır; aynı sayım,
  [`CountRunningAsync`](../../src/Seyir.Features/Node/SeyirNode.cs#L445)).
- Teşhis (`DiagnoseWorkflow`): durdurulan workflow'da `workflow.held` bulgusu; "alınmadı" denetimleri yapılmaz.

## Yeni başlatmayı engelleme (BLOCK_START)

Karar başlatma yazısından önce, motorun başlatma kararında verilir
([`FlowEngine.BlockOf`](../../src/Seyir.Core/Flows/FlowEngine.cs#L761)): yeni bir workflow run'ı doğacaksa (kayıt yok,
kapanmış run'ın yerine ya da `TerminateExisting` ile çalışanın yerine) ve bir `BLOCK_START` kuralı uyuyorsa
`FlowCallStatus.Blocked` döner, hiçbir şey yazılmaz. Koşul başlayacak run'a sorulur: `StartTime` şimdidir. Bir run'ın
uyup uymadığı [`WorkflowRuleBook.BlockOf`](../../src/Seyir.Core/Rules/WorkflowRuleBook.cs#L192) ile bulunur.

| Yol | Sonuç |
| --- | --- |
| `StartWorkflowExecution`, `ExecuteMultiOperation`'ın başlatması, workflow yoksa `SignalWithStartWorkflowExecution` | `FailedPrecondition`, mesajda kural kimliği |
| Çalışan workflow'a signal-with-start (`UseExisting`) ya da aynı başlatma isteğinin tekrarı | Engellenmez (yeni run doğmaz) |
| `TerminateExisting` ile çalışanın yerine başlatma | `FailedPrecondition`; çalışan sonlandırılmaz |
| Schedule'ın başlattığı workflow | Relay `DELIVER_OUTCOME_BLOCKED` döner; schedule çalışmayı atlar, `rule_blocked_count`'u artırır ([09](09-schedule.md)). Kural kalkınca telafi edilmez |
| Child workflow | Kabul edilir (ebeveynin komutu reddedilemez); run durdurulmuş doğar |
| Continue-as-new, cron ve workflow retry run'ları | Başlatma yolundan geçmez; durdurulmuş doğar |
| Schedule, batch ve standalone activity flow'ları | Engellenmez (workflow değil) |

**Durdurulmuş doğma.** `BLOCK_START` kuralı, oluşturulmasından **sonra** (aynı anda değil) başlamış uyan run'ları durdurur
(`RuleSubject.RunStart` > kuralın `CreatedAt`'i). Kuraldan önce başlamış çalışanlar durdurulmaz (onlar için `HOLD`
gerekir); ama continue-as-new ile doğan ardılları durdurulur. Kural kalkınca bu run'lar `HOLD`'daki gibi sürer.
Kalkmış bir `BLOCK_START` kuralının durdurduğu süre de yalnızca bu run'lar için sayılır (`HeldDuring`).

## Temporal workflow rule'ları (activity duraklatma)

Temporal'da *workflow rule* bir namespace'te, sorguya uyan workflow'ların koşula uyan activity'lerini **başlarken
duraklatır** (activity pause: activity'nin denemesi dağıtılmaz, `UnpauseActivity` gelene kadar bekler; workflow'un geri
kalanı çalışmaya devam eder). Kural `WorkflowRuleSpec`'tir: kimlik, görünürlük sorgusu (`visibility_query`), tetikleyici
(`activity_start.predicate`), eylemler ve isteğe bağlı bitiş (`expiration_time`). Davranış Temporal sunucu kaynağından
(v1.64 civarı: `service/frontend/namespace_handler.go`, `service/history/workflow/matcher`,
`service/history/api/recordactivitytaskstarted`, `RetryActivity`) doğrulandı.

**RPC'ler** ([WorkflowServiceEndpoint.Rules](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Rules.cs)):
`CreateWorkflowRule`, `DescribeWorkflowRule`, `DeleteWorkflowRule`, `ListWorkflowRules`, `TriggerWorkflowRule`. Kurallar
`HOLD`/`BLOCK_START` kurallarıyla aynı kayıttadır (`WorkflowRule.activity_pause` ve `activity_predicate`); aynı yayılma,
sürüm, bozuk kural ve namespace kuralları geçerlidir. Temporal'da bu RPC'ler bir özellik bayrağının
(`frontend.workflowRulesAPIsEnabled`, varsayılan kapalı) arkasındadır; Seyir'de her zaman açıktır.

**Değerlendirme** (Temporal'daki üç yer):

1. İlk denemenin başlaması ([`RecordStepStarted`](../../src/Seyir.Core/Flows/FlowMachine.cs#L977), yalnızca `attempt`
   ≤ 1). Uyarsa duraklatma yazılır (sonuç `Ok`, ama `StartedTime` boş kalır) ve lane'in görevi düşer; worker'a iş
   verilmez (`FlowTaskStarter.StartStepAsync` başlamayı `StartedTime`'a bakarak anlar). Eager activity'de de
   değerlendirilir (Temporal'da eager başlatma bu yoldan geçmez). Elle sürdürülen (`UnpauseActivity`) ilk deneme, kural
   durdukça her başlamada yeniden duraklatılır; kural silinmelidir (Temporal'da da öyle).
2. Başarısız denemenin yeniden denenme kararı (`RetryStateFor`): deneme artmadan, durum `Started` iken, hata yeniden
   denenebilirse ve **deneme hakkı ya da süre denetiminden önce**. Uyan activity başarısız olmaz: deneme bir artar,
   duraklatılır ve sonraki deneme duraklatma kalkınca dağıtılır (Temporal `RetryActivity`).
3. Yeniden deneme zamanlayıcısı (`RetryStep`, durum `Scheduled`): uyarsa deneme dağıtılmaz.

`BackoffInterval` Temporal'daki gibi denemenin zamanlandığı an (geri çekilmedeyse `RetryAt`) ile önceki denemenin bittiği
an (`StepInfo.last_attempt_complete_time`) arasıdır: zamanlayıcıda yeni denemeden önce beklenen süre, yeniden deneme
kararında önceki bekleme. Durum Temporal'ın `getActivityState`'i gibidir: başlamış deneme `Started`, değilse iptal
istenmişse `CancelRequested`. Uyan activity
[`PauseByActivityRule`](../../src/Seyir.Core/Flows/FlowMachine.Pause.cs#L288) ile duraklatılır: `PauseInfo.Rule`
{kural kimliği, kuralı oluşturanın kimliği, açıklama} dolar. Temporal'daki gibi **olay yazılmaz**. Duraklatılan activity
`UnpauseActivity` (ya da toplu unpause) ile sürer. Kuralı silmek duraklatılmışları sürdürmez.

**Koşul dili** ([ActivityRuleMatcher](../../src/Seyir.Core/Rules/ActivityRuleMatcher.cs)):

| Alan | İşleçler |
| --- | --- |
| `ActivityId`, `ActivityType`, `TaskQueue` | `=`, `!=`, `STARTS_WITH`, `NOT STARTS_WITH` |
| `ActivityState` (eş anlamlısı `ActivityStatus`) | `=`, `!=`; `Scheduled`, `Started`, `Paused`, `CancelRequested` |
| `Attempts` (eş anlamlısı `ActivityAttempt`) | karşılaştırmalar, `BETWEEN` |
| `BackoffInterval` (saniye) | karşılaştırmalar, `BETWEEN`; ilk denemede hiçbir koşula uymaz |

Boş koşul Temporal'daki gibi **hiçbir activity'ye uymaz**. Workflow sorgusu `HOLD` kurallarının diliyle aynıdır
(`RuleMatcher.CompileOptional`); boş sorgu namespace'in bütün workflow'larına uyar (Temporal'da da öyle).

**Seyir kuralları Temporal listesinde.** `ListWorkflowRules` namespace'in bütün kurallarını döner
([`ToTemporal`](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Rules.cs#L180)). `HOLD`/`BLOCK_START`
kuralları tetikleyicisiz ve eylemsiz görünür; açıklamaları `[Seyir workflow rule: HOLD, BLOCK_START] <gerekçe>`
biçimindedir. Okunamayan kural `[Seyir: unreadable rule …]` açıklamasıyla görünür. İkisi de Temporal API'siyle
okunabilir ve silinebilir. Tersine, activity kuralları yönetim API'sinde `WORKFLOW_RULE_ACTION_ACTIVITY_PAUSE` eylemi
ve `activity_predicate` alanıyla görünür. Sayımları yapılmaz. Bitişi olan activity kuralı uzatılabilir (bitiş şimdi +
süre olur, 30 günden uzak bir Temporal bitişi kısalabilir); bitişi olmayanı uzatmak `InvalidArgument` döner.

**`TriggerWorkflowRule`** tek bir workflow'a uygulanır: kimlikle verilen (activity kuralı olmalı) ya da istekte tanımlanan
kural, o workflow'un bekleyen activity'leri arasında koşula uyanları hemen duraklatır
([`TriggerActivityRule`](../../src/Seyir.Core/Flows/FlowMachine.Pause.cs#L332)). Çalışan deneme bunu sonraki
heartbeat'te `activity_paused` olarak öğrenir. `applied` en az bir activity duraklatıldıysa `true`'dur. Kuralın workflow
sorgusu burada denetlenmez. Workflow istekteki workflow'dur.

### Temporal'dan farklar

| Konu | Temporal | Seyir |
| --- | --- | --- |
| `TriggerWorkflowRule` | `Unimplemented` | Çalışır (yukarıda) |
| Koşul ve sorgu denetimi | Oluştururken yalnızca kimlik ve spec varlığı; geçersiz koşul değerlendirmede uymaz | Oluştururken derlenir, geçersizse `InvalidArgument`; tetikleyici `activity_start` ve eylemler `activity_pause` olmalı |
| `LastFailure`, `StartedTime` koşul alanları | Var | Yok (`InvalidArgument`) |
| `request_id` | Kullanılmaz | Aynı istek aynı kuralı döner |
| Kimlik uzunluğu | 1000 | 200 (Seyir kurallarının sınırı) |
| Kural sayısı | Namespace başına 10 (ayar) | Küme başına 100 (bütün kural türleri ve namespace'ler; bir namespace'in kuralları acil `HOLD`'a yer bırakmayabilir) |
| Kimliğin tekilliği | Namespace içinde | Namespace içinde (namespace'i okunamayan bozuk kural her namespace'te sayılır) |
| Koşul dili | `Attempts`/`BackoffInterval`'da `NOT` ve `BETWEEN` yok (`BETWEEN` yalnızca `StartedTime`'da) | `NOT` ve `BETWEEN` kabul edilir |
| Eager activity | Kural değerlendirilmez | Değerlendirilir |
| Geçmiş bir `expiration_time` | Kabul edilir | `InvalidArgument` |
| Sorguda `ExecutionStatus` | Gerçek durum | Her zaman `Running` sayılır (`RuleMatcher`; `Paused` aranırsa hiçbir workflow'a uymaz) |
| `StartTime` (sorguda) | Run'ın başlangıcı | Zincirin ilk run'ınınki (yukarıda) |
| `force_scan` | Saklanır, uygulanmaz | Yok sayılır |
| Bitiş | İsteğe bağlı; süresi dolan kural listede kalır | İsteğe bağlı; süresi dolan kural görünmez ve sonraki yazıda düşer |

Hata kodları Temporal'ınkiyle aynıdır: olmayan kimlik ve var olan kimlik `InvalidArgument`
("Workflow Rule with this ID not Found." / "... already exists."). Temporal'ın `StartBatchOperation`'ında kural
tetiklemenin toplu hâli yoktur; Seyir'de de yoktur.

## Yönetim API'si

`seyir.admin.v1.AdminService`: `CreateWorkflowRule`, `ListWorkflowRules`, `DescribeWorkflowRule`, `DeleteWorkflowRule`,
`ExtendWorkflowRule`. Her düğüm cevaplar, istek iletilmez. SDK portundadır ve kimlik doğrulaması yoktur: aynı porttaki
sonlandırma ve silme RPC'lerinden fazla yetki vermez.

| Hata | Durum |
| --- | --- |
| Geçersiz sorgu, süre, eylem; bozuk kuralı uzatma | `InvalidArgument` |
| Kayıtsız namespace, olmayan, süresi dolmuş ya da başka namespace'in kuralı | `NotFound` |
| Var olan kimlik | `AlreadyExists` |
| Eşzamanlı değişiklik yarışı bitmedi | `Unavailable` |

## Arayüz

Arayüz kuralları `AdminService` üzerinden yönetir ([RulesApi](../../src/Seyir.Ui/Services/RulesApi.cs); ayrıntı
[12 — Arayüz](12-host-gozlem-ui.md)):

1. Workflow listesinde filtre seçilir, **Askıya al** ([HoldWizard](../../src/Seyir.Ui/Components/HoldWizard.razor)).
   Kural listenin durum hariç filtresiyle konur; sayım `ExecutionStatus IN ('Running', 'Paused') AND (filtre)` ile yapılır
   (`RuleText.RunningQuery`; **Hepsini sonlandır** da bu sorguyla çalışır, duraklatılmışlar da sonlandırılır).
2. Kural konunca diyalog saniyede bir `DescribeCluster` ile üyelerin `rules_version`'ına bakar ("N/N düğüm uyguladı").
   Sürümünü bildirmeyen üye uygulamamış sayılır.
3. Bütün düğümler uygulayınca **Hepsini sonlandır** aynı sorguyla bir terminate batch'i başlatır ve işin sayfasına gider.
   Sonlandırma kuralı deler. Kural kendiliğinden kalkmaz: süresi dolana ya da sayfadan kaldırılana kadar durur.

Diyalog kural ve iş kimliğini açılışta bir kez üretir; kural kimliği `request_id` olarak da gider: yeniden deneme aynı
kuralı döner (iş için `AlreadyExists` aynı işe gider). Okunamayan kural her sayfada kalıcı bir hata şeridiyle
([MainLayout](../../src/Seyir.Ui/Components/Layout/MainLayout.razor)) ve kurallar sayfasında "bozuk" rozetli, yalnızca
**Kaldır** düğmeli bir kartla görünür.
Yazma işlemleri `Seyir:Ui:ReadOnly=false` ister.

## Testler

- [WorkflowRuleTests](../../tests/Seyir.Engine.Tests/WorkflowRuleTests.cs): koşul dili, görüntü ve bitiş, saklama ve
  yarış, düğümlere yayılma, yeniden başlama, kural okunmadan cell sahiplenmeme; çözülemeyen kural girdisinin atlanması,
  korunması ve silinmesi (düğüm cell alır, bir kez bildirir), kaydın çerçevesi bozuksa okumanın hata vermesi, `request_id`
  ile yinelenen oluşturma, başka namespace'in kuralına erişilememesi.
- [WorkflowRuleApiTests](../../tests/Seyir.Sdk.Tests/WorkflowRuleApiTests.cs): RPC'ler ve hata durumları, namespace
  denetimi, yinelenen `CreateWorkflowRule`, bozuk kuralın listede görünmesi ve silinmesi; SDK
  worker'ıyla uçtan uca durdurma (signal bekler, update ve query `FailedPrecondition`, kural kalkınca biter).
- [WorkflowHoldTests](../../tests/Seyir.Engine.Tests/WorkflowHoldTests.cs): kayıt bilgisi, ertelenen turn, update/query
  reddi, heartbeat'te `Paused`, iptalin delmesi, alarm erteleme (silinen aralık ertelenen alarmı kapsamaz), lane'de park
  ve yeniden okuma, bilgisiz kayıtların yedek kapıları, continue-as-new zincir başlangıcı, kuyruk süresinin uzaması;
  `BLOCK_START`: yeni başlatma, signal-with-start, `TerminateExisting` ve schedule başlatmasının engellenmesi, child ve
  continue-as-new run'larının durdurulmuş doğması, kural kitabında "sonra doğmuş" ayrımı; kademeli salıverme (jeton
  hızında ateşleme, salıverme sürerken yeni timer'ın beklememesi, salınanların silinmesi; salıverme sürerken ikinci kural
  kalkışı) ve jeton kovası; askıda biten activity denemesinin hak tüketmemesi (hata, "duraklatıldı" iptali, `StartToClose`);
  sahibin durdurduğu ama lane düğümünün durdurmadığı işin yeniden okunması; ertelenen turn'de signal-with-start.
- `FlowMachineScheduleTests`: engellenen zamanlanmış başlatma atlanır ve sayılır.
- [FlowMachinePauseTests](../../tests/Seyir.Core.Tests/FlowMachinePauseTests.cs): activity kuralı ilk başlamada ve
  yeniden denemede duraklatır (olay yazmadan), workflow sorgusuna ve bitişe uyar, tetikleme; koşul dili.
- [WorkflowPauseApiTests](../../tests/Seyir.Sdk.Tests/WorkflowPauseApiTests.cs): Temporal RPC'leriyle kural CRUD'u,
  `HOLD` kuralının Temporal listesinde görünmesi, hata kodları, SDK worker'ıyla kuralın activity'yi duraklatması ve
  `UnpauseActivity` ile sürmesi, tetikleme.
- `WorkflowRuleApiTests`: SDK'yla engellenen başlatma ve signal-with-start (`FailedPrecondition`).
- `ClusterSettingsStoreContract`: `GetAsync` ve `CompareAndSetAsync`, bütün depolarda.
- [UiRulesTests](../../tests/Seyir.Sdk.Tests/UiRulesTests.cs): arayüzün kural akışı gerçek sunucuya karşı (koy, yayılma,
  sayım, engellenen başlatma, toplu sonlandırma, uzat, kaldır), salt-okunurda ret, `RuleText` metinleri ve tahminler.

## Değişiklik yaparken dikkat

- Koşula yeni alan eklemek, o alanın görev ve alarm kayıtlarında da taşınmasını gerektirir; `RuleSubject`'e bakın.
- Yeni bir başlatma yolu `FlowEngine`'in başlatma kararından geçmeli; geçmiyorsa `BLOCK_START` onu engellemez. Workflow
  doğuran yeni bir istek türü (`FlowStartRequest`'e yeni alan) `BlockOf`'taki muafiyetlere bakılarak eklenmeli.
- `WorkflowRuleBook` her görevde okunur: okuma yolu kilitsiz kalmalı, kural yokken bir alan okumasından fazla olmamalı.
- Görüntü **önce** değişir, `Releases` sonra artar ve `Released` en son çağrılır. Ters sırada, bırakma taraması eski
  görüntüyle yeniden bekletirdi. Kalkan kuralların geçmişi görüntüden önce yazılır.
- Yeni bir dispatch ya da ertelenebilir alarm kaydı yolu `AddDispatchTask`/`AddAlarmTask`'tan geçmeli (bilgi orada
  yazılır). Doğrudan `Pending.Tasks`'a eklenen kayıt durdurulmaz.
- Yeni bir alarm türü workflow'u ilerletiyorsa `HoldGate.Defers`'e eklenmeli; çalışan işin süresini ölçüyorsa eklenmemeli.
- Lane'de park edilen iş için ayrı bir kayıt tutulmamalı: yeniden okuma store'dan yapılır. Konumu geri alan her yol
  (`ReleaseParked`, `ResetIo`) `_releases`'i artırmalı.
- Alarm işleyicisinin okuma konumu yalnızca biriken silme yazıldıktan sonra geri alınabilir (silme aralığı bitişik olmalı).
  Salıverme geçişi ana konumu geri almaz; kendi `PageProcessor`'ı (`_releasePages`) yalnızca kendi bölgesindeki
  aralıkları siler. Bölge ana konumun gerisindedir, oraya yeni alarm yazılmaz (okuma sınırı, kural 2).
- Salıverme geçişinde sayfa jeton bitince kesilir; kesilen yerden sonraki alarmlar taranmaz. Ertelenen bölgenin her
  jeton beklemesinde baştan taranması (eski geri alma yolu gibi) 100K alarmda milyonlarca okuma ederdi.

## Bilinen eksikler

- Activity kuralının koşulunda `LastFailure` ve `StartedTime` yok. (Kuralla duraklatılan activity'nin türü
  `TemporalPauseInfo`'ya `property:activityType=<tür>` olarak yazılır, [06 §10](06-flow-ozellikler.md).)
- Hem duraklatılmış (`PauseWorkflowExecution`) hem `HOLD` kuralına uyan run'da teşhis yalnızca `workflow.paused`
  bulgusunu, arayüz yalnızca "Duraklatıldı" rozetini gösterir.
- Schedule'ın engellenen çalışma sayısı (`rule_blocked_count`) Describe'da görünmez.
- Karışık sürümlü kümede eski sürüm düğümler durdurmaz.
- Sticky kuyrukta park edilen turn kural kalkınca o kuyruktan verilir; worker önbelleği gitmişse sticky `ScheduleToStart`
  (ertelendi, kural kalkınca hemen ateşlenir) onu normal kuyruğa taşır.
- Kuyrukta bekleme süresinin uzaması düğüm yeniden başlarsa unutulur.
- Kural iptalden önce yazılmış alarmları ertelemeye devam eder; iptal onları yeniden yazar (yukarıda), eskiler kural
  kalkınca bayat bulunur.
- `seyir_held_workflows` yaklaşıktır (yukarıda).
- Salıverme hızı düğüm başınadır, canlı trafiğe göre uyarlanmaz (sabit tavan). Çok düğümlü kümede toplam hız düğüm
  sayısıyla çarpılır. Lane'de park edilen işler hız sınırına girmez (yukarıda).
- Salıverme geçişi bellektedir: cell el değiştirirse yeni sahip kuyruğu baştan okur ve kalan ertelenmiş alarmları hız
  sınırı olmadan işler (kural artık yok).
