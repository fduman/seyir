# 18 — Workflow kuralları

> **Önce bilinmesi gerekenler.** Bir kaza sonucu yüz binlerce workflow aynı anda başladığında onları sonlandırmak,
> bu sırada worker'lara iş dağıtılmaya devam ettiği için yavaştır: her workflow hem çalışıp geçmişini büyütür hem de
> sonlandırma yazılarıyla yarışır. *Workflow kuralı*, bir sorguya uyan **çalışan workflow'ları durdurur** (hold): tek tek
> workflow'lara dokunmadan, yalnızca işlerini dağıtmayarak. Küme rahatlar, sonra toplu sonlandırma
> ([16 — Batch işleri](16-batch.md)) çalıştırılır. Temporal'ın aynı adlı *workflow rule* RPC'leri farklıdır (activity
> başlarken koşula uyanı duraklatır) ve Seyir'de yoktur.

**Durum:** kural altyapısı ve yönetim API'si var; `BLOCK_START` eylemi henüz uygulanmıyor (oluşturma `Unimplemented`
döner, sessizce etkisiz bir kural oluşmasın diye).

## Özet

Bir kural kimlik, namespace, sorgu, eylemler, bitiş ve gerekçeden oluşur; workflow'lara hiçbir şey
yazılmaz. Kümenin bütün kuralları küme ayarlarında **tek bir kayıttadır** (`workflow_rules`) ve bir sürüm numarası taşır.
Her düğüm kaydı okuyup bellekte değişmez bir görüntüye çevirir (`WorkflowRuleBook`) ve uyguladığı sürümü bildirir.

## Dosya haritası

| Dosya | Ne |
| --- | --- |
| [RuleMatcher.cs](../../src/Seyir.Core/Rules/RuleMatcher.cs) | Kısıtlı sorgu → bellekteki koşul (`RuleSubject` üzerinde) |
| [WorkflowRuleBook.cs](../../src/Seyir.Core/Rules/WorkflowRuleBook.cs) | Düğümde yürürlükteki kurallar: kilitsiz okunan görüntü, bırakma sayacı (`Releases`) ve olayı (`Released`) |
| [WorkflowRuleStore.cs](../../src/Seyir.Core/Rules/WorkflowRuleStore.cs) | Saklama ve doğrulama: oluştur, uzat, sil (karşılaştır-ve-yaz) |
| [SeyirNode.cs](../../src/Seyir.Features/Node/SeyirNode.cs) | `WatchRulesAsync` (okuma döngüsü), `RulesChangedAsync` (yayma) |
| [AdminServiceEndpoint.Rules.cs](../../src/Seyir.Features/WorkflowApi/AdminServiceEndpoint.Rules.cs) | Yönetim RPC'leri |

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

## Yönetim API'si

`seyir.admin.v1.AdminService`: `CreateWorkflowRule`, `ListWorkflowRules`, `DescribeWorkflowRule`, `DeleteWorkflowRule`,
`ExtendWorkflowRule`. Her düğüm cevaplar, istek iletilmez. SDK portundadır ve kimlik doğrulaması yoktur: aynı porttaki
sonlandırma ve silme RPC'lerinden fazla yetki vermez.

| Hata | Durum |
| --- | --- |
| Geçersiz sorgu, süre, eylem | `InvalidArgument` |
| Kayıtsız namespace, olmayan ya da süresi dolmuş kural | `NotFound` |
| Var olan kimlik | `AlreadyExists` |
| `BLOCK_START` | `Unimplemented` |
| Eşzamanlı değişiklik yarışı bitmedi | `Unavailable` |

## Testler

- [WorkflowRuleTests](../../tests/Seyir.Engine.Tests/WorkflowRuleTests.cs): koşul dili, görüntü ve bitiş, saklama ve
  yarış, düğümlere yayılma, yeniden başlama, kural okunmadan cell sahiplenmeme.
- [WorkflowRuleApiTests](../../tests/Seyir.Sdk.Tests/WorkflowRuleApiTests.cs): RPC'ler ve hata durumları.
- `ClusterSettingsStoreContract`: `GetAsync` ve `CompareAndSetAsync`, bütün depolarda.

## Değişiklik yaparken dikkat

- Koşula yeni alan eklemek, o alanın görev ve alarm kayıtlarında da taşınmasını gerektirir; `RuleSubject`'e bakın.
- `WorkflowRuleBook` her görevde okunur: okuma yolu kilitsiz kalmalı, kural yokken bir alan okumasından fazla olmamalı.
- Görüntü **önce** değişir, `Releases` sonra artar ve `Released` en son çağrılır. Ters sırada, bırakma taraması eski
  görüntüyle yeniden bekletirdi.

## Bilinen eksikler

- `BLOCK_START` ve arayüz sayfası.
