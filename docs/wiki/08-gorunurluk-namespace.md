# 08 — Görünürlük (visibility), sorgu dili, search attribute'lar ve namespace'ler

> **Önce bilinmesi gerekenler (Temporal kavramları, SDK/worker gözünden)**
>
> - **Visibility (görünürlük):** Workflow çalıştırmalarının (run) aranabilir listesi. `client.ListWorkflowsAsync("...")`,
>   `CountWorkflowsAsync`, Temporal UI'nin workflow listesi ve `temporal workflow list --query` bunu kullanır. Geçmişin
>   (history) kendisi değil, her run için tek satırlık bir özettir (kimlik, tür, durum, başlama/kapanma zamanı, search
>   attribute'lar). Temporal'da bu satırlar asıl durumdan **eşzamansız** yazılır: yeni başlayan bir run listeye kısa bir
>   gecikmeyle düşer.
> - **List filter (sorgu dili):** Listeleme sorgusu SQL'in `WHERE` kısmına benzeyen bir dildir, ör.
>   `WorkflowType = 'Order' AND ExecutionStatus = 'Running' AND StartTime > NOW() - '1h'`. SDK bu metni olduğu gibi
>   sunucuya yollar; ayrıştırma ve doğrulama sunucudadır.
> - **Search attribute:** Run'a eklenen, sorgulanabilir tipli alan (Keyword, KeywordList, Text, Int, Double, Bool,
>   Datetime). Workflow başlatılırken (`SearchAttributes` seçeneği) ya da workflow kodu içinden
>   (`Workflow.UpsertTypedSearchAttributes`) verilir. Üç sınıfı vardır: *sistem* alanları (WorkflowId, StartTime,
>   ExecutionStatus...; yazılamaz, yalnızca sorgulanır), *önceden tanımlı* olanlar (TemporalChangeVersion, BuildIds...) ve
>   operatörün `temporal operator search-attribute create` ile kaydettiği *özel* olanlar. Kayıtsız bir adı kullanmak
>   hatadır.
> - **Namespace:** Workflow'ların, task queue'ların ve search attribute'ların yalıtıldığı ad alanı (SDK'da istemciyi
>   bağlarken verilen `Namespace`, varsayılan `default`). Temporal'da namespace önce kaydedilmelidir
>   (`temporal operator namespace create`). Durumları: Registered, Deprecated (yeni iş başlatılamaz), Deleted.
> - **Retention (saklama süresi):** Namespace ayarı. Kapanmış bir run, kapanışından bu süre sonra (geçmişi ve görünürlük
>   satırıyla birlikte) silinir. Temporal'da en az 1 saattir.
>
> Seyir terimleri: **Realm** = namespace (kodda `RealmId`, `NamespaceRecord`), **Catalog** = visibility (kodda
> `ICatalogStore`, `CatalogEntry`, `CatalogFilter`), **Flow** = workflow run. Genel anlatım: [01](01-genel-bakis.md).

## 1. Özet

Bu alan, Temporal'ın visibility (frontend'in visibility manager'ı ve SQL visibility store'u) ve namespace registry
bileşenlerinin karşılığıdır. Her run'ın bir **catalog kaydı** (`CatalogEntry`, tablo `executions_visibility`) vardır;
flow yazısıyla aynı transaction'da cell'in catalog kuyruğuna veri taşımayan bir görev düşer, `FlowCatalogHandler` bu
görevi işlerken run'ın o anki durumunu okuyup satırı sürümlü olarak yazar. Bir sayfanın farklı run'ları tek commit'te
yazılır, aynı sürüm yeniden yazılmaz; catalog okuması bildirimden sonra kısa süre (150 ms) bekler, kısa ömürlü bir run'ın
başlangıç ve kapanışı tek yazıya iner (görünürlük o kadar gecikir). Liste sorguları Seyir'in kendi (kütüphanesiz)
ayrıştırıcısıyla (`QueryParser`) bir sözdizimi ağacına, oradan tipleri denetlenmiş bir `CatalogFilter` ağacına çevrilir;
adapter'lar bunu SQL'e çevirir. Özel search attribute'lar Temporal SQL'deki gibi önceden ayrılmış sütunlara (`Keyword01`,
`Int02`...) takma adla eşlenir (`SearchAttributeRegistry`). Namespace kayıtları küçük bir tabloda durur, her düğüm hepsini
bellekte tutar (`NamespaceRegistry`); silme, adı değiştirilmiş bir mezar taşı kaydı bırakır ve arka plandaki
`NamespacePurger` verileri temizler. Retention, run kapanırken kurulan bir silme alarmıyla uygulanır.

## 2. Dosya haritası

| Dosya | Satır | Sorumluluk |
| --- | --- | --- |
| [Visibility/QueryParser.cs](../../src/Seyir.Core/Visibility/QueryParser.cs) | 557 | Sorgu metnini token'lara ayırır, öncelikli özyinelemeli inişle `QQuery` ağacına çevirir (WHERE, GROUP BY, ORDER BY, LIMIT). Karmaşıklık sınırları. |
| [Visibility/VisibilityQuery.cs](../../src/Seyir.Core/Visibility/VisibilityQuery.cs) | 642 | `VisibilityQueries`: sütun çözümü (sistem, önceden tanımlı, özel, ayrılmış), tip/operatör denetimi, değer çevirisi (`NOW()`, süreler, `ExecutionStatus`), `CatalogFilter` üretimi. `VisibilityQuery` kaydı ve varsayılan bölüm filtresi. |
| [Visibility/VisibilityQueryException.cs](../../src/Seyir.Core/Visibility/VisibilityQueryException.cs) | 27 | Temporal'ın hata sınıfı önekleri (`malformed SQL query`, `operation is not supported`, ...). |
| [Visibility/SearchAttributes.cs](../../src/Seyir.Core/Visibility/SearchAttributes.cs) | 388 | `SearchAttributeSchema`: realm'in şeması, değer doğrulama (Temporal mesajlarıyla), görünürlük satırının sütun adlı JSON'u, ayrılmış adlar. `SearchAttributeLimits`, `SearchAttributeError`. |
| [Visibility/SearchAttributeRegistry.cs](../../src/Seyir.Core/Visibility/SearchAttributeRegistry.cs) | 212 | Realm başına şema önbelleği; özel attribute ekleme (sütun ayırma) ve kaldırma. |
| [Realms/NamespaceRegistry.cs](../../src/Seyir.Core/Realms/NamespaceRegistry.cs) | 665 | Namespace kayıtları: bellekteki anlık görüntü, kayıt, güncelleme, silme (mezar taşı), retention sorgusu, otomatik kayıt kuralları. `NamespaceData`. |
| [Flows/CatalogEntries.cs](../../src/Seyir.Core/Flows/CatalogEntries.cs) | 157 | Flow durumundan `CatalogEntry` üretir (schedule ve standalone activity bölümleri dahil). |
| [Ports/CatalogStore.cs](../../src/Seyir.Core/Ports/CatalogStore.cs) | 150 | `ICatalogStore` portu; `CatalogEntry`, `CatalogCursor`, liste/sayım istekleri, `SearchAttributeAlias`, `SearchAttributeScrub`, `NamespaceRecord`. |
| [Ports/CatalogFilter.cs](../../src/Seyir.Core/Ports/CatalogFilter.cs) | 69 | Çözümlenmiş filtre ağacı (`CatalogAnd`, `CatalogCompare`, `CatalogTextMatch`...), `CatalogColumn`, `CatalogValueType`. |
| [Node/NamespacePurger.cs](../../src/Seyir.Features/Node/NamespacePurger.cs) | 207 | Silinen namespace'lerin ve kaldırılan search attribute sütunlarının arka plan temizliği (ayrıntı [03](03-node-kume.md)). |
| [WorkflowApi/WorkflowServiceEndpoint.Visibility.cs](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Visibility.cs) | 189 | `ListWorkflowExecutions`, `CountWorkflowExecutions`, `ScanWorkflowExecutions`, `GetSearchAttributes`, sayfa jetonu. |
| [WorkflowApi/WorkflowServiceEndpoint.Namespaces.cs](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Namespaces.cs) | 252 | `RealmAsync` (her isteğin namespace çözümü), `Register/Describe/List/Update/DeprecateNamespace`, `NamespaceErrors`. |
| [WorkflowApi/OperatorServiceEndpoint.cs](../../src/Seyir.Features/WorkflowApi/OperatorServiceEndpoint.cs) | 145 | `AddSearchAttributes`, `RemoveSearchAttributes`, `ListSearchAttributes`, `DeleteNamespace`. |
| Bağlam: [Queues/QueueProcessors.cs](../../src/Seyir.Core/Queues/QueueProcessors.cs#L383) | — | `CatalogProcessor` (L289) ve `FlowCatalogHandler` (L1239): catalog kuyruğunun işlenmesi. |
| Bağlam: [SqliteCatalogFilter.cs](../../src/Seyir.Persistence.Sqlite/SqliteCatalogFilter.cs), [PostgresCatalogFilter.cs](../../src/Seyir.Persistence.Postgres/PostgresCatalogFilter.cs) | 124 / 82 | `CatalogFilter` → SQL. Ayrıntı [10](10-persistence.md). |

## 3. Temel tipler ve sorumlulukları

```mermaid
classDiagram
    class QueryParser {
        <<internal>>
        +Parse(string) QQuery
        MaxLength 32K, MaxDepth 64
        MaxConditions 500, MaxValues 1000
    }
    class QQuery {
        QExpr? Where
        GroupBy
        OrderBy
        HasLimit
    }
    class VisibilityQueries {
        <<static>>
        +Parse(query, custom, now) VisibilityQuery
        +ParseScheduleQuery(...)
        +ParseActivityQuery(...)
        +TryParseDuration(...)
        +ParseRfc3339(...)
    }
    class VisibilityQuery {
        CatalogFilter? Where
        CatalogColumn? GroupBy
        bool MentionsNamespaceDivision
        +Filter
    }
    class CatalogFilter {
        <<abstract>>
    }
    class SearchAttributeSchema {
        +Custom : ad -> CatalogColumn
        +Validate(attrs, limits)
        +ToCatalogJson(attrs)
        +WithTypes(attrs)
        +IsReserved(name)$
    }
    class SearchAttributeRegistry {
        +GetAsync(realm)
        +RefreshAsync(realm)
        +AddAsync(realm, attrs)
        +RemoveAsync(realm, names)
    }
    class NamespaceRegistry {
        +ResolveAsync(name, startsWork)
        +RegisterAsync(...)
        +UpdateAsync(name, change)
        +DeleteAsync(name, id)
        +RetentionOf(RealmId)
        +PendingDeletionsAsync()
    }
    class ICatalogStore {
        <<interface>>
        UpsertAsync / ListAsync / CountAsync
        search attribute eşlemesi
        namespace tablosu
        temizlik adımları
    }
    QueryParser --> QQuery
    VisibilityQueries --> QueryParser
    VisibilityQueries --> VisibilityQuery
    VisibilityQuery --> CatalogFilter
    SearchAttributeRegistry --> SearchAttributeSchema
    SearchAttributeRegistry --> ICatalogStore
    NamespaceRegistry --> ICatalogStore
    SearchAttributeSchema ..> VisibilityQueries : PreallocatedColumns
```

### `CatalogEntry` ve `ICatalogStore` ([Ports/CatalogStore.cs](../../src/Seyir.Core/Ports/CatalogStore.cs#L11))

`CatalogEntry` bir görünürlük satırıdır: sorgulanan alanlar ayrı sütunlarda, listede dönen `WorkflowExecutionInfo`
kodlanmış hâliyle `Info` blob'unda (store çözmez). `Version` run'ın durum sürümüdür: `UpsertAsync` daha eski sürümlü bir
yazıyı sessizce yok sayar (geç işlenen kuyruk görevi yeni kaydı ezmez). `HistoryLength`, `HistorySizeBytes`,
`ExecutionDurationNanos`, `StateTransitionCount` yalnızca kapanmış run'da doludur. `SearchAttributes` sütun adlı bir JSON
nesnesidir (`{"Keyword01":"a"}`).

`ICatalogStore` aynı zamanda üç küçük tablonun da portudur: search attribute eşlemesi (`search_attributes`), kaldırılmış
sütunların temizlik işaretleri (`search_attribute_scrub`) ve namespace kayıtları (`namespaces`). Ayrıca namespace silme
ilerlemesi (`MarkCellPurgedAsync`, `CountPurgedCellsAsync`) ve parti parti silme (`DeleteRealmVisibilityAsync`,
`ScrubSearchAttributeColumnAsync`) buradadır.

### `CatalogFilter` ağacı ([Ports/CatalogFilter.cs](../../src/Seyir.Core/Ports/CatalogFilter.cs#L40))

Çözümlenmiş ve tipleri denetlenmiş filtre. Değerler sütun tipinin CLR karşılığıdır: `string`, `long`, `double`, `bool`,
`DateTimeOffset` (UTC) ya da `Guid`. `CatalogColumn.Name` tablodaki sütun adıdır ve **yalnızca bilinen sütun
sözlüklerinden** gelir; sorgu metninden doğrudan SQL'e geçmez (SQL enjeksiyonu bu yüzden mümkün değildir, değerler
parametredir). Düğümler: `CatalogAnd/Or/Not`, `CatalogCompare`, `CatalogIn`, `CatalogBetween`, `CatalogIsNull`,
`CatalogStartsWith`, `CatalogListContains` (KeywordList), `CatalogTextMatch` (Text), `CatalogNone` (hiçbir satıra uymaz).
`CatalogValueType` değerleri kalıcıdır (`search_attributes.value_type`): sırası değiştirilmez.

### `NamespaceRecord` ([Ports/CatalogStore.cs:73](../../src/Seyir.Core/Ports/CatalogStore.cs#L73))

`Id` (RealmId; yeni namespace'te UUIDv7), `Name`, `State`, `Description`, `OwnerEmail`, `Retention`, `Data`, `Version` (iyimser eşzamanlılık),
`CreatedAt`, `UpdatedAt`, silmede `FormerName` ve `DeletedAt`, temizlik bitince `PurgedAt`.

## 4. Akışlar

### 4.1 Sorgu dilinin ayrıştırılması (gramer)

```mermaid
flowchart LR
    A["Sorgu metni"] --> B["QueryParser.Tokenize"]
    B --> C["QueryParser: özyinelemeli iniş<br/>QQuery (QExpr ağacı)"]
    C --> D["VisibilityQueries.Resolver<br/>sütun + tip + operatör + değer"]
    D --> E["VisibilityQuery<br/>(Where, GroupBy)"]
    E --> F["Filter: + TemporalNamespaceDivision IS NULL<br/>(sorgu bölüme değinmiyorsa)"]
    F --> G["ICatalogStore.ListAsync / CountAsync"]
    G --> H["SqliteCatalogFilter / PostgresCatalogFilter<br/>parametreli SQL"]
```

[QueryParser](../../src/Seyir.Core/Visibility/QueryParser.cs#L60) Temporal'ın kullandığı MySQL alt kümesini ayrıştırır.
Anahtar sözcükler büyük/küçük harf duyarsız, sütun adları duyarlıdır. Öncelik: `OR` < `AND` < `NOT` < karşılaştırma.
Koddan çıkarılan gramer:

```text
query     := [ or ] [ GROUP BY ident {"," ident} ] [ ORDER BY ident [ASC|DESC] {"," ...} ] [ LIMIT number ] END
or        := and { OR and }
and       := not { AND not }
not       := NOT not | predicate
predicate := "(" or ")"
           | operand ( cmp value
                     | [NOT] IN tuple
                     | [NOT] BETWEEN value AND value
                     | [NOT] STARTS_WITH value
                     | [NOT] LIKE value [ESCAPE value]
                     | IS [NOT] NULL
                     | ε )                       -- ε: QBare, çözümde "incomplete expression"
operand   := ident (ardından "(" gelmiyorsa)  -> QColumn
           | value                              -> QNotColumn (çözümde "must be a column name")
cmp       := "=" | "!=" | "<>" | "<" | "<=" | ">" | ">="      ("<>" -> "!=")
value     := unary { ("+"|"-") unary }          -- yalnızca NOW() ifadelerinde anlamlı
unary     := ("+"|"-"|"~") unary | primary
primary   := string | number | TRUE | FALSE | ident "(" [value {"," value}] ")" | ident | tuple
tuple     := "(" value {"," value} ")"          -- "(SELECT" alt sorgusu reddedilir
```

Token'lar ([Tokenize](../../src/Seyir.Core/Visibility/QueryParser.cs#L410)): harf ya da `_` ile başlayan tanımlayıcılar;
ters tırnaklı tanımlayıcı (`` `Custom Field` ``); tek ya da çift tırnaklı metin (`''` kaçışı ve MySQL ters bölü kaçışları,
`\%` ve `\_` ters bölüyle kalır); ondalık ve üslü sayılar (sayının hemen ardından harf gelirse sözdizimi hatası);
`!= <> <= >= = < > ( ) , + - ~ *` sembolleri. `NOT` okunduktan sonra `IN/BETWEEN/STARTS_WITH/LIKE` gelmezse sözdizimi
hatasıdır. Hata mesajları `malformed SQL query: syntax error at position N near '...'` biçimindedir.

Karmaşıklık sınırları (aşılınca `invalid expression: query is too complex (...)`): metin 32 KB (`MaxLength`), iç içe
derinlik 64 (`MaxDepth`: parantez, `NOT`, tekli işaret, demet, fonksiyon; özyineleme yığını taşmasın), 500 koşul
(`MaxConditions`: sol derin AND/OR zinciri çeviriciyi ve SQLite'ın 1000'lik ifade derinliğini aşmasın), 1000 değer
(`MaxValues`: demet elemanları ve `+`/`-` işlemleri; parametre sayısı). Çözümleyici ayrıca Text kelimelerini toplamda
1000 ile sınırlar.

### 4.2 Çözümleme: sütun, tip, operatör, değer

[VisibilityQueries.Parse](../../src/Seyir.Core/Visibility/VisibilityQuery.cs#L168) Temporal'ın query converter'ının
sırasını izler: önce sütun çözülür, sonra değer tipi, sonra operatör denetlenir; mesajlar Temporal'ınkiyle aynıdır.

**Sütun çözümü** ([Resolver.Column](../../src/Seyir.Core/Visibility/VisibilityQuery.cs#L218)), sırayla:

1. Sistem alanları (`SystemColumns`): `WorkflowId`, `RunId`, `WorkflowType`, `StartTime`, `ExecutionTime`, `CloseTime`,
   `ExecutionStatus` (sütun `status`, Int; duraklatılmış workflow'da `Paused`, iç durum `Running` kalsa da,
   [06 §10](06-flow-ozellikler.md)), `TaskQueue`, `HistoryLength`, `ExecutionDuration`, `StateTransitionCount`,
   `HistorySizeBytes`, `ParentWorkflowId`, `ParentRunId`, `RootWorkflowId`, `RootRunId`.
2. Önceden tanımlı (`PredefinedColumns`): `TemporalChangeVersion`, `BinaryChecksums`, `BuildIds` (KeywordList),
   `BatcherUser`, `TemporalScheduledStartTime`, `TemporalScheduledById`, `TemporalSchedulePaused`,
   `TemporalPauseInfo` (KeywordList; duraklatılmış workflow ve activity türleri, değerleri sunucu yazar,
   [06 §10](06-flow-ozellikler.md); sütunu şema adımı 3 ekler, [10](10-persistence.md)), `TemporalNamespaceDivision`.
3. Realm'in kayıtlı özel attribute'ları (takma ad → ayrılmış sütun).
4. Ayrılmış sütun adının kendisi (`Keyword01`, `Int02`...; Temporal da kabul eder).
5. Hiçbiri değilse `invalid search attribute: <ad>`.

**Operatör desteği** ([Resolver.Compare](../../src/Seyir.Core/Visibility/VisibilityQuery.cs#L264)):

| Tip | İzinli operatörler | Üretilen filtre |
| --- | --- | --- |
| KeywordList | `=`, `!=`, `IN`, `NOT IN` | `CatalogListContains` (listede herhangi biri var mı) |
| Text | `=`, `!=` | `CatalogTextMatch` (değer boşluklarla kelimelere bölünür; kelimelerden biri geçiyor mu) |
| Keyword (ExecutionStatus hariç) | `LIKE` dışında hepsi: karşılaştırma, `IN`, `STARTS_WITH`, `BETWEEN` | `CatalogCompare`, `CatalogIn`, `CatalogStartsWith`, `CatalogBetween` |
| Int, Double, Bool, Datetime, ExecutionStatus | `=`, `!=`, `<`, `<=`, `>`, `>=`, `IN`, `NOT IN` (+ `BETWEEN`, Bool ve ExecutionStatus hariç) | `CatalogCompare`, `CatalogIn`, `CatalogBetween` |
| RunId | yalnızca `=`, `!=`, `IN`, `NOT IN` | Yalnızca Temporal'ın yazdığı küçük harfli tireli GUID biçimi eşleşir; başka metin `CatalogNone` (hata değil) |

**Değer çevirisi** ([Resolver.Value / Check](../../src/Seyir.Core/Visibility/VisibilityQuery.cs#L366)):

- `ExecutionStatus`: enum adı (`'Running'`, tam ad; `Enum.TryParse` kullanılmaz çünkü virgüllü adları birleştirirdi) ya da
  geçerli sayı → `long`.
- `ExecutionDuration`: tam sayı nanosaniye ya da süre metni (`'10s'`, `'2d'`, `'1h30m'`, `'00:10:30'`) →
  nanosaniye (`TryParseDurationNanos`, Go `time.ParseDuration` + `d` + `hh:mm:ss`).
- Datetime: RFC 3339 metni (saat dilimi zorunlu, kesir en çok 9 hane, 7'ye kırpılır), tam sayı nanosaniye, `NOW()` ya da
  `NOW() ± 'süre'` / `NOW() ± nanosaniye`. Başka fonksiyon `operation is not supported`.
- Int/Double: Int sütunu kesirli sayıyla da karşılaştırılabilir (Temporal gibi). Bool: `TRUE`/`FALSE`. Keyword/KeywordList:
  metin. Text: boş olmayan metin.
- Sağ tarafta tırnaksız ad `column name on the right side ... (did you forget to quote ...)` hatası verir.

**Diğer cümleler:** `LIMIT` → `operation is not supported: 'LIMIT' clause`. `GROUP BY` tek alan ve yalnızca
`ExecutionStatus`, `TemporalNamespaceDivision` ya da `TemporalSchedulePaused`. `ORDER BY` alanları doğrulanır (Text
sıralama hatası Temporal'daki gibi önce gelir), sonra SQL visibility'de olduğu gibi reddedilir.

**Bölüm filtresi:** [VisibilityQuery.Filter](../../src/Seyir.Core/Visibility/VisibilityQuery.cs#L14) sorgu (koşulda ya da
GROUP BY'da) `TemporalNamespaceDivision`'a hiç değinmiyorsa `TemporalNamespaceDivision IS NULL` ekler: schedule'lar
(`TemporalScheduler`), batch işleri (`TemporalBatcher`, [16](16-batch.md); `VisibilityQueries.BatchFilter` ile listelenir)
ve standalone activity'ler (`__temporal_activity`) düz workflow listesinde çıkmaz.
`ParseScheduleQuery` (ek takma ad `ScheduleId`, yalnızca çalışan schedule'lar) ve `ParseActivityQuery` (ek `ActivityId`,
`ActivityType`) kendi bölüm koşullarını ekler; bkz. [09](09-schedule.md) ve [06](06-flow-ozellikler.md). Kullanıcı
başlatmada bu iki ayrılmış bölüm değerini veremez
([WorkflowServiceEndpoint.cs:262](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L268)).

Temporal'ın paylaşılan sorgu test vakaları
[TemporalQueryVectors.cs](../../tests/Seyir.Core.Tests/Visibility/TemporalQueryVectors.cs)'ta Seyir'in testlerinde koşar.

### 4.3 SQL'e çeviri (adapter tarafı, özet)

Ayrıntı [10-persistence.md](10-persistence.md). Özet:

- [SqliteCatalogFilter](../../src/Seyir.Persistence.Sqlite/SqliteCatalogFilter.cs#L13): değerler parametre, sütun adları
  çözümleyiciden. Zamanlar Unix mikrosaniye; run kimliği bayt dizisi. KeywordList için `json_each` ile `EXISTS`; Text için
  FTS5 tablosu (`executions_visibility_fts_text`, unicode61). `STARTS_WITH` hem `substr` eşitliği hem bir üst sınır aralığı
  yazar ki sütun indeksi kullanılsın. Olumsuzlanmış liste ve metin koşulları sütunu boş satırları da kapsar.
- [PostgresCatalogFilter](../../src/Seyir.Persistence.Postgres/PostgresCatalogFilter.cs#L19): KeywordList JSONB `@>`;
  Text `<sütun>_tsv IS NOT NULL AND <sütun>_tsv @@ plainto_tsquery('simple', ...)`; keyword sütunları `COLLATE "C"`,
  `STARTS_WITH` `LIKE` önekidir. Boş sütunda liste/metin koşulu `FALSE` sayılır, böylece olumsuz biçim boş satırı kapsar
  (SQLite ile aynı davranış).
- Search attribute ve seyrek sistem sütunlarının indeksleri iki store'da da kısmidir (`WHERE sütun IS NOT NULL`): olumlu
  koşullar indeks kullanır, `IS NULL` kullanamaz. Ayrıntı ve gerekçe [10-persistence.md](10-persistence.md) §5.3.
- Özel ve önceden tanımlı attribute sütunları SQLite'ta `search_attributes` JSON'undan türetilmiş `GENERATED ... VIRTUAL`
  sütunlardır ([0001_baseline.sql](../../src/Seyir.Persistence.Sqlite/Schema/0001_baseline.sql)).
- Sıra (Temporal SQL): çalışanlar önde, kapanış zamanı azalan, başlangıç azalan, run kimliği azalan
  ([SqliteCatalogStore.cs:105](../../src/Seyir.Persistence.Sqlite/SqliteCatalogStore.cs#L105)).

### 4.4 Liste ve sayım uç noktaları

[ListWorkflowExecutions](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Visibility.cs#L24): namespace
çözülür, sorgu realm'in şemasıyla çevrilir ([ParseQueryAsync](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Visibility.cs#L102)),
sayfa en çok 1000. Bilinmeyen ad hatası alınırsa şema bir kez tazelenip yeniden denenir (ad başka düğümde yeni
kaydedilmiş olabilir). Hatalar `InvalidArgument` ve `invalid query: ` önekiyle döner. `GROUP BY` listede reddedilir.
Görünürlük deposu paylaşıldığı için istek iletilmez, her düğüm yerelde yanıtlar.

Sayfa jetonu 34 bayttır: sürüm, kapanış var mı, kapanış ve başlangıç (UTC tik, büyük uçlu), run kimliği. Namespace'e bağlı
değildir (Temporal'ınki de değil).

`CountWorkflowExecutions` gruplu sayımda grup değerini Keyword payload'ı olarak döner (status için enum adı, boş grup
`binary/null`). `ScanWorkflowExecutions` List'e devreder. `GetSearchAttributes` sistem, önceden tanımlı ve ayrılmış sütun
adlarını döner; takma adlar `OperatorService.ListSearchAttributes`'tadır.

### 4.5 Catalog kaydının ne zaman ve nasıl yazıldığı

```mermaid
sequenceDiagram
    participant M as FlowMachine
    participant E as FlowEngine (yazı)
    participant Q as Cell catalog kuyruğu
    participant P as CatalogProcessor
    participant H as FlowCatalogHandler
    participant R as SearchAttributeRegistry
    participant C as ICatalogStore

    M->>M: _catalogChanged = true (başlatma, kapanış, SA/memo upsert, ...)
    E->>M: TakeChanges()
    M-->>E: PendingTask(Catalog, {realm, flowId, runId}) (veri yok)
    E->>Q: flow yazısıyla aynı transaction'da
    P->>Q: oku (ayrı döngü; bildirimden sonra CatalogLinger kadar bekler)
    P->>H: PrepareAsync(sayfanın kayıtları)
    H->>E: run başına ReadAsync (silme kaydı olanlar hariç)
    H->>C: UpsertManyAsync(henüz yazılmamış sürümler) (tek commit)
    H->>E: FindStoredAsync(kapanmış run'lar) (yazıdan sonra, tek sorgu)
    P->>H: HandleAsync(record) (task başına)
    H->>R: GetAsync(realm) (şema)
    H->>E: ReadAsync(flow, (m, version) => CatalogEntries.Of(m, version, schema))
    opt run'da şemanın tanımadığı ad var
        H->>R: RefreshAsync(realm) ve gerekirse yeniden oku
    end
    H->>C: UpsertAsync(entry) yalnızca hazırlıkta yazılmadıysa (eski sürüm yazmaz)
    opt (epoch değişti ya da run kapalı) ve son yazıdan sonra durduğu görülmedi
        H->>E: IsStoredAsync(flow)?
        H->>C: run yoksa DeleteExecutionAsync
    end
```

- **Ne zaman işaretlenir:** `FlowMachine._catalogChanged` başlatmada
  ([FlowMachine.cs:647](../../src/Seyir.Core/Flows/FlowMachine.cs#L664)), kapanışta (`Close`, L3769), search attribute
  upsert'inde (`MergeSearchAttributes`, L3072), memo değişikliğinde (`MergeMemo`, L3090), başlatma gecikmesindeki run'a
  gelen signal yürütme zamanını değiştirince (L1136), reset, rebuild, schedule durum değişiklikleri ve standalone
  activity'nin başlatma gecikmesi değişince doğru yapılır. `TakeChanges` ([FlowMachine.cs:1329](../../src/Seyir.Core/Flows/FlowMachine.cs#L1365))
  yazı başına **tek** bir catalog görevi ekler (test: `Start_and_close_each_write_one_catalog_task`).
- **Görev veri taşımaz:** işleyici run'ın o anki durumunu okur. Böylece birden çok görev birikse de son durum yazılır;
  geç işlenen eski görev `Version` sayesinde yeni kaydı ezmez.
- **Kayıt içeriği** ([CatalogEntries.Of](../../src/Seyir.Core/Flows/CatalogEntries.cs#L14)): çalışan run'da geçmiş
  uzunluğu, boyutu ve durum geçişi sayısı yazılmaz (Temporal gibi yalnızca kapanışta); `ExecutionDuration` kapanış eksi
  başlangıç (nanosaniye). Child'ın kökü zincirin en üst atasıdır. Standalone activity ve schedule için
  `TemporalNamespaceDivision` (ve schedule'da `TemporalSchedulePaused`) eklenir, kimlik sütununa activity/schedule
  kimliği yazılır, schedule'ın liste özeti memo'ya (`__temporal_schedule_info`) konur.
- **Search attribute JSON'u** ([SearchAttributeSchema.ToCatalogJson](../../src/Seyir.Core/Visibility/SearchAttributes.cs#L232)):
  değerler olayda ve durumda takma adla durur; satıra o anki eşlemeyle sütun adıyla yazılır. Datetime Unix mikrosaniye,
  KeywordList her zaman dizi. Sütunu olmayan, kaydı silinmiş ya da çözülemeyen değerler atlanır.
- **Silinen run'ı geri getirmeme** ([FlowCatalogHandler](../../src/Seyir.Core/Queues/QueueProcessors.cs#L2042)): kapanmış
  bir run'ın kaydı yazıldıktan sonra, ya da okuma ile yazı arasında cell el değiştirdiyse, run'ın hâlâ saklandığı sorulur
  (`IFlowStore.FindStoredAsync`: yalnızca varlık, durum yüklenmez); yoksa satır silinir. Sayfadaki kapanmış run'lar toplu
  yazıdan sonra tek sorguda sorulur; bu sorgu başarısız olursa görev başına sorulur. Sorunun yazıdan **sonra** olması
  zorunludur. Son yazıdan sonra durduğu bir kez görülen run, satırı yeniden yazılana kadar yeniden sorulmaz (sonraki bir
  silmenin kendi `Deleted` görevi satırı siler). Run silmede (`DeleteRunAsync`) aynı yazıda `Deleted = true` taşıyan bir catalog görevi kuyruğa girer;
  işleyici run hâlâ okunabiliyorsa dokunmaz.
- Görünürlük deposu olmayan kurulumda `DiscardCatalogHandler` görevleri işlemeden siler.
- Catalog kuyruğu dispatch ile aynı okuma sınırını kullanır ama ayrı döngüdedir: görünürlük deposu yavaşsa worker'lara iş
  dağıtımı beklemez ([04](04-cell-kuyruklar.md)).

### 4.6 Search attribute kaydı, doğrulama ve kaldırma

- **Ekleme** ([SearchAttributeRegistry.AddAsync](../../src/Seyir.Core/Visibility/SearchAttributeRegistry.cs#L132)):
  uç nokta ([OperatorServiceEndpoint.cs:20](../../src/Seyir.Features/WorkflowApi/OperatorServiceEndpoint.cs#L20)) adı
  denetler (boş değil, ≤255, ters tırnak ve kontrol karakteri yok: sorgu dilinde yazılamazdı; ayrılmış değil). Kayıt en çok
  5 denemede yapılır: mevcut eşleme ve temizlenmeyi bekleyen sütunlar okunur; aynı ad aynı tiple kayıtlıysa atlanır, başka
  tiple kayıtlıysa reddedilir; aynı ad ve tiple kaldırılıp temizlenmekte olan sütun geri alınır; yoksa tipin ilk boş
  ayrılmış sütunu (ada göre sıralı) verilir. Tip başına sütun: Keyword 10, diğerleri 3'er. `AddSearchAttributesAsync`
  hepsini birlikte ekler, eşzamanlı kayıtla çakışırsa `false` döner ve yeniden denenir; tükenirse `Unavailable`.
- **Kaldırma** ([RemoveAsync](../../src/Seyir.Core/Visibility/SearchAttributeRegistry.cs#L197)): sistem ve önceden tanımlı
  adlar reddedilir, kayıtlı olmayanlar sessizce geçilir. Kayıt silinir ve sütun aynı transaction'da "temizlenecek" diye
  işaretlenir. `NamespacePurger` (1. cell'in sahibi) sütundaki değerleri 2000'lik partilerle siler; işaret ancak değer
  kalmayınca **ve** kaldırmadan `ScrubSettle` (10 + 60 + 10 = 80 sn) geçince silinir (eski şemalı düğümler o arada sütuna
  yazmış olabilir). Temporal SQL'de sütun hemen yeniden verilir ve eski değerler yeni attribute'un sorgularına karışır;
  Seyir bunu bilinçli olarak önler.
- **Önbellek** ([SearchAttributeRegistry](../../src/Seyir.Core/Visibility/SearchAttributeRegistry.cs#L20)): realm başına
  10 sn; şemada olmayan bir ad sorulursa realm başına en çok 1 sn'de bir beklemeden yeniden okunur; iletilmiş istekte
  (`force`) her zaman. Depo okunamazsa en çok 1 dk eski şema kullanılır. En çok 10 000 realm önbellekte (dolunca hepsi
  atılır). Bu düğümde kayıt değişince nesil sayacı artar, okuma sürerken başlamış eski liste önbelleğe yazılmaz: kaydı
  yapan düğüm hemen görür.
- **Doğrulama** ([SearchAttributeSchema.Validate](../../src/Seyir.Core/Visibility/SearchAttributes.cs#L157)): en çok 100
  anahtar; sistem adı yazılamaz; kayıtsız ad `search attribute X is not defined` (run'da zaten duran, kaydı sonradan
  kaldırılmış ad yalnızca boş değerle silinebilir); değer tipe göre çözülmeli (`json/plain` ya da `binary/null`; KeywordList
  metin dizisi; diğer tiplerde tek elemanlı dizi değerin kendisi, çok elemanlı geçersiz; Int `int64`; Double sonlu;
  Datetime RFC 3339; NUL karakterli metin geçersiz çünkü PostgreSQL jsonb kabul etmez); değer başına 2 KB, toplam 40 KB
  (`SizeLimit`: komutta workflow sonlandırılır). Boş değer (`null`, `[]`, `binary/null`) upsert'te alanı siler.
- **Doğrulamanın çağrıldığı yerler:** başlatma ve signal-with-start
  ([WorkflowServiceEndpoint.cs:273](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.cs#L276)), standalone
  activity başlatma, schedule oluşturma/güncelleme (`WithTypes` ile tip metadata'sı da eklenir), turn tamamlama
  (komutlardaki adlar için şema motora verilir; `FlowMachine.InvalidSearchAttributes`,
  [FlowMachine.cs:3072](../../src/Seyir.Core/Flows/FlowMachine.cs#L3136); başka realm'e giden child'da yalnızca boyut).
- `IsReserved`: sistem adları, önceden tanımlılar, sütunsuz önceden tanımlılar (`BatcherNamespace`,
  `TemporalReportedProblems`: saklanır ama sorgulanamaz), `NamespaceId`, `Memo`, `MemoEncoding`, `VisibilityTaskKey`,
  `Temporal` ile başlayan her ad ve ayrılmış sütun adları.

### 4.7 Namespace yaşam döngüsü

```mermaid
stateDiagram-v2
    [*] --> Registered: RegisterNamespace\n(ya da default / AutoRegister)
    Registered --> Deprecated: UpdateNamespace(state) / DeprecateNamespace
    Registered --> Deleted: DeleteNamespace\n(ad -> ad-deleted-<id öneki>)
    Deprecated --> Deleted: DeleteNamespace
    Deleted --> Purged: NamespacePurger bitirdi\n(PurgedAt yazılır)
    Purged --> [*]: satır kalıcı durur,\nkimlik bir daha verilmez
    note right of Deprecated
        Yeni iş (Start, SignalWithStart) yok;
        var olan run'lar yönetilir
    end note
    note right of Deleted
        Eski ad: NamespaceNotFound
        Yeni ad: NamespaceInvalidState
        Aynı ad DeleteGrace dolana kadar
        yeniden kaydedilemez (Unavailable)
    end note
```

**Her isteğin namespace çözümü** ([RealmAsync](../../src/Seyir.Features/WorkflowApi/WorkflowServiceEndpoint.Namespaces.cs#L28)
→ [NamespaceRegistry.ResolveAsync](../../src/Seyir.Core/Realms/NamespaceRegistry.cs#L176)): boş ad `default` sayılır.
Ad bellekteki listede yoksa tablo beklemeden yeniden okunur (ad başına en çok 1 sn'de bir; başka düğümün ilettiği istekte
her zaman, `mustExist`). Hâlâ yoksa yalnızca `default`, `AutoRegister` açıkken her ad, ya da görünürlük deposu yoksa her ad
kendiliğinden kaydedilir; aksi halde `NamespaceNotFound`. Kimliği silinmiş bir namespace'e ait ad kendiliğinden yeniden
kaydedilmez (`default` dahil; yoksa ona bağlı worker'lar sessizce yeni, boş bir namespace'e yazardı). Durum denetimi:
yeni iş başlatan isteklerde yalnızca `Registered`, diğerlerinde `Registered` ya da `Deprecated`.

**Bellekteki liste** ([SnapshotAsync](../../src/Seyir.Core/Realms/NamespaceRegistry.cs#L537)): bütün kayıtlar (silinenler
dahil) ada ve kimliğe göre sözlükte. 10 sn tazeliğinde; süresi dolmuş ama 1 dk'dan genç liste beklemeden verilir, yenileme
arka planda sürer. Eşzamanlı istekler aynı okuma `Task`'ını bekler. Tek okuma 5 sn ile sınırlıdır. Depo okunamazsa en çok
1 dk eski liste kullanılır, daha eskiyse `NamespaceRegistryUnavailableException` (`Unavailable`); okuma az önce başarısız
olduysa 1 sn içinde yeniden denenmez. Bu düğümdeki her yazıdan sonra liste geçersizleştirilir (nesil sayacı; değişiklikten
önce başlamış okuma yeni isteklere verilmez).

**Kayıt** ([RegisterAsync](../../src/Seyir.Core/Realms/NamespaceRegistry.cs#L229)): ad 1–255 karakter, kontrol karakteri
yok, `temporal-system` değil. Uç nokta retention'ı zorunlu tutar (Temporal gibi); kayıt sınıfı en az 1 sa, en çok 100 yıl
ister. Kimlik addan türetilir (`RealmNames.IdOf`: adın SHA-256'sının ilk 16 baytı;
[Identity.cs:46](../../src/Seyir.Core/Identity.cs#L46)); bu kimlik silinmiş bir namespace'e aitse rastgele GUID verilir
(eski kimlik silinmiş verisine bağlı kalır). Kısa süre önce silinmiş aynı ad `NamespaceRecentlyDeletedException`
(`Unavailable`) alır: eski listeli düğümler adı hâlâ eski kimliğe çevirebilir. Global namespace reddedilir.

**Güncelleme** ([UpdateAsync](../../src/Seyir.Core/Realms/NamespaceRegistry.cs#L265)): iyimser sürümle, çakışmada güncel
kayıtla 5 kez yeniden dener. Uç nokta: açıklama ve e-posta boşsa değişmez, veri birleştirilir, yalnızca
`Registered → Deprecated` geçişine izin verilir, retention değiştirilebilir, `CustomSearchAttributeAliases` ve promote
reddedilir. `DescribeNamespace` ad ya da kimlikle; yanıtta yetenekler (`SyncUpdate`, `AsyncUpdate`,
`EagerWorkflowStart`, `WorkerHeartbeats`, standalone activity yetenekleri, `SupportsSchedules`) ve özel attribute
takma adları (sütun → ad) döner.

**Silme** ([DeleteAsync](../../src/Seyir.Core/Realms/NamespaceRegistry.cs#L295),
[OperatorServiceEndpoint.DeleteNamespace](../../src/Seyir.Features/WorkflowApi/OperatorServiceEndpoint.cs#L82)):

1. Görünürlük deposu yoksa `FailedPrecondition` (temizlik ilerlemesi o depoda tutulur).
2. Tam olarak ad ya da kimlik verilmeli. Zaten silinmişse kayıt değiştirilmeden döner. Korunan ad (`Seyir:Namespaces:Protected`,
   varsayılan `default` ve `temporal-system`) `FailedPrecondition`.
3. Kayıt `State = Deleted`, `Name = <ad>-deleted-<kimliğin ilk 5 karakteri>` (çakışırsa önek uzar), `FormerName`,
   `DeletedAt` ile yazılır; yanıtta yeni ad döner. `namespace_delete_delay` yok sayılır.
4. `node.WakeNamespacePurger()` temizlik turunu beklemeden başlatır.

**Temizlik** ([NamespacePurger](../../src/Seyir.Features/Node/NamespacePurger.cs#L26), ayrıntı [03](03-node-kume.md)):
her düğümde bir döngü. Turda (1) bütün bekleyen namespace'lerin lane'leri kapatılır (`LaneRegistry.RemoveRealm`, bkz.
[07](07-lanes-workers.md)) ve realm bu düğümün cell'lerinde kalıcı olarak kapatılır (`FlowEngine.CloseRealmAsync` →
`CellContext.CloseRealmAsync`: kira durumuna yazılır, epoch artar, sonraki sahipler devralır; kapalı realm'e yazı, okuma,
dispatch yok); (2) run'lar namespace ve cell başına en çok 20 transaction'lık adımlarla silinir, biten cell işaretlenir;
(3) 1. cell'in sahibi, bekleme süresi dolmuşsa ve bütün cell'ler bitmişse görünürlük kayıtlarını, search attribute
eşlemesini ve lane işlerini 2000'lik partilerle siler ve `PurgedAt` yazar. Bütün adımlar tekrarlanabilir.

**Açılış:** küme açılışında [EnsureDefaultAsync](../../src/Seyir.Core/Realms/NamespaceRegistry.cs#L445) `default` hiç
kaydedilmemişse kaydeder ([SeyirHost.cs:447](../../src/Seyir.Server/SeyirHost.cs#L486)); silinmişse yeniden açmaz.

### 4.8 Retention (saklama süresi)

- [NamespaceRegistry.RetentionOf](../../src/Seyir.Core/Realms/NamespaceRegistry.cs#L140) bellekteki listeden okur (depoya
  gitmez, çünkü run kapanırken yazı yolunda çağrılır). Liste henüz yüklenmediyse ya da realm bilinmiyorsa `null` döner:
  tahmin edilmez (varsayılan, daha uzun süreli bir namespace'in run'ını erken silerdi).
- Düğüm bunu motorun `MachineLimits.Retention` temsilcisine bağlar
  ([SeyirNode.cs:168](../../src/Seyir.Features/Node/SeyirNode.cs#L203)).
- Run kapanırken aynı yazıda [AddRetentionAlarm](../../src/Seyir.Core/Flows/FlowMachine.cs#L4017) `kapanış + retention`
  zamanlı bir silme alarmı kurar; retention bilinmiyorsa `UnknownRetentionRecheck` (1 sa) sonrasına.
- Alarm ateşlenince [FlowEngine.DeleteRunAsync](../../src/Seyir.Core/Flows/FlowEngine.cs#L1778) (istenmiş silme değilse)
  süreyi o anki retention ile yeniden hesaplar; dolmadıysa `NotDue` ve yeni zaman. Sonuç: retention'ın **uzatılması**
  kapanmış run'ları etkiler, **kısaltılması** etkilemez (alarm zaten daha geç kurulmuştu). Kapanış işleri (ebeveyne
  bildirim, child'lara kapanış politikası) bitmediyse `Busy`.
- Silme anında aynı yazıda görünürlük kaydını silen catalog görevi (`Deleted = true`) ve journal temizliği için alarm
  kuyruğa girer. Ayrıntı: [05](05-flow-cekirdek.md), [06](06-flow-ozellikler.md).
- `DeleteWorkflowExecution` aynı alarmı hemen kurar (`RequestDeletion`); çalışan run'ı önce sonlandırır.

## 5. Durum, invariant'lar ve eşzamanlılık

- `QueryParser` ve `VisibilityQueries` durumsuzdur (her çağrı yeni ayrıştırıcı/çözümleyici).
- **Sütun adı güvenliği:** `CatalogColumn.Name` yalnızca kod içindeki sözlüklerden gelir; takma ad bile ayrılmış sütun
  adına çevrilir. Adapter'lar sütun adını doğrudan, değerleri parametreyle yazar.
- **Catalog sürümü:** `UpsertAsync` daha eski sürümü yazmaz; görev veri taşımadığı için tekrarı zararsızdır (en az bir kez
  işlenir).
- **Silinmiş kaydın dirilmemesi:** kapanmış run ya da epoch değişimi sonrası upsert'ten sonra varlık denetimi.
- `SearchAttributeRegistry`: `ConcurrentDictionary` önbellek, nesil sözlüğü ve kısa bir `Lock` (`_sync`) yalnızca önbelleğe
  yazmayı ve geçersizleştirmeyi korur; depo çağrıları kilit dışında.
- `NamespaceRegistry`: `_snapshot` `volatile`; `_loading`, `_generation`, `_failedAt`, `_lastLoaded` `_sync` altında.
  Okumalar kilitsiz anlık görüntü üzerinden. Yazılar depoda iyimser (`Version`), çakışmada yeniden okunur. Depo yoksa
  kayıtlar bellekte `Replace` ile değiştirilir.
- **Silme bekleme süresi invariant'ı:** `DeleteGrace ≥ MinimumDeleteGrace = StaleLimit (60 sn) + LoadTimeout (5 sn) + 5 sn`.
  Daha kısası, eski listeli bir düğümün silinmiş adı temizlikten sonra eski kimliğe çevirip veri bırakmasına yol açar.
  Bütün düğümlerde aynı verilmeli (README).

## 6. Kalıcılık / diğer alanlarla sınırlar

| Ne | Nerede | Ne zaman yazılır |
| --- | --- | --- |
| Görünürlük satırı | `executions_visibility` (+ SQLite FTS5 / PostgreSQL tsvector) | Catalog kuyruğu işlenince (eşzamansız) |
| Özel attribute eşlemesi | `search_attributes` | `AddSearchAttributes` / `RemoveSearchAttributes` anında |
| Kaldırılmış sütun işaretleri | `search_attribute_scrub` | Kaldırmada; temizlik bitince silinir |
| Namespace kayıtları | `namespaces` | Kayıt/güncelleme/silme anında; `PurgedAt` temizlik sonunda |
| Namespace temizlik ilerlemesi | `ICatalogStore.MarkCellPurgedAsync` | Cell başına run'lar silinince |
| Kapalı realm listesi | Cell kira durumu (`CellState.ClosedRealms`) | `CloseRealmAsync` (epoch+1 ile kira yenilemesi; periyodik değil) |
| Şema ve namespace önbellekleri | Düğüm belleği | — |

Kim çağırır: Workflow API uç noktaları (`RealmAsync` her RPC'de), `FlowCatalogHandler` (catalog kuyruğu),
`WorkerRegistry` (sorgu ayrıştırıcısı, [07](07-lanes-workers.md)), schedule ve standalone activity listeleri
([09](09-schedule.md)), `NamespacePurger`. Port ve adapter ayrıntısı [10](10-persistence.md).

## 7. Yapılandırma ve sınırlar

| Ayar / sabit | Varsayılan | Kaynak |
| --- | --- | --- |
| `Seyir:Namespaces:AutoRegister` | `false` | Kayıtsız ad ilk kullanımda kaydedilir (geliştirme). |
| `Seyir:Namespaces:Protected` | `default,temporal-system` | Boş değer hiçbirini korumaz. |
| `Seyir:Namespaces:DeleteGrace` | 90 sn (70 sn – 1 sa) | `NamespaceRegistry.DefaultDeleteGrace`, `MinimumDeleteGrace`. |
| `Seyir:Namespaces:PurgeInterval` | 5 sn (100 ms – 10 dk) | Temizlik turu aralığı. |
| `Seyir:Testing:NamespaceDeleteGrace` | — | Yalnızca testler; alt sınırı aşar. |
| Namespace önbelleği | 10 sn / bilinmeyen ad 1 sn / bayat sınırı 1 dk / okuma 5 sn | `NamespaceRegistry` |
| Retention | en az 1 sa, varsayılan 3 gün, en çok 100 yıl | `MinRetention`, `DefaultRetention`, `ValidateRetention` |
| Ad uzunluğu | 255 | Namespace ve search attribute takma adı |
| Şema önbelleği | 10 sn / 1 sn / 1 dk, 10 000 realm | `SearchAttributeRegistry` |
| Search attribute sınırları | 100 anahtar, değer 2 KB, toplam 40 KB | `SearchAttributeLimits` |
| Ayrılmış sütunlar | Keyword 10; KeywordList, Text, Int, Double, Bool, Datetime 3'er | `VisibilityQueries.BuildPreallocated` |
| Sorgu | 32 KB, 64 düzey, 500 koşul, 1000 değer, 1000 metin kelimesi | `QueryParser` |
| Liste sayfası | en çok 1000 | `MaxVisibilityPageSize` |
| `ListNamespaces` sayfası | varsayılan 100, en çok 1000 | Namespaces uç noktası |
| Temizlik partileri | 2000 kayıt; cell başına tur başına 20 transaction; `ScrubSettle` 80 sn | `NamespacePurger` |

## 8. Testler

| Test dosyası | Kapsam |
| --- | --- |
| [tests/Seyir.Core.Tests/Visibility/VisibilityQueryTests.cs](../../tests/Seyir.Core.Tests/Visibility/VisibilityQueryTests.cs) | Temporal sorgu vakaları, hata mesajları, değer çevirisi, bölüm filtresi, aşırı büyük sorgular, süreler. |
| [tests/Seyir.Core.Tests/Visibility/TemporalQueryVectors.cs](../../tests/Seyir.Core.Tests/Visibility/TemporalQueryVectors.cs) | Temporal'ın paylaşılan sorgu çevirici vakalarından türetilmiş veri. |
| [tests/Seyir.Core.Tests/Visibility/SearchAttributeSchemaTests.cs](../../tests/Seyir.Core.Tests/Visibility/SearchAttributeSchemaTests.cs) | Sütun JSON'u, geçersiz değerler, boyut sınırları, ayrılmış adlar, upsert/child/continue-as-new doğrulaması. |
| [tests/Seyir.Core.Tests/Visibility/SearchAttributeRegistryTests.cs](../../tests/Seyir.Core.Tests/Visibility/SearchAttributeRegistryTests.cs) | Önbellek ve erken tazeleme, yarış, sütun ayırma ve yeniden kullanım, temizlenene kadar tutulan sütunlar. |
| [tests/Seyir.Core.Tests/Realms/NamespaceRegistryTests.cs](../../tests/Seyir.Core.Tests/Realms/NamespaceRegistryTests.cs) | Kimlik türetme, kayıt zorunluluğu, Deprecated, başka düğümün kaydı, bayat liste, silme ve bekleme süresi, koruma, depo yokken davranış. |
| [tests/Seyir.Core.Tests/CatalogEntriesTests.cs](../../tests/Seyir.Core.Tests/CatalogEntriesTests.cs) | Başlatma ve kapanışın birer catalog görevi yazması, child'ın kökü. |
| [tests/Seyir.Engine.Tests/NamespacePurgerTests.cs](../../tests/Seyir.Engine.Tests/NamespacePurgerTests.cs) | Düğüm başına cell temizliği, hata yalıtımı, son adımın bekleme süresinden sonra yapılması. |
| [tests/Seyir.Sdk.Tests/VisibilityTests.cs](../../tests/Seyir.Sdk.Tests/VisibilityTests.cs) | Resmî .NET SDK ile listeleme/sayım, kayıtlı search attribute'ların doğrulanıp yazılıp sorgulanması. |
| [tests/Seyir.Sdk.Tests/NamespaceTests.cs](../../tests/Seyir.Sdk.Tests/NamespaceTests.cs) | Namespace kuralları, açık namespace zorunluluğu, yetenekler, silme ve yeniden kayıt. |
| Conformance ([13](13-test-altyapi.md)) | Catalog store sözleşmesi iki adapter'da. |

Çalıştırma: `dotnet test --solution Seyir.slnx`; ör. `dotnet test tests/Seyir.Core.Tests --filter "FullyQualifiedName~Visibility"`
(bu ortamda koşturulmadı).

## 9. Değişiklik yaparken dikkat

- **Yeni sistem alanı ya da önceden tanımlı attribute:** `VisibilityQueries.SystemColumns`/`PredefinedColumns`,
  `SearchAttributeSchema.SystemAttributes` (ListSearchAttributes çıktısı), `CatalogEntry` ve `CatalogEntries.Of`, iki
  adapter'ın şeması (yeni migration adımı, expand/contract; [10](10-persistence.md)) ve filtre çevirileri birlikte.
- **Yeni operatör:** `QueryParser` (token ve kural), `Resolver.Compare`'deki tip tablosu, yeni bir `CatalogFilter` düğümü
  ve **iki** adapter'ın `Render`'ı (bilinmeyen düğüm `NotSupportedException` verir). `WorkerQuery` (bellek
  değerlendiricisi, [07](07-lanes-workers.md)) de aynı ayrıştırıcıyı kullanır.
- **Hata mesajları Temporal'la birebir:** SDK'lar ve Temporal'ın test vakaları mesaj önekine bakar; `VisibilityQueryException`
  sabitlerini değiştirmeyin.
- **`CatalogValueType` sırası kalıcıdır** (tabloda sayı olarak durur); yeni tip sona eklenir.
- **Ayrılmış sütun sayısını artırmak:** `BuildPreallocated` ve iki adapter'ın şeması (generated sütunlar, indeksler) bir
  migration ile. Yeni search attribute indeksi kısmi olmalı (`WHERE sütun IS NOT NULL`) ve yeni bir operatörün çevirisi
  sütunun NULL olmadığını gerektirmeli (katı operatör ya da açık `IS NOT NULL`); yoksa planlayıcı indeksi kullanamaz
  (`PostgresCatalogPlanTests`, `SqliteCatalogPlanTests`).
- **Catalog görevi veri taşımamalı:** işleyici durumu okur; görevle veri taşımak sürüm koruması ve tekrar güvenliğini bozar.
- **Retention'ı store'dan okumayın** yazı yolunda (`RetentionOf` bilinçli olarak bellekten).
- **`DeleteGrace`'i `MinimumDeleteGrace`'in altına indirmeyin** (yalnızca test anahtarı izinli).
- **Namespace kimliği türetmesi** (`RealmNames.IdOf`) değişirse kayıt zorunlu olmadan önce yazılmış veriler kopar.
- **Sayfa jetonu biçimi** (34 bayt, sürüm 1) değişirse sürüm baytını artırın; eski jetonlar `InvalidArgument` alır.

## 10. Bilinen eksikler

- Eski `ListOpenWorkflowExecutions` / `ListClosedWorkflowExecutions` RPC'leri yok (README "Görünürlük").
- `ORDER BY` ve `LIMIT` desteklenmez (SQL visibility gibi); `GROUP BY` yalnızca üç alanda.
- `StateTransitionCount` sorguda kabul edilir; kodda `TakeChanges` her kalıcı geçişte `Info.StateTransitionCount++` yapıyor
  ([FlowMachine.cs:1344](../../src/Seyir.Core/Flows/FlowMachine.cs#L1380)) ve `CatalogEntries.Of` kapanışta bunu yazıyor,
  ama README "Seyir durum geçişlerini saymaz, değeri her zaman boştur" diyor. README eskimiş olabilir; bu fark
  doğrulanmadı.
- `RunId` için `STARTS_WITH` ve sıralama karşılaştırmaları yok; geçersiz kimlik hiçbir run'a uymaz.
- Metin uzunlukları sınırsız (Temporal SQL'de sınırlı; README).
- Store farkları: metin araması SQLite'ta aksan duyarsız (unicode61), PostgreSQL'de aksan duyarlı ('simple'); `GROUP BY`'da
  boş grup SQLite'ta başta, PostgreSQL'de sonda.
- Olumsuzlanmış KeywordList/Text koşulları attribute'u olmayan run'ları da kapsar (Temporal PostgreSQL dışarıda bırakır).
- Namespace: çoğaltma (global namespace), arşivleme, `namespace_delete_delay` yok. Kimlik doğrulama yok (namespace ve
  workflow silme dahil; README "Güvenlik").
- Namespace silmenin sınırları (README): uzak alarm görevleri zamanları gelince atılır; başarısız yazılardan kalan
  sahipsiz journal düğümleri silinmez; run'lar sonlandırılmadan silinir, başka namespace'lerdeki child/ebeveynlere kapanış
  politikası uygulanmaz; kapalı realm listesi cell kira durumunda kalır (namespace başına 16 bayt).
- Retention: arşiv yok; saklama temizliği zamanlayıcılarla aynı cell kuyruğunda işlenir (aynı anda çok sayıda run'ın süresi
  dolarsa o cell'in timer'ları gecikebilir).
