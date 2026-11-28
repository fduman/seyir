# Seyir

.NET 11 ile yazılan, Temporal mimarisini izleyen dayanıklı iş akışı motoru. Resmî Temporal SDK'ları (Go, Java,
.NET, Python, TypeScript) Seyir'e Temporal sunucusuna bağlanır gibi bağlanır: tel protokolü Temporal'ın
`WorkflowService` gRPC API'sidir; iç adlar ve şema Seyir'e aittir.
Ayrıntılı plan: "Seyir — Faz Planı" dokümanı.

## Durum

Faz 1 (tek düğüm, tek cell, workflow + activity + timer + signal) kapanış aşamasında. Faz sonu inceleme
düzeltmeleri yazıldı; son derlenen ve testleri geçen commit `962e10c`'dir, sonrakiler macOS'ta derlenip
doğrulanacak. Faz 1 etiketi (`faz-1`) SDK kapı testleri geçince atılır.

## Katmanlar (hafifletilmiş Clean Architecture)

| Proje | Rol |
| --- | --- |
| `Seyir.Protocol` | Temporal'ın public API proto'ları (MIT) ve Seyir'in kalıcı kayıt proto'ları. `eng/sync-temporal-api.sh <etiket>` ile çekilir. |
| `Seyir.Core` | Saf çekirdek: flow durum makinesi (`FlowMachine`), motor (`FlowEngine`), cell context (epoch fencing, okuma sınırları, kira yenileme), dispatch ve alarm kuyruk işleyicileri, lane'ler (eşleşme), store ve işletim olayı portları. Altyapı paketi yok. |
| `Seyir.Persistence` | Adapter'lar arası ortak parçalar: sürüm atlayan, checksum'lı, expand/contract migration çatısı. |
| `Seyir.Persistence.Sqlite` / `.Postgres` | Store adapter'ları ve şemalar. |
| `Seyir.Cluster` | Üyelik, consistent hashing halkası (`CellRing`), cell denetleyici, yönlendirme (Faz 2). Orleans yok. |
| `Seyir.Features` | Düğüm ve Temporal API uç noktaları ([ayrıntı](src/Seyir.Features/README.md)). |
| `Seyir.Observability` | Metrikler ve trace'ler (allocation'sız TagList), OTLP. |
| `Seyir.Server` | Composition root: adapter seçimi, açılışta migration, gRPC (h2c, 7233), işletim olaylarının ILogger ve metriklere bağlanması. |
| `Seyir.Ui` | Blazor UI (Faz 4). |

## Faz 1'de desteklenen workflow komutları

`ScheduleActivityTask`, `RequestCancelActivityTask`, `StartTimer`, `CancelTimer`, `RecordMarker`,
`CompleteWorkflowExecution`, `FailWorkflowExecution`. Diğer komutlar turn'ü `FeatureDisabled` nedeniyle ve
komut adını içeren bir mesajla başarısız kılar (SDK uyarı loglar, turn yeniden denenir).

## Sınırlar

Temporal varsayılanlarıyla aynıdır ve `FlowMachineLimits` ile ayarlanır:

| Sınır | Varsayılan | Aşılınca |
| --- | --- | --- |
| Geçmiş olay sayısı / boyutu | 51 200 olay / 50 MB | Çalıştırma sonlandırılır (`WorkflowExecutionTerminated`). |
| Continue-as-new önerisi | 4 096 olay / 4 MB | `WorkflowTaskStarted.suggest_continue_as_new`. |
| Tek payload | 2 MB | Başlatma ve signal: `InvalidArgument`. Komut: çalıştırma sonlandırılır. Activity sonucu: yeniden denenmeyen sunucu hatası. |
| Çalıştırma başına signal | 10 000 | `InvalidArgument` (kalıcı; geçmiş sınırına yaklaşınca da). |
| Bekleyen activity / timer | 2 000 / 2 000 | Turn başarısız. |
| Turn sırasında bekleyen olay | 1 000 | Signal `ResourceExhausted` (geçici; istemci yeniden dener). |
| Journal düğümü | 8 MB | Tek olay sığmazsa yazı reddedilir; payload sınırı bunu önler. |

## Bilinen eksikler (Faz 1)

- Faz 2 sürüyor: düğümler üyelikle kümeye katılır ve cell'leri paylaşır (2a-2b). Düğümler arası yönlendirme (2c) ve
  dağıtık lane'ler (2d) gelene kadar bir task queue'yu birden çok düğümden poll etmek desteklenmez; cell'i başka
  düğümde olan istekler `Unavailable` döner.
- Cell sayısı küme kurulurken bir kez sabitlenir (`Seyir:CellCount`, varsayılan 16) ve sonra değiştirilemez. Faz 1
  veritabanları tek cell'de kalır.
- Activity ve workflow retry politikası yok: activity hatası doğrudan geçmişe yazılır (Faz 3). Başlatmada
  `RetryPolicy`, `CronSchedule`, `WorkflowStartDelay`, `Memo`, `SearchAttributes`, varsayılan dışı ID
  politikaları `Unimplemented` ile reddedilir; `UserMetadata`, `Priority`, `VersioningOverride` yok sayılır.
- Child workflow, continue-as-new, external signal/cancel, workflow cancel/terminate API'leri, query, update,
  Nexus yok (Faz 3).
- Sticky yürütme yok: her turn tam geçmişle gelir (SDK baştan replay eder).
- Activity heartbeat zaman aşımı uygulanmıyor; heartbeat kabul edilir ve iptal isteği bildirilir.
- Signal tekilleştirme yok: aynı request ID ile tekrarlanan signal iki kez kaydedilir (Temporal da yalnızca
  sınırlı bir pencerede tekilleştirir; Faz 3'te request ID kümesiyle).
- Görünürlük (List/Count), namespace kaydı, saklama süresi ve arşiv yok (Faz 2–5). TLS ve kimlik doğrulama Faz 2.

## Testler

- `Seyir.Core.Tests`: durum makinesi, codec, cell context (okuma sınırları, kira), journal zinciri.
- `Seyir.Engine.Tests`: motor ve eşleşme uçtan uca, gerçek SQLite store'larıyla.
- `Seyir.Persistence.Conformance`: her adapter'ın geçmesi gereken sözleşme ve migration korumaları (SQLite her
  zaman; PostgreSQL Testcontainers ile, Docker gerekir).
- `Seyir.Architecture.Tests`: katman kuralları (çekirdek altyapı bilmez, Features adapter bilmez, düğüm taşıma bilmez).
- `Seyir.Sdk.Tests`: resmî Temporal .NET SDK'sı gerçek bir Seyir sunucusunda workflow çalıştırır (tel uyumunun kanıtı).
- `bench/Seyir.Benchmarks`: BenchmarkDotNet + MemoryDiagnoser.

## Çalıştırma

```bash
dotnet test --solution Seyir.slnx              # SQLite ile, kurulum gerekmez
dotnet run --project src/Seyir.Server          # localhost:7233, Seyir:Store=sqlite varsayılan
dotnet run --project src/Seyir.Server -- --Seyir:Store=postgres --Seyir:Postgres:ConnectionString="Host=..."
dotnet run -c Release --project bench/Seyir.Benchmarks
```
