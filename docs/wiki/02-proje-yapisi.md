# 02 — Proje yapısı, katmanlar ve build

> Bu sayfa "hangi kod nerede ve kim kime bağımlı" sorusunu cevaplar. Alanların iç işleyişi ilgili sayfalardadır.

## Özet

Seyir, "hafifletilmiş Clean Architecture" ile kurulmuş tek bir çözümdür (`Seyir.slnx`). İçte saf bir çekirdek
(`Seyir.Core`) var. Bu çekirdek veritabanı, gRPC, ASP.NET Core, logging ya da OpenTelemetry bilmez; dış dünyaya
yalnızca kendi tanımladığı **port** arayüzleriyle (`src/Seyir.Core/Ports/`) konuşur. Dış katmanlar bu port'ları
uygular (SQLite/Postgres adapter'ları) ya da çekirdeği dışarıya açar (gRPC uç noktaları). Bunların hepsini bir araya
getiren tek yer composition root olan `Seyir.Server`'dır. Kurallar derleme zamanında csproj referanslarıyla,
test zamanında da `Seyir.Architecture.Tests` ile (derlenmiş assembly referansları yansıma ile okunarak) zorlanır. Aynı proje, her kayıt türünün `RecordFormats` tablosunda olduğunu ve `src` altında `Guid.NewGuid` kullanılmadığını (kimlikler UUIDv7) da denetler ([04](04-cell-kuyruklar.md) §9, [13](13-test-altyapi.md)).

## Proje haritası

| Proje | Satır (≈) | Rol | Bağımlı olduğu projeler | Dış paketler |
| --- | --- | --- | --- | --- |
| `src/Seyir.Protocol` | (üretilen) | Temporal'ın public API proto'ları + Seyir'in kendi proto'ları. Bütün proto derlemesi **yalnızca burada** yapılır. | — | Google.Protobuf, Grpc.Core.Api, Grpc.Tools |
| `src/Seyir.Core` | 20 500 | Saf çekirdek: flow durum makinesi, motor, cell, kuyruklar, lane'ler, görünürlük sorgu dili, namespace kaydı, schedule takvimi, port'lar | Protocol | Cronos |
| `src/Seyir.Cluster` | 300 | Veritabanı tabanlı üyelik (`MembershipAgent`), consistent hashing halkası (`CellRing`) | Core | System.IO.Hashing |
| `src/Seyir.Persistence` | 300 | Adapter'ların ortak migration çatısı (`MigrationRunner`, `EmbeddedSqlSteps`) | Core | — |
| `src/Seyir.Persistence.Sqlite` | 1 900 | SQLite store adapter'ı ve şeması | Persistence | Microsoft.Data.Sqlite |
| `src/Seyir.Persistence.Postgres` | 1 800 | PostgreSQL store adapter'ı ve şeması | Persistence | Npgsql |
| `src/Seyir.Persistence.Mongo` | (yapım aşamasında) | MongoDB store adapter'ı ([17](17-mongodb.md)); henüz sunucuya bağlı değil | Persistence | MongoDB.Driver |
| `src/Seyir.Features` | 6 900 | Düğüm (`Node/`) ve Temporal gRPC uç noktaları (`WorkflowApi/`) | Core, Cluster | Grpc.AspNetCore |
| `src/Seyir.Observability` | 800 | Metrikler (`SeyirMetrics`), store'ları ölçen dekoratörler (`MeteredStores`) | Core | — (System.Diagnostics) |
| `src/Seyir.Server` | 1 200 | Composition root: yapılandırma, adapter seçimi, migration, Kestrel/gRPC, interceptor'lar, OTLP | Features, Observability, Sqlite, Postgres | Grpc.AspNetCore.HealthChecks, OpenTelemetry.* |
| `src/Seyir.Ui` | 800 + razor | Ayrı Blazor uygulaması; Seyir'e motorun içinden değil Temporal gRPC API'siyle bağlanır | Protocol | QuickGrid, MudBlazor (geçiş süresince), Grpc.Net.Client |
| `bench/Seyir.Benchmarks` | 900 | BenchmarkDotNet mikro ölçümleri (Core + Store) | Core, Observability, Sqlite, Postgres | BenchmarkDotNet, Testcontainers |
| `bench/Seyir.LoadGen` | 850 | Resmî Temporal .NET SDK'sıyla açık döngü yük üretici | — | Temporalio, M.E.Configuration.*, OTLP |
| `bench/Seyir.MemoryStore` | 1 150 | Yalnızca test: süreç içi, kalıcı olmayan store adapter'ları (sözleşme testlerinden geçer) | Core | — |
| `bench/Seyir.MemoryServer` | 30 | Yalnızca yük testi: bellek içi depolu tek düğümlü sunucu (`StoreRegistration`) | Server, MemoryStore | — |
| `tests/*` | 20 000 | Ayrıntısı [13-test-altyapi.md](13-test-altyapi.md) sayfasında | | xunit.v3, Testcontainers, Temporalio |

```mermaid
graph TD
    Protocol[Seyir.Protocol<br/>proto'lar]
    Core[Seyir.Core<br/>saf çekirdek + port'lar]
    Cluster[Seyir.Cluster<br/>üyelik, halka]
    Persistence[Seyir.Persistence<br/>migration çatısı]
    Sqlite[Seyir.Persistence.Sqlite]
    Postgres[Seyir.Persistence.Postgres]
    Mongo[Seyir.Persistence.Mongo]
    Features[Seyir.Features<br/>Node + WorkflowApi]
    Obs[Seyir.Observability]
    Server[Seyir.Server<br/>composition root]
    Ui[Seyir.Ui<br/>Blazor]

    Core --> Protocol
    Cluster --> Core
    Persistence --> Core
    Sqlite --> Persistence
    Postgres --> Persistence
    Mongo --> Persistence
    Features --> Core
    Features --> Cluster
    Obs --> Core
    Server --> Features
    Server --> Obs
    Server --> Sqlite
    Server --> Postgres
    Ui --> Protocol
    Ui -. gRPC 7233 .-> Server
```

Okların yönü "referans verir" anlamındadır. Bütün oklar içe, `Seyir.Core`'a doğru akar. `Seyir.Ui` sunucu
projelerine hiç referans vermez, onunla yalnızca ağ üzerinden konuşur.

## Katman kuralları (`tests/Seyir.Architecture.Tests/LayerRulesTests.cs`)

Bu test, derlenmiş assembly'lerin referanslarına bakar. Kurallardan biri çiğnenirse build CI'da kırılır.

| Kural | Ne demek | Test |
| --- | --- | --- |
| Çekirdek altyapı bilmez | `Seyir.Core`, Npgsql, Sqlite, MongoDB, ASP.NET Core, Grpc, Hosting, Logging ve OpenTelemetry'ye referans veremez. Seyir projelerinden yalnızca `Seyir.Protocol`'e verebilir. | `Core_has_no_infrastructure_dependencies` |
| Migration çatısı veritabanı bilmez | `Seyir.Persistence` hiçbir altyapı paketine bağlı değildir | `Persistence_abstractions_do_not_know_a_database` |
| Küme veritabanı/host bilmez | `Seyir.Cluster` | `Cluster_does_not_know_a_database_or_host` |
| Features depoya yalnızca port'lardan ulaşır | `Seyir.Features`, Npgsql/Sqlite/`Seyir.Persistence`, OpenTelemetry, Observability ya da Server'a referans veremez | `Features_reach_storage_only_through_core_ports` |
| Düğüm taşıma bilmez | `Seyir.Features.Node` isim alanındaki tiplerin alan, parametre ve dönüş tiplerinde `Grpc.*` geçemez. Taşıma hataları uç noktada çevrilir (`NodeUnavailableException` → `Unavailable`) | `Node_types_do_not_depend_on_the_transport` |
| Gözlem depo/taşıma bilmez | `Seyir.Observability` | `Observability_does_not_know_storage_or_transport` |
| Adapter'lar Features/taşıma bilmez | Sqlite, Postgres ve Mongo | `Persistence_adapters_do_not_know_features_or_transport` |
| Sunucu test depolarını içermez | `Seyir.Server`, `Seyir.MemoryStore`, `Seyir.MemoryServer` ve `Seyir.Testing`'e referans veremez; bellek deposu yalnızca `StoreRegistration` ile dışarıdan verilir | `Server_does_not_ship_test_stores` |

> **Sonuç:** Çekirdeğe log, metrik ya da trace eklemek istersen doğrudan `ILogger`/`Meter` kullanamazsın. Çekirdek
> bunun yerine olayları kendi port'larına bildirir (`Ports/NodeEvents.cs`, `Ports/FlowObserver.cs`), dış katman da
> bunları log ve metriğe bağlar (`Seyir.Server/LoggingNodeEvents.cs`, `Seyir.Observability`). Trace için çekirdekte
> yalnızca `System.Diagnostics.ActivitySource` kullanan `SeyirTracing.cs` vardır; bu BCL'de olduğu için kurala takılmaz.
> Ayrıntısı [12-host-gozlem-ui.md](12-host-gozlem-ui.md) sayfasında.

## `Seyir.Core` iç düzeni

| Klasör | İçerik | Wiki sayfası |
| --- | --- | --- |
| `Identity.cs` | `RealmId`, `FlowRef(Realm, FlowId, RunId)`, `CellId`, `Epoch`, `RealmNames`: temel kimlik tipleri | [04](04-cell-kuyruklar.md) |
| `Cells/` | `CellContext` (epoch fencing, okuma sınırları, kira), `CellRouter`, `PendingWriteTracker` | [04](04-cell-kuyruklar.md) |
| `Queues/` | Dispatch/alarm/relay/catalog kuyruk işleyicileri ve kuyruk anahtarları | [04](04-cell-kuyruklar.md) |
| `Flows/` | `FlowEngine`, `FlowMachine` (+ partial'lar), codec, journal okuyucu, relay, update, cron | [05](05-flow-cekirdek.md), [06](06-flow-ozellikler.md) |
| `Lanes/` | Task queue eşleşmesi: `Lane`, `LaneRegistry`, `FlowTaskStarter`, sticky | [07](07-lanes-workers.md) |
| `Workers/` | Worker heartbeat kayıtları (bellekte) | [07](07-lanes-workers.md) |
| `Visibility/` | Temporal sorgu dili ayrıştırıcısı, search attribute kaydı | [08](08-gorunurluk-namespace.md) |
| `Realms/` | `NamespaceRegistry` | [08](08-gorunurluk-namespace.md) |
| `Schedules/` | Temporal'dan port edilen takvim motoru | [09](09-schedule.md) |
| `Ports/` | Bütün store ve olay arayüzleri | [10](10-persistence.md) |
| `SeyirTracing.cs` | `ActivitySource` ve span adları | [12](12-host-gozlem-ui.md) |

`Seyir.Features` üç klasörden oluşur. `Node/` düğümün kendisidir (cell'leri barındırma, lane yönlendirme, namespace
temizliği; bkz. [03](03-node-kume.md)). `WorkflowApi/` gRPC servis uygulamalarıdır (bkz. [11](11-api.md)). `Diagnostics/`
yönetim servisinin teşhisidir (gözlem toplama ve kurallar; bkz. [11](11-api.md#diagnosetaskqueue-adminserviceendpointcs)).

## Proto'lar

| Yol | İçerik | Kullanım |
| --- | --- | --- |
| `protos/temporal/` | Temporal'ın public API proto'ları (MIT). Sürüm `protos/TEMPORAL_API_VERSION` dosyasında (bugün `v1.64.3`; `WorkflowService`'te 123 RPC). | `WorkflowService`, `OperatorService` sunucu taban sınıfları ve mesajları |
| `protos/googlerpc/` | `google.rpc.Status` | Zengin gRPC hata ayrıntıları (ör. `WorkflowExecutionAlreadyStartedFailure`) |
| `protos/seyir/persistence/v1/flow.proto` (506 satır) | Flow'un kalıcı kayıt biçimi (durum, step, timer, …) | Store'lara yazılan ikili kayıtlar, bkz. [10](10-persistence.md) |
| `protos/seyir/node/v1/node.proto` (294 satır) | Düğümler arası iç servis `seyir.node.v1.NodeService` | İç port, bkz. [03](03-node-kume.md), [11](11-api.md) |
| `protos/seyir/admin/v1/admin.proto` | `seyir.admin.v1.AdminService` (`DescribeCluster`, `DiagnoseTaskQueue`, `DiagnoseWorkflow`, `AnalyzeCluster`, `PreviewSchedule`, workflow kuralı RPC'leri) | UI'nin küme sayfası, task queue ve workflow teşhisi, küme darboğaz analizi, schedule formunun önizlemesi (düğüm yük örnekleri: süreç, Seyir metrikleri, Npgsql, Kestrel ve iç sinyaller); teşhis RPC'leri sınırlı ve cevapları kısa süre paylaşılır |
| `protos/seyir/wire/v1/task_token.proto` | Worker'a verilen görev jetonunun (task token) içeriği | Poll yanıtları, `Respond*` çağrıları |

Temporal proto'larını yeni bir sürüme taşımak için `eng/sync-temporal-api.sh <etiket>` kullanılır.
`Seyir.Protocol.csproj` üç `Protobuf` grubunu derler. Seyir proto'ları Temporal proto'larını import edebilir
(`AdditionalImportDirs`). Üretilen kod analiz kurallarının dışındadır (`TreatWarningsAsErrors=false`,
`AnalysisLevel=none`).

## Build ayarları

`Directory.Build.props` (bütün projeler):

- `net11.0`, `LangVersion=latest`, `Nullable=enable`, `ImplicitUsings=enable`
- **`TreatWarningsAsErrors=true`**, `AnalysisLevel=latest-recommended`, `EnforceCodeStyleInBuild=true`. Her analiz
  uyarısı build'i kırar. Bilinen açığı olan NuGet paketleri de (NU1901–NU1904) bu yüzden build'i kırar.
- `InvariantGlobalization=true`: kültüre bağlı karşılaştırma yok. Kodda `StringComparison.Ordinal` her yerde açıkça yazılır.
- Server GC + concurrent GC + `TieredPGO`
- `ManagePackageVersionsCentrally=true`: paket sürümleri yalnızca `Directory.Packages.props`'ta. csproj'larda
  `Version` yazılmaz.
- Deneme anahtarı `SeyirRuntimeAsync`: `-p:SeyirRuntimeAsync=true` .NET 11'in runtime async'ini açar (`Features`'a
  `runtime-async=on`; önizleme, durum makinesi yerine çalışma zamanı askıya alır). Varsayılan kapalı. Yük ortamında
  `SEYIR_RUNTIME_ASYNC=true` ([13](13-test-altyapi.md) §4.7).

`Directory.Build.targets`: test ve benchmark dışındaki projeler `IsAotCompatible=true` olur, yani trimming ve AOT
analizörleri açıktır. Reflection tabanlı serileştirme gibi AOT dostu olmayan kod uyarı verir, uyarı da hataya
dönüşür. Test projeleri `OutputType=Exe` olur (xunit v3) ve `Xunit` isim alanını global olarak alır.

`global.json`: SDK `11.0.100` (`rollForward: latestFeature`), test koşucusu `Microsoft.Testing.Platform`.

`.editorconfig` kod stilini belirler, `EnforceCodeStyleInBuild` da onu build'de zorlar. `resharper_*` anahtarları yalnızca Rider'ın incelemelerini ayarlar. İncelenmiş yanlış alarm en dar kapsamda kapatılır: kodda gerekçeli `// ReSharper disable once`, yalnızca bütün dosyayı ilgilendiriyorsa `.editorconfig` bölümü. Eksik `param` belgesi (CS1573) `Directory.Build.props`'ta kapalıdır.

## Çalışma zamanı topolojisi (tek bakışta)

```mermaid
graph LR
    subgraph Worker süreçleri
      SDK1[Temporal SDK worker / client]
    end
    subgraph Düğüm A
      APIA[WorkflowApi<br/>:7233]
      NodeA[SeyirNode<br/>cell'ler + lane'ler]
      IntA[NodeService<br/>:7234 iç port]
    end
    subgraph Düğüm B
      APIB[WorkflowApi<br/>:7233]
      NodeB[SeyirNode]
      IntB[NodeService<br/>:7234]
    end
    DB[(SQLite ya da PostgreSQL<br/>tek paylaşılan veritabanı)]
    UI[Seyir.Ui :8383]

    SDK1 -->|gRPC h2c| APIA
    UI -->|gRPC| APIA
    APIA --> NodeA
    NodeA -->|iletim| IntB
    IntB --> NodeB
    NodeA --> DB
    NodeB --> DB
```

Her düğüm aynı rolü üstlenir. Ayrı bir koordinasyon servisi (ZooKeeper, etcd, Orleans) yoktur: üyelik, sahiplik ve
fencing paylaşılan veritabanı üzerinden yapılır. Ayrıntılar [03-node-kume.md](03-node-kume.md) sayfasında.

## Yeni proje ya da paket eklerken dikkat

- Önce .NET'in yerleşik yapılarına, sonra resmî (Microsoft vb.) kütüphanelere bak. Yeni kütüphane ya da mimari karar
  proje sahibinin onayına tabidir.
- Paket sürümünü `Directory.Packages.props`'a ekle; csproj'da sürümsüz `PackageReference` kullan.
- `Seyir.Core`'a paket eklemek katman testini kırabilir. Altyapı paketleri yasaktır; saf kütüphanelere (Cronos gibi)
  izin vardır ama bunlar da tartışılarak eklenir.
- Yeni bir proto mesajı gerekiyorsa onu `protos/seyir/...` altına koy. Başka projede proto derleme; derleme yalnızca
  `Seyir.Protocol`'de yapılır.
- Yeni proje çözüme eklenecekse `Seyir.slnx`'e de ekle.
