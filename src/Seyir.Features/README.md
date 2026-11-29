# Seyir.Features

Temporal API uç noktaları ve düğüm. Uç noktalar yalnızca çekirdeği (`Seyir.Core`) ve onun store portlarını
kullanır; hangi veritabanının bağlanacağına `Seyir.Server` karar verir (mimari testle zorlanır).

- `Node/` — düğüm. Taşıma katmanını bilmez (mimari testle zorlanır): kapanırken `NodeUnavailableException`,
  sahip başka düğümdeyse `CellNotOwnedException` fırlatır; uç noktalar bunları gRPC'ye çevirir. İşletim olaylarını
  `INodeEvents` portuna bildirir.
  - `SeyirNode`: kümeye katılır, cell sayısını küme ayarlarından okur, bileşenleri kurar. Kapanışta önce cell'leri
    bırakır, sonra üyelikten ayrılır.
  - `CellController` / `CellHost`: üyelik görüntüsüne göre bu düğüme düşen cell'leri devralır, başkasına geçenleri
    bırakır. Cell kaybedilince motoru hemen geri çeker.
  - `LaneRouting`: dispatch'i lane'in sahibine teslim eder (`RoutedDispatchSink`). Üyelik değişince başka düğüme
    düşen lane'leri kapatır, kalanların sahipliğini yeniden doğrulatır, düzenli aralıklarla store'u yeniden okutur
    (`LaneController`). Diğer düğümlere çağrılar `IPeerNodes` portu üzerindendir.
- `WorkflowApi/` — gRPC.
  - `WorkflowServiceEndpoint`: Temporal `WorkflowService`'in desteklenen alt kümesi (aşağıda). Desteklenmeyen
    RPC'ler taban sınıfın `Unimplemented` yanıtını döner.
  - `PeerClients`: düğüm başına paylaşılan kanal (Grpc.Net.Client); `IPeerNodes`'u uygular.
  - `NodeServiceEndpoint`: düğümler arası iç servis (`OfferTask`, `StartTask`, `Deliver`, `OfferQuery`,
    `ReadQueryHistory`).

## Düğümler arası iletim kuralları

- Flow'a bağlı RPC'ler cell'in sahibine, poll'lar lane'in sahibine iletilir. Yönlendirme her handler'da yerel yan
  etkiden önce yapılır.
- Düğümler birbirine iç porttan (`Seyir:InternalPort`) bağlanır. İç servis ve `seyir-*` başlıkları yalnızca o porttan
  gelen isteklerde geçerlidir; SDK portundan gelen `seyir-*` başlıkları yok sayılır, iç servis çağrısı
  `PermissionDenied` döner.
- İletilen istek `seyir-forwarded-by` başlığını taşır ve bir daha iletilmez (döngü yok): alan düğüm sahip değilse
  `Unavailable` (poll'da kısa bekleyip boş yanıt) döner, istemci yeniden dener.
- Poll'un bölümünü ilk düğüm seçer ve `seyir-partition` başlığıyla taşır.
- Süre sınırı, iptal ve uygulama başlıkları korunur. Karşı düğümün hatası durum kodu ve ayrıntı trailer'larıyla
  (ör. `WorkflowExecutionAlreadyStarted`) aynen döner.
- İç servis: `OfferTask` dispatch kaydını lane sahibine teslim eder; kayıt ancak lane kabul edince silinir.
  `StartTask` işi flow sahibinde başlatır ve aynı poll kimliğiyle yeniden denenmesi idempotenttir. Sahiplik ya da
  erişilebilirlik sorunları `Unavailable` döner; dispatch bunları geçici sayar, park etmez. `Deliver` relay işini
  (dış signal/iptal, child) hedefin sahibine teslim eder; `OfferQuery` ve `ReadQueryHistory` kalıcı olmayan query
  görevlerini taşır.

## Desteklenen RPC'ler

Davranış ve sınırlar kök README'dedir.

| Grup | RPC'ler |
| --- | --- |
| Sistem | `GetSystemInfo`, `DescribeNamespace` (her namespace adı geçerlidir; realm kimliği addan türetilir) |
| Başlatma ve kontrol | `StartWorkflowExecution`, `SignalWithStartWorkflowExecution`, `SignalWorkflowExecution`, `RequestCancelWorkflowExecution`, `TerminateWorkflowExecution`, `ResetWorkflowExecution` |
| Okuma | `DescribeWorkflowExecution`, `GetWorkflowExecutionHistory` (sayfalı, long poll), `QueryWorkflow` |
| Update | `UpdateWorkflowExecution`, `PollWorkflowExecutionUpdate` |
| Workflow worker | `PollWorkflowTaskQueue`, `RespondWorkflowTaskCompleted` (yeni turn cevapta dönebilir), `RespondWorkflowTaskFailed`, `RespondQueryTaskCompleted`, `ResetStickyTaskQueue`, `ShutdownWorker` |
| Activity worker | `PollActivityTaskQueue`, `RecordActivityTaskHeartbeat`, `RespondActivityTask{Completed,Failed,Canceled}` (task token ile), `RecordActivityTaskHeartbeatById`, `RespondActivityTask{Completed,Failed,Canceled}ById` |

Diğer RPC'ler taban sınıfın `Unimplemented` yanıtını döner.
