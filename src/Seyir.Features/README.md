# Seyir.Features

Temporal API uç noktaları ve düğüm. Uç noktalar yalnızca çekirdeği (`Seyir.Core`) ve onun store portlarını
kullanır; hangi veritabanının bağlanacağına `Seyir.Server` karar verir (mimari testle zorlanır).

- `Node/` — `SeyirNode`: cell'i devralır; motoru, dispatch ve alarm işleyicilerini ve lane'leri kurar, cell
  kaybedilince yeniden devralır. Taşıma katmanını bilmez: kapanırken `NodeUnavailableException` fırlatır,
  uç nokta bunu gRPC `Unavailable`'a çevirir. İşletim olaylarını `INodeEvents` portuna bildirir.
- `WorkflowApi/` — `WorkflowServiceEndpoint`: Temporal `WorkflowService`'in Faz 1 alt kümesi (aşağıda).
  Desteklenmeyen RPC'ler taban sınıfın `Unimplemented` yanıtını döner.

## Faz 1'de desteklenen RPC'ler

| RPC | Not |
| --- | --- |
| `GetSystemInfo`, `DescribeNamespace` | Her namespace adı geçerlidir (realm kimliği addan türetilir). |
| `StartWorkflowExecution` | Request ID ile idempotent. Yalnızca varsayılan ID politikaları (AllowDuplicate, Fail). |
| `SignalWorkflowExecution` | Run ID'li ya da güncel çalıştırmaya. |
| `PollWorkflowTaskQueue`, `RespondWorkflowTaskCompleted/Failed` | Sticky kuyruklar boş döner (her turn tam history ile). |
| `PollActivityTaskQueue`, `RespondActivityTaskCompleted/Failed/Canceled`, `RecordActivityTaskHeartbeat` | Task token ile. |
| `GetWorkflowExecutionHistory` | Sayfalı; `WaitNewEvent` ile kapanış olayı için long poll. |
| `ShutdownWorker` | Kabul edilir, etkisiz. |
