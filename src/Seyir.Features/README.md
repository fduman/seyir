# Seyir.Features

Dikey dilimler. Her klasör bir Temporal API özelliği: gRPC handler + çekirdek çağrısı + store çağrısı bir arada.

- `StartWorkflow/` — Faz 1: StartWorkflowExecution (ID yeniden kullanım politikası, request ID ile idempotency).
- `PollTasks/` — Faz 1: PollWorkflowTaskQueue / PollActivityTaskQueue. Long poll gateway'deki süreç içi
  eşleştiricide bekler; süre dolunca boş yanıt döner, istemci kopunca iptal yayılır.
