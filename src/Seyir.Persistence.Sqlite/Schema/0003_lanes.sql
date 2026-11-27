-- Seyir SQLite şeması, sürüm 3 (expand): lane'ler (Temporal: task_queues + tasks). İdempotent.

-- Lane sahipliği: epoch her devralmada artar; yazılar ve silmeler bu değeri koşul olarak taşır.
CREATE TABLE IF NOT EXISTS lane_state (
  realm_id   BLOB    NOT NULL,
  lane_name  TEXT    NOT NULL,
  lane_kind  INTEGER NOT NULL,  -- 1 = turn (workflow task), 2 = step (activity task)
  epoch      INTEGER NOT NULL,
  PRIMARY KEY (realm_id, lane_name, lane_kind)
) STRICT, WITHOUT ROWID;

-- Senkron eşleşmeyen işlerin kalıcı backlog'u.
CREATE TABLE IF NOT EXISTS lane_task (
  realm_id      BLOB    NOT NULL,
  lane_name     TEXT    NOT NULL,
  lane_kind     INTEGER NOT NULL,
  task_no       INTEGER NOT NULL,
  payload       BLOB    NOT NULL,
  payload_codec INTEGER NOT NULL,
  payload_ver   INTEGER NOT NULL,
  PRIMARY KEY (realm_id, lane_name, lane_kind, task_no)
) STRICT, WITHOUT ROWID;
