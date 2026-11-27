-- Seyir SQLite şeması, sürüm 1 (expand). İdempotent.
CREATE TABLE IF NOT EXISTS cell_lease (
  cell_no      INTEGER PRIMARY KEY,
  epoch        INTEGER NOT NULL,
  owner_token  BLOB    NOT NULL,  -- son sahibin jetonu (16 bayt); belirsiz commit çözümü için
  state_blob   BLOB    NOT NULL,
  state_codec  INTEGER NOT NULL,
  state_ver    INTEGER NOT NULL
) STRICT;

CREATE TABLE IF NOT EXISTS cell_queue (
  cell_no      INTEGER NOT NULL,
  queue_kind   INTEGER NOT NULL,
  fire_at      INTEGER NOT NULL,
  task_no      INTEGER NOT NULL,
  payload      BLOB    NOT NULL,
  payload_codec INTEGER NOT NULL,
  payload_ver  INTEGER NOT NULL,
  PRIMARY KEY (cell_no, queue_kind, fire_at, task_no)
) STRICT, WITHOUT ROWID;

-- Journal düğümleri (Temporal: history_node). Flow transaction'ından önce yazılır; sahipsiz düğümler
-- txn_id ile elenir. event_version: çok kümeli replikasyon için ilk günden (Faz 8).
CREATE TABLE IF NOT EXISTS journal_node (
  cell_no       INTEGER NOT NULL,
  tree_id       BLOB    NOT NULL,
  branch_id     BLOB    NOT NULL,
  node_no       INTEGER NOT NULL,
  txn_no        INTEGER NOT NULL,
  prev_txn_no   INTEGER NOT NULL,
  event_version INTEGER NOT NULL,
  events        BLOB    NOT NULL,  -- Temporal HistoryEvent protobuf baytları
  events_codec  INTEGER NOT NULL,
  events_ver    INTEGER NOT NULL,
  PRIMARY KEY (cell_no, tree_id, branch_id, node_no, txn_no)
) STRICT, WITHOUT ROWID;
