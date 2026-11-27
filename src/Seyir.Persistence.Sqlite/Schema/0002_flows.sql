-- Seyir SQLite şeması, sürüm 2 (expand): flow çalıştırmaları. İdempotent.

-- Bir flow ID'sinin güncel çalıştırması (Temporal: current_executions).
CREATE TABLE IF NOT EXISTS flow_current (
  cell_no            INTEGER NOT NULL,
  realm_id           BLOB    NOT NULL,
  flow_id            TEXT    NOT NULL,
  run_id             BLOB    NOT NULL,
  create_request_id  TEXT    NOT NULL,
  status             INTEGER NOT NULL,
  exec_status        INTEGER NOT NULL,  -- temporal.api.enums.v1.WorkflowExecutionStatus
  start_time         INTEGER NOT NULL,  -- Unix ms
  last_write_version INTEGER NOT NULL,
  PRIMARY KEY (cell_no, realm_id, flow_id)
) STRICT, WITHOUT ROWID;

-- Çalıştırmanın özet durumu (Temporal: executions). state_version her yazıda bir artar (koşullu yazı).
CREATE TABLE IF NOT EXISTS flow_run (
  cell_no            INTEGER NOT NULL,
  realm_id           BLOB    NOT NULL,
  flow_id            TEXT    NOT NULL,
  run_id             BLOB    NOT NULL,
  create_request_id  TEXT    NOT NULL,
  status             INTEGER NOT NULL,
  exec_status        INTEGER NOT NULL,
  start_time         INTEGER NOT NULL,
  state_version      INTEGER NOT NULL,
  next_entry_id      INTEGER NOT NULL,
  last_write_version INTEGER NOT NULL,
  info               BLOB    NOT NULL,
  info_codec         INTEGER NOT NULL,
  info_ver           INTEGER NOT NULL,
  PRIMARY KEY (cell_no, realm_id, flow_id, run_id)
) STRICT, WITHOUT ROWID;

-- Çalıştırmanın haritaları tek tabloda (Temporal: activity/timer/child info map tabloları).
-- part_kind: 1 = step (activity), 2 = alarm (timer), 3 = subflow (child).
CREATE TABLE IF NOT EXISTS flow_part (
  cell_no    INTEGER NOT NULL,
  realm_id   BLOB    NOT NULL,
  flow_id    TEXT    NOT NULL,
  run_id     BLOB    NOT NULL,
  part_kind  INTEGER NOT NULL,
  part_key   TEXT    NOT NULL,
  data       BLOB    NOT NULL,
  data_codec INTEGER NOT NULL,
  data_ver   INTEGER NOT NULL,
  PRIMARY KEY (cell_no, realm_id, flow_id, run_id, part_kind, part_key)
) STRICT, WITHOUT ROWID;

-- Henüz journal'a girmemiş gelen kayıtlar (Temporal: buffered_events). Yalnızca eklenir ya da toptan silinir.
CREATE TABLE IF NOT EXISTS flow_inbox (
  cell_no    INTEGER NOT NULL,
  realm_id   BLOB    NOT NULL,
  flow_id    TEXT    NOT NULL,
  run_id     BLOB    NOT NULL,
  seq        INTEGER NOT NULL,
  data       BLOB    NOT NULL,
  data_codec INTEGER NOT NULL,
  data_ver   INTEGER NOT NULL,
  PRIMARY KEY (cell_no, realm_id, flow_id, run_id, seq)
) STRICT, WITHOUT ROWID;

-- Journal blob'ları da format sürümü taşır (0001'de yoktu; uygulanmış adımlar değiştirilmez).
ALTER TABLE journal_node ADD COLUMN events_ver INTEGER NOT NULL DEFAULT 1;
