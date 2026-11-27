-- Seyir PostgreSQL şeması, sürüm 2 (expand): flow çalıştırmaları. İdempotent.

-- Bir flow ID'sinin güncel çalıştırması (Temporal: current_executions).
CREATE TABLE IF NOT EXISTS flow_current (
  cell_no            integer  NOT NULL,
  realm_id           uuid     NOT NULL,
  flow_id            text     NOT NULL,
  run_id             uuid     NOT NULL,
  create_request_id  text     NOT NULL,
  status             smallint NOT NULL,
  exec_status        smallint NOT NULL,  -- temporal.api.enums.v1.WorkflowExecutionStatus
  start_time         timestamptz NOT NULL,
  last_write_version bigint   NOT NULL,
  PRIMARY KEY (cell_no, realm_id, flow_id)
);

-- Çalıştırmanın özet durumu (Temporal: executions). state_version her yazıda bir artar (koşullu yazı).
CREATE TABLE IF NOT EXISTS flow_run (
  cell_no            integer  NOT NULL,
  realm_id           uuid     NOT NULL,
  flow_id            text     NOT NULL,
  run_id             uuid     NOT NULL,
  create_request_id  text     NOT NULL,
  status             smallint NOT NULL,
  exec_status        smallint NOT NULL,
  start_time         timestamptz NOT NULL,
  state_version      bigint   NOT NULL,
  next_entry_id      bigint   NOT NULL,
  last_write_version bigint   NOT NULL,
  info               bytea    NOT NULL,
  info_codec         smallint NOT NULL,
  info_ver           integer  NOT NULL,
  PRIMARY KEY (cell_no, realm_id, flow_id, run_id)
);

-- Çalıştırmanın haritaları tek tabloda. part_kind: 1 = step (activity), 2 = alarm (timer), 3 = subflow (child).
CREATE TABLE IF NOT EXISTS flow_part (
  cell_no    integer  NOT NULL,
  realm_id   uuid     NOT NULL,
  flow_id    text     NOT NULL,
  run_id     uuid     NOT NULL,
  part_kind  smallint NOT NULL,
  part_key   text     NOT NULL,
  data       bytea    NOT NULL,
  data_codec smallint NOT NULL,
  data_ver   integer  NOT NULL,
  PRIMARY KEY (cell_no, realm_id, flow_id, run_id, part_kind, part_key)
);

-- Henüz journal'a girmemiş gelen kayıtlar (Temporal: buffered_events). Yalnızca eklenir ya da toptan silinir.
CREATE TABLE IF NOT EXISTS flow_inbox (
  cell_no    integer  NOT NULL,
  realm_id   uuid     NOT NULL,
  flow_id    text     NOT NULL,
  run_id     uuid     NOT NULL,
  seq        bigint   NOT NULL,
  data       bytea    NOT NULL,
  data_codec smallint NOT NULL,
  data_ver   integer  NOT NULL,
  PRIMARY KEY (cell_no, realm_id, flow_id, run_id, seq)
);

-- Journal blob'ları da format sürümü taşır (0001'de yoktu; uygulanmış adımlar değiştirilmez).
ALTER TABLE journal_node ADD COLUMN IF NOT EXISTS events_ver integer NOT NULL DEFAULT 1;
