-- Seyir SQLite şeması, sürüm 6 (expand): görünürlük kayıtları (Temporal: executions_visibility). Satırı catalog
-- kuyruğunun işleyicisi run'ın durumundan yazar; version daha eski bir yazının yeniyi ezmesini önler. Zamanlar Unix
-- mikrosaniye, execution_duration nanosaniye (Temporal gibi). Search attribute'lar search_attributes JSON'unda sütun
-- adıyla durur (özel attribute'ların ada eşlemesi kayıttan gelir); tipli sütunlar oradan türetilir ve indekslenir
-- (Temporal SQL'in önceden ayrılmış sütunları). Tablo STRICT değil: türetilmiş sütunlar JSON'dan gelir. İdempotent.
CREATE TABLE IF NOT EXISTS executions_visibility (
  realm_id            BLOB    NOT NULL,
  run_id              BLOB    NOT NULL,
  version             INTEGER NOT NULL,
  workflow_id         TEXT    NOT NULL,
  workflow_type_name  TEXT    NOT NULL,
  task_queue          TEXT    NOT NULL,
  status              INTEGER NOT NULL,  -- temporal.api.enums.v1.WorkflowExecutionStatus
  start_time          INTEGER NOT NULL,
  execution_time      INTEGER NOT NULL,
  close_time          INTEGER NULL,
  history_length      INTEGER NULL,
  history_size_bytes  INTEGER NULL,
  execution_duration  INTEGER NULL,
  parent_workflow_id  TEXT    NULL,
  parent_run_id       TEXT    NULL,
  root_workflow_id    TEXT    NOT NULL,
  root_run_id         TEXT    NOT NULL,
  search_attributes   TEXT    NULL,
  info                BLOB    NOT NULL,  -- temporal.api.workflow.v1.WorkflowExecutionInfo
  info_codec          INTEGER NOT NULL,
  info_ver            INTEGER NOT NULL,
  TemporalChangeVersion       TEXT    GENERATED ALWAYS AS (json_extract(search_attributes, '$.TemporalChangeVersion')) VIRTUAL,
  BinaryChecksums             TEXT    GENERATED ALWAYS AS (json_extract(search_attributes, '$.BinaryChecksums')) VIRTUAL,
  BuildIds                    TEXT    GENERATED ALWAYS AS (json_extract(search_attributes, '$.BuildIds')) VIRTUAL,
  BatcherUser                 TEXT    GENERATED ALWAYS AS (json_extract(search_attributes, '$.BatcherUser')) VIRTUAL,
  TemporalScheduledStartTime  INTEGER GENERATED ALWAYS AS (json_extract(search_attributes, '$.TemporalScheduledStartTime')) VIRTUAL,
  TemporalScheduledById       TEXT    GENERATED ALWAYS AS (json_extract(search_attributes, '$.TemporalScheduledById')) VIRTUAL,
  TemporalSchedulePaused      INTEGER GENERATED ALWAYS AS (json_extract(search_attributes, '$.TemporalSchedulePaused')) VIRTUAL,
  Bool01                      INTEGER GENERATED ALWAYS AS (json_extract(search_attributes, '$.Bool01')) VIRTUAL,
  Bool02                      INTEGER GENERATED ALWAYS AS (json_extract(search_attributes, '$.Bool02')) VIRTUAL,
  Bool03                      INTEGER GENERATED ALWAYS AS (json_extract(search_attributes, '$.Bool03')) VIRTUAL,
  Datetime01                  INTEGER GENERATED ALWAYS AS (json_extract(search_attributes, '$.Datetime01')) VIRTUAL,
  Datetime02                  INTEGER GENERATED ALWAYS AS (json_extract(search_attributes, '$.Datetime02')) VIRTUAL,
  Datetime03                  INTEGER GENERATED ALWAYS AS (json_extract(search_attributes, '$.Datetime03')) VIRTUAL,
  Double01                    REAL    GENERATED ALWAYS AS (json_extract(search_attributes, '$.Double01')) VIRTUAL,
  Double02                    REAL    GENERATED ALWAYS AS (json_extract(search_attributes, '$.Double02')) VIRTUAL,
  Double03                    REAL    GENERATED ALWAYS AS (json_extract(search_attributes, '$.Double03')) VIRTUAL,
  Int01                       INTEGER GENERATED ALWAYS AS (json_extract(search_attributes, '$.Int01')) VIRTUAL,
  Int02                       INTEGER GENERATED ALWAYS AS (json_extract(search_attributes, '$.Int02')) VIRTUAL,
  Int03                       INTEGER GENERATED ALWAYS AS (json_extract(search_attributes, '$.Int03')) VIRTUAL,
  Keyword01                   TEXT    GENERATED ALWAYS AS (json_extract(search_attributes, '$.Keyword01')) VIRTUAL,
  Keyword02                   TEXT    GENERATED ALWAYS AS (json_extract(search_attributes, '$.Keyword02')) VIRTUAL,
  Keyword03                   TEXT    GENERATED ALWAYS AS (json_extract(search_attributes, '$.Keyword03')) VIRTUAL,
  Keyword04                   TEXT    GENERATED ALWAYS AS (json_extract(search_attributes, '$.Keyword04')) VIRTUAL,
  Keyword05                   TEXT    GENERATED ALWAYS AS (json_extract(search_attributes, '$.Keyword05')) VIRTUAL,
  Keyword06                   TEXT    GENERATED ALWAYS AS (json_extract(search_attributes, '$.Keyword06')) VIRTUAL,
  Keyword07                   TEXT    GENERATED ALWAYS AS (json_extract(search_attributes, '$.Keyword07')) VIRTUAL,
  Keyword08                   TEXT    GENERATED ALWAYS AS (json_extract(search_attributes, '$.Keyword08')) VIRTUAL,
  Keyword09                   TEXT    GENERATED ALWAYS AS (json_extract(search_attributes, '$.Keyword09')) VIRTUAL,
  Keyword10                   TEXT    GENERATED ALWAYS AS (json_extract(search_attributes, '$.Keyword10')) VIRTUAL,
  Text01                      TEXT    GENERATED ALWAYS AS (json_extract(search_attributes, '$.Text01')) VIRTUAL,
  Text02                      TEXT    GENERATED ALWAYS AS (json_extract(search_attributes, '$.Text02')) VIRTUAL,
  Text03                      TEXT    GENERATED ALWAYS AS (json_extract(search_attributes, '$.Text03')) VIRTUAL,
  KeywordList01               TEXT    GENERATED ALWAYS AS (json_extract(search_attributes, '$.KeywordList01')) VIRTUAL,
  KeywordList02               TEXT    GENERATED ALWAYS AS (json_extract(search_attributes, '$.KeywordList02')) VIRTUAL,
  KeywordList03               TEXT    GENERATED ALWAYS AS (json_extract(search_attributes, '$.KeywordList03')) VIRTUAL,
  PRIMARY KEY (realm_id, run_id)
);

CREATE INDEX IF NOT EXISTS vis_default ON executions_visibility (realm_id, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_workflow_id ON executions_visibility (realm_id, workflow_id, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_workflow_type ON executions_visibility (realm_id, workflow_type_name, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_status ON executions_visibility (realm_id, status, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_task_queue ON executions_visibility (realm_id, task_queue, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_execution_time ON executions_visibility (realm_id, execution_time, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_parent_workflow_id ON executions_visibility (realm_id, parent_workflow_id, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_root_workflow_id ON executions_visibility (realm_id, root_workflow_id, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_history_length ON executions_visibility (realm_id, history_length, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_execution_duration ON executions_visibility (realm_id, execution_duration, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_batcheruser ON executions_visibility (realm_id, BatcherUser, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_temporalscheduledstarttime ON executions_visibility (realm_id, TemporalScheduledStartTime, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_temporalscheduledbyid ON executions_visibility (realm_id, TemporalScheduledById, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_temporalschedulepaused ON executions_visibility (realm_id, TemporalSchedulePaused, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_bool01 ON executions_visibility (realm_id, Bool01, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_bool02 ON executions_visibility (realm_id, Bool02, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_bool03 ON executions_visibility (realm_id, Bool03, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_datetime01 ON executions_visibility (realm_id, Datetime01, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_datetime02 ON executions_visibility (realm_id, Datetime02, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_datetime03 ON executions_visibility (realm_id, Datetime03, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_double01 ON executions_visibility (realm_id, Double01, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_double02 ON executions_visibility (realm_id, Double02, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_double03 ON executions_visibility (realm_id, Double03, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_int01 ON executions_visibility (realm_id, Int01, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_int02 ON executions_visibility (realm_id, Int02, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_int03 ON executions_visibility (realm_id, Int03, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_keyword01 ON executions_visibility (realm_id, Keyword01, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_keyword02 ON executions_visibility (realm_id, Keyword02, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_keyword03 ON executions_visibility (realm_id, Keyword03, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_keyword04 ON executions_visibility (realm_id, Keyword04, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_keyword05 ON executions_visibility (realm_id, Keyword05, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_keyword06 ON executions_visibility (realm_id, Keyword06, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_keyword07 ON executions_visibility (realm_id, Keyword07, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_keyword08 ON executions_visibility (realm_id, Keyword08, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_keyword09 ON executions_visibility (realm_id, Keyword09, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_keyword10 ON executions_visibility (realm_id, Keyword10, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC);
