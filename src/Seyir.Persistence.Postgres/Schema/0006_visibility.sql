-- Seyir PostgreSQL şeması, sürüm 6 (expand): görünürlük kayıtları (Temporal: executions_visibility). Satırı catalog
-- kuyruğunun işleyicisi run'ın durumundan yazar; version daha eski bir yazının yeniyi ezmesini önler.
-- execution_duration nanosaniye (Temporal gibi). Search attribute'lar search_attributes JSON'unda sütun adıyla durur
-- (özel attribute'ların ada eşlemesi kayıttan gelir); tipli sütunlar oradan türetilir ve indekslenir (Temporal SQL'in
-- önceden ayrılmış sütunları). Datetime attribute'ları JSON'da ve sütunda Unix mikrosaniye. İdempotent.
CREATE TABLE IF NOT EXISTS executions_visibility (
  realm_id            uuid        NOT NULL,
  run_id              uuid        NOT NULL,
  version             bigint      NOT NULL,
  workflow_id         text        NOT NULL,
  workflow_type_name  text        NOT NULL,
  task_queue          text        NOT NULL,
  status              smallint    NOT NULL,  -- temporal.api.enums.v1.WorkflowExecutionStatus
  start_time          timestamptz NOT NULL,
  execution_time      timestamptz NOT NULL,
  close_time          timestamptz NULL,
  history_length      bigint      NULL,
  history_size_bytes  bigint      NULL,
  execution_duration  bigint      NULL,
  parent_workflow_id  text        NULL,
  parent_run_id       text        NULL,
  root_workflow_id    text        NOT NULL,
  root_run_id         text        NOT NULL,
  search_attributes   jsonb       NULL,
  info                bytea       NOT NULL,  -- temporal.api.workflow.v1.WorkflowExecutionInfo
  info_codec          smallint    NOT NULL,
  info_ver            integer     NOT NULL,
  TemporalChangeVersion       jsonb            GENERATED ALWAYS AS (search_attributes->'TemporalChangeVersion') STORED,
  BinaryChecksums             jsonb            GENERATED ALWAYS AS (search_attributes->'BinaryChecksums') STORED,
  BuildIds                    jsonb            GENERATED ALWAYS AS (search_attributes->'BuildIds') STORED,
  BatcherUser                 text             GENERATED ALWAYS AS (search_attributes->>'BatcherUser') STORED,
  TemporalScheduledStartTime  bigint           GENERATED ALWAYS AS ((search_attributes->>'TemporalScheduledStartTime')::bigint) STORED,
  TemporalScheduledById       text             GENERATED ALWAYS AS (search_attributes->>'TemporalScheduledById') STORED,
  TemporalSchedulePaused      boolean          GENERATED ALWAYS AS ((search_attributes->>'TemporalSchedulePaused')::boolean) STORED,
  Bool01                      boolean          GENERATED ALWAYS AS ((search_attributes->>'Bool01')::boolean) STORED,
  Bool02                      boolean          GENERATED ALWAYS AS ((search_attributes->>'Bool02')::boolean) STORED,
  Bool03                      boolean          GENERATED ALWAYS AS ((search_attributes->>'Bool03')::boolean) STORED,
  Datetime01                  bigint           GENERATED ALWAYS AS ((search_attributes->>'Datetime01')::bigint) STORED,
  Datetime02                  bigint           GENERATED ALWAYS AS ((search_attributes->>'Datetime02')::bigint) STORED,
  Datetime03                  bigint           GENERATED ALWAYS AS ((search_attributes->>'Datetime03')::bigint) STORED,
  Double01                    double precision GENERATED ALWAYS AS ((search_attributes->>'Double01')::double precision) STORED,
  Double02                    double precision GENERATED ALWAYS AS ((search_attributes->>'Double02')::double precision) STORED,
  Double03                    double precision GENERATED ALWAYS AS ((search_attributes->>'Double03')::double precision) STORED,
  Int01                       bigint           GENERATED ALWAYS AS ((search_attributes->>'Int01')::bigint) STORED,
  Int02                       bigint           GENERATED ALWAYS AS ((search_attributes->>'Int02')::bigint) STORED,
  Int03                       bigint           GENERATED ALWAYS AS ((search_attributes->>'Int03')::bigint) STORED,
  Keyword01                   text             GENERATED ALWAYS AS (search_attributes->>'Keyword01') STORED,
  Keyword02                   text             GENERATED ALWAYS AS (search_attributes->>'Keyword02') STORED,
  Keyword03                   text             GENERATED ALWAYS AS (search_attributes->>'Keyword03') STORED,
  Keyword04                   text             GENERATED ALWAYS AS (search_attributes->>'Keyword04') STORED,
  Keyword05                   text             GENERATED ALWAYS AS (search_attributes->>'Keyword05') STORED,
  Keyword06                   text             GENERATED ALWAYS AS (search_attributes->>'Keyword06') STORED,
  Keyword07                   text             GENERATED ALWAYS AS (search_attributes->>'Keyword07') STORED,
  Keyword08                   text             GENERATED ALWAYS AS (search_attributes->>'Keyword08') STORED,
  Keyword09                   text             GENERATED ALWAYS AS (search_attributes->>'Keyword09') STORED,
  Keyword10                   text             GENERATED ALWAYS AS (search_attributes->>'Keyword10') STORED,
  Text01                      text             GENERATED ALWAYS AS (search_attributes->>'Text01') STORED,
  Text02                      text             GENERATED ALWAYS AS (search_attributes->>'Text02') STORED,
  Text03                      text             GENERATED ALWAYS AS (search_attributes->>'Text03') STORED,
  KeywordList01               jsonb            GENERATED ALWAYS AS (search_attributes->'KeywordList01') STORED,
  KeywordList02               jsonb            GENERATED ALWAYS AS (search_attributes->'KeywordList02') STORED,
  KeywordList03               jsonb            GENERATED ALWAYS AS (search_attributes->'KeywordList03') STORED,
  PRIMARY KEY (realm_id, run_id)
);

CREATE INDEX IF NOT EXISTS vis_default ON executions_visibility (realm_id, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_workflow_id ON executions_visibility (realm_id, workflow_id, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_workflow_type ON executions_visibility (realm_id, workflow_type_name, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_status ON executions_visibility (realm_id, status, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_task_queue ON executions_visibility (realm_id, task_queue, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_execution_time ON executions_visibility (realm_id, execution_time, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_parent_workflow_id ON executions_visibility (realm_id, parent_workflow_id, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_root_workflow_id ON executions_visibility (realm_id, root_workflow_id, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_history_length ON executions_visibility (realm_id, history_length, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_execution_duration ON executions_visibility (realm_id, execution_duration, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_batcheruser ON executions_visibility (realm_id, BatcherUser, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_temporalscheduledstarttime ON executions_visibility (realm_id, TemporalScheduledStartTime, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_temporalscheduledbyid ON executions_visibility (realm_id, TemporalScheduledById, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_temporalschedulepaused ON executions_visibility (realm_id, TemporalSchedulePaused, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_bool01 ON executions_visibility (realm_id, Bool01, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_bool02 ON executions_visibility (realm_id, Bool02, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_bool03 ON executions_visibility (realm_id, Bool03, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_datetime01 ON executions_visibility (realm_id, Datetime01, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_datetime02 ON executions_visibility (realm_id, Datetime02, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_datetime03 ON executions_visibility (realm_id, Datetime03, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_double01 ON executions_visibility (realm_id, Double01, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_double02 ON executions_visibility (realm_id, Double02, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_double03 ON executions_visibility (realm_id, Double03, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_int01 ON executions_visibility (realm_id, Int01, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_int02 ON executions_visibility (realm_id, Int02, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_int03 ON executions_visibility (realm_id, Int03, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_keyword01 ON executions_visibility (realm_id, Keyword01, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_keyword02 ON executions_visibility (realm_id, Keyword02, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_keyword03 ON executions_visibility (realm_id, Keyword03, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_keyword04 ON executions_visibility (realm_id, Keyword04, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_keyword05 ON executions_visibility (realm_id, Keyword05, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_keyword06 ON executions_visibility (realm_id, Keyword06, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_keyword07 ON executions_visibility (realm_id, Keyword07, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_keyword08 ON executions_visibility (realm_id, Keyword08, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_keyword09 ON executions_visibility (realm_id, Keyword09, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_keyword10 ON executions_visibility (realm_id, Keyword10, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_temporalchangeversion ON executions_visibility USING gin (TemporalChangeVersion jsonb_path_ops);
CREATE INDEX IF NOT EXISTS vis_by_binarychecksums ON executions_visibility USING gin (BinaryChecksums jsonb_path_ops);
CREATE INDEX IF NOT EXISTS vis_by_buildids ON executions_visibility USING gin (BuildIds jsonb_path_ops);
CREATE INDEX IF NOT EXISTS vis_by_keywordlist01 ON executions_visibility USING gin (KeywordList01 jsonb_path_ops);
CREATE INDEX IF NOT EXISTS vis_by_keywordlist02 ON executions_visibility USING gin (KeywordList02 jsonb_path_ops);
CREATE INDEX IF NOT EXISTS vis_by_keywordlist03 ON executions_visibility USING gin (KeywordList03 jsonb_path_ops);
