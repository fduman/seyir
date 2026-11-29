-- Seyir PostgreSQL şeması, sürüm 8 (expand): görünürlük sorgusu için eksik sütunlar ve tam metin araması.
-- state_transition_count (Temporal: StateTransitionCount; Seyir henüz saymaz, boş kalır), TemporalNamespaceDivision
-- (search attribute JSON'undan) ve Text attribute'ları için tsvector sütunları ('simple' yapılandırması, GIN indeksi).
-- Sütunlar tek ALTER TABLE ile eklenir (tablo bir kez yeniden yazılır). WorkflowId/WorkflowType STARTS_WITH (LIKE önek)
-- için text_pattern_ops indeksleri. İndeksler adımın transaction'ında, eşzamanlı olmadan kurulur: büyük tabloda kurulum
-- süresince görünürlük yazıları bekler. İdempotent.
ALTER TABLE executions_visibility
  ADD COLUMN IF NOT EXISTS state_transition_count bigint NULL,
  ADD COLUMN IF NOT EXISTS TemporalNamespaceDivision text
    GENERATED ALWAYS AS (search_attributes->>'TemporalNamespaceDivision') STORED,
  ADD COLUMN IF NOT EXISTS Text01_tsv tsvector
    GENERATED ALWAYS AS (to_tsvector('simple'::regconfig, COALESCE(search_attributes->>'Text01', ''))) STORED,
  ADD COLUMN IF NOT EXISTS Text02_tsv tsvector
    GENERATED ALWAYS AS (to_tsvector('simple'::regconfig, COALESCE(search_attributes->>'Text02', ''))) STORED,
  ADD COLUMN IF NOT EXISTS Text03_tsv tsvector
    GENERATED ALWAYS AS (to_tsvector('simple'::regconfig, COALESCE(search_attributes->>'Text03', ''))) STORED;

CREATE INDEX IF NOT EXISTS vis_by_state_transition_count ON executions_visibility
  (realm_id, state_transition_count, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_temporalnamespacedivision ON executions_visibility
  (realm_id, TemporalNamespaceDivision, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_workflow_id_prefix ON executions_visibility (realm_id, workflow_id text_pattern_ops);
CREATE INDEX IF NOT EXISTS vis_by_workflow_type_prefix ON executions_visibility (realm_id, workflow_type_name text_pattern_ops);
CREATE INDEX IF NOT EXISTS vis_by_text01 ON executions_visibility USING gin (Text01_tsv);
CREATE INDEX IF NOT EXISTS vis_by_text02 ON executions_visibility USING gin (Text02_tsv);
CREATE INDEX IF NOT EXISTS vis_by_text03 ON executions_visibility USING gin (Text03_tsv);
