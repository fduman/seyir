-- Seyir SQLite şeması, sürüm 8 (expand): görünürlük sorgusu için eksik sütunlar ve tam metin araması.
-- state_transition_count (Temporal: StateTransitionCount; Seyir henüz saymaz, boş kalır), TemporalNamespaceDivision
-- (search attribute JSON'undan) ve Text attribute'ları için FTS5 tablosu (Temporal SQLite gibi: harici içerik, tetikleyicilerle
-- eşitlenir; unicode61, aksanlar yok sayılır). Adım transaction içinde uygulanır.
ALTER TABLE executions_visibility ADD COLUMN state_transition_count INTEGER NULL;
ALTER TABLE executions_visibility ADD COLUMN TemporalNamespaceDivision TEXT
  GENERATED ALWAYS AS (json_extract(search_attributes, '$.TemporalNamespaceDivision')) VIRTUAL;

CREATE INDEX IF NOT EXISTS vis_by_state_transition_count ON executions_visibility
  (realm_id, state_transition_count, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_temporalnamespacedivision ON executions_visibility
  (realm_id, TemporalNamespaceDivision, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC);

CREATE VIRTUAL TABLE IF NOT EXISTS executions_visibility_fts_text USING fts5 (
  Text01,
  Text02,
  Text03,
  content='executions_visibility',
  tokenize="unicode61 remove_diacritics 2"
);

CREATE TRIGGER IF NOT EXISTS executions_visibility_fts_ai AFTER INSERT ON executions_visibility
BEGIN
  INSERT INTO executions_visibility_fts_text (rowid, Text01, Text02, Text03) VALUES (NEW.rowid, NEW.Text01, NEW.Text02, NEW.Text03);
END;

CREATE TRIGGER IF NOT EXISTS executions_visibility_fts_ad AFTER DELETE ON executions_visibility
BEGIN
  INSERT INTO executions_visibility_fts_text (executions_visibility_fts_text, rowid, Text01, Text02, Text03)
    VALUES ('delete', OLD.rowid, OLD.Text01, OLD.Text02, OLD.Text03);
END;

CREATE TRIGGER IF NOT EXISTS executions_visibility_fts_au AFTER UPDATE ON executions_visibility
BEGIN
  INSERT INTO executions_visibility_fts_text (executions_visibility_fts_text, rowid, Text01, Text02, Text03)
    VALUES ('delete', OLD.rowid, OLD.Text01, OLD.Text02, OLD.Text03);
  INSERT INTO executions_visibility_fts_text (rowid, Text01, Text02, Text03) VALUES (NEW.rowid, NEW.Text01, NEW.Text02, NEW.Text03);
END;

-- Mevcut satırlar dizine.
INSERT INTO executions_visibility_fts_text (executions_visibility_fts_text) VALUES ('rebuild');
