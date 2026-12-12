-- TemporalPauseInfo arama özniteliği sorgulanabilir (Temporal: visibility v1.7 add_pause_info_search_attribute). Expand:
-- eski düğümler sütunu bilmez ve yazmaz (search_attributes'tan türetilir). STORED sütun eklemek tabloyu yeniden yazar
-- (Temporal'ın adımı da öyle); indeks diğer KeywordList'ler gibi kısmi GIN'dir.
ALTER TABLE executions_visibility ADD COLUMN IF NOT EXISTS
  TemporalPauseInfo jsonb GENERATED ALWAYS AS (search_attributes->'TemporalPauseInfo') STORED;
CREATE INDEX IF NOT EXISTS vis_by_temporalpauseinfo ON executions_visibility USING gin (TemporalPauseInfo jsonb_path_ops) WHERE TemporalPauseInfo IS NOT NULL;
