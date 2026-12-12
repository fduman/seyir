-- TemporalPauseInfo arama özniteliği sorgulanabilir (Temporal: visibility v1.7 add_pause_info_search_attribute). Expand:
-- eski düğümler sütunu bilmez. VIRTUAL sütun eklemek tabloyu yeniden yazmaz; diğer KeywordList'ler gibi indekssizdir
-- (sorgu json_each ile). Adım tek transaction'da çalışır: yarıda kalırsa sütun da eklenmemiş olur.
ALTER TABLE executions_visibility ADD COLUMN
  TemporalPauseInfo TEXT GENERATED ALWAYS AS (json_extract(search_attributes, '$.TemporalPauseInfo')) VIRTUAL;
