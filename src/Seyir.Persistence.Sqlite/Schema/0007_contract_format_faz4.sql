-- Seyir SQLite şeması, sürüm 7 (contract): Faz 4 küme biçimi. Ancak bütün canlı düğümler bu sürümü bildiğinde uygulanır:
-- ondan sonra her yazı catalog görevi üretir. Yükseltmeden önceki ve yükseltme sırasında eski düğümlerde değişen
-- run'lar, biçim geldikten sonra her cell'de bir kez taranarak görünürlüğe yazılır (catalog_backfill: taraması biten
-- cell'ler). İdempotent.
CREATE TABLE IF NOT EXISTS catalog_backfill (
  cell_no  INTEGER PRIMARY KEY,
  done_at  INTEGER NOT NULL  -- Unix ms
) STRICT;
INSERT INTO cluster_setting (name, value) VALUES ('cluster_format', '7') ON CONFLICT (name) DO UPDATE SET value = '7';
