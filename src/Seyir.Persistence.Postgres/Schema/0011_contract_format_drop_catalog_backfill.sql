-- Seyir PostgreSQL şeması, sürüm 11 (contract): Faz 3 düğümlerinden kalan run'ları görünürlüğe tarama kaldırıldı;
-- taramanın durum tablosu (catalog_backfill) silinir. Ancak bütün canlı düğümler bu sürümü bildiğinde uygulanır
-- (eski düğümler tabloyu kullanır). İdempotent.
DROP TABLE IF EXISTS catalog_backfill;
INSERT INTO cluster_setting (name, value) VALUES ('cluster_format', '11') ON CONFLICT (name) DO UPDATE SET value = '11';
