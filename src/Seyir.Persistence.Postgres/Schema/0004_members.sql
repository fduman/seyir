-- Seyir PostgreSQL şeması, sürüm 4 (expand): küme üyeliği ve küme ayarları. İdempotent.

-- Üyelik (Temporal: cluster_membership). Zamanlar veritabanı saatinden (clock_timestamp); düğüm saatleri karışmaz.
CREATE TABLE IF NOT EXISTS cluster_member (
  node_id         text        NOT NULL PRIMARY KEY,
  address         text        NOT NULL,
  session_id      uuid        NOT NULL,
  session_start   bigint      NOT NULL,  -- düğüm saatiyle UTC tick: aynı adlı iki süreçten yenisini seçer
  schema_version  integer     NOT NULL,  -- düğümün bildiği en yüksek şema sürümü (küme çapında migration kapısı)
  heartbeat_at    timestamptz NOT NULL,
  expires_at      timestamptz NOT NULL   -- bundan sonra kayıt ölü sayılır
);

-- Küme kurulurken bir kez yazılan ve sonra değişmeyen ayarlar (Temporal: cluster_metadata; ör. cell sayısı).
CREATE TABLE IF NOT EXISTS cluster_setting (
  name   text NOT NULL PRIMARY KEY,
  value  text NOT NULL
);

-- Faz 1 veritabanları tek cell'le çalıştı: cell kaydı varsa cell sayısı 1 olarak sabitlenir (flow'lar yerinde kalır).
INSERT INTO cluster_setting (name, value)
SELECT 'cell_count', '1' WHERE EXISTS (SELECT 1 FROM cell_lease)
ON CONFLICT (name) DO NOTHING;
