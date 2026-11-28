-- Seyir SQLite şeması, sürüm 4 (expand): küme üyeliği ve küme ayarları. İdempotent.

-- Üyelik (Temporal: cluster_membership). Zamanlar store'un saatinden (UTC tick); düğüm saatleri karışmaz.
CREATE TABLE IF NOT EXISTS cluster_member (
  node_id         TEXT    NOT NULL PRIMARY KEY,
  address         TEXT    NOT NULL,
  session_id      BLOB    NOT NULL,
  session_start   INTEGER NOT NULL,  -- düğüm saatiyle UTC tick: aynı adlı iki süreçten yenisini seçer
  schema_version  INTEGER NOT NULL,  -- düğümün bildiği en yüksek şema sürümü (küme çapında migration kapısı)
  heartbeat_at    INTEGER NOT NULL,
  expires_at      INTEGER NOT NULL   -- bundan sonra kayıt ölü sayılır
) STRICT, WITHOUT ROWID;

-- Küme kurulurken bir kez yazılan ve sonra değişmeyen ayarlar (Temporal: cluster_metadata; ör. cell sayısı).
CREATE TABLE IF NOT EXISTS cluster_setting (
  name   TEXT NOT NULL PRIMARY KEY,
  value  TEXT NOT NULL
) STRICT, WITHOUT ROWID;

-- Faz 1 veritabanları tek cell'le çalıştı: cell kaydı varsa cell sayısı 1 olarak sabitlenir (flow'lar yerinde kalır).
INSERT INTO cluster_setting (name, value)
SELECT 'cell_count', '1' WHERE EXISTS (SELECT 1 FROM cell_lease)
ON CONFLICT (name) DO NOTHING;
