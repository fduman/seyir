-- Seyir SQLite şeması, sürüm 10 (expand): kayıtlı namespace'ler (Temporal: namespaces tablosu). Kimlik ilk kayıtta
-- addan türetilir (eski veri buna bağlı), daha önce kullanılmışsa rastgeledir; silinen namespace'in satırı kalıcı
-- durur (kimliği bir daha verilmez). state: Temporal NamespaceState. Zamanlar Unix mikrosaniye. Eski düğümler
-- tabloyu kullanmaz.
CREATE TABLE IF NOT EXISTS namespaces (
  id           BLOB    NOT NULL PRIMARY KEY,
  name         TEXT    NOT NULL UNIQUE,
  state        INTEGER NOT NULL,
  description  TEXT    NOT NULL,
  owner_email  TEXT    NOT NULL,
  retention_ms INTEGER NOT NULL,
  data         TEXT    NOT NULL,
  version      INTEGER NOT NULL,
  created_at   INTEGER NOT NULL,
  updated_at   INTEGER NOT NULL,
  former_name  TEXT    NULL,
  deleted_at   INTEGER NULL
) STRICT, WITHOUT ROWID;
