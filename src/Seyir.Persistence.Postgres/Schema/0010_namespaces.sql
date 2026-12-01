-- Seyir PostgreSQL şeması, sürüm 10 (expand): kayıtlı namespace'ler (Temporal: namespaces tablosu). Kimlik ilk kayıtta
-- addan türetilir (eski veri buna bağlı), daha önce kullanılmışsa rastgeledir; silinen namespace'in satırı kalıcı
-- durur (kimliği bir daha verilmez). state: Temporal NamespaceState. Eski düğümler tabloyu kullanmaz. İdempotent.
CREATE TABLE IF NOT EXISTS namespaces (
  id           uuid        NOT NULL PRIMARY KEY,
  name         text        NOT NULL UNIQUE,
  state        smallint    NOT NULL,
  description  text        NOT NULL,
  owner_email  text        NOT NULL,
  retention_ms bigint      NOT NULL,
  data         text        NOT NULL,
  version      bigint      NOT NULL,
  created_at   timestamptz NOT NULL,
  updated_at   timestamptz NOT NULL,
  former_name  text        NULL,
  deleted_at   timestamptz NULL
);
