-- Seyir SQLite şeması, sürüm 9 (expand): realm'lere kayıtlı özel search attribute'lar (Temporal SQL: namespace'in
-- takma ad eşlemesi). Her takma ad tipinin önceden ayrılmış bir sütununa (Keyword01 ...) eşlenir; bir sütun realm'de
-- tek bir takma ada verilir. value_type: Seyir.Core.Ports.CatalogValueType. Eski düğümler tabloyu kullanmaz.
CREATE TABLE IF NOT EXISTS search_attributes (
  realm_id     BLOB    NOT NULL,
  name         TEXT    NOT NULL,
  column_name  TEXT    NOT NULL,
  value_type   INTEGER NOT NULL,
  PRIMARY KEY (realm_id, name),
  UNIQUE (realm_id, column_name)
) STRICT, WITHOUT ROWID;
