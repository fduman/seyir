-- Nexus endpoint kayıtları (PostgreSQL: 0006_nexus_endpoints). nexus_endpoints_version tek satırdır; her değişiklik onu
-- aynı transaction'da artırır.
CREATE TABLE nexus_endpoints (
  id           BLOB    NOT NULL PRIMARY KEY,
  name         TEXT    NOT NULL,
  version      INTEGER NOT NULL,
  data         BLOB    NOT NULL,
  data_codec   INTEGER NOT NULL,
  data_version INTEGER NOT NULL
) STRICT, WITHOUT ROWID;
CREATE UNIQUE INDEX nexus_endpoints_name ON nexus_endpoints (name);

CREATE TABLE nexus_endpoints_version (
  id      INTEGER NOT NULL PRIMARY KEY CHECK (id = 1),
  version INTEGER NOT NULL
) STRICT, WITHOUT ROWID;
INSERT INTO nexus_endpoints_version (id, version) VALUES (1, 0);
