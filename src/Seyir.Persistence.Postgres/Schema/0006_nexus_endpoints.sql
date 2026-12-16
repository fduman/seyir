-- Nexus endpoint kayıtları (Temporal: nexus_endpoints, nexus_endpoints_partition_status). Expand: eski düğümler tabloyu
-- bilmez. nexus_endpoints_version tek satırdır; her değişiklik onu aynı transaction'da artırır ve yazıları sıralar.
CREATE TABLE nexus_endpoints (
  id           uuid     PRIMARY KEY,
  name         text     NOT NULL,
  version      bigint   NOT NULL,
  data         bytea    NOT NULL,
  data_codec   smallint NOT NULL,
  data_version integer  NOT NULL
);
CREATE UNIQUE INDEX nexus_endpoints_name ON nexus_endpoints (name);

CREATE TABLE nexus_endpoints_version (
  id      smallint PRIMARY KEY CHECK (id = 1),
  version bigint   NOT NULL
);
INSERT INTO nexus_endpoints_version (id, version) VALUES (1, 0);
