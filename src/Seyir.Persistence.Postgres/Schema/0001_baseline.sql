-- Seyir PostgreSQL başlangıç şeması, sürüm 1 (expand). Sonraki değişiklikler yeni adımlarla gelir (expand; eski
-- düğümlerin kullandığı yapıyı değiştiren ya da kaldıran adım contract). İdempotent.

-- ---------------------------------------------------------------- cell'ler, kuyruklar ve journal
CREATE TABLE IF NOT EXISTS cell_lease (
  cell_no      integer  PRIMARY KEY,
  epoch        bigint   NOT NULL,
  owner_token  uuid     NOT NULL,  -- son sahibin jetonu; belirsiz commit çözümü için
  state_blob   bytea    NOT NULL,
  state_codec  smallint NOT NULL,
  state_ver    integer  NOT NULL
);
CREATE TABLE IF NOT EXISTS cell_queue (
  cell_no       integer  NOT NULL,
  queue_kind    smallint NOT NULL,
  fire_at       bigint   NOT NULL,
  task_no       bigint   NOT NULL,
  payload       bytea    NOT NULL,
  payload_codec smallint NOT NULL,
  payload_ver   integer  NOT NULL,
  PRIMARY KEY (cell_no, queue_kind, fire_at, task_no)
);

-- Journal düğümleri (Temporal: history_node). event_version çok kümeli replikasyon için ilk günden.
CREATE TABLE IF NOT EXISTS journal_node (
  cell_no       integer  NOT NULL,
  tree_id       uuid     NOT NULL,
  branch_id     uuid     NOT NULL,
  node_no       bigint   NOT NULL,
  txn_no        bigint   NOT NULL,
  prev_txn_no   bigint   NOT NULL,
  event_version bigint   NOT NULL,
  events        bytea    NOT NULL,
  events_codec  smallint NOT NULL,
  events_ver    integer  NOT NULL DEFAULT 1,
  PRIMARY KEY (cell_no, tree_id, branch_id, node_no, txn_no)
);

-- ---------------------------------------------------------------- flow çalıştırmaları
-- Bir flow ID'sinin güncel çalıştırması (Temporal: current_executions).
CREATE TABLE IF NOT EXISTS flow_current (
  cell_no            integer  NOT NULL,
  realm_id           uuid     NOT NULL,
  flow_id            text     NOT NULL,
  run_id             uuid     NOT NULL,
  create_request_id  text     NOT NULL,
  status             smallint NOT NULL,
  exec_status        smallint NOT NULL,  -- temporal.api.enums.v1.WorkflowExecutionStatus
  start_time         timestamptz NOT NULL,
  last_write_version bigint   NOT NULL,
  PRIMARY KEY (cell_no, realm_id, flow_id)
);

-- Çalıştırmanın özet durumu (Temporal: executions). state_version her yazıda bir artar (koşullu yazı).
CREATE TABLE IF NOT EXISTS flow_run (
  cell_no            integer  NOT NULL,
  realm_id           uuid     NOT NULL,
  flow_id            text     NOT NULL,
  run_id             uuid     NOT NULL,
  create_request_id  text     NOT NULL,
  status             smallint NOT NULL,
  exec_status        smallint NOT NULL,
  start_time         timestamptz NOT NULL,
  state_version      bigint   NOT NULL,
  next_entry_id      bigint   NOT NULL,
  last_write_version bigint   NOT NULL,
  info               bytea    NOT NULL,
  info_codec         smallint NOT NULL,
  info_ver           integer  NOT NULL,
  journal_tree_id    uuid     NOT NULL,  -- run'ın journal ağacı (silmede)
  PRIMARY KEY (cell_no, realm_id, flow_id, run_id)
);

-- Silinen run'ın journal ağacını başka run kullanıyor mu (reset run'ları tabanın ağacını paylaşır).
CREATE INDEX IF NOT EXISTS flow_run_by_tree ON flow_run (cell_no, journal_tree_id);

-- Çalıştırmanın haritaları tek tabloda. part_kind: 1 = step (activity), 2 = alarm (timer), 3 = subflow (child).
CREATE TABLE IF NOT EXISTS flow_part (
  cell_no    integer  NOT NULL,
  realm_id   uuid     NOT NULL,
  flow_id    text     NOT NULL,
  run_id     uuid     NOT NULL,
  part_kind  smallint NOT NULL,
  part_key   text     NOT NULL,
  data       bytea    NOT NULL,
  data_codec smallint NOT NULL,
  data_ver   integer  NOT NULL,
  PRIMARY KEY (cell_no, realm_id, flow_id, run_id, part_kind, part_key)
);

-- Henüz journal'a girmemiş gelen kayıtlar (Temporal: buffered_events). Yalnızca eklenir ya da toptan silinir.
CREATE TABLE IF NOT EXISTS flow_inbox (
  cell_no    integer  NOT NULL,
  realm_id   uuid     NOT NULL,
  flow_id    text     NOT NULL,
  run_id     uuid     NOT NULL,
  seq        bigint   NOT NULL,
  data       bytea    NOT NULL,
  data_codec smallint NOT NULL,
  data_ver   integer  NOT NULL,
  PRIMARY KEY (cell_no, realm_id, flow_id, run_id, seq)
);

-- ---------------------------------------------------------------- lane'ler (Temporal: task_queues + tasks)
-- Lane sahipliği: epoch her devralmada artar; yazılar ve silmeler bu değeri koşul olarak taşır.
CREATE TABLE IF NOT EXISTS lane_state (
  realm_id   uuid     NOT NULL,
  lane_name  text     NOT NULL,
  lane_kind  smallint NOT NULL,  -- 1 = turn (workflow task), 2 = step (activity task)
  epoch      bigint   NOT NULL,
  PRIMARY KEY (realm_id, lane_name, lane_kind)
);

-- Senkron eşleşmeyen işlerin kalıcı backlog'u.
CREATE TABLE IF NOT EXISTS lane_task (
  realm_id      uuid     NOT NULL,
  lane_name     text     NOT NULL,
  lane_kind     smallint NOT NULL,
  task_no       bigint   NOT NULL,
  payload       bytea    NOT NULL,
  payload_codec smallint NOT NULL,
  payload_ver   integer  NOT NULL,
  PRIMARY KEY (realm_id, lane_name, lane_kind, task_no)
);

-- ---------------------------------------------------------------- küme üyeliği ve ayarlar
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

-- ---------------------------------------------------------------- görünürlük (Temporal: executions_visibility)
-- Satırı catalog kuyruğunun işleyicisi run'ın durumundan yazar; version daha eski bir yazının yeniyi ezmesini
-- önler. execution_duration nanosaniye (Temporal gibi). Search attribute'lar search_attributes JSON'unda sütun adıyla
-- durur (özel attribute'ların ada eşlemesi kayıttan gelir); tipli sütunlar oradan türetilir ve indekslenir (Temporal
-- SQL'in önceden ayrılmış sütunları). Datetime attribute'ları JSON'da ve sütunda Unix mikrosaniye. Text attribute'ları
-- için tsvector sütunları ('simple' yapılandırması, GIN indeksi; attribute yoksa NULL). Keyword sütunları COLLATE "C": karşılaştırma ve sıralama
-- veritabanının yerel ayarından bağımsız bayt sırasıdır (SQLite ile aynı) ve STARTS_WITH (LIKE önek) normal indeksleri
-- kullanır.
CREATE TABLE IF NOT EXISTS executions_visibility (
  realm_id            uuid        NOT NULL,
  run_id              uuid        NOT NULL,
  version             bigint      NOT NULL,
  workflow_id         text COLLATE "C"        NOT NULL,
  workflow_type_name  text COLLATE "C"        NOT NULL,
  task_queue          text COLLATE "C"        NOT NULL,
  status              smallint    NOT NULL,  -- temporal.api.enums.v1.WorkflowExecutionStatus
  start_time          timestamptz NOT NULL,
  execution_time      timestamptz NOT NULL,
  close_time          timestamptz NULL,
  history_length      bigint      NULL,
  history_size_bytes  bigint      NULL,
  execution_duration  bigint      NULL,
  parent_workflow_id  text COLLATE "C"        NULL,
  parent_run_id       text COLLATE "C"        NULL,
  root_workflow_id    text COLLATE "C"        NOT NULL,
  root_run_id         text COLLATE "C"        NOT NULL,
  search_attributes   jsonb       NULL,
  info                bytea       NOT NULL,  -- temporal.api.workflow.v1.WorkflowExecutionInfo
  info_codec          smallint    NOT NULL,
  info_ver            integer     NOT NULL,
  TemporalChangeVersion       jsonb            GENERATED ALWAYS AS (search_attributes->'TemporalChangeVersion') STORED,
  BinaryChecksums             jsonb            GENERATED ALWAYS AS (search_attributes->'BinaryChecksums') STORED,
  BuildIds                    jsonb            GENERATED ALWAYS AS (search_attributes->'BuildIds') STORED,
  BatcherUser                 text COLLATE "C"             GENERATED ALWAYS AS (search_attributes->>'BatcherUser') STORED,
  TemporalScheduledStartTime  bigint           GENERATED ALWAYS AS ((search_attributes->>'TemporalScheduledStartTime')::bigint) STORED,
  TemporalScheduledById       text COLLATE "C"             GENERATED ALWAYS AS (search_attributes->>'TemporalScheduledById') STORED,
  TemporalSchedulePaused      boolean          GENERATED ALWAYS AS ((search_attributes->>'TemporalSchedulePaused')::boolean) STORED,
  Bool01                      boolean          GENERATED ALWAYS AS ((search_attributes->>'Bool01')::boolean) STORED,
  Bool02                      boolean          GENERATED ALWAYS AS ((search_attributes->>'Bool02')::boolean) STORED,
  Bool03                      boolean          GENERATED ALWAYS AS ((search_attributes->>'Bool03')::boolean) STORED,
  Datetime01                  bigint           GENERATED ALWAYS AS ((search_attributes->>'Datetime01')::bigint) STORED,
  Datetime02                  bigint           GENERATED ALWAYS AS ((search_attributes->>'Datetime02')::bigint) STORED,
  Datetime03                  bigint           GENERATED ALWAYS AS ((search_attributes->>'Datetime03')::bigint) STORED,
  Double01                    double precision GENERATED ALWAYS AS ((search_attributes->>'Double01')::double precision) STORED,
  Double02                    double precision GENERATED ALWAYS AS ((search_attributes->>'Double02')::double precision) STORED,
  Double03                    double precision GENERATED ALWAYS AS ((search_attributes->>'Double03')::double precision) STORED,
  Int01                       bigint           GENERATED ALWAYS AS ((search_attributes->>'Int01')::bigint) STORED,
  Int02                       bigint           GENERATED ALWAYS AS ((search_attributes->>'Int02')::bigint) STORED,
  Int03                       bigint           GENERATED ALWAYS AS ((search_attributes->>'Int03')::bigint) STORED,
  Keyword01                   text COLLATE "C"             GENERATED ALWAYS AS (search_attributes->>'Keyword01') STORED,
  Keyword02                   text COLLATE "C"             GENERATED ALWAYS AS (search_attributes->>'Keyword02') STORED,
  Keyword03                   text COLLATE "C"             GENERATED ALWAYS AS (search_attributes->>'Keyword03') STORED,
  Keyword04                   text COLLATE "C"             GENERATED ALWAYS AS (search_attributes->>'Keyword04') STORED,
  Keyword05                   text COLLATE "C"             GENERATED ALWAYS AS (search_attributes->>'Keyword05') STORED,
  Keyword06                   text COLLATE "C"             GENERATED ALWAYS AS (search_attributes->>'Keyword06') STORED,
  Keyword07                   text COLLATE "C"             GENERATED ALWAYS AS (search_attributes->>'Keyword07') STORED,
  Keyword08                   text COLLATE "C"             GENERATED ALWAYS AS (search_attributes->>'Keyword08') STORED,
  Keyword09                   text COLLATE "C"             GENERATED ALWAYS AS (search_attributes->>'Keyword09') STORED,
  Keyword10                   text COLLATE "C"             GENERATED ALWAYS AS (search_attributes->>'Keyword10') STORED,
  Text01                      text             GENERATED ALWAYS AS (search_attributes->>'Text01') STORED,
  Text02                      text             GENERATED ALWAYS AS (search_attributes->>'Text02') STORED,
  Text03                      text             GENERATED ALWAYS AS (search_attributes->>'Text03') STORED,
  KeywordList01               jsonb            GENERATED ALWAYS AS (search_attributes->'KeywordList01') STORED,
  KeywordList02               jsonb            GENERATED ALWAYS AS (search_attributes->'KeywordList02') STORED,
  KeywordList03               jsonb            GENERATED ALWAYS AS (search_attributes->'KeywordList03') STORED,
  state_transition_count      bigint           NULL,  -- Temporal: StateTransitionCount (Seyir henüz saymaz)
  TemporalNamespaceDivision   text COLLATE "C"             GENERATED ALWAYS AS (search_attributes->>'TemporalNamespaceDivision') STORED,
  Text01_tsv                  tsvector         GENERATED ALWAYS AS (to_tsvector('simple'::regconfig, search_attributes->>'Text01')) STORED,
  Text02_tsv                  tsvector         GENERATED ALWAYS AS (to_tsvector('simple'::regconfig, search_attributes->>'Text02')) STORED,
  Text03_tsv                  tsvector         GENERATED ALWAYS AS (to_tsvector('simple'::regconfig, search_attributes->>'Text03')) STORED,
  PRIMARY KEY (realm_id, run_id)
);

-- Varsayılan sıralamaya ve her satırda dolu sistem sütunlarına hizmet eden indeksler tamdır. TemporalNamespaceDivision da
-- tamdır: filtresiz her sorguya eklenen `TemporalNamespaceDivision IS NULL` koşulunu indeksten karşılar. Search attribute
-- sütunları, çoğu satırda boş olan sistem sütunları (parent_workflow_id; history_length, execution_duration ve
-- state_transition_count yalnızca kapanmış run'da dolu) ve JSONB/tsvector GIN indeksleri kısmidir (WHERE sütun IS NOT NULL):
-- değeri olmayan satır bu indekslere hiç girmez (her görünürlük yazısında ~40 indeks kaydı ve WAL'i daha az). Katı (strict)
-- bir karşılaştırma (=, <, IN, BETWEEN, LIKE, @>, @@) sütunun NULL olmadığını gerektirdiği için planlayıcı bu indeksleri
-- kullanabilir; `IS NULL` koşulu kullanamaz (o satırlar indekste yoktur).
CREATE INDEX IF NOT EXISTS vis_default ON executions_visibility (realm_id, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_workflow_id ON executions_visibility (realm_id, workflow_id, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_workflow_type ON executions_visibility (realm_id, workflow_type_name, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_status ON executions_visibility (realm_id, status, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_task_queue ON executions_visibility (realm_id, task_queue, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_execution_time ON executions_visibility (realm_id, execution_time, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_parent_workflow_id ON executions_visibility (realm_id, parent_workflow_id, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC) WHERE parent_workflow_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_root_workflow_id ON executions_visibility (realm_id, root_workflow_id, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_history_length ON executions_visibility (realm_id, history_length, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC) WHERE history_length IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_execution_duration ON executions_visibility (realm_id, execution_duration, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC) WHERE execution_duration IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_batcheruser ON executions_visibility (realm_id, BatcherUser, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC) WHERE BatcherUser IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_temporalscheduledstarttime ON executions_visibility (realm_id, TemporalScheduledStartTime, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC) WHERE TemporalScheduledStartTime IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_temporalscheduledbyid ON executions_visibility (realm_id, TemporalScheduledById, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC) WHERE TemporalScheduledById IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_temporalschedulepaused ON executions_visibility (realm_id, TemporalSchedulePaused, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC) WHERE TemporalSchedulePaused IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_bool01 ON executions_visibility (realm_id, Bool01, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC) WHERE Bool01 IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_bool02 ON executions_visibility (realm_id, Bool02, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC) WHERE Bool02 IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_bool03 ON executions_visibility (realm_id, Bool03, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC) WHERE Bool03 IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_datetime01 ON executions_visibility (realm_id, Datetime01, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC) WHERE Datetime01 IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_datetime02 ON executions_visibility (realm_id, Datetime02, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC) WHERE Datetime02 IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_datetime03 ON executions_visibility (realm_id, Datetime03, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC) WHERE Datetime03 IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_double01 ON executions_visibility (realm_id, Double01, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC) WHERE Double01 IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_double02 ON executions_visibility (realm_id, Double02, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC) WHERE Double02 IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_double03 ON executions_visibility (realm_id, Double03, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC) WHERE Double03 IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_int01 ON executions_visibility (realm_id, Int01, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC) WHERE Int01 IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_int02 ON executions_visibility (realm_id, Int02, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC) WHERE Int02 IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_int03 ON executions_visibility (realm_id, Int03, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC) WHERE Int03 IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_keyword01 ON executions_visibility (realm_id, Keyword01, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC) WHERE Keyword01 IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_keyword02 ON executions_visibility (realm_id, Keyword02, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC) WHERE Keyword02 IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_keyword03 ON executions_visibility (realm_id, Keyword03, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC) WHERE Keyword03 IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_keyword04 ON executions_visibility (realm_id, Keyword04, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC) WHERE Keyword04 IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_keyword05 ON executions_visibility (realm_id, Keyword05, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC) WHERE Keyword05 IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_keyword06 ON executions_visibility (realm_id, Keyword06, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC) WHERE Keyword06 IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_keyword07 ON executions_visibility (realm_id, Keyword07, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC) WHERE Keyword07 IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_keyword08 ON executions_visibility (realm_id, Keyword08, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC) WHERE Keyword08 IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_keyword09 ON executions_visibility (realm_id, Keyword09, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC) WHERE Keyword09 IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_keyword10 ON executions_visibility (realm_id, Keyword10, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC) WHERE Keyword10 IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_temporalchangeversion ON executions_visibility USING gin (TemporalChangeVersion jsonb_path_ops) WHERE TemporalChangeVersion IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_binarychecksums ON executions_visibility USING gin (BinaryChecksums jsonb_path_ops) WHERE BinaryChecksums IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_buildids ON executions_visibility USING gin (BuildIds jsonb_path_ops) WHERE BuildIds IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_keywordlist01 ON executions_visibility USING gin (KeywordList01 jsonb_path_ops) WHERE KeywordList01 IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_keywordlist02 ON executions_visibility USING gin (KeywordList02 jsonb_path_ops) WHERE KeywordList02 IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_keywordlist03 ON executions_visibility USING gin (KeywordList03 jsonb_path_ops) WHERE KeywordList03 IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_state_transition_count ON executions_visibility
  (realm_id, state_transition_count, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC) WHERE state_transition_count IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_temporalnamespacedivision ON executions_visibility
  (realm_id, TemporalNamespaceDivision, COALESCE(close_time, 'infinity'::timestamptz) DESC, start_time DESC, run_id DESC);

CREATE INDEX IF NOT EXISTS vis_by_text01 ON executions_visibility USING gin (Text01_tsv) WHERE Text01_tsv IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_text02 ON executions_visibility USING gin (Text02_tsv) WHERE Text02_tsv IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_text03 ON executions_visibility USING gin (Text03_tsv) WHERE Text03_tsv IS NOT NULL;

-- ---------------------------------------------------------------- özel search attribute'lar
-- Realm'lere kayıtlı takma adlar (Temporal SQL: namespace'in takma ad eşlemesi). Her takma ad tipinin önceden ayrılmış
-- bir sütununa (Keyword01 ...) eşlenir; bir sütun realm'de tek bir takma ada verilir. value_type:
-- Seyir.Core.Ports.CatalogValueType.
CREATE TABLE IF NOT EXISTS search_attributes (
  realm_id     uuid     NOT NULL,
  name         text     NOT NULL,
  column_name  text     NOT NULL,
  value_type   smallint NOT NULL,
  PRIMARY KEY (realm_id, name),
  UNIQUE (realm_id, column_name)
);

-- Kaldırılan takma adların sütunları: değerleri görünürlük kayıtlarından partilerle silinene kadar sütun yeniden
-- verilmez (yoksa eski değerler yeni takma adın sorgularına karışırdı). Aynı ad ve tiple yeniden eklenen attribute
-- sütununu geri alır (name, value_type).
CREATE TABLE IF NOT EXISTS search_attribute_scrub (
  realm_id     uuid        NOT NULL,
  column_name  text        NOT NULL,
  name         text        NOT NULL,
  value_type   smallint    NOT NULL,
  removed_at   timestamptz NOT NULL,
  PRIMARY KEY (realm_id, column_name)
);

-- ---------------------------------------------------------------- namespace'ler (Temporal: namespaces)
-- Kimlik ilk kayıtta addan türetilir, daha önce kullanılmışsa rastgeledir; silinen namespace'in satırı kalıcı durur
-- (kimliği bir daha verilmez). state: Temporal NamespaceState.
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
  deleted_at   timestamptz NULL,
  purged_at    timestamptz NULL  -- silinen namespace'in bütün kayıtları temizlendi
);

-- Silinen namespace'lerin temizlenmiş cell'leri: hepsi temizlenince görünürlük ve lane kayıtları silinir.
CREATE TABLE IF NOT EXISTS namespace_purge (
  namespace_id uuid        NOT NULL,
  cell_no      integer     NOT NULL,
  done_at      timestamptz NOT NULL,
  PRIMARY KEY (namespace_id, cell_no)
);
