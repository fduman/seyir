-- Seyir SQLite başlangıç şeması, sürüm 1 (expand). Sonraki değişiklikler yeni adımlarla gelir (expand; eski
-- düğümlerin kullandığı yapıyı değiştiren ya da kaldıran adım contract). İdempotent.

-- ---------------------------------------------------------------- cell'ler, kuyruklar ve journal
CREATE TABLE IF NOT EXISTS cell_lease (
  cell_no      INTEGER PRIMARY KEY,
  epoch        INTEGER NOT NULL,
  owner_token  BLOB    NOT NULL,  -- son sahibin jetonu (16 bayt); belirsiz commit çözümü için
  state_blob   BLOB    NOT NULL,
  state_codec  INTEGER NOT NULL,
  state_ver    INTEGER NOT NULL
) STRICT;

CREATE TABLE IF NOT EXISTS cell_queue (
  cell_no      INTEGER NOT NULL,
  queue_kind   INTEGER NOT NULL,
  fire_at      INTEGER NOT NULL,
  task_no      INTEGER NOT NULL,
  payload      BLOB    NOT NULL,
  payload_codec INTEGER NOT NULL,
  payload_ver  INTEGER NOT NULL,
  PRIMARY KEY (cell_no, queue_kind, fire_at, task_no)
) STRICT, WITHOUT ROWID;

-- Journal düğümleri (Temporal: history_node). Flow transaction'ından önce yazılır; sahipsiz düğümler
-- txn_id ile elenir. event_version: çok kümeli replikasyon için ilk günden.
CREATE TABLE IF NOT EXISTS journal_node (
  cell_no       INTEGER NOT NULL,
  tree_id       BLOB    NOT NULL,
  branch_id     BLOB    NOT NULL,
  node_no       INTEGER NOT NULL,
  txn_no        INTEGER NOT NULL,
  prev_txn_no   INTEGER NOT NULL,
  event_version INTEGER NOT NULL,
  events        BLOB    NOT NULL,  -- Temporal HistoryEvent protobuf baytları
  events_codec  INTEGER NOT NULL,
  events_ver    INTEGER NOT NULL DEFAULT 1,
  PRIMARY KEY (cell_no, tree_id, branch_id, node_no, txn_no)
) STRICT, WITHOUT ROWID;

-- ---------------------------------------------------------------- flow çalıştırmaları
-- Bir flow ID'sinin güncel çalıştırması (Temporal: current_executions).
CREATE TABLE IF NOT EXISTS flow_current (
  cell_no            INTEGER NOT NULL,
  realm_id           BLOB    NOT NULL,
  flow_id            TEXT    NOT NULL,
  run_id             BLOB    NOT NULL,
  create_request_id  TEXT    NOT NULL,
  status             INTEGER NOT NULL,
  exec_status        INTEGER NOT NULL,  -- temporal.api.enums.v1.WorkflowExecutionStatus
  start_time         INTEGER NOT NULL,  -- Unix ms
  last_write_version INTEGER NOT NULL,
  PRIMARY KEY (cell_no, realm_id, flow_id)
) STRICT, WITHOUT ROWID;

-- Çalıştırmanın özet durumu (Temporal: executions). state_version her yazıda bir artar (koşullu yazı).
CREATE TABLE IF NOT EXISTS flow_run (
  cell_no            INTEGER NOT NULL,
  realm_id           BLOB    NOT NULL,
  flow_id            TEXT    NOT NULL,
  run_id             BLOB    NOT NULL,
  create_request_id  TEXT    NOT NULL,
  status             INTEGER NOT NULL,
  exec_status        INTEGER NOT NULL,
  start_time         INTEGER NOT NULL,
  state_version      INTEGER NOT NULL,
  next_entry_id      INTEGER NOT NULL,
  last_write_version INTEGER NOT NULL,
  info               BLOB    NOT NULL,
  info_codec         INTEGER NOT NULL,
  info_ver           INTEGER NOT NULL,
  journal_tree_id    BLOB    NOT NULL,  -- run'ın journal ağacı (silmede)
  PRIMARY KEY (cell_no, realm_id, flow_id, run_id)
) STRICT, WITHOUT ROWID;

-- Silinen run'ın journal ağacını başka run kullanıyor mu (reset run'ları tabanın ağacını paylaşır).
CREATE INDEX IF NOT EXISTS flow_run_by_tree ON flow_run (cell_no, journal_tree_id);

-- Çalıştırmanın haritaları tek tabloda (Temporal: activity/timer/child info map tabloları).
-- part_kind: 1 = step (activity), 2 = alarm (timer), 3 = subflow (child).
CREATE TABLE IF NOT EXISTS flow_part (
  cell_no    INTEGER NOT NULL,
  realm_id   BLOB    NOT NULL,
  flow_id    TEXT    NOT NULL,
  run_id     BLOB    NOT NULL,
  part_kind  INTEGER NOT NULL,
  part_key   TEXT    NOT NULL,
  data       BLOB    NOT NULL,
  data_codec INTEGER NOT NULL,
  data_ver   INTEGER NOT NULL,
  PRIMARY KEY (cell_no, realm_id, flow_id, run_id, part_kind, part_key)
) STRICT, WITHOUT ROWID;

-- Henüz journal'a girmemiş gelen kayıtlar (Temporal: buffered_events). Yalnızca eklenir ya da toptan silinir.
CREATE TABLE IF NOT EXISTS flow_inbox (
  cell_no    INTEGER NOT NULL,
  realm_id   BLOB    NOT NULL,
  flow_id    TEXT    NOT NULL,
  run_id     BLOB    NOT NULL,
  seq        INTEGER NOT NULL,
  data       BLOB    NOT NULL,
  data_codec INTEGER NOT NULL,
  data_ver   INTEGER NOT NULL,
  PRIMARY KEY (cell_no, realm_id, flow_id, run_id, seq)
) STRICT, WITHOUT ROWID;

-- ---------------------------------------------------------------- lane'ler (Temporal: task_queues + tasks)
-- Lane sahipliği: epoch her devralmada artar; yazılar ve silmeler bu değeri koşul olarak taşır.
CREATE TABLE IF NOT EXISTS lane_state (
  realm_id   BLOB    NOT NULL,
  lane_name  TEXT    NOT NULL,
  lane_kind  INTEGER NOT NULL,  -- 1 = turn (workflow task), 2 = step (activity task)
  epoch      INTEGER NOT NULL,
  PRIMARY KEY (realm_id, lane_name, lane_kind)
) STRICT, WITHOUT ROWID;

-- Senkron eşleşmeyen işlerin kalıcı backlog'u.
CREATE TABLE IF NOT EXISTS lane_task (
  realm_id      BLOB    NOT NULL,
  lane_name     TEXT    NOT NULL,
  lane_kind     INTEGER NOT NULL,
  task_no       INTEGER NOT NULL,
  payload       BLOB    NOT NULL,
  payload_codec INTEGER NOT NULL,
  payload_ver   INTEGER NOT NULL,
  PRIMARY KEY (realm_id, lane_name, lane_kind, task_no)
) STRICT, WITHOUT ROWID;

-- ---------------------------------------------------------------- küme üyeliği ve ayarlar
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

-- ---------------------------------------------------------------- görünürlük (Temporal: executions_visibility)
-- Satırı catalog kuyruğunun işleyicisi run'ın durumundan yazar; version daha eski bir yazının yeniyi ezmesini
-- önler. Zamanlar Unix mikrosaniye, execution_duration nanosaniye (Temporal gibi). Search attribute'lar
-- search_attributes JSON'unda sütun adıyla durur (özel attribute'ların ada eşlemesi kayıttan gelir); tipli sütunlar
-- oradan türetilir ve indekslenir (Temporal SQL'in önceden ayrılmış sütunları). Tablo STRICT değil: türetilmiş
-- sütunlar JSON'dan gelir.
CREATE TABLE IF NOT EXISTS executions_visibility (
  -- Açık rowid: FTS dizini satırlara bununla bağlanır ve VACUUM onu yeniden numaralamaz (örtük rowid'i numaralayabilir).
  id                  INTEGER PRIMARY KEY,
  realm_id            BLOB    NOT NULL,
  run_id              BLOB    NOT NULL,
  version             INTEGER NOT NULL,
  workflow_id         TEXT    NOT NULL,
  workflow_type_name  TEXT    NOT NULL,
  task_queue          TEXT    NOT NULL,
  status              INTEGER NOT NULL,  -- temporal.api.enums.v1.WorkflowExecutionStatus
  start_time          INTEGER NOT NULL,
  execution_time      INTEGER NOT NULL,
  close_time          INTEGER NULL,
  history_length      INTEGER NULL,
  history_size_bytes  INTEGER NULL,
  execution_duration  INTEGER NULL,
  parent_workflow_id  TEXT    NULL,
  parent_run_id       TEXT    NULL,
  root_workflow_id    TEXT    NOT NULL,
  root_run_id         TEXT    NOT NULL,
  search_attributes   TEXT    NULL,
  info                BLOB    NOT NULL,  -- temporal.api.workflow.v1.WorkflowExecutionInfo
  info_codec          INTEGER NOT NULL,
  info_ver            INTEGER NOT NULL,
  TemporalChangeVersion       TEXT    GENERATED ALWAYS AS (json_extract(search_attributes, '$.TemporalChangeVersion')) VIRTUAL,
  BinaryChecksums             TEXT    GENERATED ALWAYS AS (json_extract(search_attributes, '$.BinaryChecksums')) VIRTUAL,
  BuildIds                    TEXT    GENERATED ALWAYS AS (json_extract(search_attributes, '$.BuildIds')) VIRTUAL,
  BatcherUser                 TEXT    GENERATED ALWAYS AS (json_extract(search_attributes, '$.BatcherUser')) VIRTUAL,
  TemporalScheduledStartTime  INTEGER GENERATED ALWAYS AS (json_extract(search_attributes, '$.TemporalScheduledStartTime')) VIRTUAL,
  TemporalScheduledById       TEXT    GENERATED ALWAYS AS (json_extract(search_attributes, '$.TemporalScheduledById')) VIRTUAL,
  TemporalSchedulePaused      INTEGER GENERATED ALWAYS AS (json_extract(search_attributes, '$.TemporalSchedulePaused')) VIRTUAL,
  Bool01                      INTEGER GENERATED ALWAYS AS (json_extract(search_attributes, '$.Bool01')) VIRTUAL,
  Bool02                      INTEGER GENERATED ALWAYS AS (json_extract(search_attributes, '$.Bool02')) VIRTUAL,
  Bool03                      INTEGER GENERATED ALWAYS AS (json_extract(search_attributes, '$.Bool03')) VIRTUAL,
  Datetime01                  INTEGER GENERATED ALWAYS AS (json_extract(search_attributes, '$.Datetime01')) VIRTUAL,
  Datetime02                  INTEGER GENERATED ALWAYS AS (json_extract(search_attributes, '$.Datetime02')) VIRTUAL,
  Datetime03                  INTEGER GENERATED ALWAYS AS (json_extract(search_attributes, '$.Datetime03')) VIRTUAL,
  Double01                    REAL    GENERATED ALWAYS AS (json_extract(search_attributes, '$.Double01')) VIRTUAL,
  Double02                    REAL    GENERATED ALWAYS AS (json_extract(search_attributes, '$.Double02')) VIRTUAL,
  Double03                    REAL    GENERATED ALWAYS AS (json_extract(search_attributes, '$.Double03')) VIRTUAL,
  Int01                       INTEGER GENERATED ALWAYS AS (json_extract(search_attributes, '$.Int01')) VIRTUAL,
  Int02                       INTEGER GENERATED ALWAYS AS (json_extract(search_attributes, '$.Int02')) VIRTUAL,
  Int03                       INTEGER GENERATED ALWAYS AS (json_extract(search_attributes, '$.Int03')) VIRTUAL,
  Keyword01                   TEXT    GENERATED ALWAYS AS (json_extract(search_attributes, '$.Keyword01')) VIRTUAL,
  Keyword02                   TEXT    GENERATED ALWAYS AS (json_extract(search_attributes, '$.Keyword02')) VIRTUAL,
  Keyword03                   TEXT    GENERATED ALWAYS AS (json_extract(search_attributes, '$.Keyword03')) VIRTUAL,
  Keyword04                   TEXT    GENERATED ALWAYS AS (json_extract(search_attributes, '$.Keyword04')) VIRTUAL,
  Keyword05                   TEXT    GENERATED ALWAYS AS (json_extract(search_attributes, '$.Keyword05')) VIRTUAL,
  Keyword06                   TEXT    GENERATED ALWAYS AS (json_extract(search_attributes, '$.Keyword06')) VIRTUAL,
  Keyword07                   TEXT    GENERATED ALWAYS AS (json_extract(search_attributes, '$.Keyword07')) VIRTUAL,
  Keyword08                   TEXT    GENERATED ALWAYS AS (json_extract(search_attributes, '$.Keyword08')) VIRTUAL,
  Keyword09                   TEXT    GENERATED ALWAYS AS (json_extract(search_attributes, '$.Keyword09')) VIRTUAL,
  Keyword10                   TEXT    GENERATED ALWAYS AS (json_extract(search_attributes, '$.Keyword10')) VIRTUAL,
  Text01                      TEXT    GENERATED ALWAYS AS (json_extract(search_attributes, '$.Text01')) VIRTUAL,
  Text02                      TEXT    GENERATED ALWAYS AS (json_extract(search_attributes, '$.Text02')) VIRTUAL,
  Text03                      TEXT    GENERATED ALWAYS AS (json_extract(search_attributes, '$.Text03')) VIRTUAL,
  KeywordList01               TEXT    GENERATED ALWAYS AS (json_extract(search_attributes, '$.KeywordList01')) VIRTUAL,
  KeywordList02               TEXT    GENERATED ALWAYS AS (json_extract(search_attributes, '$.KeywordList02')) VIRTUAL,
  KeywordList03               TEXT    GENERATED ALWAYS AS (json_extract(search_attributes, '$.KeywordList03')) VIRTUAL,
  state_transition_count      INTEGER NULL,  -- Temporal: StateTransitionCount (Seyir henüz saymaz)
  TemporalNamespaceDivision   TEXT    GENERATED ALWAYS AS (json_extract(search_attributes, '$.TemporalNamespaceDivision')) VIRTUAL,
  UNIQUE (realm_id, run_id)
);

-- Search attribute sütunlarının ve çoğu satırda boş olan sistem sütunlarının indeksleri kısmidir (WHERE sütun IS NOT NULL;
-- PostgreSQL şemasıyla aynı küme, gerekçe orada). SQLite kısmi indeksi, sorguda sütunla IS dışında bir karşılaştırma
-- (=, <, IN, ...) varsa kullanır; `IS NULL` koşulu kullanamaz.
CREATE INDEX IF NOT EXISTS vis_default ON executions_visibility (realm_id, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_workflow_id ON executions_visibility (realm_id, workflow_id, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_workflow_type ON executions_visibility (realm_id, workflow_type_name, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_status ON executions_visibility (realm_id, status, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_task_queue ON executions_visibility (realm_id, task_queue, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_execution_time ON executions_visibility (realm_id, execution_time, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_parent_workflow_id ON executions_visibility (realm_id, parent_workflow_id, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC) WHERE parent_workflow_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_root_workflow_id ON executions_visibility (realm_id, root_workflow_id, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC);
CREATE INDEX IF NOT EXISTS vis_by_history_length ON executions_visibility (realm_id, history_length, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC) WHERE history_length IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_execution_duration ON executions_visibility (realm_id, execution_duration, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC) WHERE execution_duration IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_batcheruser ON executions_visibility (realm_id, BatcherUser, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC) WHERE BatcherUser IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_temporalscheduledstarttime ON executions_visibility (realm_id, TemporalScheduledStartTime, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC) WHERE TemporalScheduledStartTime IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_temporalscheduledbyid ON executions_visibility (realm_id, TemporalScheduledById, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC) WHERE TemporalScheduledById IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_temporalschedulepaused ON executions_visibility (realm_id, TemporalSchedulePaused, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC) WHERE TemporalSchedulePaused IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_bool01 ON executions_visibility (realm_id, Bool01, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC) WHERE Bool01 IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_bool02 ON executions_visibility (realm_id, Bool02, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC) WHERE Bool02 IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_bool03 ON executions_visibility (realm_id, Bool03, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC) WHERE Bool03 IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_datetime01 ON executions_visibility (realm_id, Datetime01, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC) WHERE Datetime01 IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_datetime02 ON executions_visibility (realm_id, Datetime02, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC) WHERE Datetime02 IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_datetime03 ON executions_visibility (realm_id, Datetime03, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC) WHERE Datetime03 IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_double01 ON executions_visibility (realm_id, Double01, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC) WHERE Double01 IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_double02 ON executions_visibility (realm_id, Double02, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC) WHERE Double02 IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_double03 ON executions_visibility (realm_id, Double03, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC) WHERE Double03 IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_int01 ON executions_visibility (realm_id, Int01, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC) WHERE Int01 IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_int02 ON executions_visibility (realm_id, Int02, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC) WHERE Int02 IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_int03 ON executions_visibility (realm_id, Int03, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC) WHERE Int03 IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_keyword01 ON executions_visibility (realm_id, Keyword01, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC) WHERE Keyword01 IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_keyword02 ON executions_visibility (realm_id, Keyword02, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC) WHERE Keyword02 IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_keyword03 ON executions_visibility (realm_id, Keyword03, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC) WHERE Keyword03 IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_keyword04 ON executions_visibility (realm_id, Keyword04, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC) WHERE Keyword04 IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_keyword05 ON executions_visibility (realm_id, Keyword05, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC) WHERE Keyword05 IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_keyword06 ON executions_visibility (realm_id, Keyword06, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC) WHERE Keyword06 IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_keyword07 ON executions_visibility (realm_id, Keyword07, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC) WHERE Keyword07 IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_keyword08 ON executions_visibility (realm_id, Keyword08, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC) WHERE Keyword08 IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_keyword09 ON executions_visibility (realm_id, Keyword09, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC) WHERE Keyword09 IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_keyword10 ON executions_visibility (realm_id, Keyword10, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC) WHERE Keyword10 IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_state_transition_count ON executions_visibility
  (realm_id, state_transition_count, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC) WHERE state_transition_count IS NOT NULL;
CREATE INDEX IF NOT EXISTS vis_by_temporalnamespacedivision ON executions_visibility
  (realm_id, TemporalNamespaceDivision, COALESCE(close_time, 9223372036854775807) DESC, start_time DESC, run_id DESC);

-- Text attribute'ları için FTS5 tablosu (Temporal SQLite gibi: harici içerik, tetikleyicilerle eşitlenir; unicode61,
-- aksanlar yok sayılır). Dizinde yalnızca Text değeri olan satırlar durur: tetikleyiciler Text değerleri değişmeyen
-- güncellemede (her durum değişikliği) çalışmaz. FTS satırları executions_visibility'nin açık id'siyle eşleşir (VACUUM'dan
-- etkilenmez).
CREATE VIRTUAL TABLE IF NOT EXISTS executions_visibility_fts_text USING fts5 (
  Text01,
  Text02,
  Text03,
  content='executions_visibility',
  content_rowid='id',
  tokenize="unicode61 remove_diacritics 2"
);

CREATE TRIGGER IF NOT EXISTS executions_visibility_fts_ai AFTER INSERT ON executions_visibility
WHEN NEW.Text01 IS NOT NULL OR NEW.Text02 IS NOT NULL OR NEW.Text03 IS NOT NULL
BEGIN
  INSERT INTO executions_visibility_fts_text (rowid, Text01, Text02, Text03) VALUES (NEW.rowid, NEW.Text01, NEW.Text02, NEW.Text03);
END;

CREATE TRIGGER IF NOT EXISTS executions_visibility_fts_ad AFTER DELETE ON executions_visibility
WHEN OLD.Text01 IS NOT NULL OR OLD.Text02 IS NOT NULL OR OLD.Text03 IS NOT NULL
BEGIN
  INSERT INTO executions_visibility_fts_text (executions_visibility_fts_text, rowid, Text01, Text02, Text03)
    VALUES ('delete', OLD.rowid, OLD.Text01, OLD.Text02, OLD.Text03);
END;

CREATE TRIGGER IF NOT EXISTS executions_visibility_fts_au AFTER UPDATE ON executions_visibility
WHEN OLD.Text01 IS NOT NEW.Text01 OR OLD.Text02 IS NOT NEW.Text02 OR OLD.Text03 IS NOT NEW.Text03
BEGIN
  INSERT INTO executions_visibility_fts_text (executions_visibility_fts_text, rowid, Text01, Text02, Text03)
    SELECT 'delete', OLD.rowid, OLD.Text01, OLD.Text02, OLD.Text03
    WHERE OLD.Text01 IS NOT NULL OR OLD.Text02 IS NOT NULL OR OLD.Text03 IS NOT NULL;
  INSERT INTO executions_visibility_fts_text (rowid, Text01, Text02, Text03)
    SELECT NEW.rowid, NEW.Text01, NEW.Text02, NEW.Text03
    WHERE NEW.Text01 IS NOT NULL OR NEW.Text02 IS NOT NULL OR NEW.Text03 IS NOT NULL;
END;

-- ---------------------------------------------------------------- özel search attribute'lar
-- Realm'lere kayıtlı takma adlar (Temporal SQL: namespace'in takma ad eşlemesi). Her takma ad tipinin önceden ayrılmış
-- bir sütununa (Keyword01 ...) eşlenir; bir sütun realm'de tek bir takma ada verilir. value_type:
-- Seyir.Core.Ports.CatalogValueType.
CREATE TABLE IF NOT EXISTS search_attributes (
  realm_id     BLOB    NOT NULL,
  name         TEXT    NOT NULL,
  column_name  TEXT    NOT NULL,
  value_type   INTEGER NOT NULL,
  PRIMARY KEY (realm_id, name),
  UNIQUE (realm_id, column_name)
) STRICT, WITHOUT ROWID;

-- Kaldırılan takma adların sütunları: değerleri görünürlük kayıtlarından partilerle silinene kadar sütun yeniden
-- verilmez (yoksa eski değerler yeni takma adın sorgularına karışırdı). Aynı ad ve tiple yeniden eklenen attribute
-- sütununu geri alır (name, value_type). removed_at Unix mikrosaniye.
CREATE TABLE IF NOT EXISTS search_attribute_scrub (
  realm_id     BLOB    NOT NULL,
  column_name  TEXT    NOT NULL,
  name         TEXT    NOT NULL,
  value_type   INTEGER NOT NULL,
  removed_at   INTEGER NOT NULL,
  PRIMARY KEY (realm_id, column_name)
) STRICT, WITHOUT ROWID;

-- ---------------------------------------------------------------- namespace'ler (Temporal: namespaces)
-- Kimlik ilk kayıtta addan türetilir, daha önce kullanılmışsa rastgeledir; silinen namespace'in satırı kalıcı durur
-- (kimliği bir daha verilmez). state: Temporal NamespaceState. Zamanlar Unix mikrosaniye.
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
  deleted_at   INTEGER NULL,
  purged_at    INTEGER NULL  -- silinen namespace'in bütün kayıtları temizlendi
) STRICT, WITHOUT ROWID;

-- Silinen namespace'lerin temizlenmiş cell'leri: hepsi temizlenince görünürlük ve lane kayıtları silinir.
CREATE TABLE IF NOT EXISTS namespace_purge (
  namespace_id BLOB    NOT NULL,
  cell_no      INTEGER NOT NULL,
  done_at      INTEGER NOT NULL,  -- Unix mikrosaniye
  PRIMARY KEY (namespace_id, cell_no)
) STRICT, WITHOUT ROWID;
