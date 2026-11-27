-- Seyir PostgreSQL şeması, sürüm 1 (expand). Faz 2'de tamamlanacak.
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
  events_ver    integer  NOT NULL,
  PRIMARY KEY (cell_no, tree_id, branch_id, node_no, txn_no)
);
