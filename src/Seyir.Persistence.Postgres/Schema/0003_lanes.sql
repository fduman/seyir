-- Seyir PostgreSQL şeması, sürüm 3 (expand): lane'ler (Temporal: task_queues + tasks). İdempotent.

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
