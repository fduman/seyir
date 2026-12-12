-- Lane backlog'u öncelik seviyesine (subqueue) ve subqueue içinde (pass, task_no) sırasına göre okunur (Temporal:
-- matching subqueue'ları ve fair level). Expand. SQLite PK'yi değiştiremez: tablo yeniden kurulur (eski satırlar orta
-- seviye 3, pass 0 ile). Adım tek transaction'da çalışır.
CREATE TABLE lane_task_new (
  realm_id      BLOB    NOT NULL,
  lane_name     TEXT    NOT NULL,
  lane_kind     INTEGER NOT NULL,
  subqueue      INTEGER NOT NULL DEFAULT 3,
  pass          INTEGER NOT NULL DEFAULT 0,
  task_no       INTEGER NOT NULL,
  payload       BLOB    NOT NULL,
  payload_codec INTEGER NOT NULL,
  payload_ver   INTEGER NOT NULL,
  PRIMARY KEY (realm_id, lane_name, lane_kind, subqueue, pass, task_no)
) STRICT, WITHOUT ROWID;
INSERT INTO lane_task_new (realm_id, lane_name, lane_kind, subqueue, pass, task_no, payload, payload_codec, payload_ver)
  SELECT realm_id, lane_name, lane_kind, 3, 0, task_no, payload, payload_codec, payload_ver FROM lane_task;
DROP TABLE lane_task;
ALTER TABLE lane_task_new RENAME TO lane_task;
