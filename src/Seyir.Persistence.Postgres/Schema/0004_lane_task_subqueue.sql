-- Lane backlog'u öncelik seviyesine (subqueue) ve subqueue içinde (pass, task_no) sırasına göre okunur (Temporal:
-- matching subqueue'ları ve fair level). Expand: eski düğümler sütunları yazmaz (varsayılanlar: orta seviye 3, pass 0)
-- ve task_no ile okur/siler; PK önekiyle (realm, lane, kind) çalışmaya devam ederler. ADD COLUMN ... DEFAULT tabloyu
-- yeniden yazmaz; PK yeniden kurulur (yalnızca indeks; lane_task normalde küçük, işlem boyunca tablo kilitlidir). Sıralama
-- ek indeks yerine PK'dedir: sık yazılan tabloya ikinci indeks yazısı eklenmez.
ALTER TABLE lane_task
  ADD COLUMN IF NOT EXISTS subqueue smallint NOT NULL DEFAULT 3,
  ADD COLUMN IF NOT EXISTS pass     bigint   NOT NULL DEFAULT 0;
ALTER TABLE lane_task DROP CONSTRAINT IF EXISTS lane_task_pkey;
ALTER TABLE lane_task ADD CONSTRAINT lane_task_pkey PRIMARY KEY (realm_id, lane_name, lane_kind, subqueue, pass, task_no);
