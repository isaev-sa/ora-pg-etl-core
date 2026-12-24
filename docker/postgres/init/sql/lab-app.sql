CREATE TABLE IF NOT EXISTS :"app".catalog_dst (id int CONSTRAINT positive_id CHECK (id > 0), label text);
CREATE TABLE IF NOT EXISTS :"app".catalog (id int PRIMARY KEY, label text, private_note text);
CREATE TABLE IF NOT EXISTS :"app".catalog_empty (LIKE :"app".catalog INCLUDING ALL);
CREATE TABLE IF NOT EXISTS :"app".catalog_bad (LIKE :"app".catalog INCLUDING ALL);
CREATE TABLE IF NOT EXISTS :"app".state_src (id int PRIMARY KEY, label text, changed_at timestamp);
CREATE TABLE IF NOT EXISTS :"app".versions_src (LIKE :"app".state_src);
CREATE TABLE IF NOT EXISTS :"app".case_src (region_id int, id int, label text, changed_at timestamp);
CREATE TABLE IF NOT EXISTS :"app".event_src (label text, changed_at timestamp);
CREATE TABLE IF NOT EXISTS :"app".state_dst (id int PRIMARY KEY, label text, changed_at timestamp);
CREATE TABLE IF NOT EXISTS :"app".retention_dst (
    region_id int, id int, label text, changed_at timestamp,
    business_date date, observed_at timestamptz, PRIMARY KEY (region_id, id)
);
CREATE TABLE IF NOT EXISTS :"app".keyed_dst (
    region_id int NOT NULL, id int NOT NULL CHECK (id > 0), label text, changed_at timestamp,
    note text DEFAULT 'auto', priority int DEFAULT 17, UNIQUE (region_id, id)
);
CREATE TABLE IF NOT EXISTS :"app".event_dst (label text, changed_at timestamp);
-- CHECK даёт воспроизводимый отказ INSERT. Вернувшаяся строка может
-- иметь тот же row_hash в нескольких загрузках.
CREATE TABLE IF NOT EXISTS :"app".history_diff_dst (
    label text CONSTRAINT history_diff_label CHECK (label <> 'reject'),
    load_id bigint NOT NULL, loaded_at timestamptz NOT NULL, row_hash text NOT NULL
);
CREATE TABLE IF NOT EXISTS :"app".history_generation_dst (
    label text CONSTRAINT history_generation_label CHECK (label <> 'reject'),
    load_id bigint NOT NULL, loaded_at timestamptz NOT NULL
);
-- Пустые снимки продвигают состояние потока, но видимым остаётся
-- последнее поколение, для которого в приёмнике есть строки.
CREATE OR REPLACE VIEW :"app".history_generation_current AS
SELECT label, load_id, loaded_at FROM :"app".history_generation_dst
WHERE load_id = (SELECT max(load_id) FROM :"app".history_generation_dst);

GRANT USAGE ON SCHEMA :"app" TO :"lab_etl_login";
GRANT SELECT, INSERT, DELETE ON :"app".catalog_dst TO :"lab_etl_login";
GRANT SELECT, INSERT, UPDATE ON :"app".state_dst, :"app".keyed_dst TO :"lab_etl_login";
GRANT SELECT, INSERT, UPDATE, DELETE ON :"app".retention_dst TO :"lab_etl_login";
-- В PG 17 INSERT недостаточно для SHARE ROW EXCLUSIVE в etl.lock_relation.
GRANT INSERT, MAINTAIN ON :"app".event_dst, :"app".history_diff_dst,
    :"app".history_generation_dst TO :"lab_etl_login";
GRANT SELECT ON :"app".catalog, :"app".catalog_empty, :"app".catalog_bad,
    :"app".state_src, :"app".versions_src, :"app".case_src, :"app".event_src TO :"lab_etl_login";

-- Повторный init не восстанавливает удалённые строки.
CREATE TABLE IF NOT EXISTS :"app".lab_seed (id int PRIMARY KEY);
SELECT NOT EXISTS (SELECT FROM :"app".lab_seed WHERE id=1) AS seed \gset
\if :seed
  INSERT INTO :"app".catalog_dst VALUES (80, 'old');
  INSERT INTO :"app".catalog VALUES (21, 'pine', 'local'), (22, NULL, 'local');
  INSERT INTO :"app".catalog_bad VALUES (-1, 'invalid', NULL);
  INSERT INTO :"app".state_src
    SELECT i, 'sample-' || i, timestamp '2025-01-01' + i * interval '1 second'
    FROM generate_series(1,10000) AS i;
  INSERT INTO :"app".versions_src SELECT * FROM :"app".state_src WHERE id = 10000;
  INSERT INTO :"app".versions_src VALUES (10000, 'earlier', '2025-01-01 02:45:00');
  INSERT INTO :"app".event_src SELECT label, changed_at FROM :"app".state_src WHERE id <= 3;
  INSERT INTO :"app".lab_seed VALUES (1);
\endif
