CREATE FOREIGN TABLE IF NOT EXISTS :"src".state_src (id int, label text, changed_at timestamp)
    SERVER :"fixture_read" OPTIONS (schema :'ora', table 'STATE_SRC');
CREATE FOREIGN TABLE IF NOT EXISTS :"src".versions_src (id int, label text, changed_at timestamp)
    SERVER :"fixture_read" OPTIONS (schema :'ora', table 'VERSIONS_SRC');
CREATE FOREIGN TABLE IF NOT EXISTS :"src".case_src (region_id int, id int, label text, changed_at timestamp)
    SERVER :"fixture_read" OPTIONS (schema :'ora', table 'CASE_SRC');
CREATE FOREIGN TABLE IF NOT EXISTS :"src".history_src (label text)
    SERVER :"fixture_read" OPTIONS (schema :'ora', table 'HISTORY_SRC');
CREATE FOREIGN TABLE IF NOT EXISTS :"src".event_src (label text, changed_at timestamp)
    SERVER :"fixture_read" OPTIONS (schema :'ora', table 'EVENT_SRC');
CREATE FOREIGN TABLE IF NOT EXISTS :"src".catalog_src (id int, label text, variant int)
    SERVER :"fixture_read" OPTIONS (schema :'ora', table 'CATALOG_SRC');
CREATE FOREIGN TABLE IF NOT EXISTS :"dst".state_dst (
    id int OPTIONS (key 'true'), label text, changed_at timestamp
) SERVER :"fixture_write" OPTIONS (schema :'ora', table 'STATE_DST');
CREATE FOREIGN TABLE IF NOT EXISTS :"dst".keyed_dst (
    batch_no int OPTIONS (key 'true'), record_no int OPTIONS (key 'true'),
    region_id int, id int, label text, changed_at timestamp, note text, priority int
) SERVER :"fixture_write" OPTIONS (schema :'ora', table 'KEYED_DST');
CREATE FOREIGN TABLE IF NOT EXISTS :"dst".event_dst (label text, changed_at timestamp)
    SERVER :"fixture_write" OPTIONS (schema :'ora', table 'EVENT_DST');
CREATE FOREIGN TABLE IF NOT EXISTS :"dst".catalog_dst (id int OPTIONS (key 'true'), label text)
    SERVER :"fixture_write" OPTIONS (schema :'ora', table 'CATALOG_DST');

CREATE OR REPLACE VIEW :"fixture_filter".active_state AS SELECT * FROM :"src".state_src WHERE id > 50;
CREATE OR REPLACE VIEW :"fixture_filter".catalog AS SELECT id, label FROM :"src".catalog_src WHERE variant = 1;
CREATE OR REPLACE VIEW :"fixture_filter".catalog_empty AS SELECT id, label FROM :"src".catalog_src WHERE variant = 0;
CREATE OR REPLACE VIEW :"fixture_filter".catalog_bad AS SELECT id, label FROM :"src".catalog_src WHERE variant = 2;
