\if :same_server
  \getenv reader LAB_SHARED
  \getenv writer LAB_SHARED
\else
  \getenv reader LAB_READER
  \getenv writer LAB_WRITER
\endif

-- IF NOT EXISTS не сверяет настройки сохранённого тома. Проверяем обе
-- привязки от таблицы до пользователя Oracle, не выводя параметры с паролями.
-- oracle_fdw связывает колонки по позиции. Звёздочкой помечены поля
-- физического ключа для DELETE, независимо от логического key_cols.
WITH expected(schema_name, table_name, server_name, ora_user, columns) AS (
    VALUES (:'src', 'state_src', :'fixture_read', :'reader', 'id,label,changed_at'),
           (:'src', 'versions_src', :'fixture_read', :'reader', 'id,label,changed_at'),
           (:'src', 'case_src', :'fixture_read', :'reader', 'region_id,id,label,changed_at'),
           (:'src', 'history_src', :'fixture_read', :'reader', 'label'),
           (:'src', 'event_src', :'fixture_read', :'reader', 'label,changed_at'),
           (:'src', 'catalog_src', :'fixture_read', :'reader', 'id,label,variant'),
           (:'dst', 'state_dst', :'fixture_write', :'writer', 'id*,label,changed_at'),
           (:'dst', 'keyed_dst', :'fixture_write', :'writer',
            'batch_no*,record_no*,region_id,id,label,changed_at,note,priority'),
           (:'dst', 'event_dst', :'fixture_write', :'writer', 'label,changed_at'),
           (:'dst', 'catalog_dst', :'fixture_write', :'writer', 'id*,label')
)
SELECT EXISTS (
    SELECT FROM expected e
    WHERE NOT EXISTS (
        SELECT FROM pg_foreign_table f
        JOIN pg_foreign_server s ON s.oid=f.ftserver
        JOIN pg_foreign_data_wrapper w ON w.oid=s.srvfdw
        JOIN pg_user_mappings m ON m.srvid=s.oid
        WHERE f.ftrelid=to_regclass(format('%I.%I', e.schema_name, e.table_name))
          AND s.srvname=e.server_name AND w.fdwname='oracle_fdw'
          AND format('dbserver=%s', :'dbserver')=ANY(s.srvoptions)
          AND format('schema=%s', :'ora')=ANY(f.ftoptions)
          AND format('table=%s', upper(e.table_name))=ANY(f.ftoptions)
          AND e.columns = (
              SELECT string_agg(a.attname || CASE WHEN etl.oracle_key(a.attfdwoptions)
                                                  THEN '*' ELSE '' END, ',' ORDER BY a.attnum)
              FROM pg_attribute a WHERE a.attrelid=f.ftrelid AND a.attnum>0
          )
          AND m.umuser=format('%I', :'lab_etl_login')::regrole
          AND format('user=%s', e.ora_user)=ANY(m.umoptions)
    )
) AS wrong_binding \gset
\if :wrong_binding
    DO $$ BEGIN RAISE EXCEPTION 'Проверьте серверы, таблицы и mappings oracle_fdw'; END $$;
\endif

INSERT INTO etl.table_config (id, direction, source, target, profile, load_mode, write_mode, delete_check_mode, load_cols)
SELECT prefix || suffix, direction, format('%I.%I', source_schema, 'catalog' || suffix)::regclass,
       format('%I.catalog_dst', target_schema)::regclass, 'State-replace', 'full', 'replace', 'none', cols
FROM (VALUES ('in', 'oracle2pg', :'fixture_filter', :'app', NULL::text[]),
             ('out', 'pg2oracle', :'app', :'dst', ARRAY['label','id'])) AS f(prefix, direction, source_schema, target_schema, cols)
CROSS JOIN (VALUES (''), ('_empty'), ('_bad')) AS variants(suffix)
ON CONFLICT (id) DO NOTHING;

-- Для изолированных проверок эти заготовки отключены. У пары конкурентных
-- опытов разные id и один OID приёмника. Полный upsert имеет свой профиль.
INSERT INTO etl.table_config (id, direction, source, target, profile, load_mode, write_mode,
                              delete_check_mode, key_cols, watermark_col, load_cols, enabled)
SELECT prefix || '_' || scenario, direction,
       CASE WHEN scenario='state' AND direction='oracle2pg'
            THEN format('%I.active_state', :'fixture_filter')::regclass
            ELSE format('%I.%I', source_schema, src_table)::regclass END,
       format('%I.%I', target_schema, dst_table)::regclass, profile,
       CASE WHEN profile='State-full' THEN 'full' ELSE 'incremental' END,
       CASE WHEN profile='Event-append' THEN 'append_only' ELSE 'upsert' END, 'none',
       CASE dst_table WHEN 'state_dst' THEN ARRAY['id']
                      WHEN 'keyed_dst' THEN ARRAY['region_id','id'] END,
       CASE WHEN profile<>'State-full' THEN 'changed_at' END,
       CASE WHEN dst_table='keyed_dst' THEN ARRAY['label','region_id','id','changed_at'] END, false
FROM (VALUES ('in', 'oracle2pg', :'src', :'app'),
             ('out', 'pg2oracle', :'app', :'dst')) AS f(prefix, direction, source_schema, target_schema)
CROSS JOIN (VALUES
    ('state', 'state_src', 'state_dst', 'State-incremental'),
    ('full', 'state_src', 'state_dst', 'State-full'),
    ('versions', 'versions_src', 'state_dst', 'State-incremental'),
    ('case', 'case_src', 'keyed_dst', 'State-incremental'),
    ('peer', 'case_src', 'keyed_dst', 'State-incremental'),
    ('case_full', 'case_src', 'keyed_dst', 'State-full'),
    ('event', 'event_src', 'event_dst', 'Event-append')
) AS cases(scenario, src_table, dst_table, profile)
ON CONFLICT (id) DO NOTHING;

INSERT INTO etl.table_config (id, direction, source, target, profile, load_mode, write_mode,
                              delete_check_mode, key_cols, watermark_col, load_cols,
                              retention_col, retention_interval, enabled)
SELECT id, 'oracle2pg', format('%I.case_src', :'src')::regclass,
       format('%I.retention_dst', :'app')::regclass, profile, load_mode, 'upsert', 'none',
       ARRAY['region_id','id'], watermark_col, NULL,
       CASE WHEN id='in_retention' THEN 'changed_at' END,
       CASE WHEN id='in_retention' THEN interval '30 days' END, false
FROM (VALUES ('in_retention', 'State-incremental', 'incremental', 'changed_at'),
             ('in_retention_full', 'State-full', 'full', NULL)) AS flows(id, profile, load_mode, watermark_col)
ON CONFLICT (id) DO NOTHING;

INSERT INTO etl.table_config (id, direction, source, target, profile, load_mode, write_mode,
                              delete_check_mode, row_hash, enabled)
VALUES ('in_history_diff', 'oracle2pg', format('%I.history_src', :'src')::regclass,
        format('%I.history_diff_dst', :'app')::regclass, 'History-diff', 'full',
        'diff_append', 'by_hash', true, false),
       ('in_history_generation', 'oracle2pg', format('%I.history_src', :'src')::regclass,
        format('%I.history_generation_dst', :'app')::regclass, 'History-generation', 'full',
        'generation', 'generation', false, false)
ON CONFLICT (id) DO NOTHING;

-- При смене схем IF NOT EXISTS может создать новые таблицы, хотя потоки
-- сохранили старые OID. Сверяем маршруты до фиксации новой политики.
CREATE TEMP TABLE lab_targets ON COMMIT DROP AS
SELECT id, format('%I.%I', :'dst', remote_name)::regclass AS target,
       :'fixture_write'::text AS server_name, :'ora'::text AS remote_schema, upper(remote_name) AS remote_table
FROM (VALUES
           ('out', 'catalog_dst'), ('out_empty', 'catalog_dst'), ('out_bad', 'catalog_dst'),
           ('out_state', 'state_dst'), ('out_full', 'state_dst'), ('out_versions', 'state_dst'),
           ('out_case', 'keyed_dst'), ('out_case_full', 'keyed_dst'), ('out_peer', 'keyed_dst'),
           ('out_event', 'event_dst')
) AS expected(id, remote_name);

SELECT EXISTS (
    SELECT FROM lab_targets e JOIN etl.table_config c USING (id)
    LEFT JOIN etl.oracle_bindings b USING (id)
    WHERE c.direction <> 'pg2oracle' OR c.target <> e.target
       OR NOT EXISTS (SELECT FROM etl.oracle_routes r WHERE r.oid = e.target)
       OR (b.id IS NOT NULL AND (b.target, b.server_name, b.remote_schema, b.remote_table)
            IS DISTINCT FROM (e.target, e.server_name, e.remote_schema, e.remote_table))
) OR EXISTS (
    SELECT FROM etl.table_config c
    WHERE c.id IN ('in','in_empty','in_bad','in_state','in_full','in_versions','in_case','in_peer',
                   'in_case_full','in_event','in_retention','in_retention_full','in_history_diff','in_history_generation')
      AND (c.direction <> 'oracle2pg' OR NOT EXISTS (
          SELECT FROM etl.oracle_sources s JOIN pg_class t ON t.oid = s.oid
          WHERE s.oid = c.source AND t.relnamespace = format('%I', CASE WHEN t.relkind = 'v'
              THEN :'fixture_filter' ELSE :'src' END)::regnamespace
      ))
) AS wrong_route \gset
\if :wrong_route
    DO $$ BEGIN RAISE EXCEPTION 'Проверьте сохранённые маршруты SQL-тестов'; END $$;
\endif

-- Существующие подтверждения не обновляем.
SELECT etl.confirm_oracle_target(e.id, e.target, e.server_name, e.remote_schema, e.remote_table)
FROM lab_targets e
WHERE NOT EXISTS (SELECT FROM etl.oracle_bindings b WHERE b.id = e.id);
