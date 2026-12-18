"""Р5.10. Контракт и права установленного ядра на выделенном стенде Compose."""

import argparse

from lab import initialize, pg, prepare


# Проверяем эффективные права, в том числе через PUBLIC и членство в ролях.
# Для четырёх разрешённых вызовов проверяем точные сигнатуры.
UNEXPECTED = """
    WITH roles(who) AS (VALUES ('public'::name), (:'restricted'), (:'app_owner')),
    schemas AS (
        SELECT oid, nspname FROM pg_namespace
        WHERE nspname IN ('etl', :'src', :'dst', :'filt', :'app')
    )
    SELECT who, 'execute', p.oid::regprocedure::text
    FROM roles CROSS JOIN pg_proc p
    WHERE (p.pronamespace='etl'::regnamespace OR EXISTS (
        SELECT FROM pg_depend d JOIN pg_extension e ON e.oid=d.refobjid
        WHERE d.classid='pg_proc'::regclass AND d.objid=p.oid AND d.deptype='e'
          AND d.refclassid='pg_extension'::regclass AND e.extname='oracle_fdw'
    )) AND has_function_privilege(who,p.oid,'EXECUTE')
       AND NOT (who=:'runner' AND p.oid IN (
           'etl.load(text,text,text,text)'::regprocedure,
           'etl.retention(text)'::regprocedure,
           'etl.retention_batch(text,timestamptz,text)'::regprocedure,
           'etl.log_load_error(text,timestamptz,text,text,text,text)'::regprocedure))
    UNION ALL
    SELECT who, 'schema', nspname FROM roles CROSS JOIN schemas
    WHERE NOT (who=:'app_owner' AND nspname=:'app')
      AND (has_schema_privilege(who,oid,'CREATE') OR
           (has_schema_privilege(who,oid,'USAGE') AND NOT (who=:'runner' AND nspname='etl')))
    UNION ALL
    SELECT who, 'relation', c.oid::regclass::text
    FROM roles CROSS JOIN pg_class c JOIN schemas s ON s.oid=c.relnamespace
    WHERE c.relkind IN ('r','v','f','S') AND NOT (who=:'app_owner' AND nspname=:'app')
      AND CASE WHEN c.relkind='S' THEN has_sequence_privilege(who,c.oid,'USAGE,SELECT,UPDATE')
               ELSE has_table_privilege(who,c.oid,'DELETE,TRUNCATE,TRIGGER,MAINTAIN')
                 OR has_any_column_privilege(who,c.oid,'SELECT,INSERT,UPDATE,REFERENCES') END
    UNION ALL
    SELECT who, 'wrapper', fdwname FROM roles CROSS JOIN pg_foreign_data_wrapper
    WHERE fdwname='oracle_fdw' AND has_foreign_data_wrapper_privilege(who,oid,'USAGE')
    UNION ALL
    SELECT who, 'server', srvname FROM roles CROSS JOIN pg_foreign_server
    WHERE srvname IN (:'rs',:'ws') AND has_server_privilege(who,oid,'USAGE')
    UNION ALL
    SELECT usename, 'mapping', srvname FROM pg_user_mappings
    WHERE srvname IN (:'rs',:'ws') AND umuser <> format('%I', :'owner')::regrole;
"""


def check_contract():
    """Проверяет параметры, режимы безопасности и доступ runner к четырём операциям."""
    signature = pg("""
        SELECT pg_get_function_arguments(oid) FROM pg_proc
        WHERE oid='etl.load(text,text,text,text)'::regprocedure AND prokind='p'
          AND prosecdef AND proowner=format('%I', :'owner')::regrole
          AND has_schema_privilege(:'runner','etl','USAGE')
          AND has_function_privilege(:'runner',oid,'EXECUTE');
    """)
    assert signature == (
        "IN p_id text, IN p_load_mode text DEFAULT NULL::text, "
        "IN p_delete_check text DEFAULT NULL::text, IN p_direction text DEFAULT NULL::text"
    ), signature
    logger = pg("""
        SELECT pg_get_function_arguments(oid) FROM pg_proc
        WHERE oid='etl.log_load_error(text,timestamptz,text,text,text,text)'::regprocedure
          AND prokind='p' AND prosecdef AND proowner=format('%I', :'owner')::regrole
          AND proconfig=ARRAY['search_path=pg_catalog, pg_temp']
          AND EXISTS (SELECT FROM aclexplode(proacl)
                      WHERE grantee=format('%I', :'runner')::regrole
                        AND privilege_type='EXECUTE' AND NOT is_grantable)
          AND NOT EXISTS (SELECT FROM pg_proc other WHERE other.pronamespace='etl'::regnamespace
                          AND other.proname='log_load_error' AND other.oid<>pg_proc.oid)
          AND has_function_privilege(:'runner',oid,'EXECUTE');
    """)
    assert logger == (
        "IN p_id text, IN p_started_at timestamp with time zone, IN p_status text, "
        "IN p_error text, IN p_direction text DEFAULT NULL::text, IN p_profile text DEFAULT NULL::text"
    ), logger
    retention = pg("""
        SELECT pg_get_function_arguments(oid) FROM pg_proc
        WHERE oid='etl.retention(text)'::regprocedure AND prokind='p'
          AND NOT prosecdef AND proconfig IS NULL AND proowner=format('%I', :'owner')::regrole
          AND has_function_privilege(:'runner',oid,'EXECUTE');
    """)
    assert retention == "IN p_id text", retention
    batch = pg("""
        SELECT pg_get_function_arguments(oid) FROM pg_proc
        WHERE oid='etl.retention_batch(text,timestamptz,text)'::regprocedure AND prokind='f'
          AND NOT proretset AND prosecdef AND proowner=format('%I', :'owner')::regrole
          AND has_function_privilege(:'runner',oid,'EXECUTE');
    """)
    assert batch == (
        "p_id text, INOUT p_cutoff timestamp with time zone, "
        "INOUT p_rule text DEFAULT NULL::text, OUT p_deleted bigint"
    ), batch
    extra = pg(UNEXPECTED)
    assert not extra, extra
    print("API and privileges OK", signature, logger, retention, batch)


def check_detection():
    """Временные выдачи из CR-021 должны обнаруживаться до отката каждой пробы."""
    for grant, expected in [
        ("""CREATE PROCEDURE etl.log_load_error(text,timestamptz,text,text,text)
            LANGUAGE plpgsql AS 'BEGIN END';
            GRANT EXECUTE ON PROCEDURE etl.log_load_error(text,timestamptz,text,text,text) TO :"restricted";""",
         pg("SELECT :'restricted', 'execute', 'etl.log_load_error(text,timestamp with time zone,text,text,text)';")),
        ("GRANT EXECUTE ON PROCEDURE etl.log_load_error(text,timestamptz,text,text,text,text) TO PUBLIC;",
         "public|execute|etl.log_load_error(text,timestamp with time zone,text,text,text,text)"),
        ("""CREATE FUNCTION etl.retention_batch(text) RETURNS int LANGUAGE sql AS 'SELECT 1';
            GRANT EXECUTE ON FUNCTION etl.retention_batch(text) TO :"restricted";""",
         pg("SELECT :'restricted', 'execute', 'etl.retention_batch(text)';")),
        ("GRANT EXECUTE ON PROCEDURE etl.load(text,text,text,text) TO PUBLIC;",
         "public|execute|etl.load(text,text,text,text)"),
        ("GRANT EXECUTE ON PROCEDURE etl.retention(text) TO PUBLIC;",
         "public|execute|etl.retention(text)"),
        ('GRANT USAGE ON FOREIGN SERVER :"rs" TO :"app_owner";',
         pg("SELECT :'app_owner', 'server', :'rs';")),
    ]:
        extra = pg("BEGIN;" + grant + UNEXPECTED + "ROLLBACK;")
        assert expected in extra.splitlines(), extra
    print("extra overload, PUBLIC execute and application server usage detected")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--xe", action="store_true")
    setup = prepare(parser.parse_args().xe)
    check_contract()
    check_detection()
    initialize(setup)
    check_contract()
