"""Снимки изолированной dwh и её Oracle-маршрутов для проверки обновления и смены режима."""

from collections import Counter
from hashlib import sha256
import json

from fixtures import oracle_admin
from lab import pg


# Сверяем логины и оба направления членства в кластере. Пароли и параметры
# mappings остаются в БД. В протокол попадают только хеши строк.
CATALOG = """
    SELECT 'cluster', system_identifier FROM pg_control_system();
    SELECT 'db', oid, datname, datdba, datacl, shobj_description(oid, 'pg_database')
    FROM pg_database WHERE datname IN ('dwh', 'analytics', 'airflow');
    SELECT 'role', oid, rolname, rolsuper, rolinherit, rolcreaterole, rolcreatedb,
           rolcanlogin, rolreplication, rolbypassrls, md5(rolpassword) FROM pg_authid;
    SELECT 'member', roleid, member, grantor, admin_option, inherit_option, set_option FROM pg_auth_members;
    SELECT 'defaults', defaclrole, defaclnamespace, defaclobjtype, defaclacl FROM pg_default_acl;
    SELECT 'extension', oid, extname, extowner, extversion FROM pg_extension;
    SELECT 'oracle_fdw_routine', p.oid, p.pronamespace, p.proname, p.proowner, p.proacl
    FROM pg_proc p JOIN pg_depend d ON d.classid='pg_proc'::regclass AND d.objid=p.oid
    JOIN pg_extension e ON d.refclassid='pg_extension'::regclass AND d.refobjid=e.oid
    WHERE e.extname='oracle_fdw' AND d.deptype='e';
    SELECT 'server', oid, srvname, srvowner, srvacl, srvoptions FROM pg_foreign_server;
    SELECT 'mapping', oid, umuser, umserver, md5(umoptions::text) FROM pg_user_mapping;
    SELECT 'foreign', ftserver, ftrelid, ftoptions FROM pg_foreign_table;
    SELECT 'schema', oid, nspname, nspowner, nspacl FROM pg_namespace
    WHERE nspname !~ '^pg_' AND nspname NOT IN ('information_schema', 'etl');
    SELECT 'relation', c.oid, c.relname, c.relnamespace, c.relkind, c.relowner, c.relacl
    FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
    WHERE n.nspname !~ '^pg_' AND n.nspname NOT IN ('information_schema', 'etl');
    SELECT 'app_view', c.oid, md5(pg_get_viewdef(c.oid)), c.reloptions
    FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
    WHERE c.relkind IN ('v','m') AND n.nspname !~ '^pg_' AND n.nspname NOT IN ('information_schema', 'etl');
    SELECT 'column', a.attrelid, a.attnum, a.attname, a.atttypid, a.attacl, a.attfdwoptions
    FROM pg_attribute a JOIN pg_class c ON a.attrelid=c.oid JOIN pg_namespace n ON n.oid=c.relnamespace
    WHERE a.attnum>0 AND n.nspname !~ '^pg_' AND n.nspname NOT IN ('information_schema', 'etl');
    SELECT 'clients', xmin, row_to_json(c) FROM crm.clients c;
    SELECT 'results', xmin, row_to_json(r) FROM crm.results r;
    SELECT 'balances', xmin, row_to_json(b) FROM billing.balances b;
    SELECT 'billing', xmin, row_to_json(c) FROM billing.clients c;
"""

# Не смешиваем идентичность объектов с владельцами и штатными правами,
# которые меняются при переходе. Отдельно сравниваем выдачи другим ролям.
CORE = """
    WITH objects AS (
        SELECT 'schema' AS kind, oid, nspname AS name, nspowner AS owner, nspacl AS acl
        FROM pg_namespace WHERE nspname='etl'
        UNION ALL
        SELECT relkind::text, oid, relname, relowner, relacl FROM pg_class
        WHERE relnamespace='etl'::regnamespace
        UNION ALL
        SELECT 'routine', oid, proname, proowner, proacl FROM pg_proc
        WHERE pronamespace='etl'::regnamespace
        UNION ALL
        SELECT 'type', oid, typname, typowner, typacl FROM pg_type
        WHERE typnamespace='etl'::regnamespace
    )
    SELECT 'object', kind, oid, name::text FROM objects
    UNION ALL
    SELECT 'ownership', kind, oid, owner::text FROM objects
    UNION ALL
    SELECT 'acl', kind, oid, acl::text FROM objects
    UNION ALL
    SELECT 'third_party', kind, oid, json_build_array(grantee, privilege_type, is_grantable,
        CASE WHEN grantor=owner THEN 'owner' ELSE grantor::text END)::text
    FROM objects CROSS JOIN LATERAL aclexplode(acl)
    WHERE grantee NOT IN (0, owner, 'etl_runner'::regrole::oid);
    SELECT 'core_column_grant', a.attrelid, a.attnum, g.grantee, g.privilege_type, g.is_grantable,
           CASE WHEN g.grantor=c.relowner THEN 'owner' ELSE g.grantor::text END
    FROM pg_attribute a JOIN pg_class c ON c.oid=a.attrelid CROSS JOIN LATERAL aclexplode(a.attacl) g
    WHERE c.relnamespace='etl'::regnamespace;
    SELECT 'core_column', a.attrelid, a.attnum, a.attname, a.atttypid, a.attnotnull
    FROM pg_attribute a JOIN pg_class c ON c.oid=a.attrelid
    WHERE c.relnamespace='etl'::regnamespace AND a.attnum>0;
    SELECT 'routine_body', oid, md5(pg_get_functiondef(oid)) FROM pg_proc
    WHERE pronamespace='etl'::regnamespace;
    SELECT 'view_body', oid, md5(pg_get_viewdef(oid)) FROM pg_class
    WHERE relnamespace='etl'::regnamespace AND relkind='v';
    SELECT 'constraint', oid, conrelid, conname, pg_get_constraintdef(oid)
    FROM pg_constraint WHERE connamespace='etl'::regnamespace;
    SELECT 'sequence', * FROM pg_sequence WHERE seqrelid='etl.run_log_run_id_seq'::regclass;
    SELECT 'identity', refobjid, refobjsubid, deptype FROM pg_depend
    WHERE classid='pg_class'::regclass AND objid='etl.run_log_run_id_seq'::regclass;
    SELECT 'number', last_value, is_called FROM etl.run_log_run_id_seq;
    -- У таблиц до миграций 004 и 005 нет новых полей. Убираем их при
    -- сравнении только для NULL. Значения и xmin по-прежнему проверяем.
    SELECT 'oracle_bindings', xmin, CASE
        WHEN to_jsonb(t) @> '{"view_source":null,"view_schema":null,"view_name":null}'::jsonb
        THEN to_jsonb(t) - ARRAY['view_source','view_schema','view_name'] ELSE to_jsonb(t) END
    FROM etl.oracle_bindings t;
    SELECT 'run_log', xmin, CASE WHEN to_jsonb(t)->'steps' = 'null'::jsonb
                                THEN to_jsonb(t) - 'steps' ELSE to_jsonb(t) END
    FROM etl.run_log t;
    SELECT 'history', xmin, row_to_json(h) FROM billing.history h;
    SELECT 'generation', xmin, row_to_json(g) FROM billing.generation g;
    SELECT 'outside', xmin, row_to_json(t) FROM unrelated.sample t;
    SELECT 'outside_number', last_value, is_called FROM unrelated.sample_id_seq;
    SELECT 'outside_function', oid, proowner, proacl, md5(pg_get_functiondef(oid))
    FROM pg_proc WHERE pronamespace='unrelated'::regnamespace;
"""
TABLES = ("oracle_policy", "table_config", "table_state", "row_state",
          "core_version", "schema_migrations")


# Смена владельца меняет и записи ACL. Независимо от порядка выдач и
# наличия USAGE на схему собираем действующие права вплоть до колонок.
RIGHTS = """
    WITH roles(who) AS (VALUES ('public'::name), ('etl_runner'::name))
    SELECT who, 'schema', nspname::text, has_schema_privilege(who,oid,'CREATE,USAGE WITH GRANT OPTION')
    FROM roles CROSS JOIN pg_namespace
    WHERE nspname='etl' AND has_schema_privilege(who,oid,'USAGE,CREATE')
    UNION ALL
    SELECT who, 'routine', oid::regprocedure::text, has_function_privilege(who,oid,'EXECUTE WITH GRANT OPTION')
    FROM roles CROSS JOIN pg_proc
    WHERE pronamespace='etl'::regnamespace AND has_function_privilege(who,oid,'EXECUTE')
    UNION ALL
    SELECT who, 'relation', relname, false
    FROM roles CROSS JOIN pg_class
    WHERE relnamespace='etl'::regnamespace AND relkind IN ('r','v','m','f','p')
      AND (has_any_column_privilege(who,oid,'SELECT,INSERT,UPDATE,REFERENCES')
           OR has_table_privilege(who,oid,'DELETE,TRUNCATE,TRIGGER,MAINTAIN'))
    UNION ALL
    SELECT who, 'sequence', relname, false
    FROM roles CROSS JOIN pg_sequence JOIN pg_class ON oid=seqrelid
    WHERE relnamespace='etl'::regnamespace AND has_sequence_privilege(who,seqrelid,'SELECT,UPDATE,USAGE')
    UNION ALL
    SELECT who, 'type', typname, false
    FROM roles CROSS JOIN pg_type
    WHERE typnamespace='etl'::regnamespace AND has_type_privilege(who,oid,'USAGE');
"""


def permitted(mode, rights):
    """Сверяет полный перечень прав PUBLIC и etl_runner, включая возможность их выдачи."""
    if mode == "single":
        return not rights
    assert mode == "split"
    return sorted(rights.splitlines()) == [
        "etl_runner|routine|etl.load(text,text,text,text)|f",
        "etl_runner|routine|etl.log_load_error(text,timestamp with time zone,text,text,text,text)|f",
        "etl_runner|routine|etl.retention(text)|f",
        "etl_runner|routine|etl.retention_batch(text,timestamp with time zone,text)|f",
        "etl_runner|schema|etl|f",
    ]


def snapshot(stage, *, installed=True):
    """Возвращает отсортированные хеши строк. На время сверки остановите запись и scheduler."""
    sql = "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;\n" + CATALOG
    if installed:
        sql += CORE
        for table in TABLES:
            sql += f"SELECT '{table}', xmin, row_to_json(t) FROM etl.{table} t;\n"
    records = {}
    for line in pg(sql + "COMMIT;").splitlines():
        group, row = line.split("|", 1)
        records.setdefault(group, []).append(sha256(row.encode()).hexdigest())
    remote = oracle_admin("""
        set linesize 4000 trimout on
        select 'id|'||dbid from v$database;
        select 'object|'||owner||'.'||object_name||':'||object_id from dba_objects
        where owner in ('R10_CRM','R10_BILLING') and object_type='TABLE';
        select 'grant|'||owner||'.'||table_name||':'||grantee||':'||privilege from dba_tab_privs
        where owner in ('R10_CRM','R10_BILLING');
        select 'results|'||id||':'||label||':'||to_char(updated_at,'YYYYMMDDHH24MISSFF6') from r10_crm.results;
        select 'balances|'||id||':'||label||':'||to_char(updated_at,'YYYYMMDDHH24MISSFF6') from r10_billing.balances;
    """)
    for line in remote.splitlines():
        group, row = line.split("|", 1)
        records.setdefault("oracle." + group, []).append(sha256(row.encode()).hexdigest())
    for rows in records.values():
        rows.sort()
    digest = sha256(json.dumps(records, sort_keys=True).encode()).hexdigest()
    print("Снимок", stage, digest)
    return records


def compare(before, after, *, change="none"):
    """Проверяет сохранность старых строк и OID, выделяет штатные изменения для проверки отдельно."""
    if change not in ("none", "upgrade", "switch"):
        raise ValueError(change)
    changed = set()
    if change != "none":
        # Версию, режим, владельца и штатные права проверяет сам тест перехода.
        changed.update(("core_version", "acl"))
    if change == "upgrade":
        changed.update(("routine_body", "view_body"))
    if change == "switch":
        changed.add("ownership")
    additions = {"object", "ownership", "core_column", "constraint", "schema_migrations"} if change == "upgrade" else set()
    differences = []
    for key in (before.keys() | after.keys()) - changed:
        old, new = Counter(before.get(key, [])), Counter(after.get(key, []))
        if old - new or (new - old and key not in additions):
            differences.append(key)
    assert not differences, sorted(differences)
