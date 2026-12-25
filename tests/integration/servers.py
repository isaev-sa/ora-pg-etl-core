"""Проверка привязок, колонок и ключей FDW. Запуск из docker/ на выделенном контуре."""

import argparse
import json
from uuid import uuid4

from fixtures import oracle_admin
from lab import execute, oracle, pg, prepare


def check_catalogs(shared):
    """Сверяет позиции и опции FDW с PK, а key_cols каждого upsert с PK или UNIQUE."""
    groups = [
        ("src", True, ["case_src", "catalog_src", "event_src", "history_src", "state_src", "versions_src"]),
        ("dst", False, ["catalog_dst", "event_dst", "keyed_dst", "state_dst"]),
    ]
    for schema, reader, names in groups:
        grants = oracle("""
            select lower(table_name)||':'||listagg(privilege, ',') within group (order by privilege)
            from all_tab_privs_recd where owner='&lab_owner' group by table_name order by table_name;
        """, reader=reader)
        expected = []
        for _, source, tables in groups:
            if shared or source == reader:
                rights = "SELECT" if source else "DELETE,INSERT,SELECT"
                expected.extend(f"{name}:{rights}" for name in tables)
        assert grants.split() == sorted(expected), grants
        tables = ",".join(f"'{name.upper()}'" for name in names)
        remote = oracle(f"""
            select lower(c.table_name||'.'||c.column_name) ||
                   case when k.column_name is not null and c.table_name like '%_DST' then '*' end
            from all_tab_columns c left join (
                select a.owner,a.table_name,b.column_name from all_constraints a
                join all_cons_columns b on b.owner=a.owner and b.constraint_name=a.constraint_name
                where a.constraint_type='P' and a.status='ENABLED' and a.validated='VALIDATED'
            ) k on k.owner=c.owner and k.table_name=c.table_name and k.column_name=c.column_name
            where c.owner='&lab_owner' and c.table_name in ({tables}) order by c.table_name,c.column_id;
        """, reader=reader)
        local = pg(f"""
            SELECT c.relname || '.' || a.attname ||
                   CASE WHEN etl.oracle_key(a.attfdwoptions) THEN '*' ELSE '' END
            FROM pg_attribute a JOIN pg_class c ON c.oid=a.attrelid
            WHERE c.relnamespace=format('%I', :'{schema}')::regnamespace AND c.relkind='f'
              AND a.attnum>0 AND NOT a.attisdropped
            ORDER BY c.relname,a.attnum;
        """)
        assert local.splitlines() == remote.split(), (local, remote)
    remote_keys = oracle("""
        select json_array(lower(a.table_name),json_arrayagg(lower(b.column_name)))
        from all_constraints a join all_cons_columns b
          on b.owner=a.owner and b.constraint_name=a.constraint_name
        where a.owner='&lab_owner' and a.constraint_type in ('P','U')
          and a.status='ENABLED' and a.validated='VALIDATED'
        group by a.table_name,a.constraint_name;
    """)
    unique = {(table, tuple(sorted(columns))) for table, columns in
              map(json.loads, remote_keys.splitlines())}
    flows = pg("""
        SELECT json_build_array(c.id,t.relname,c.key_cols)
        FROM etl.table_config c JOIN pg_class t ON t.oid=c.target
        WHERE c.direction='pg2oracle' AND c.write_mode='upsert'
          AND t.relnamespace=format('%I', :'dst')::regnamespace;
    """)
    assert flows
    for flow, table, columns in map(json.loads, flows.splitlines()):
        assert (table, tuple(sorted(columns))) in unique, (flow, table, columns, unique)
    print("Oracle grants, positions, PK and UNIQUE OK")


def check_binding_errors():
    """Подмена объекта, порядка или части PK должна остановить повторный init."""
    original = pg("""
        SELECT option_value FROM pg_attribute a, pg_options_to_table(a.attfdwoptions)
        WHERE a.attrelid=format('%I.keyed_dst', :'dst')::regclass
          AND a.attname='record_no' AND option_name='key';
    """)
    assert original.lower() in ("true", "yes", "on"), original
    alter_key = 'ALTER FOREIGN TABLE :"dst".keyed_dst ALTER record_no OPTIONS'
    swap = """
        ALTER FOREIGN TABLE :"dst".keyed_dst RENAME region_id TO tmp_region;
        ALTER FOREIGN TABLE :"dst".keyed_dst RENAME id TO region_id;
        ALTER FOREIGN TABLE :"dst".keyed_dst RENAME tmp_region TO id;
    """
    for change, restore in [
        ("""ALTER FOREIGN TABLE :"src".case_src OPTIONS (SET table 'STATE_SRC');""",
         """ALTER FOREIGN TABLE :"src".case_src OPTIONS (SET table 'CASE_SRC');"""),
        (swap, swap),
        (f"{alter_key} (DROP key);", f"{alter_key} (ADD key '{original}');"),
        (f"{alter_key} (SET key 'off');", f"{alter_key} (SET key '{original}');"),
    ]:
        pg(f"BEGIN; {change} COMMIT;")
        try:
            error = execute("postgres", "bash", "/docker-entrypoint-initdb.d/01_lab.sh", failure=True)
            assert "mappings oracle_fdw" in error, error
        finally:
            pg(f"BEGIN; {restore} COMMIT;")
    for option, value in (("dblink", "OTHER"), ("readonly", "true")):
        alter = 'ALTER FOREIGN TABLE :"dst".catalog_dst OPTIONS'
        pg(f"{alter} (ADD {option} '{value}');")
        try:
            error = execute("postgres", "bash", "/docker-entrypoint-initdb.d/01_lab.sh", failure=True)
            assert "сохранённые маршруты" in error, error
        finally:
            pg(f"{alter} (DROP {option});")
    pg(f"{alter_key} (SET key 'YeS');")
    try:
        execute("postgres", "bash", "/docker-entrypoint-initdb.d/01_lab.sh")
    finally:
        pg(f"{alter_key} (SET key '{original}');")
    print("wrong table, column order, missing and false key, dblink and readonly rejected, YeS accepted")


def check_reconfigured_flows():
    """Повторный init сохраняет ручные маршруты и отклоняет смену схемы стенда до CREATE."""
    name = "filter_" + uuid4().hex
    pg("""
        UPDATE etl.table_config SET source=format('%I.catalog_src', :'src')::regclass WHERE id='in';
        UPDATE etl.table_config SET source=format('%I.state_src', :'src')::regclass WHERE id='in_state';
    """)
    try:
        before = pg("SELECT xmin,id,source,registered_route FROM etl.table_config WHERE id IN ('in','in_state') ORDER BY id")
        execute("postgres", "bash", "/docker-entrypoint-initdb.d/01_lab.sh")
        error = execute("postgres", "env", f"FILTER_SCHEMA={name}", "bash",
                        "/docker-entrypoint-initdb.d/01_lab.sh", failure=True)
        assert "сохранённые маршруты" in error and pg(f"SELECT to_regnamespace('{name}') IS NULL") == "t"
        assert pg("SELECT xmin,id,source,registered_route FROM etl.table_config WHERE id IN ('in','in_state') ORDER BY id") == before
    finally:
        pg("""
            UPDATE etl.table_config SET source=format('%I.catalog', :'filt')::regclass WHERE id='in';
            UPDATE etl.table_config SET source=format('%I.active_state', :'filt')::regclass WHERE id='in_state';
        """)


def check_oracle_users(setup):
    """Изменение имён в окружении не должно расширить права на заполненном томе."""
    grants = """
        set linesize 4000
        select grantee, table_name, privilege from dba_tab_privs
        where owner=sys_context('USERENV', 'CURRENT_SCHEMA') order by 1,2,3;
    """
    before = oracle_admin(grants)
    assert "STATE_SRC" in before and "STATE_DST" in before
    error = execute("oracle", "bash", "-ec", """
        export WRITE_SERVER="$READ_SERVER" LAB_SHARED="$LAB_READER"
        exec bash "$1/01_lab.sh"
    """, "--", setup, failure=True)
    assert "LAB_SHARED" in error, error
    error = execute("oracle", "bash", "-ec", """
        export WRITE_SERVER="$READ_SERVER" LAB_SHARED=CRM_READER
        exec bash "$1/01_lab.sh"
    """, "--", setup, failure=True)
    assert "пользователем проекта" in error, error
    error = execute("oracle", "bash", "-ec", """
        if [[ "$READ_SERVER" == "$WRITE_SERVER" ]]; then
            export READ_SERVER=reader WRITE_SERVER=writer LAB_READER="$LAB_SHARED"
        else
            export WRITE_SERVER="$READ_SERVER" LAB_SHARED="$LAB_READER" LAB_READER="$LAB_WRITER"
        fi
        exec bash "$1/01_lab.sh"
    """, "--", setup, failure=True)
    assert "ORA-20002" in error, error
    assert oracle_admin(grants) == before
    print("Oracle grants unchanged after rejected mode switch")


def check_servers(shared):
    """Повторный init проверяет режим, серверы и пользователя без смены существующих привязок."""
    query = """
        SELECT s.srvname, f.ftrelid::regclass FROM pg_foreign_table f
        JOIN pg_foreign_server s ON s.oid=f.ftserver ORDER BY 1,2;
        SELECT oid,umserver,umuser,md5(umoptions::text) FROM pg_user_mapping ORDER BY oid;
        SELECT to_regclass('etl.oracle_policy') IS NULL;
        SELECT row_to_json(c) FROM etl.table_config c ORDER BY id;
        SELECT xmin, * FROM etl.oracle_bindings ORDER BY id;
    """
    before = pg(query)
    assert pg("""
        SELECT count(*) FROM pg_user_mappings
        WHERE srvname IN (:'rs', :'ws') AND usename=:'owner';
    """) == ("1" if shared else "2")
    execute("postgres", "bash", "/docker-entrypoint-initdb.d/01_lab.sh")
    # Сменить режим на заполненном томе простым переименованием нельзя.
    error = execute("postgres", "bash", "-ec", """
        if [[ "$READ_SERVER" == "$WRITE_SERVER" ]]; then
            export WRITE_SERVER=other_writer
            if [[ "$READ_SERVER" == "$WRITE_SERVER" ]]; then export WRITE_SERVER=other_server; fi
        else
            export WRITE_SERVER="$READ_SERVER"
        fi
        exec bash /docker-entrypoint-initdb.d/01_lab.sh
    """, failure=True)
    assert "mappings oracle_fdw" in error, error
    error = execute("postgres", "bash", "-ec", """
        if [[ "$READ_SERVER" == "$WRITE_SERVER" ]]; then
            export READ_SERVER="reader_$1" WRITE_SERVER="writer_$1"
        else
            export READ_SERVER="shared_$1" WRITE_SERVER="shared_$1"
        fi
        export READ_SCHEMA="src_$1" WRITE_SCHEMA="dst_$1"
        exec bash /docker-entrypoint-initdb.d/01_lab.sh
    """, "--", uuid4().hex, failure=True)
    assert "сохранённые маршруты" in error, error
    error = execute("postgres", "bash", "-ec", """
        prefix=$(printf 's%.0s' {1..63})
        export READ_SERVER="${prefix}r" WRITE_SERVER="${prefix}w"
        exec bash /docker-entrypoint-initdb.d/01_lab.sh
    """, failure=True)
    assert "слишком длинное имя" in error, error
    error = execute("postgres", "bash", "-ec", """
        export LAB_WRITER="$LAB_READER" LAB_SHARED="$LAB_READER"
        exec bash /docker-entrypoint-initdb.d/01_lab.sh
    """, failure=True)
    assert "mappings oracle_fdw" in error, error
    error = execute("postgres", "bash", "-ec", """
        export WRITE_SERVER=crm_read
        exec bash /docker-entrypoint-initdb.d/01_lab.sh
    """, failure=True)
    assert "READ_SERVER" in error and "WRITE_SERVER" in error, error
    assert pg(query) == before
    print("shared FDW server OK" if shared else "distinct FDW servers OK")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--xe", action="store_true")
    setup = prepare(parser.parse_args().xe)
    shared = pg("SELECT :'rs' = :'ws';") == "t"
    check_oracle_users(setup)
    check_servers(shared)
    check_reconfigured_flows()
    check_binding_errors()
    check_catalogs(shared)
