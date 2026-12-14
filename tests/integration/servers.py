"""Проверка привязок, колонок и ключей FDW. Запуск из docker/ на выделенном контуре."""

import argparse
import json

from lab import execute, oracle, pg, prepare


def check_catalogs():
    """Сверяет позиции и опции FDW с PK, а key_cols каждого upsert с PK или UNIQUE."""
    for schema, reader, names in [
        ("src", True, ["case_src", "catalog_src", "event_src", "history_src", "state_src", "versions_src"]),
        ("dst", False, ["catalog_dst", "event_dst", "keyed_dst", "state_dst"]),
    ]:
        grants = oracle("""
            select lower(table_name)||':'||listagg(privilege, ',') within group (order by privilege)
            from all_tab_privs_recd where owner='&lab_owner' group by table_name order by table_name;
        """, reader=reader)
        expected = "SELECT" if reader else "DELETE,INSERT,SELECT"
        assert grants.split() == [f"{name}:{expected}" for name in names], grants
        remote = oracle("""
            select lower(c.table_name||'.'||c.column_name) ||
                   case when k.column_name is not null and c.table_name like '%_DST' then '*' end
            from all_tab_columns c left join (
                select a.owner,a.table_name,b.column_name from all_constraints a
                join all_cons_columns b on b.owner=a.owner and b.constraint_name=a.constraint_name
                where a.constraint_type='P' and a.status='ENABLED' and a.validated='VALIDATED'
            ) k on k.owner=c.owner and k.table_name=c.table_name and k.column_name=c.column_name
            where c.owner='&lab_owner' order by c.table_name,c.column_id;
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
    pg(f"{alter_key} (SET key 'YeS');")
    try:
        execute("postgres", "bash", "/docker-entrypoint-initdb.d/01_lab.sh")
    finally:
        pg(f"{alter_key} (SET key '{original}');")
    print("wrong table, column order, missing and false key rejected, YeS accepted")


def check_servers():
    """Одинаковые имена должны прервать init до изменения привязок и данных."""
    query = """
        SELECT s.srvname, f.ftrelid::regclass FROM pg_foreign_table f
        JOIN pg_foreign_server s ON s.oid=f.ftserver ORDER BY 1,2;
        SELECT row_to_json(c) FROM etl.table_config c ORDER BY id;
    """
    before = pg(query)
    error = execute("postgres", "bash", "-ec", """
        export WRITE_SERVER="$READ_SERVER"
        exec bash /docker-entrypoint-initdb.d/01_lab.sh
    """, failure=True)
    assert "READ_SERVER" in error and "WRITE_SERVER" in error, error
    error = execute("postgres", "bash", "-ec", """
        prefix=$(printf 's%.0s' {1..63})
        export READ_SERVER="${prefix}r" WRITE_SERVER="${prefix}w"
        exec bash /docker-entrypoint-initdb.d/01_lab.sh
    """, failure=True)
    assert "READ_SERVER" in error and "WRITE_SERVER" in error, error
    error = execute("postgres", "bash", "-ec", """
        export LAB_WRITER="$LAB_READER"
        exec bash /docker-entrypoint-initdb.d/01_lab.sh
    """, failure=True)
    assert "mappings oracle_fdw" in error, error
    assert pg(query) == before
    print("distinct FDW servers OK")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--xe", action="store_true")
    prepare(parser.parse_args().xe)
    check_servers()
    check_binding_errors()
    check_catalogs()
