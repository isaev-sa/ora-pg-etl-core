"""Проверка привязок, колонок и ключей FDW. Запуск из docker/ на выделенном контуре."""

import argparse

from lab import execute, oracle, pg, prepare


def check_catalogs():
    """Сверяет порядок полей и key=true с фактическими колонками и PK Oracle."""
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
                where a.constraint_type='P' and a.status='ENABLED'
            ) k on k.owner=c.owner and k.table_name=c.table_name and k.column_name=c.column_name
            where c.owner='&lab_owner' order by c.table_name,c.column_id;
        """, reader=reader)
        local = pg(f"""
            SELECT c.relname || '.' || a.attname ||
                   CASE WHEN 'key=true'=ANY(a.attfdwoptions) THEN '*' ELSE '' END
            FROM pg_attribute a JOIN pg_class c ON c.oid=a.attrelid
            WHERE c.relnamespace=format('%I', :'{schema}')::regnamespace AND c.relkind='f'
              AND a.attnum>0 AND NOT a.attisdropped
            ORDER BY c.relname,a.attnum;
        """)
        assert local.splitlines() == remote.split(), (local, remote)
    assert oracle("""
        select listagg(b.column_name, ',') within group (order by b.position)
        from all_constraints a join all_cons_columns b
          on b.owner=a.owner and b.constraint_name=a.constraint_name
        where a.owner='&lab_owner' and a.table_name='KEYED_DST' and a.constraint_type='U'
          and a.status='ENABLED' group by a.constraint_name;
    """) == "REGION_ID,ID"
    print("Oracle grants, positions, PK and UNIQUE OK")


def check_binding_errors():
    """Подмена объекта, порядка или части PK должна остановить повторный init."""
    swap = """
        ALTER FOREIGN TABLE :"dst".keyed_dst RENAME region_id TO tmp_region;
        ALTER FOREIGN TABLE :"dst".keyed_dst RENAME id TO region_id;
        ALTER FOREIGN TABLE :"dst".keyed_dst RENAME tmp_region TO id;
    """
    for change, restore in [
        ("""ALTER FOREIGN TABLE :"src".case_src OPTIONS (SET table 'STATE_SRC');""",
         """ALTER FOREIGN TABLE :"src".case_src OPTIONS (SET table 'CASE_SRC');"""),
        (swap, swap),
        ("""ALTER FOREIGN TABLE :"dst".keyed_dst ALTER record_no OPTIONS (DROP key);""",
         """ALTER FOREIGN TABLE :"dst".keyed_dst ALTER record_no OPTIONS (ADD key 'true');"""),
    ]:
        pg(f"BEGIN; {change} COMMIT;")
        try:
            error = execute("postgres", "bash", "/docker-entrypoint-initdb.d/01_lab.sh", failure=True)
            assert "mappings oracle_fdw" in error, error
        finally:
            pg(f"BEGIN; {restore} COMMIT;")
    print("wrong table, column order and missing key rejected")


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
