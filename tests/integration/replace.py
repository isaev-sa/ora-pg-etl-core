"""Запуск из docker/ на выделенном контуре. Перезаписывает оба тестовых catalog_dst."""

import json
import subprocess


def execute(service, *args, sql="", failure=False):
    result = subprocess.run(
        ["docker", "compose", "exec", "-T", service, *args],
        input=sql, text=True, capture_output=True, timeout=120,
    )
    if bool(result.returncode) != failure:
        raise AssertionError(result.stdout + result.stderr)
    return (result.stdout + result.stderr if failure else result.stdout).strip()


def pg(sql, failure=False):
    return execute("postgres", "bash", "-ec", """
        psql -XqAt -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" \
          -v app="$APP_SCHEMA" -v runner="$ETL_RUNNER" -v owner="$ETL_OWNER" \
          -v src="$READ_SCHEMA" -v dst="$WRITE_SCHEMA"
    """, sql=sql, failure=failure)


def oracle(sql):
    # Новое прямое соединение исключает повторное использование сессии oracle_fdw.
    return execute("oracle", "bash", "-ec", """
        { echo "define lab_owner=$LAB_OWNER"; cat; } |
            sqlplus -s -L "$LAB_WRITER/$WRITE_PASS@//localhost:1521/$LAB_PDB"
    """, sql="""
        whenever sqlerror exit failure rollback
        set pagesize 0 verify off feedback off linesize 200
        alter session set current_schema = &lab_owner;
    """ + sql + "\nexit success\n")


def target(flow):
    if flow.startswith("in"):
        rows = pg('SELECT json_build_array(id,label) FROM :"app".catalog_dst ORDER BY id;')
    else:
        rows = oracle("select json_array(id,label null on null) from catalog_dst order by id;")
    return [json.loads(row) for row in rows.splitlines() if row.strip()]


def state(flow):
    return json.loads(pg(f"SELECT row_to_json(s) FROM etl.table_state s WHERE id='{flow}';"))


def check_run(flow, expected, message=None):
    before = target(flow)
    last = int(pg("SELECT coalesce(max(run_id),0) FROM etl.run_log;"))
    if message:
        saved = state(flow)
        output = execute("airflow", "airflow", "tasks", "test", "--subdir",
                         "/opt/airflow/tests/failure_dag.py", "lab_rollback", flow,
                         "2025-01-01", failure=True)
        assert message in output, output
        assert state(flow) == saved
        print("state unchanged", saved)
        counts = (0, 0)
    else:
        pg(f"""SET ROLE :"runner"; CALL etl.load('{flow}', 'full', 'none');""")
        counts = (len(before), len(expected))

    actual = target(flow)
    assert actual == expected, (flow, actual, expected)
    log = json.loads(pg(f"SELECT row_to_json(r) FROM etl.run_log r WHERE run_id > {last};"))
    print(flow, log["run_id"], log["status"], log["deleted"], log["inserted"], actual, log["error"] or "")
    assert log["id"] == flow and log["profile"] == "State-replace"
    assert log["direction"] == ("oracle2pg" if flow.startswith("in") else "pg2oracle")
    assert log["started_at"] <= log["finished_at"]
    assert (log["deleted"], log["inserted"]) == counts
    assert log["updated"] == log["new_versions"] == 0
    if message:
        assert log["status"] == "error" and message in log["error"]
        assert "INSERT INTO" in log["error"]
    else:
        assert log["status"] == "ok" and log["error"] is None
        assert state(flow)["last_run_id"] == log["run_id"]


def check_contract():
    """Проверяет права и отказ до записи. Тестовые изменения конфига откатываются."""
    assert pg("""
        SELECT string_agg(proname, ',' ORDER BY proname) FROM pg_proc
        WHERE pronamespace = 'etl'::regnamespace
          AND has_function_privilege(:'runner', oid, 'EXECUTE');
    """) == "load,log_load_error"
    for query in ('TABLE etl.table_config', 'TABLE :"src".catalog_src', 'TABLE :"dst".catalog_dst'):
        error = pg(f'SET ROLE :"runner"; {query};', failure=True)
        assert "permission denied" in error, error

    for setup, call, reason in [
        ("", "load('missing')", "не найден"),
        ("enabled=false", "load('in')", "отключён"),
        ("", "load('in','incremental')", "неподдерживаемые параметры"),
        ("", "load('out',null,'by_hash')", "неподдерживаемые параметры"),
        ("", "load('in',null,null,'pg2oracle')", "локальный источник"),
        ("load_cols=ARRAY['id','id']", "load('in')", "load_cols"),
        ("load_cols=ARRAY['missing']", "load('in')", "load_cols"),
        ("", "log_load_error('in',now(),'ok','x')", "error/unknown"),
    ]:
        change = f"UPDATE etl.table_config SET {setup} WHERE id='in';" if setup else ""
        error = pg(f'BEGIN; {change} SET ROLE :"runner"; CALL etl.{call}; ROLLBACK;', failure=True)
        assert reason in error, error
    assert pg("""
        SET ROLE :"owner";
        SELECT count(*), count(distinct changed_at) FROM :"src".state_src;
        SELECT count(*), count(distinct changed_at) FROM :"app".state_src;
    """).splitlines() == ["10000|10000"] * 2
    print("permissions, validation and fixtures OK")


def main():
    """Проверяет снимки, счётчики и повторный init. Ошибка любой проверки прерывает прогон."""
    check_contract()
    pg("""
        DELETE FROM :"app".catalog_dst;
        INSERT INTO :"app".catalog_dst VALUES (80,'old');
        INSERT INTO etl.table_state(id,last_watermark,last_load_id)
        VALUES ('in_bad','2025-01-01',7),('out_bad','2025-01-01',8)
        ON CONFLICT DO NOTHING;
    """)
    oracle("delete from catalog_dst;\ninsert into catalog_dst values (90,'old');\ncommit;")
    for flow, snapshot, error in [
        ("in", [[11, "birch"], [12, None]], "positive_id"),
        ("out", [[21, "pine"], [22, None]], "ORA-02290"),
    ]:
        assert target(flow) == [[80 if flow == "in" else 90, "old"]]
        check_run(flow, snapshot)
        check_run(flow, snapshot)
        check_run(flow + "_bad", snapshot, error)
        check_run(flow + "_empty", [])

    metadata = """
        SELECT row_to_json(c) FROM etl.table_config c ORDER BY id;
        SELECT row_to_json(s) FROM etl.table_state s ORDER BY id;
        SELECT row_to_json(r) FROM etl.run_log r ORDER BY run_id;
        SELECT row_to_json(a) FROM :"app".catalog a ORDER BY id;
        SET ROLE :"owner";
        SELECT row_to_json(a) FROM :"src".catalog_src a ORDER BY id;
    """
    before = pg(metadata)
    execute("oracle", "bash", "-ec", """
        for path in /opt/oracle/scripts/setup /container-entrypoint-initdb.d; do
            if test -f "$path/01_lab.sh"; then exec bash "$path/01_lab.sh"; fi
        done
        exit 1
    """)
    execute("postgres", "bash", "/docker-entrypoint-initdb.d/01_lab.sh")
    assert before == pg(metadata) and target("in") == target("out") == []
    print("repeat init OK")


if __name__ == "__main__":
    main()
