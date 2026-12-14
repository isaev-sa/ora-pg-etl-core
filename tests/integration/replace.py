"""Запуск из docker/ на выделенном контуре. Перезаписывает оба тестовых catalog_dst."""

import argparse
from hashlib import sha256
import json
from pathlib import Path
import subprocess

if not __debug__:
    raise SystemExit("Проверки требуют Python без -O и PYTHONOPTIMIZE")


def execute(service, *args, sql="", failure=False):
    result = subprocess.run(
        ["docker", "compose", "exec", "-T", service, *args],
        input=sql, text=True, capture_output=True, timeout=120,
    )
    if bool(result.returncode) != failure:
        raise AssertionError(result.stdout + result.stderr)
    return (result.stdout + result.stderr if failure else result.stdout).strip()


PG_COMMAND = ["postgres", "bash", "-ec", """
        PGTZ=UTC psql -XqAt -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" \
          -v app="$APP_SCHEMA" -v runner="$ETL_RUNNER" -v owner="$ETL_OWNER" \
          -v src="$READ_SCHEMA" -v dst="$WRITE_SCHEMA" -v filt="$FILTER_SCHEMA"
    """]


def pg(sql, failure=False):
    return execute(*PG_COMMAND, sql=sql, failure=failure)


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
    saved = state(flow)
    if message:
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
        after = state(flow)
        assert after["updated_at"] != saved["updated_at"]
        assert after == {**saved, "last_run_id": log["run_id"], "updated_at": after["updated_at"]}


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


def verify_mounts(setup):
    """Отклоняет контейнеры с файлами другой рабочей копии до изменения данных."""
    root = Path(__file__).resolve().parents[2]
    for service, local, remote, names in [
        ("oracle", "docker/oracle/init", setup, ("01_lab.sh", "lab.sql.in")),
        ("postgres", "docker/postgres/init", "/docker-entrypoint-initdb.d",
         ("01_lab.sh", "sql/lab.sql")),
        ("postgres", "etl/sql", "/etl",
         ("01_schema.sql", "02_load_oracle2pg.sql", "03_load_pg2oracle.sql")),
        ("airflow", "tests/integration", "/opt/airflow/tests", ("failure_dag.py",)),
    ]:
        for name in names:
            digest = sha256((root / local / name).read_bytes()).hexdigest()
            mounted = execute(service, "sha256sum", f"{remote}/{name}").split()[0]
            if digest != mounted:
                raise AssertionError(f"{service}: отличается {remote}/{name}")


def initialize(setup):
    """Повторяет установку с проверенных монтируемых каталогов обеих СУБД."""
    execute("oracle", "bash", f"{setup}/01_lab.sh")
    execute("postgres", "bash", "/docker-entrypoint-initdb.d/01_lab.sh")


def prepare(xe):
    """Проверяет версию СУБД и применяет текущий SQL даже на сохранённом томе."""
    version = oracle("select version_full from product_component_version "
                     "where product like 'Oracle Database%';")
    major = "21" if xe else "19"
    if not version.startswith(major + "."):
        raise AssertionError(f"Ожидается Oracle {major}, получено {version!r}")
    print("Oracle", version)
    setup = "/container-entrypoint-initdb.d" if xe else "/opt/oracle/scripts/setup"
    verify_mounts(setup)
    initialize(setup)
    check_contract()
    return setup


def seed(flow):
    """Готовит непустой приёмник и известное состояние каждого опыта."""
    incoming = flow.startswith("in")
    key = 80 if incoming else 90
    rows = [[key, "old"]]
    if "_" in flow:
        rows.append([key + 1, None])
    if incoming:
        pg(f"""
            BEGIN;
            DELETE FROM ONLY :"app".catalog_dst;
            INSERT INTO :"app".catalog_dst VALUES (80,'old');
            INSERT INTO :"app".catalog_dst SELECT 81,NULL WHERE {len(rows)}=2;
            COMMIT;
        """)
    else:
        oracle(f"""
            delete from catalog_dst;
            insert into catalog_dst values (90,'old');
            insert into catalog_dst select 91,null from dual where {len(rows)}=2;
            commit;
        """)
    assert target(flow) == rows
    load_id = 7 if incoming else 8
    pg(f"""
        INSERT INTO etl.table_state(id,last_watermark,last_load_id,last_run_id,updated_at)
        VALUES ('{flow}','2025-01-01',{load_id},-1,'2025-01-02 00:00:00+00')
        ON CONFLICT (id) DO UPDATE SET
            last_watermark=excluded.last_watermark, last_load_id=excluded.last_load_id,
            last_run_id=excluded.last_run_id, updated_at=excluded.updated_at;
    """)
    assert state(flow) == {
        "id": flow, "last_watermark": "2025-01-01T00:00:00", "last_load_id": load_id,
        "last_run_id": -1, "updated_at": "2025-01-02T00:00:00+00:00",
    }
    return rows


def exercise(flow):
    """Изолирует ошибку и пустой снимок. Только повтор использует прежний результат."""
    rows = seed(flow)
    if flow.endswith("_empty"):
        check_run(flow, [])
    elif flow.endswith("_bad"):
        check_run(flow, rows, "positive_id" if flow == "in_bad" else "ORA-02290")
    else:
        snapshot = [[11, "birch"], [12, None]] if flow == "in" else [[21, "pine"], [22, None]]
        check_run(flow, snapshot)
        check_run(flow, snapshot)


def check_columns():
    """Для одинаковых объектов различает явный список и пересечение без loaded_at."""
    for columns, label in [("ARRAY['id']", None), ("NULL", "birch")]:
        result = pg(f"""
            BEGIN;
            CREATE TEMP TABLE fields(id int, label text, loaded_at text DEFAULT 'auto');
            GRANT SELECT,INSERT,DELETE ON fields TO :"owner";
            SET LOCAL ROLE :"owner";
            CREATE VIEW :"filt".fields AS
                SELECT id,label,'manual'::text AS loaded_at FROM :"src".catalog_src WHERE variant=1;
            UPDATE etl.table_config SET load_cols={columns},target='pg_temp.fields'::regclass,
                source=format('%I.fields', :'filt')::regclass WHERE id='in';
            SET LOCAL ROLE :"runner"; CALL etl.load('in'); RESET ROLE;
            SELECT json_build_array(id,label,loaded_at) FROM pg_temp.fields ORDER BY id;
            ROLLBACK;
        """)
        assert [json.loads(row) for row in result.splitlines()] == [
            [11, label, "auto"], [12, None, "auto"],
        ], result
    print("column selection OK")


def check_init(setup):
    """Сравнивает обе цели, источники, все четыре таблицы метаданных и журнал."""
    metadata = """
        SELECT row_to_json(c) FROM etl.table_config c ORDER BY id;
        SELECT row_to_json(s) FROM etl.table_state s ORDER BY id;
        SELECT row_to_json(h) FROM etl.row_state h ORDER BY id,row_hash;
        SELECT row_to_json(r) FROM etl.run_log r ORDER BY run_id;
        SELECT row_to_json(a) FROM :"app".catalog a ORDER BY id;
        SET ROLE :"owner";
        SELECT row_to_json(a) FROM :"src".catalog_src a ORDER BY id;
    """
    before = pg(metadata)
    rows = {flow: target(flow) for flow in ("in", "out")}
    initialize(setup)
    assert before == pg(metadata), "init изменил метаданные или источник"
    for flow, expected in rows.items():
        assert target(flow) == expected, f"init изменил приёмник {flow}"
    print("repeat init OK", rows)


def main():
    """Проверяет снимки, счётчики и повторный init. Любая ошибка прерывает прогон."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--xe", action="store_true", help="дополнительный прогон на XE 21c")
    setup = prepare(parser.parse_args().xe)
    check_columns()
    # После принудительной остановки предыдущий finally мог не выполниться.
    cleanup = """DELETE FROM :"app".catalog
                 WHERE id=23 AND label='marker' AND private_note='cr_init';"""
    pg(cleanup)
    for flow in ("in", "out"):
        exercise(flow)
    pg("""
        INSERT INTO etl.row_state VALUES ('cr_init','marker',5,7)
        ON CONFLICT (id,row_hash) DO UPDATE SET first_seen_load=5,last_seen_load=7;
    """)
    assert pg("SELECT * FROM etl.row_state WHERE id='cr_init' AND row_hash='marker';") == "cr_init|marker|5|7"
    # Отличаем сохранение источника от повторной загрузки исходной фикстуры.
    pg("""INSERT INTO :"app".catalog VALUES (23,'marker','cr_init');""")
    try:
        check_init(setup)
    finally:
        pg(cleanup)
    for flow in ("in_bad", "out_bad", "in_empty", "out_empty"):
        exercise(flow)
    check_init(setup)


if __name__ == "__main__":
    main()
