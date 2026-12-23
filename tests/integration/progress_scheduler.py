"""Наблюдение за плановой задачей и её штатным повтором на отдельной копии XE."""

import argparse
from contextlib import closing
import os
from pathlib import Path
import re

import psycopg2

from lab import execute, pg, verify_mounts
from r11_airflow import ROOT, PRODUCTS, fingerprint, finished, log, meta, pause, version, wait
from r11_faults import _attempts, _task_log
from r12_lab import compose


FLOW = "crm__products"
MARKER = "progress_test_rejected"
OBSERVER = "SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND application_name='etl_load_observer';"


def _gate():
    # Соединение держит только блокировку общей цели в одноразовой dwh.
    port = os.environ["PG_PORT"]
    assert compose("port", "postgres", "5432") == f"127.0.0.1:{port}"
    assert not any(k.startswith("PG") and k != "PG_PORT" for k in os.environ)
    return psycopg2.connect(host="127.0.0.1", port=port, dbname="dwh", user="postgres",
                            password=execute("postgres", "printenv", "POSTGRES_PASSWORD"), connect_timeout=3)


def _install_trigger():
    # Достаточно времени для второго опроса после перехода с блокировки на upsert.
    pg("""
        BEGIN;
        CREATE FUNCTION crm.progress_insert() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            PERFORM pg_sleep(7);
            RAISE EXCEPTION 'progress_test_rejected';
        END;
        $$;
        REVOKE ALL ON FUNCTION crm.progress_insert() FROM PUBLIC;
        CREATE TRIGGER progress_insert BEFORE INSERT ON crm.products
            FOR EACH STATEMENT EXECUTE FUNCTION crm.progress_insert();
        COMMIT;
    """)


def _progress_entries(output):
    prefix = f"Поток {FLOW} "
    return [line.split(prefix, 1)[1] for line in output.splitlines() if prefix + "PID=" in line]


def _is_target_lock(entry, pid, blocker):
    return re.fullmatch(
        rf"PID={pid} шаг=2 target_lock начало=\S+ измерение=\S+ "
        r"длительность=[0-9]+\.[0-9]{3} с ожидание=[0-9]+\.[0-9]{3} с "
        rf"начало_ожидания=\S+ blocking_pids=\[{blocker}\]", entry,
    ) is not None


def _target_lock_reported(run, pid, blocker):
    entries = _progress_entries(_task_log(PRODUCTS, run, "load"))
    return len(entries) == 1 and _is_target_lock(entries[0], pid, blocker)


def _first_attempt():
    with closing(_gate()) as conn, conn.cursor() as c:
        c.execute("SELECT system_identifier::text FROM pg_control_system()")
        assert c.fetchone() == (pg("SELECT system_identifier FROM pg_control_system();"),)
        c.execute("SELECT pg_advisory_xact_lock(4543564, 'crm.products'::regclass::oid::int)")
        blocker = conn.get_backend_pid()
        pause(PRODUCTS, False)
        run = wait("первый запуск", lambda: meta(
            f"SELECT run_id FROM dag_run WHERE dag_id='{PRODUCTS}' AND run_type='scheduled' AND state='running'"))
        pid = wait("ожидание общей цели", lambda: pg(f"""
            SELECT pid FROM etl.load_progress WHERE id='{FLOW}' AND step_name='target_lock'
              AND wait_started_at BETWEEN started_at AND observed_at AND wait_event_type='Lock'
              AND blocking_pids=ARRAY[{blocker}] AND duration>interval '2.5 seconds';
        """))
        assert pid.isdigit()
        # Соединение наблюдателя видно ещё до проверки сеанса и первого опроса.
        wait("сообщение target_lock", lambda: _target_lock_reported(run, pid, blocker), timeout=20)
        assert pg(OBSERVER) == "1"
        assert pg(f"SELECT count(*) FROM etl.run_log WHERE id='{FLOW}';") == "0"
        conn.rollback()
    wait("переход к записи", lambda: pg(f"""
        SELECT step_name FROM etl.load_progress WHERE pid={pid} AND id='{FLOW}' AND step_name='upsert';
    """), timeout=20)
    wait("повтор после отката", lambda: meta(
        f"SELECT state FROM task_instance WHERE dag_id='{PRODUCTS}' AND run_id='{run}' "
        "AND task_id='load'") == "up_for_retry")
    assert pg(OBSERVER) == "0" and _attempts(PRODUCTS, run) == 1
    assert pg(f"""
        SELECT status,inserted,updated,deleted,new_versions,steps IS NULL,position('{MARKER}' IN error)>0
        FROM etl.run_log WHERE id='{FLOW}';
        SELECT count(*) FROM crm.products;
        SELECT count(*) FROM etl.table_state WHERE id='{FLOW}';
    """) == "error|0|0|0|0|t|t\n0\n0"
    output = _task_log(PRODUCTS, run, "load")
    assert not any(s in output for s in (MARKER, "E2:", "COMMIT подтверждён", "Прогресс загрузки недоступен"))
    entries = _progress_entries(output)
    assert len(entries) == 2 and all(line.startswith(f"PID={pid} ") for line in entries)
    assert _is_target_lock(entries[0], pid, blocker) and " upsert " in entries[1]
    assert all("измерение=" in line and "длительность=" in line for line in entries)
    log("журнал первой попытки проверен", pid=pid, blocker=blocker, steps=["target_lock", "upsert"])
    return run


def _retry(run):
    # Снимаем причину ошибки и сохраняем паузу внутри DML для опроса.
    # Задачу повторяет сам scheduler со штатной задержкой Airflow.
    pg("""
        CREATE OR REPLACE FUNCTION crm.progress_insert() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            PERFORM pg_sleep(4);
            RETURN NULL;
        END;
        $$;
    """)
    finished(PRODUCTS, run, timeout=600)
    assert _attempts(PRODUCTS, run) == 2 and pg(OBSERVER) == "0"
    assert pg(f"""
        SELECT string_agg(status,',' ORDER BY run_id) FROM etl.run_log WHERE id='{FLOW}';
        SELECT string_agg(step_name,',' ORDER BY step_no) FROM etl.load_step_history
        WHERE id='{FLOW}' AND run_id=(SELECT last_run_id FROM etl.table_state WHERE id='{FLOW}');
        SET ROLE :"owner";
        SELECT count(*) FROM ((TABLE crm.products EXCEPT ALL TABLE oracle_crm.products)
            UNION ALL (TABLE oracle_crm.products EXCEPT ALL TABLE crm.products)) diff;
    """) == "error,ok\nvalidate,target_lock,relation_lock,prepare,read_source,deduplicate,compare,upsert,verify,finish\n0"
    output = _task_log(PRODUCTS, run, "load")
    assert not any(s in output for s in (MARKER, "E2:", "Прогресс загрузки недоступен"))
    assert output.count(f"Поток {FLOW} PID=") == 3 and output.count("COMMIT подтверждён") == 1
    assert re.search(r"COMMIT подтверждён, ожидание ответа [0-9]+\.[0-9]{3} с", output)
    log("проверен автоматический повтор", attempts=2, history=10, statuses=["error", "ok"])


def main():
    """Проверяет журнал и повтор. При несоответствии останавливает проверку с ошибкой."""
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--xe", action="store_true", required=True)
    parser.parse_args()
    if ((ROOT / ".git").exists() or os.getenv("R11_DISPOSABLE") != str(ROOT)
            or Path.cwd() != ROOT / "docker" or os.getenv("LAB_IMAGE") != "gvenzl/oracle-xe:21-slim-faststart"
            or os.getenv("R12_MODE")):
        raise SystemExit("Требуется отдельная копия split с Oracle XE")
    verify_mounts("/container-entrypoint-initdb.d")
    container = fingerprint()
    generation = version(FLOW)
    assert meta(f"SELECT is_paused FROM dag WHERE dag_id='{PRODUCTS}'") == "t"
    assert meta(f"SELECT count(*) FROM dag_run WHERE dag_id='{PRODUCTS}'") == "0"
    assert pg("SELECT count(*) FROM crm.products;") == "0"
    # Удалять можно только объекты, созданные этим запуском.
    _install_trigger()
    try:
        _retry(_first_attempt())
    finally:
        pause(PRODUCTS)
        pg("""
            DROP TRIGGER progress_insert ON crm.products;
            DROP FUNCTION crm.progress_insert();
        """)
    assert generation == version(FLOW) and fingerprint() == container
    log("scheduler progress verified", container=container)


if __name__ == "__main__":
    main()
