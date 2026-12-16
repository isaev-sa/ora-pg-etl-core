"""Р9.3. Один запуск оператора на опыт. Требуется чистый выделенный стенд с dev."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import datetime
from hashlib import sha256
import json
from pathlib import Path

from config_demo import cli
from config_objects import ROOT, lab_names
from fixtures import snapshot
from lab import check_log, execute, oracle, pg
from relations import session, wait_for_lock
from replace import target


DAG = "/opt/airflow/tests/airflow_load_dag.py"
IDS = "'in','out','in_bad','out_bad','in_full','r93_missing','r93_read','r93_out_read','r93_change'"
INITIAL = {"in": [[80, "old"]], "out": [[90, "old"]]}
LOADED = {"in": [[11, "birch"], [12, None]], "out": [[21, "pine"], [22, None]]}


def targets():
    """Читает оба справочника независимо от Airflow, Oracle напрямую через SQL*Plus."""
    return {name: target(name) for name in ("in", "out")}


@contextmanager
def fixtures():
    """Ставит пробы на свободных именах, после серии восстанавливает исходные строки."""
    before = snapshot({})
    assert targets() == INITIAL
    assert not pg(f"""
        SELECT id FROM etl.table_config WHERE starts_with(id,'r93_')
        UNION ALL SELECT id FROM etl.table_state WHERE id IN ({IDS})
        UNION ALL SELECT id FROM etl.run_log WHERE id IN ({IDS}) OR status='running';
    """)
    pg("""
        BEGIN;
        SET LOCAL ROLE :"owner";
        CREATE VIEW :"filt".r93_read AS
            SELECT id, (label::integer)::text AS label FROM :"src".catalog_src WHERE variant=1;
        -- Отказ чтения только на тестовой копии, в том числе для её владельца.
        CREATE TABLE :"filt".r93_out_read AS TABLE :"app".catalog;
        ALTER TABLE :"filt".r93_out_read ENABLE ROW LEVEL SECURITY;
        ALTER TABLE :"filt".r93_out_read FORCE ROW LEVEL SECURITY;
        INSERT INTO etl.table_config(id,direction,profile,source,target,load_mode,write_mode,delete_check_mode,load_cols)
        SELECT name,direction,profile,
               CASE WHEN name='r93_change' THEN source ELSE format('%I.%I', :'filt',name)::regclass END,
               target,load_mode,write_mode,delete_check_mode,load_cols
        FROM etl.table_config JOIN (VALUES ('in','r93_read'),('in','r93_change'),('out','r93_out_read'))
            AS copies(base,name) ON id=base;
        INSERT INTO etl.table_state(id,last_watermark,last_load_id,last_run_id,updated_at)
        SELECT id,'2025-01-01',8,-1,'2025-01-02 00:00:00+00'
        FROM etl.table_config WHERE id IN ('in','out','in_bad','out_bad','r93_read','r93_out_read');
        COMMIT;
    """)
    try:
        yield
    finally:
        try:
            pg(f"""
                BEGIN;
                DELETE FROM etl.run_log WHERE id IN ({IDS});
                DELETE FROM etl.table_state WHERE id IN ({IDS});
                DELETE FROM etl.table_config WHERE id IN ('r93_change','r93_read','r93_out_read');
                DROP VIEW :"filt".r93_read;
                DROP TABLE :"filt".r93_out_read;
                DELETE FROM :"app".catalog_dst;
                INSERT INTO :"app".catalog_dst VALUES (80,'old');
                COMMIT;
            """)
        finally:
            oracle("delete from catalog_dst;\ninsert into catalog_dst values (90,'old');\ncommit;")
        assert targets() == INITIAL and snapshot({}) == before
        print("targets, config, states and prior log restored")


def observe():
    """Возвращает обе таблицы состояния, все попытки и время из отдельной сессии."""
    rows = snapshot({':"app"': ("state_dst",)})
    stamp = datetime.fromisoformat(pg("SELECT clock_timestamp();"))
    states = {s["id"]: s for s in json.loads(rows["etl.table_state"])}
    logs = sorted(json.loads(rows["etl.run_log"]), key=lambda r: r["run_id"])
    return states, rows["etl.row_state"], rows[':"app".state_dst'], logs, stamp


def change_during_attempt(args, previous):
    """Дожидается второй фазы вызова и фиксирует новую настройку до записи в журнал."""
    with ThreadPoolExecutor(max_workers=1) as pool, session() as send:
        send("DO $$BEGIN PERFORM pg_advisory_xact_lock(9303, 1); END$$;")
        pending = pool.submit(execute, *args, failure=True)
        wait_for_lock("classid=9303 AND objid=1 AND objsubid=2")
        assert observe()[:-1] == previous and targets() == LOADED
        changed = send("""
            UPDATE etl.table_config SET profile='State-full', write_mode='upsert', key_cols=ARRAY['id']
            WHERE id='r93_change' RETURNING profile,direction;
        """, fetch=True)
        assert changed == "State-full|oracle2pg"
        send("COMMIT;")
        return pending.result(timeout=35)


def attempt(name, *, run_type="manual", conf=None, reason=None):
    """Сверяет одну попытку, включая полный текст исключения и прежние записи журнала."""
    rows = targets()
    before = observe()
    states, history, disabled_target, logs, start = before
    last = logs[-1]["run_id"] if logs else 0
    args = ("airflow", "python", DAG, name, run_type, json.dumps(conf or {}))
    if run_type == "cli":
        execute("airflow", "airflow", "tasks", "test", "--subdir", DAG, "lab_load", name, "2025-01-01")
    else:
        if name == "r93_change":
            output = change_during_attempt(args, before[:-1])
        else:
            output = execute(*args, failure=bool(reason))
        digest, = [line[4:] for line in output.splitlines() if line.startswith("R93 ")]

    after, other_history, other_target, current, end = observe()
    assert history == other_history and disabled_target == other_target
    assert current[:-1] == logs and current[-1]["run_id"] > last
    assert all(r["status"] != "running" for r in current)
    profile = "State-full" if name == "in_full" else "State-replace"
    outbound = name.startswith("out") or name in ("r93_change", "r93_out_read")
    direction = "pg2oracle" if outbound else "oracle2pg"
    counts = (0, 0, 0, 0) if reason else (2, 0, len(rows[name]), 0)
    record = check_log(last, name, profile, direction, counts, reason)
    started = datetime.fromisoformat(record["started_at"])
    finished = datetime.fromisoformat(record["finished_at"])
    assert start <= started <= finished <= end
    if reason:
        assert sha256(record["error"].encode()).hexdigest() == digest
        if name.endswith("_bad"):
            assert "INSERT INTO" in record["error"] and "replace_snapshot" in record["error"]
        if name.endswith("_read"):
            assert "CREATE TEMP TABLE" in record["error"] and "stage_source" in record["error"]
    else:
        assert run_type == "cli" or digest == "ok"
        rows[name] = LOADED[name]
        assert after[name]["updated_at"] != states[name]["updated_at"]
        assert started <= datetime.fromisoformat(after[name]["updated_at"]) <= finished
        states[name].update(last_run_id=record["run_id"], updated_at=after[name]["updated_at"])
    assert targets() == rows and after == states
    print(record["run_id"], name, run_type, record["status"], profile, direction, counts, reason or rows[name])


def check(xe):
    """Проверяет монтирования и конфигурацию, затем запускает изолированные задачи."""
    assert execute("airflow", "sha256sum", DAG).split()[0] == sha256(
        Path(__file__).with_name("airflow_load_dag.py").read_bytes()).hexdigest()
    assert execute("airflow", "printenv", "ETL_ENV") == "dev"
    for path in ("integrations.base.yaml", "envs/dev.yaml"):
        expected = sha256((ROOT / "etl/config" / path).read_bytes()).hexdigest()
        assert execute("airflow", "sha256sum", "/opt/airflow/etl/config/" + path).split()[0] == expected
    lab_names(xe)
    cli("check")
    with fixtures():
        attempt("in", run_type="cli")
        attempt("out", conf=dict(load_mode="full", delete_check="none", direction="pg2oracle",
                                 id="in", profile="History-diff", postgres_conn_id="other"))
        attempt("in", run_type="scheduled", conf=dict(direction="pg2oracle", delete_check="by_hash"))
        attempt("r93_missing", reason="не найден или отключён")
        attempt("in_full", reason="не найден или отключён")
        attempt("in", conf=dict(load_mode="incremental"), reason="неподдерживаемые параметры")
        attempt("out", conf=dict(delete_check="by_hash"), reason="неподдерживаемые параметры")
        attempt("r93_read", reason="birch")
        attempt("r93_out_read", reason="row-level security")
        attempt("in_bad", reason="positive_id")
        attempt("out_bad", reason="ORA-02290")
        attempt("r93_change", conf=dict(direction="pg2oracle"), reason="локальный источник")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--xe", action="store_true")
    check(parser.parse_args().xe)
