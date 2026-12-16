"""Р9.6. Ручные DagRun на отдельном проекте с dev, паузами и пустыми фикстурами Р7."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from hashlib import sha256
from io import StringIO
import os
from pathlib import Path
import shutil
import subprocess
from tempfile import TemporaryDirectory
from unittest.mock import patch

import yaml

from config_demo import CONFIG, cli
from config_objects import lab_names
from lab import execute, pg, verify_mounts
from relations import session
from retention import hold_row, threshold
from retention_batch import FLOW, PEER, TARGET, saved
from retention_fixtures import experiment, seed_target, target_rows
from retention_transactions import LOAD, key, pid, row_wait, waiting
from unknown import metadata, wait


PROBE = "/opt/airflow/tests/airflow_retention.py"


def _isolated():
    assert os.environ["COMPOSE_PROJECT_NAME"]
    assert not metadata("""
        SELECT dag_id FROM dag WHERE NOT is_paused
        UNION ALL SELECT dag_id FROM dag_run WHERE dag_id <> 'etl_retention'
            OR run_type <> 'manual' OR state NOT IN ('success','failed')
        UNION ALL SELECT dag_id FROM xcom
        UNION ALL SELECT key FROM variable WHERE starts_with(key, 'etl_reconcile_');
    """), "Нужен отдельный стенд без посторонних запусков, XCom и признаков сверки"
    return int(metadata("SELECT count(*) FROM dag_run;"))


def _probe(stage):
    digest = sha256(Path(__file__).with_name("airflow_retention.py").read_bytes()).hexdigest()
    assert execute("airflow", "sha256sum", PROBE).split()[0] == digest
    errors = StringIO()
    output = execute("airflow", "python", PROBE, stage, stderr_log=errors)
    if stage == "failure":
        reason = (f'Поток {FLOW}: update or delete on table "retention_dst" '
                  'violates foreign key constraint "r96_fk"')
        assert reason in output + errors.getvalue(), "В журнале Airflow нет исходной ошибки FK"
        print(reason)
    for line in output.splitlines():
        if line.startswith(("dev ", "manual ", "serialized ")):
            print(line)


def _mount():
    subprocess.run(["docker", "compose", "up", "-d", "--no-build", "--no-deps", "--wait", "airflow"],
                   check=True, timeout=350)


def _configure(directory, setup, stage):
    if stage != "dev":
        rows = yaml.safe_load((CONFIG / "envs/dev.yaml").read_text(encoding="utf-8"))
        rows.extend([dict(id="in_state", enabled=True), dict(id="in_event", enabled=True),
                     dict(id=FLOW, enabled=True, retention_batch=2)])
        if stage == "both":
            rows.append(dict(id=PEER, enabled=True, retention_batch=3, postgres_conn_id="r96_full"))
        tmp = directory / "envs/dev.tmp"
        tmp.write_text(yaml.safe_dump(rows), encoding="utf-8")
        tmp.replace(directory / "envs/dev.yaml")
    cli("check", "--offline", directory=directory)
    cli("apply_config", "--dry-run", directory=directory)
    cli("apply_config", directory=directory)
    cli("check", directory=directory)
    verify_mounts(setup)
    _probe(stage)


def _start(pool, stage, oid, holder):
    pending = pool.submit(_probe, stage)

    def blocked():
        if pending.done():
            pending.result()
            raise AssertionError("DAG завершился без ожидания блокировки")
        # У psycopg2 в pg_stat_activity видна уже подставленная строка id.
        return pg(f"""
            SELECT pid FROM pg_stat_activity WHERE datname=current_database()
              AND usename=:'runner' AND state='active' AND {holder}=ANY(pg_blocking_pids(pid))
              AND query IN ($$CALL etl.retention('{FLOW}')$$, $$CALL etl.retention('{PEER}')$$);
        """)

    runner = int(wait(blocked, timeout=30))
    return pending, runner, threshold(waiting(oid, holder, runner), "rolling")


def _outside_target():
    snapshot = saved()
    del snapshot[TARGET]
    return snapshot


def _portions(oid):
    before = _outside_target()
    with ThreadPoolExecutor() as pool, session() as gate, \
            session() as first, session() as second, session() as third:
        gate(key(oid))
        control = pid(gate)
        pending, runner, cutoff = _start(pool, "portions", oid, control)
        rows = seed_target(cutoff)
        blockers = [hold_row(send, rows[i]) for send, i in ((first, 1), (second, 3), (third, 4))]
        gate("COMMIT;")
        xids = [row_wait(oid, blockers[0], runner)]
        assert target_rows() == rows
        first("COMMIT;")
        xids.append(row_wait(oid, blockers[1], runner))
        assert target_rows() == rows[2:]
        second("COMMIT;")
        xids.append(row_wait(oid, blockers[2], runner))
        assert target_rows() == rows[4:]

        # Дадим нулевой порции дождаться того же ключа после третьего COMMIT.
        queued = pool.submit(gate, "BEGIN;" + key(oid))
        waiting(oid, runner, control)
        third("COMMIT;")
        queued.result(timeout=35)
        waiting(oid, control, runner)
        assert target_rows() == rows[5:]
        gate("COMMIT;")
        pending.result()
    assert len(set(xids)) == 3 and target_rows() == rows[5:]
    assert _outside_target() == before
    print("T", cutoff, "2/2/1/0", xids, [r[:2] for r in rows[5:]])


def _failure(oid):
    before = _outside_target()
    with ThreadPoolExecutor() as pool, session() as gate:
        gate(key(oid))
        pending, _, cutoff = _start(pool, "failure", oid, pid(gate))
        rows = seed_target(cutoff)
        pg(f"""
            BEGIN;
            CREATE TABLE :"app".r96_ref (r int, i int, CONSTRAINT r96_fk FOREIGN KEY(r,i)
                REFERENCES {TARGET} ON DELETE NO ACTION NOT DEFERRABLE);
            INSERT INTO :"app".r96_ref VALUES (1,4);
            COMMIT;
        """)
        try:
            gate("COMMIT;")
            pending.result()
            assert target_rows() == rows[2:] and _outside_target() == before
        finally:
            pg('DROP TABLE :"app".r96_ref;')
        gate("BEGIN;" + key(oid))
        pending, _, retry = _start(pool, "retry", oid, pid(gate))
        assert cutoff + timedelta(microseconds=1) < retry < cutoff + timedelta(days=90)
        gate("COMMIT;")
        pending.result()
    assert target_rows() == rows[7:] and _outside_target() == before
    print("FK", cutoff, "retry", retry, [r[:2] for r in rows[7:]])


def _shared(oid):
    rows = seed_target(datetime.fromisoformat(pg("SELECT now() - interval '31 days';")))
    with ThreadPoolExecutor() as pool, session() as loader:
        loader(LOAD)
        # nextval уже выполнен загрузкой и не будет отменён её откатом.
        before = _outside_target()
        pending, _, _ = _start(pool, "shared", oid, pid(loader))
        assert target_rows() == rows
        loader("ROLLBACK;")
        pending.result()
    assert target_rows() == rows[7:] and _outside_target() == before
    print("shared target after load rollback", [r[:2] for r in rows[7:]])


def check(xe):
    """Сверяет YAML, четыре ручных запуска и возврат данных, правил и монтирования dev."""
    runs = _isolated()
    assert not os.getenv("ETL_CONFIG_DIR") and os.getenv("ETL_ENV", "dev") == "dev"
    setup = "/container-entrypoint-initdb.d" if xe else "/opt/oracle/scripts/setup"
    lab_names(xe)
    cli("check")
    _probe("dev")
    assert not pg(f"SELECT id FROM etl.table_state WHERE id IN ('{FLOW}', '{PEER}');")
    with TemporaryDirectory() as tmp, experiment() as marker:
        directory = Path(tmp)
        shutil.copytree(CONFIG, directory, dirs_exist_ok=True)
        directory.chmod(0o755)
        oid = int(pg(f"SELECT target::oid FROM etl.table_config WHERE id='{FLOW}';"))
        pg(f"""
            BEGIN;
            INSERT INTO etl.table_state VALUES ('{FLOW}','2025-01-01',3,-1,now());
            INSERT INTO etl.row_state VALUES ('{marker}','preserve',1,3);
            CALL etl.log_load_error('{marker}',now(),'error','retention marker');
            COMMIT;
        """)
        try:
            with patch.dict(os.environ, ETL_CONFIG_DIR=tmp):
                _mount()
                _configure(directory, setup, "one")
                _portions(oid)
                _failure(oid)
                _configure(directory, setup, "both")
                _shared(oid)
        finally:
            try:
                _mount()
            finally:
                pg(f"DELETE FROM etl.table_state WHERE id='{FLOW}';")
                _configure(CONFIG, setup, "dev")
    assert _isolated() == runs + 4
    print("4 manual runs, no scheduled runs, fixtures restored")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--xe", action="store_true")
    check(parser.parse_args().xe)
