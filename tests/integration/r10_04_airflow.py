"""Ручная проверка диагностического DAG через scheduler и LocalExecutor."""

import argparse
import json
import time
from uuid import uuid4

from r10_04_lab import execute, pg, verify_mounts

_DAG = "r10_04_diagnostics"


def _diagnostic(run_id, task):
    # Проверка без выгрузки журналов, переменных или их значений на хост.
    output = execute("airflow", "python", "-", run_id, task, sql="""
import json, os, sys
from pathlib import Path

run_id, task = sys.argv[1:]
path = Path("logs/dag_id=r10_04_diagnostics") / f"run_id={run_id}" / f"task_id={task}/attempt=1.log"
log = path.read_text()
for name in ("RUN_PASS", "ADMIN_PASS", "AF_PASS", "WEB_PASS"):
    assert os.environ[name] not in log
assert "postgresql" + "://" not in log and "postgresql+psycopg2" + "://" not in log
report, = [json.loads(text.split("R10_04 ", 1)[1]) for text in log.splitlines() if "R10_04 {" in text]
print(json.dumps(report))
""")
    return json.loads(output)


def _failures():
    # Только дочерние процессы. У scheduler остаются штатные настройки.
    execute("airflow", "python", "-", sql="""
import os, subprocess, sys

for task, changes, message in (
    ("admin", {"R10_ADMIN_PYTHON": sys.executable}, "отсутствует pglast"),
    ("runner", {"R10_SWAP": "pg_crm_" + os.environ["R10_ENV"]}, "Неверное подключение или права стенда"),
):
    result = subprocess.run(
        ["airflow", "tasks", "test", "r10_04_diagnostics", task, "2026-01-01"],
        env=dict(os.environ, **changes), capture_output=True, text=True, timeout=60,
    )
    assert result.returncode == 1 and message in result.stdout + result.stderr
""")
    print("Ожидаемые отказы без pglast и при подмене подключения, код 1")


def run(xe):
    """Запускает один ручной DagRun, сверяет обе задачи и XCom, восстанавливает паузу."""
    verify_mounts("/container-entrypoint-initdb.d" if xe else "/opt/oracle/scripts/setup")
    assert pg("airflow", f"SELECT is_paused FROM dag WHERE is_active AND dag_id='{_DAG}';") == "t"
    assert pg("airflow", "SELECT count(*) FROM import_error;") == "0"
    parser = json.loads(pg("airflow", f"SELECT data->'dag'->>'doc_md' FROM serialized_dag WHERE dag_id='{_DAG}';"))
    assert parser["process"] == "parser"
    _failures()
    run_id = "manual__" + uuid4().hex
    condition = f"dag_id='{_DAG}' AND run_id='{run_id}'"
    try:
        execute("airflow", "airflow", "dags", "unpause", _DAG)
        execute("airflow", "airflow", "dags", "trigger", _DAG, "--run-id", run_id)
        deadline = time.monotonic() + 120
        while time.monotonic() < deadline:
            state = pg("airflow", f"SELECT state FROM dag_run WHERE {condition};")
            if state in ("success", "failed"):
                break
            time.sleep(1)
        assert state == "success", state
        assert pg("airflow", f"SELECT task_id,state FROM task_instance WHERE {condition} ORDER BY 1;") == (
            "admin|success\nrunner|success"
        )
        assert pg("airflow", f"SELECT count(*) FROM xcom WHERE {condition};") == "0"
        print(run_id, state, "XCom 0")
        print(parser)
        for task in ("runner", "admin"):
            report = _diagnostic(run_id, task)
            assert report["verified_sessions"] == 4 and report["process"] == task
            print(report)
    finally:
        execute("airflow", "airflow", "dags", "pause", _DAG)
    assert pg("airflow", f"SELECT is_paused FROM dag WHERE dag_id='{_DAG}';") == "t"


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--xe", action="store_true")
    run(cli.parse_args().xe)
