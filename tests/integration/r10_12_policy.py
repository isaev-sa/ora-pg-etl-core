"""Только стенд 12. LocalExecutor вызывает штатные функции под наблюдением."""

from functools import wraps
from hashlib import sha256
import json
import os
from pathlib import Path
from unittest.mock import patch

__all__ = ["task_policy"]
_ROOT = Path("/opt/airflow/dags/release")


def _manifest():
    digest = sha256()
    for path in sorted((p for p in _ROOT.rglob("*") if p.is_file()), key=str):
        row = f"{sha256(path.read_bytes()).hexdigest()}  ./{path.relative_to(_ROOT)}\n"
        digest.update(row.encode())
    return digest.hexdigest()


def task_policy(task):
    """Регистрирует наблюдение для загрузок и очистки, не меняет retry или контекст."""
    if task.task_id != "load" and not task.task_id.startswith("clean_"):
        return
    original = task.python_callable
    display = task.task_display_name
    parsed_by = os.getpid()

    @wraps(original)
    def observe(**kwargs):
        from airflow.operators.python import get_current_context
        from airflow.providers.postgres.hooks.postgres import PostgresHook
        from ora_pg_etl.core.etl_reconcile import marker

        ti = get_current_context()["ti"]
        trace = dict(dag=ti.dag_id, task=ti.task_id, run=ti.run_id, attempt=ti.try_number,
                     display=display, parser=parsed_by, worker=os.getpid(), manifest=_manifest())
        events = trace["events"] = []
        case = Path("/tmp/r10_12.case")
        mode = case.read_text().strip() if case.exists() else ""
        get_conn = PostgresHook.get_conn

        def connect(hook):
            second = bool(events)
            swap = mode == "swap" or (second and mode == "journal")
            with patch.dict(os.environ, R10_SWAP="pg_crm_dev" if swap else ""):
                connection = get_conn(hook)
            events.append([connection.info.dbname, connection.info.user])
            cursor = connection.cursor()
            execute = cursor.execute
            commit = connection.commit

            def sql(text, params=None):
                if text.startswith("CALL "):
                    events.append(text[5:].split("(")[0])
                return execute(text, params)

            def finish():
                if second or mode not in ("lost", "journal", "before"):
                    return commit()
                mark = marker("DEV", kwargs["flow_id"])
                assert mark["run_id"] == ti.run_id and mark["try_number"] == ti.try_number
                if mode == "before":
                    connection.close()
                else:
                    commit()
                events.append(mode)
                raise ConnectionError("R10.12 COMMIT response lost")

            # Делегируем все атрибуты настоящим объектам. Журнал получает свой сеанс.
            from unittest.mock import Mock

            return Mock(wraps=connection, commit=finish,
                        cursor=lambda: Mock(wraps=cursor, execute=sql))

        try:
            with patch.object(PostgresHook, "get_conn", connect):
                return original(**kwargs)
        finally:
            with Path("/tmp/r10_12.trace").open("a") as stream:
                print(json.dumps(trace), file=stream)

    task.python_callable = observe
