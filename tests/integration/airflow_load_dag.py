"""Изолированный DAG Р9.3. Исполняется только в контейнере по запросу load.py."""

from contextlib import closing, nullcontext
from dataclasses import replace
from datetime import datetime, timezone
from hashlib import sha256
import json
import sys
from unittest.mock import patch

from airflow import DAG
from airflow.models.dagrun import DagRun
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.types import DagRunType
import psycopg2

from dags.etl_load import load_task
from etl.scripts.config import load_config


flows = {flow.table.id: flow for flow in load_config("dev")}
with DAG("lab_load", start_date=datetime(2025, 1, 1, tzinfo=timezone.utc), schedule=None) as dag:
    for name in ("in", "out", "in_full"):
        load_task(flows[name], task_id=name)
    # Только для отрицательных проб. У штатных in_bad/out_bad другой источник.
    for name, base, source in [
        ("in_bad", "in", "oracle_filt.catalog_bad"),
        ("out_bad", "out", "app_schema.catalog_bad"),
        ("r93_read", "in", "oracle_filt.r93_read"),
        ("r93_out_read", "out", "oracle_filt.r93_out_read"),
        ("r93_change", "in", "oracle_filt.catalog"),
        ("r93_missing", "in", "oracle_filt.catalog"),
    ]:
        flow = flows[base]
        load_task(replace(flow, table=replace(flow.table, id=name, source=source)), task_id=name)


def probe(name, run_type, conf):
    """Передаёт DagRun оператору. При ошибке выдаёт хэш сообщения и передаёт исключение."""
    task = dag.get_task(name)
    assert task.retries == 2 and not task.do_xcom_push
    run = DagRun(run_type=DagRunType(run_type), conf=json.loads(conf))
    get_conn = PostgresHook.get_conn

    def wait_before_log(hook):
        if hook.conn is not None:
            assert hook.conn.closed
            # Отдельный тестовый сеанс ждёт смены настройки. Соединение
            # журнала откроется только после COMMIT наблюдателя.
            with closing(get_conn(hook)) as sync, sync.cursor() as cur:
                cur.execute("SET LOCAL statement_timeout='30s'")
                cur.execute("SELECT pg_advisory_xact_lock(9303, 1)")
        return get_conn(hook)

    try:
        barrier = patch.object(PostgresHook, "get_conn", wait_before_log)
        with barrier if name == "r93_change" else nullcontext():
            result = task.execute(context={"dag_run": run})
            assert result is None
    except psycopg2.Error as exc:
        print("R93", sha256(str(exc).encode()).hexdigest(), flush=True)
        raise
    print("R93 ok")


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("Проверки требуют Python без оптимизации")
    probe(*sys.argv[1:])
