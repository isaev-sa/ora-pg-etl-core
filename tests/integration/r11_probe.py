"""Пробы Р11.11 внутри выделенного Airflow. Запуск через r11_airflow.py."""

from collections import Counter
from contextlib import closing, redirect_stdout
from io import StringIO
import json
from pathlib import Path
import sys
from time import perf_counter
from unittest.mock import patch

from airflow import settings
from airflow.models import DagBag
from airflow.providers.postgres.hooks.postgres import PostgresHook
from sqlalchemy import event, text

from ora_pg_etl.core import admin, runtime, sync
from ora_pg_etl.core.etl_load import UncertainLoad, run_load
from ora_pg_etl.core.etl_reconcile import Guard

ROOT = Path("/opt/airflow/dags")
RESULT = {}


def writer():
    """Отдельное соединение должно оставаться занятым между чтениями Variable."""
    def available():
        with settings.engine.begin() as conn:
            return conn.execute(text("SELECT pg_try_advisory_xact_lock(4543564, -11)")).scalar()

    assert available()
    with sync._writer():
        assert len(runtime.records("DEV")) >= 6
        assert not available()
    assert available()
    RESULT["lock"] = True


def unknown(flow_id="crm__products"):
    """Теряет ответ после реального COMMIT и проверяет устойчивость признака."""
    snapshot = runtime.parse_projects(ROOT)
    flow = next(f for f in snapshot.flows if f.table.id == flow_id)
    grant = runtime.config.grant_for(snapshot.policy, flow)
    guard = Guard(snapshot.env, flow.table.id, "manual__r11_probe", 1)

    class LostResponse:
        def __init__(self, connection):
            self.connection = connection

        def __getattr__(self, name):
            return getattr(self.connection, name)

        def commit(self):
            self.connection.commit()
            raise ConnectionError("Тест потери подтверждения")

    attempts = []

    def connect():
        connection = admin._connect(grant.rule.conn_id)
        attempts.append(True)
        return LostResponse(connection) if len(attempts) == 1 else connection

    try:
        run_load(connect, guard=guard, flow_id=flow.table.id, profile=flow.table.profile,
                 base_direction=flow.table.direction,
                 verify_session=lambda cursor: runtime.verify_runner(cursor, grant),
                 before_call=lambda cursor: runtime.lock_runner(cursor, flow.table.id))
    except UncertainLoad:
        assert guard.pending() and len(attempts) == 2
    else:
        raise AssertionError("Ожидалась потеря ответа")
    RESULT["attempt_id"] = guard.attempt_id


def busy():
    """Держит блокировку runner и сверяет результат двух циклов sync."""
    database = admin._database("check")
    snapshot = runtime.parse_projects(ROOT)
    flow = next(f for f in snapshot.flows if f.table.id == "crm__clients")
    grant = runtime.config.grant_for(snapshot.policy, flow)
    with closing(admin._connect(grant.rule.conn_id)) as connection, connection.cursor() as cursor:
        runtime.verify_runner(cursor, grant)
        runtime.lock_runner(cursor, flow.table.id)
        result, = sync.manage(snapshot, database, admin._connect, flow_id=flow.table.id)
        assert result.status == "busy", result
        assert runtime.records("DEV")[flow.table.id].phase == "pending"
    result, = sync.manage(snapshot, database, admin._connect, flow_id=flow.table.id)
    assert result.status == "committed", result
    assert runtime.records("DEV")[flow.table.id].phase == "ready"
    assert not runtime.active(flow.dag_id)
    RESULT["states"] = ["busy", "committed"]


def crm_labels():
    """Возвращает ожидаемые метки задач CRM для текущих подтверждений sync."""
    for load in runtime.parse_loads("crm", ROOT / "crm/etl/config"):
        RESULT[load.flow.dag_id] = load.binding.task_display_name("load")


def parse():
    """Измеряет полный DagBag и каждую фабрику с запретом подключаться к ETL."""
    original = Path.read_text
    reads = Counter()

    def read(path, *args, **kwargs):
        if path.suffix == ".yaml":
            reads[str(path.relative_to(ROOT))] += 1
        return original(path, *args, **kwargs)

    with patch.object(PostgresHook, "get_conn", side_effect=AssertionError("ETL при импорте")) as hook:
        start = perf_counter()
        bag = DagBag(dag_folder=str(ROOT), include_examples=False)
        RESULT["bag_sec"] = round(perf_counter() - start, 4)
        assert not bag.import_errors, bag.import_errors
        assert len(bag.dags) == 103, len(bag.dags)
        RESULT["dag_count"] = len(bag.dags)
        for project in ("crm", "billing"):
            entry = ROOT / project / "etl" / f"dag_{project}_etl.py"
            start = perf_counter()
            with patch.object(Path, "read_text", read):
                dags = bag.process_file(str(entry), only_if_updated=False)
            RESULT[project + "_sec"] = round(perf_counter() - start, 4)
            assert len(dags) == 50
        hook.assert_not_called()
    assert len(reads) == 4 and set(reads.values()) == {1}, reads
    RESULT["yaml_per_project"] = 2
    RESULT["etl_connections"] = 0


def measure():
    """Считает SQL операторами клиента, исключая неявные BEGIN/COMMIT драйвера."""
    from psycopg2.extensions import cursor

    counts = Counter(etl_connections=0, etl_execute=0, metadata_execute=0)

    class Counted(cursor):
        def execute(self, *args, **kwargs):
            counts["etl_execute"] += 1
            return super().execute(*args, **kwargs)

    def connect(conn_id):
        conn = admin._connect(conn_id)
        counts["etl_connections"] += 1
        conn.cursor_factory = Counted
        return conn

    def tick(*_):
        counts["metadata_execute"] += 1

    database = admin._database("check")
    event.listen(settings.engine, "before_cursor_execute", tick)
    start = perf_counter()
    with redirect_stdout(StringIO()):
        snapshot = runtime.parse_projects(ROOT)
        assert len(snapshot.flows) == 100
        results = sync.manage(snapshot, database, connect)
    RESULT["cycle_sec"] = round(perf_counter() - start, 4)
    event.remove(settings.engine, "before_cursor_execute", tick)
    assert results and all(item.ok for item in results), results
    RESULT.update(counts)
    RESULT["status"] = [item.status for item in results]


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("Требуется Python без оптимизации")
    {"writer": writer, "unknown": unknown, "payments": lambda: unknown("billing__payments"),
     "parse": parse, "measure": measure, "busy": busy, "crm_labels": crm_labels}[sys.argv[1]]()
    print("RESULT", json.dumps(RESULT))
