"""Р9.5. Пробы DagBag и оператора в контейнере выделенного проекта factory.py."""

from contextlib import ExitStack
import os
import runpy
import sys
import time
from unittest.mock import patch

from airflow import DAG, settings
from airflow.exceptions import AirflowFailException
from airflow.models import DagBag, DagModel, DagRun
from airflow.models.serialized_dag import SerializedDagModel
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.serialization.serialized_objects import SerializedDAG
from airflow.timetables.base import DataInterval, TimeRestriction
from airflow.timetables.trigger import CronTriggerTimetable
from airflow.utils.types import DagRunType
import pendulum

from dags.etl_load import execute_load
from dags.etl_reconcile import Guard, marker

FACTORY = "/opt/airflow/dags/factory.py"
DEV = {
    "etl_load_in": ("oracle2pg", "*/15 * * * *", "Europe/Moscow", "lab", ("00:15", "00:15")),
    "etl_load_out": ("pg2oracle", "5 * * * *", "UTC", "lab", ("00:05", "00:05")),
}
COPY = {
    "etl_load_" + "a" * 237: ("pg2oracle", "0 9 * * *", "Asia/Tokyo", "east", ("00:00", "00:00")),
    "etl_load_in": ("oracle2pg", "0 9 * * *", "America/New_York", "west", ("14:00", "13:00")),
}


def _inspect(dag, expected):
    direction, cron, zone, connection, ticks = expected[dag.dag_id]
    assert dag.max_active_runs == 1 and not dag.catchup and dag.is_paused_upon_creation
    assert dag.start_date == pendulum.datetime(2025, 1, 1, tz=zone)
    assert dag.timezone.name == zone and isinstance(dag.timetable, CronTriggerTimetable)
    assert dag.timetable.serialize() == dict(expression=cron, timezone=zone, interval=0)
    assert dag.task_ids == ["load"]
    task = dag.get_task("load")
    assert task.retries == 2 and not task.do_xcom_push
    assert task.op_kwargs == dict(flow_id=dag.dag_id.removeprefix("etl_load_"), profile="State-replace",
                                  base_direction=direction, postgres_conn_id=connection)
    for month, clock in zip((1, 7), ticks, strict=True):
        now = pendulum.datetime(2026, month, 15, 0, 1)
        with patch("airflow.timetables.trigger.timezone.utcnow", return_value=now):
            info = dag.timetable.next_dagrun_info(
                last_automated_data_interval=DataInterval.exact(now),
                restriction=TimeRestriction(earliest=dag.start_date, latest=None, catchup=dag.catchup),
            )
        day = 16 if zone == "Asia/Tokyo" else 15
        assert info.run_after == pendulum.parse(f"2026-{month:02}-{day}T{clock}:00Z"), info
        assert info.data_interval == DataInterval.exact(info.run_after)


def _parse(expected):
    with ExitStack() as stack:
        for name in ("airflow.hooks.base.BaseHook.get_connection", "airflow.models.Variable.get",
                     "airflow.models.Connection.get_connection_from_secrets", "sqlalchemy.engine.Engine.connect",
                     "psycopg2.connect", "socket.socket.connect", "socket.getaddrinfo"):
            probe = stack.enter_context(patch(name, side_effect=AssertionError(name)))
            stack.callback(probe.assert_not_called)
        # Сам DagBag собирает объекты через set. Порядок проверяем до этого шага.
        module = runpy.run_path(FACTORY)
        assert [d.dag_id for d in module.values() if isinstance(d, DAG)] == sorted(expected)
        bag = DagBag(include_examples=False)
    assert not bag.import_errors and set(bag.dag_ids) == expected.keys(), bag.import_errors
    for dag in bag.dags.values():
        assert dag.fileloc == FACTORY
        task = dag.get_task("load")
        assert isinstance(task, PythonOperator) and task.python_callable is execute_load
        _inspect(dag, expected)
        _inspect(SerializedDAG.from_json(SerializedDAG.to_json(dag)), expected)
    return bag.dags


def _scheduler(expected):
    # После смены монтирования строки исчезнувших DAG могут ещё быть активны.
    # Дождёмся нового разбора файла, затем проверим и сохранённое расписание.
    start = pendulum.now("UTC")
    deadline = time.monotonic() + 85
    stored = {}
    while time.monotonic() < deadline:
        with settings.Session() as session:
            rows = session.query(DagModel).all()
            parsed = {r.dag_id for r in rows if r.last_parsed_time and r.last_parsed_time >= start}
            assert all(r.is_paused for r in rows)
            if parsed == expected.keys() and all(r.is_active for r in rows if r.dag_id in parsed):
                dags = {name: SerializedDagModel.get_dag(name, session=session) for name in expected}
                stored = {name: dag.timetable.serialize() if dag else None for name, dag in dags.items()}
                if all(stored[name] and (stored[name]["expression"], stored[name]["timezone"]) == spec[1:3]
                       for name, spec in expected.items()):
                    for dag in dags.values():
                        _inspect(dag, expected)
                    print("scheduler", len(parsed), "fresh, older entries", len(rows) - len(parsed))
                    return
            diagnostic = [(r.dag_id, r.is_active, str(r.last_parsed_time)) for r in rows]
        time.sleep(1)
    raise TimeoutError(f"После {start} ожидали {list(expected)}, получено {diagnostic}, расписания {stored}")


def _copy():
    _parse(COPY)
    _scheduler(COPY)
    with patch.dict(os.environ, ETL_ENV="base"):
        _parse({})
    for env, reason in (("bad_cron", "schedule"), ("bad_zone", "timezone"),
                        ("duplicate", "повтор id"), ("absent", "absent.yaml")):
        with patch.dict(os.environ, ETL_ENV=env):
            bag = DagBag(include_examples=False)
        assert not bag.dags and set(bag.import_errors) == {FACTORY}
        error = bag.import_errors[FACTORY]
        assert "ConfigError" in error and reason in error, error
        print("rejected", env, reason)


def _dev():
    guard = Guard("dev", "out", "r95", 1)
    guard.hold(pendulum.now("UTC"), "COMMIT")
    try:
        saved = marker("dev", "out")
        dags = _parse(DEV)
        _scheduler(DEV)
        # Отмена паузы видна только внутри транзакции этой проверки.
        with settings.Session() as session:
            row = session.query(DagModel).filter_by(dag_id="etl_load_in").with_for_update().one()
            row.is_paused = False
            session.flush()
            DAG.bulk_write_to_db(dags.values(), session=session)
            session.refresh(row)
            assert not row.is_paused
            session.rollback()
        task = dags["etl_load_out"].get_task("load")
        with patch.object(PostgresHook, "get_conn", side_effect=AssertionError("CALL")) as connect:
            try:
                task.execute(context={"dag_run": DagRun(run_type=DagRunType.MANUAL, conf={})})
            except AirflowFailException as error:
                assert "требуется сверка предыдущей попытки" in str(error)
            else:
                raise AssertionError("Нет остановки до сверки")
            connect.assert_not_called()
        assert marker("dev", "out") == saved and saved["attempt_id"] == guard.attempt_id
        print("pause preserved, guard preserved, load blocked")
    finally:
        guard.release()


def _run():
    dags = _parse(DEV)
    connect = PostgresHook.get_conn
    opened = []

    def runner(hook):
        conn = connect(hook)
        opened.append((hook.postgres_conn_id, conn.info.user))
        return conn

    with patch.object(PostgresHook, "get_conn", runner):
        # Для dev допустимые значения совпадают с настройками БД.
        # Ошибка типа отличает реальное чтение conf от вызова с умолчаниями.
        bad = DagRun(run_type=DagRunType.MANUAL, conf={"load_mode": 1})
        try:
            dags["etl_load_in"].get_task("load").execute(context={"dag_run": bad})
        except TypeError as error:
            assert "dag_run.conf.load_mode" in str(error) and not opened
        else:
            raise AssertionError("Ручной conf не проверен")
        dags = _parse(DEV)
        for name, (direction, *_) in DEV.items():
            task = dags[name].get_task("load")
            conf = dict(load_mode="full", delete_check="none", direction=direction,
                        postgres_conn_id="ignored", flow_id="ignored")
            run = DagRun(run_type=DagRunType.MANUAL, conf=conf)
            assert task.execute(context={"dag_run": run}) is None
            print(name, "manual", opened[-1])
    assert opened == [("lab", os.environ["ETL_RUNNER"])] * 2


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("Проверки требуют Python без оптимизации")
    {"dev": _dev, "copy": _copy, "run": _run}[sys.argv[1]]()
