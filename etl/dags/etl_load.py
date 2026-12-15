"""Одна попытка etl.load. Импорт и создание задачи не открывают соединений."""

from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
import logging
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from etl.scripts.config import Integration


@dataclass(frozen=True)
class Attempt:
    """Контекст для отдельной записи результата без повторного чтения настроек."""

    flow_id: str
    started_at: datetime
    profile: str
    direction: str


class UncertainLoad(Exception):
    """Нет подтверждения COMMIT или ROLLBACK. Повтор до сверки опасен."""

    def __init__(self, attempt: Attempt, phase: str):
        self.attempt = attempt
        self.phase = phase
        super().__init__(f"Поток {attempt.flow_id}: исход {phase} неизвестен, требуется сверка")


def _overrides(dag_run):
    if dag_run is None or dag_run.run_type != "manual" or dag_run.conf is None:
        return None, None, None
    conf = dag_run.conf
    if not isinstance(conf, dict):
        raise TypeError("dag_run.conf должен быть объектом")
    keys = ("load_mode", "delete_check", "direction")
    for key in keys:
        value = conf.get(key)
        if value is not None and not isinstance(value, str):
            raise TypeError(f"dag_run.conf.{key}: требуется строка или null")
    return tuple(conf.get(key) for key in keys)


def _close(resource):
    # Даже таймаут Airflow при очистке не должен отменить запрет повтора
    # при UncertainLoad или привести к повтору уже зафиксированной загрузки.
    try:
        resource.close()
    except BaseException:
        logging.getLogger(__name__).warning("Не удалось закрыть ресурс PostgreSQL")


@contextmanager
def _session(connect):
    # Контекстный менеджер соединения psycopg2 сам завершил бы транзакцию.
    with ExitStack() as stack:
        conn = connect()
        stack.callback(_close, conn)
        conn.set_session(isolation_level="READ COMMITTED", autocommit=False)
        cursor = conn.cursor()
        stack.callback(_close, cursor)
        yield conn, cursor


def run_load(connect, *, flow_id: str, profile: str, base_direction: str, dag_run=None) -> None:
    """Выполняет один CALL через фабрику новых соединений psycopg2.

    Проверяет типы ручных параметров до соединения. При успехе фиксирует
    результат ядра. После отката отдельно журналирует ошибку и передаёт
    исходное исключение. Без подтверждения исхода возбуждает UncertainLoad.
    """
    mode, delete, direction = _overrides(dag_run)
    with _session(connect) as (conn, cursor):
        attempt = Attempt(flow_id, datetime.now(timezone.utc), profile,
                          base_direction if direction is None else direction)
        # В Airflow 2.9 таймаут и остановка задачи наследуют BaseException.
        # Даже прерывание во время COMMIT не означает подтверждённый откат.
        try:
            cursor.execute("CALL etl.load(%s, %s, %s, %s)", (flow_id, mode, delete, direction))
        except BaseException as exc:
            try:
                conn.rollback()
            except BaseException as rollback_error:
                raise UncertainLoad(attempt, "ROLLBACK") from rollback_error
            failure = exc
        else:
            try:
                conn.commit()
            except BaseException as commit_error:
                raise UncertainLoad(attempt, "COMMIT") from commit_error
            return

    # Здесь первый сеанс уже закрыт, а полный откат подтверждён.
    try:
        with _session(connect) as (log_conn, log_cursor):
            # Процедура не принимает пустое сообщение, например у KeyboardInterrupt.
            message = str(failure) or type(failure).__name__
            log_cursor.execute(
                "CALL etl.log_load_error(%s, %s, %s, %s, %s, %s)",
                (attempt.flow_id, attempt.started_at, "error", message,
                 attempt.direction, attempt.profile),
            )
            log_conn.commit()
    except BaseException as log_error:
        # При прерывании отдельной записи всё равно передаём исходную ошибку CALL.
        failure.add_note(f"Запись ошибки в etl.run_log не подтверждена ({type(log_error).__name__})")
    raise failure


def execute_load(*, flow_id, profile, base_direction, postgres_conn_id, dag_run):
    """Принимает dag_run из контекста PythonOperator и запрещает повтор при UncertainLoad."""
    from airflow.exceptions import AirflowFailException
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    hook = PostgresHook(postgres_conn_id=postgres_conn_id)
    try:
        run_load(hook.get_conn, flow_id=flow_id, profile=profile,
                 base_direction=base_direction, dag_run=dag_run)
    except UncertainLoad as exc:
        raise AirflowFailException(str(exc)) from exc


def load_task(flow: "Integration", *, task_id: str = "load"):
    """Создаёт PythonOperator в текущем DAG по проверенной записи load_config."""
    from airflow.operators.python import PythonOperator

    return PythonOperator(
        task_id=task_id,
        python_callable=execute_load,
        op_kwargs={
            "flow_id": flow.table.id,
            "profile": flow.table.profile,
            "base_direction": flow.table.direction,
            "postgres_conn_id": flow.planning.postgres_conn_id,
        },
        retries=2,
        do_xcom_push=False,
    )
