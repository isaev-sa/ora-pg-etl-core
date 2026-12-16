"""Одна попытка etl.load. Импорт и создание задачи не открывают соединений."""

from contextlib import ExitStack, contextmanager, suppress
from dataclasses import dataclass
from datetime import datetime, timezone
from functools import partial
import logging


@dataclass(frozen=True)
class Attempt:
    """Контекст для отдельной записи результата без повторного чтения настроек."""

    flow_id: str
    started_at: datetime
    profile: str
    direction: str


class LoadStopped(Exception):
    """Для продолжения требуется проверка оператора."""


class UncertainLoad(LoadStopped):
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
        _warn("Не удалось закрыть ресурс PostgreSQL")


@contextmanager
def _session(connect, verify_session):
    # Контекстный менеджер соединения psycopg2 сам завершил бы транзакцию.
    with ExitStack() as stack:
        conn = connect()
        stack.callback(_close, conn)
        conn.set_session(isolation_level="READ COMMITTED", autocommit=False)
        cursor = conn.cursor()
        stack.callback(_close, cursor)
        verify_session(cursor)
        yield conn, cursor


def _warn(message, *, failure=None):
    # Airflow не показывает текст исходного исключения PostgreSQL.
    # Сообщаем отдельно о сбое самого журнала или признака сверки.
    if failure is not None:
        failure.add_note(message)
    # Сбой обработчика лога не должен разрешить новый CALL после COMMIT.
    with suppress(BaseException):
        logging.getLogger(__name__).warning(message)


def _record_failure(session, attempt, status, failure):
    # Процедура не принимает пустое сообщение, например у KeyboardInterrupt.
    try:
        with session() as (conn, cursor):
            message = str(failure) or type(failure).__name__
            cursor.execute(
                "CALL etl.log_load_error(%s, %s, %s, %s, %s, %s)",
                (attempt.flow_id, attempt.started_at, status, message,
                 attempt.direction, attempt.profile),
            )
            conn.commit()
    except BaseException as log_error:
        _warn(f"Запись {status} в etl.run_log не подтверждена ({type(log_error).__name__})", failure=failure)


def _hold(guard, attempt, phase):
    try:
        guard.hold(attempt.started_at, phase)
    except BaseException as exc:
        # Не переносим параметры соединения с metastore в журнал загрузок.
        raise RuntimeError(f"Сохранение признака сверки не подтверждено ({type(exc).__name__})") from None


def run_load(connect, *, guard, flow_id: str, profile: str, base_direction: str,
             verify_session, before_call, dag_run=None) -> None:
    """Выполняет один CALL, если для потока нет незавершённой сверки.

    Передаёт verify_session курсор каждого сеанса, включая отдельный журнал.
    Перед загрузкой вызывает before_call для блокировки и сверки допуска.
    При отказе закрывает сеанс без вызова процедуры.
    После подтверждённого отката передаёт исходную ошибку для повтора.
    Неопределённый исход и невозможность проверки требуют остановки.
    Неуспех журналируется после закрытия первого сеанса.
    """
    try:
        pending = guard.pending()
    except BaseException as exc:
        raise LoadStopped(f"Поток {flow_id}: проверка сверки недоступна ({type(exc).__name__})") from None
    if pending:
        raise LoadStopped(f"Поток {flow_id}: требуется сверка предыдущей попытки")

    mode, delete, direction = _overrides(dag_run)
    session = partial(_session, connect, verify_session)
    uncertain = None
    with session() as (conn, cursor):
        # Проверка допуска не относится к отдельному журналу ошибки.
        before_call(cursor)
        attempt = Attempt(flow_id, datetime.now(timezone.utc), profile,
                          base_direction if direction is None else direction)
        # Таймаут и остановка задачи Airflow наследуют BaseException.
        try:
            cursor.execute("CALL etl.load(%s, %s, %s, %s)", (flow_id, mode, delete, direction))
            _hold(guard, attempt, "COMMIT")
        except BaseException as exc:
            failure = exc
            try:
                conn.rollback()
            except BaseException as rollback_error:
                uncertain = "ROLLBACK"
                failure = rollback_error
                try:
                    _hold(guard, attempt, uncertain)
                except RuntimeError as hold_error:
                    _warn(str(hold_error), failure=failure)
        else:
            try:
                conn.commit()
            except BaseException as commit_error:
                # Даже успешный последующий rollback не доказывает откат COMMIT.
                uncertain = "COMMIT"
                failure = commit_error
            else:
                try:
                    guard.release()
                except BaseException as exc:
                    raise LoadStopped(
                        f"Поток {flow_id}: COMMIT подтверждён, снятие признака сверки "
                        f"не подтверждено ({type(exc).__name__})"
                    ) from None
                return

    _record_failure(session, attempt, "unknown" if uncertain else "error", failure)
    if uncertain:
        raise UncertainLoad(attempt, uncertain) from failure
    raise failure
