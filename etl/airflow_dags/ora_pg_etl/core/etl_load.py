"""Одна попытка etl.load. Импорт и создание задачи не открывают соединений."""

from contextlib import ExitStack, contextmanager, suppress
from dataclasses import dataclass
from datetime import datetime, timezone
from functools import partial
import logging
from time import monotonic

from .load_progress import LoadProgress, report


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
        xact_start = verify_session(cursor)
        yield conn, cursor, xact_start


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
        with session() as (conn, cursor, _):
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


def _clock(*, since: float | None = 0.0) -> float | None:
    """Возвращает отсчёт часов или время с указанного отсчёта, при сбое — None."""
    # До завершения транзакции даже предупреждение может задержать COMMIT.
    # Отмена задачи (BaseException) остаётся у вызывающего кода.
    try:
        now = monotonic()
        return None if since is None else now - since
    except Exception:
        return None


def _rollback(conn, guard, attempt, failure, *, held):
    try:
        conn.rollback()
    except BaseException as rollback_error:
        if not held:
            try:
                _hold(guard, attempt, "ROLLBACK")
            except RuntimeError as hold_error:
                _warn(str(hold_error), failure=rollback_error)
        return "ROLLBACK", rollback_error

    # Отмена между hold и COMMIT. Снимаем только свой признак
    # и только после подтверждения отката.
    if held:
        try:
            guard.release()
        except BaseException:
            _warn("После ROLLBACK не подтверждено снятие признака сверки", failure=failure)
    return None, failure


def run_load(connect, *, guard, flow_id: str, profile: str, base_direction: str,
             verify_session, before_call, dag_run=None) -> None:
    """Выполняет один CALL, если для потока нет незавершённой сверки.

    Передаёт verify_session курсор каждого сеанса, включая отдельный журнал
    и наблюдение. Для диагностики долгого CALL использует возвращённое
    время начала основной транзакции.
    Перед загрузкой вызывает before_call для блокировки и сверки допуска.
    При отказе закрывает сеанс без вызова процедуры.
    После подтверждённого отката передаёт исходную ошибку для повтора.
    Неопределённый исход и невозможность проверки требуют остановки.
    При отмене во время замера после COMMIT запрещает автоматический повтор.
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
    progress = LoadProgress(flow_id, verify_session)
    timings = None
    try:
        with session() as (conn, cursor, xact_start):
            # Проверка допуска не относится к отдельному журналу ошибки.
            before_call(cursor)
            attempt = Attempt(flow_id, datetime.now(timezone.utc), profile,
                              base_direction if direction is None else direction)
            held = False
            # Таймаут и остановка задачи Airflow наследуют BaseException.
            try:
                report(progress.start, conn, xact_start)
                try:
                    call_started = _clock()
                    cursor.execute("CALL etl.load(%s, %s, %s, %s)", (flow_id, mode, delete, direction))
                except BaseException:
                    # Даже повторная отмена во время stop не должна подменить
                    # исходную ошибку, которую передадим в etl.log_load_error.
                    report(progress.stop, final=True)
                    raise
                report(progress.stop)
                call_seconds = _clock(since=call_started)
                _hold(guard, attempt, "COMMIT")
                held = True
                commit_started = _clock()
            except BaseException as exc:
                uncertain, failure = _rollback(conn, guard, attempt, exc, held=held)
            else:
                try:
                    conn.commit()
                except BaseException as commit_error:
                    # Даже успешный последующий rollback не доказывает откат COMMIT.
                    uncertain = "COMMIT"
                    failure = commit_error
                # Измеряем ответ сразу, вывод откладываем до снятия признака
                # сверки либо записи unknown в отдельном сеансе.
                cancelled = None
                try:
                    commit_seconds = _clock(since=commit_started)
                except BaseException as exc:
                    commit_seconds = None
                    cancelled = exc
                timings = call_seconds, commit_seconds
                if not uncertain:
                    try:
                        guard.release()
                    except BaseException as exc:
                        raise LoadStopped(
                            f"Поток {flow_id}: COMMIT подтверждён, снятие признака сверки "
                            f"не подтверждено ({type(exc).__name__})"
                        ) from None
                    if cancelled is not None:
                        # Остановка после фиксации не должна разрешить повтор.
                        raise LoadStopped(f"Поток {flow_id}: COMMIT подтверждён, задача отменена") from cancelled
                    return
                if cancelled is not None:
                    failure.add_note("Задача отменена после потери подтверждения COMMIT")

        _record_failure(session, attempt, "unknown" if uncertain else "error", failure)
        if uncertain:
            raise UncertainLoad(attempt, uncertain) from failure
        raise failure
    finally:
        if report(progress.close, final=True) and timings is not None:
            report(progress.commit_result, *timings,
                   confirmed=uncertain is None, final=True)
