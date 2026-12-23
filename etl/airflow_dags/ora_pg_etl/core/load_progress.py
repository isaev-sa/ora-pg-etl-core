"""Диагностика одного CALL. Наблюдение не участвует в определении исхода."""

from contextlib import closing, suppress
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from hashlib import md5
import logging
import os
import re
from select import select
import socket
from threading import Event, Thread
from time import monotonic


START_DELAY = 2
POLL_INTERVAL = 5
REMINDER_INTERVAL = 60
CLOSE_TIMEOUT = 4

# Номера кодов в метке E2 начинаются с 01. Не выводим саму метку или
# произвольный текст pg_stat_activity, в том числе имя приложения и запрос.
CODES = (
    "validate", "target_lock", "relation_lock", "prepare", "read_source",
    "delete_candidates", "check_keys", "deduplicate", "compare", "delete_missing",
    "delete_target", "insert", "upsert", "history", "verify", "finish",
)
_LABEL = re.compile(r"E2:([0-9a-f]{16}):([0-9]{16}):([0-9]{16}):([0-9]{2}):([0-9]{2})")
_LOG = logging.getLogger(__name__)


# PID из libpq и начало транзакции из проверки допуска известны до CALL.
# Сверяем их уже в первом снимке. Каждая выборка идёт в новой транзакции
# READ ONLY, иначе pg_stat_activity может показывать начало прежнего шага.
_SNAPSHOT = """
    WITH active AS MATERIALIZED (
        SELECT pid, backend_start, application_name, wait_event_type, wait_event,
               (extract(epoch FROM query_start) * 1000000)::bigint AS query_us
        FROM pg_catalog.pg_stat_activity
        WHERE pid = %s AND xact_start = %s AND backend_start <= xact_start
          AND xact_start <= query_start AND state = 'active'
          AND datname = pg_catalog.current_database() AND usename = session_user
    ), locks AS MATERIALIZED (
        SELECT l.pid, l.virtualtransaction, l.granted, l.locktype, l.waitstart
        FROM pg_catalog.pg_locks l JOIN active a USING (pid)
        WHERE NOT l.granted OR (l.locktype = 'virtualxid' AND l.mode = 'ExclusiveLock'
                               AND l.virtualxid = l.virtualtransaction)
    ), sample AS MATERIALIZED (
        SELECT a.pid, a.backend_start, v.virtualtransaction, a.application_name, a.query_us,
               (extract(epoch FROM pg_catalog.clock_timestamp()) * 1000000)::bigint AS measured_us,
               CASE WHEN a.wait_event_type = 'Lock' AND a.wait_event = w.locktype
                    THEN a.wait_event END AS lock_kind,
               (extract(epoch FROM w.waitstart) * 1000000)::bigint AS wait_us
        FROM active a JOIN locks v ON v.pid = a.pid AND v.granted
        LEFT JOIN locks w ON NOT w.granted AND w.pid = a.pid
                          AND w.virtualtransaction = v.virtualtransaction
    )
"""

# Материализация sample фиксирует метку и waitstart до pg_blocking_pids.
# Между чтениями попытка может перейти к другой блокировке или другому шагу.
_POLL = _SNAPSHOT + """
    SELECT backend_start, virtualtransaction, application_name, query_us,
           measured_us, lock_kind, wait_us,
           CASE WHEN lock_kind IS NOT NULL THEN pg_catalog.pg_blocking_pids(pid) END
    FROM sample
"""
_CHECK_WAIT = _SNAPSHOT + """
    SELECT backend_start, virtualtransaction, application_name, query_us, lock_kind, wait_us
    FROM sample WHERE lock_kind IS NOT NULL
"""


def _read(reader, pid, xact_start):
    reader.execute(_POLL, (pid, xact_start))
    rows = reader.fetchall()
    if len(rows) != 1:
        return rows
    backend, vxid, label, query, now, lock_kind, wait_start, _ = rows[0]
    if lock_kind:
        # Второй снимок из новой транзакции проверяет вид ожидания,
        # попытку и всю метку, включая номер, код и начало шага.
        reader.execute(_CHECK_WAIT, (pid, xact_start))
        if reader.fetchall() != [(backend, vxid, label, query, lock_kind, wait_start)]:
            return [(backend, vxid, label, query, now, None, None, None)]
    return rows


@dataclass(frozen=True)
class _Sample:
    backend: datetime
    vxid: str
    query: int
    measured: int
    started: int
    number: int
    code: str
    waiting: bool
    wait_start: int | None
    blockers: tuple[int, ...]

    @property
    def event(self):
        return self.number, self.waiting, self.wait_start, self.blockers


def _sample(rows, flow_id, pid, previous):
    # При расхождении часов, смене сеанса или неоднозначности шаг неизвестен.
    if len(rows) != 1:
        return None
    backend, vxid, label, query, now, waiting, wait_start, blockers = rows[0]
    match = _LABEL.fullmatch(label or "")
    if not match or not backend or not vxid:
        return None
    token, *fields = match.groups()
    # Усечённый отпечаток только сопоставляет сигнал с потоком, не удостоверяет его.
    expected = md5(f"{flow_id}:{pid}:{vxid}".encode(), usedforsecurity=False).hexdigest()[:16]
    start, at, number, code = map(int, fields)
    if (token != expected or not start == query <= at <= now
            or number < 1 or not 1 <= code <= len(CODES)):
        return None
    name = CODES[code - 1]
    if previous and (
        (backend, vxid, query) != (previous.backend, previous.vxid, previous.query)
        or now < previous.measured or at < previous.started or number < previous.number
        or number == previous.number and (at, name) != (previous.started, previous.code)
    ):
        return None
    # waitstart может ещё не появиться, а время получения блокировки
    # приёмника включает и время до начала ожидания конкретной блокировки.
    if not waiting or wait_start is None or not at <= wait_start <= now:
        wait_start = None
    pids = tuple(sorted(set(blockers or ()))) if waiting else ()
    if any(type(p) is not int or p < 0 for p in pids):
        return None
    return _Sample(backend, vxid, query, now, at, number, name, bool(waiting), wait_start, pids)


def _timestamp(us):
    return (datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(microseconds=us)).isoformat()


def _report(flow_id, pid, sample):
    wait = ""
    if sample.waiting:
        wait = " ожидание=неизвестно"
        if sample.wait_start is not None:
            seconds = (sample.measured - sample.wait_start) / 1_000_000
            wait = f" ожидание={seconds:.3f} с начало_ожидания={_timestamp(sample.wait_start)}"
        wait += f" blocking_pids={list(sample.blockers)}"
    _LOG.info("Поток %s PID=%d шаг=%d %s начало=%s измерение=%s длительность=%.3f с%s",
              flow_id, pid, sample.number, sample.code, _timestamp(sample.started),
              _timestamp(sample.measured), (sample.measured - sample.started) / 1_000_000, wait)


def _parameters(info):
    # Используем параметры проверенного PostgresHook. В dsn_parameters нет
    # пароля. При TCP повторно используем уже разрешённый адрес, сохраняя
    # исходное имя для TLS. DNS в libpq может блокировать даже async connect.
    params = info.dsn_parameters.copy()
    # libpq уже учла DSN, service и PGTARGETSESSIONATTRS. read-write
    # несовместим с READ ONLY при открытии. Явный primary исключает
    # реплику и повторное наследование read-write из окружения.
    if params.get("target_session_attrs") == "read-write":
        params["target_session_attrs"] = "primary"
    descriptor = os.dup(info.socket)
    try:
        peer = socket.socket(fileno=descriptor)
    except BaseException:
        # До возврата из конструктора дескриптор остаётся у вызывающего.
        os.close(descriptor)
        raise
    with peer:
        if peer.family in (socket.AF_INET, socket.AF_INET6):
            address, port = peer.getpeername()[:2]
            params.update(hostaddr=address, host=info.host, port=port)
        elif peer.family == socket.AF_UNIX:
            # В списке узлов могут встречаться и TCP, и локальные сокеты.
            params.update(hostaddr="", host=info.host, port=info.port or "")
    # Если обработчик журнала остановился между опросами, PostgreSQL
    # освободит неактивный сеанс самостоятельно.
    params.update(password=info.password, application_name="etl_load_observer", connect_timeout=3,
                  options=(info.options or "") + " -c default_transaction_read_only=on -c idle_session_timeout=15s"
                          " -c statement_timeout=1200 -c lock_timeout=500 -c search_path=pg_catalog,pg_temp")
    return params


def _wait(conn, stop, deadline):
    # Таймауты PostgreSQL не ограничивают ожидание ответа при обрыве сети.
    # В асинхронном режиме libpq клиент сам отвечает за срок подключения.
    from psycopg2.extensions import POLL_OK, POLL_READ, POLL_WRITE

    while not stop.is_set():
        state = conn.poll()
        if state == POLL_OK:
            return
        remaining = deadline - monotonic()
        if remaining <= 0 or state not in (POLL_READ, POLL_WRITE):
            raise TimeoutError
        select([conn] if state == POLL_READ else [], [conn] if state == POLL_WRITE else [],
               [], min(remaining, 0.1))
    raise InterruptedError


class _Cursor:
    """Даёт verify_runner и опросу одинаковое прерываемое ожидание ответа."""

    def __init__(self, cursor, stop):
        self.cursor, self.stop = cursor, stop

    def execute(self, sql, params=None):
        """Выполняет один запрос или прерывает наблюдение при отмене или таймауте."""
        if self.stop.is_set():
            raise InterruptedError
        deadline = monotonic() + 2
        self.cursor.execute(sql, params)
        _wait(self.cursor.connection, self.stop, deadline)

    def fetchone(self):
        return self.cursor.fetchone()

    def fetchall(self):
        return self.cursor.fetchall()


def _warn(*, final=True):
    with suppress(BaseException if final else Exception):
        _LOG.warning("Прогресс загрузки недоступен")


def report(action, *args, final=False, **kwargs):
    """Возвращает результат диагностики или None при сбое. До исхода сохраняет отмену задачи."""
    try:
        return action(*args, **kwargs)
    except BaseException as exc:
        # До фиксации таймаут Airflow должен прервать CALL. После неё даже
        # BaseException из обработчика журнала не должен разрешить повтор.
        if not final and not isinstance(exc, Exception):
            raise
        _warn(final=final)


class LoadProgress:
    """Наблюдает за одной попыткой. Поток не обращается к соединению загрузки."""

    def __init__(self, flow_id, verify_session):
        self.flow_id = flow_id
        self.verify_session = verify_session
        self.thread = None
        self.stopped = Event()
        self.finished = Event()

    def start(self, conn, xact_start):
        """Перед CALL копирует параметры для отложенного подключения без SQL."""
        # Без времени проверенной транзакции сторонний клиент run_load
        # не может надёжно сопоставить PID с попыткой.
        if not isinstance(xact_start, datetime):
            return
        info = conn.info
        self.thread = Thread(target=self._run, name="etl_load_observer", daemon=True,
                             args=(_parameters(info), info.backend_pid, xact_start))
        try:
            self.thread.start()
        except Exception:
            self.thread = None
            raise

    def _run(self, params, pid, xact_start):
        try:
            if self.stopped.wait(START_DELAY):
                return
            import psycopg2

            deadline = monotonic() + 3
            with closing(psycopg2.connect(async_=True, **params)) as conn:
                params.clear()
                _wait(conn, self.stopped, deadline)
                with conn.cursor() as cursor:
                    reader = _Cursor(cursor, self.stopped)
                    self.verify_session(reader)
                    reader.execute("SHOW transaction_read_only")
                    if not conn.autocommit or reader.fetchone() != ("on",):
                        raise RuntimeError
                    self._observe(reader, pid, xact_start)
        except BaseException:
            if not self.stopped.is_set():
                _warn()
        finally:
            params.clear()
            self.finished.set()

    def _observe(self, reader, pid, xact_start):
        last = None
        while not self.stopped.is_set():
            tick = monotonic()
            sample = _sample(_read(reader, pid, xact_start), self.flow_id, pid, last)
            if self.stopped.is_set():
                return
            if not sample:
                _warn()
                return
            if not last or last.event != sample.event or tick - reported >= REMINDER_INTERVAL:
                _report(self.flow_id, pid, sample)
                reported = tick
            last = sample
            self.stopped.wait(max(0, POLL_INTERVAL - (monotonic() - tick)))

    def stop(self):
        """Только сигнал после CALL. Не ждёт закрытия соединения перед COMMIT или ROLLBACK."""
        self.stopped.set()

    def commit_result(self, call_seconds, commit_seconds, *, confirmed):
        """Сообщает исход COMMIT и доступные замеры. При отказе часов предупреждает без текста ошибки."""
        def duration(seconds):
            return "недоступно" if seconds is None else f"{seconds:.3f} с"

        outcome = "COMMIT подтверждён" if confirmed else "исход COMMIT неизвестен"
        log = _LOG.warning if call_seconds is None or commit_seconds is None else _LOG.info
        log("Поток %s CALL %s, %s, ожидание ответа %s",
            self.flow_id, duration(call_seconds), outcome, duration(commit_seconds))

    def close(self):
        """После завершения транзакции возвращает True при освобождении ресурсов.

        По таймауту не пишем в журнал повторно. Его обработчик может всё
        ещё удерживать блокировку, пока завершается фоновое сообщение.
        """
        if self.thread is None:
            return True
        # Даже при повторной отмене задачи дождаться именно закрытия ресурсов.
        # Один join может быть прерван сигналом, когда поток ещё работает.
        deadline = monotonic() + CLOSE_TIMEOUT
        while monotonic() < deadline:
            with suppress(BaseException):
                self.stopped.set()
                if self.finished.wait(deadline - monotonic()):
                    self.thread.join(timeout=max(0, deadline - monotonic()))
                    return True
        return False
