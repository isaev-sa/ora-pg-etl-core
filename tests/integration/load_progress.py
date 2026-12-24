"""Прогресс прямого CALL и run_load на одноразовой копии XE без scheduler.

Изменяет тестовые регистрации, состояние, case_src и приёмники. В каждом
режиме нужен свой стенд со штатным init. Признак сверки хранится в памяти.
"""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing, contextmanager, nullcontext
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import os
from pathlib import Path
import re
import sys
import threading
from time import monotonic, sleep
import traceback
from types import SimpleNamespace
from unittest import TestCase

import psycopg2

from fixtures import seed_rows
from lab import execute, oracle, pg, verify_mounts
from ora_pg_etl.core import runtime
from ora_pg_etl.core.etl_load import run_load
from r12_lab import compose


APPLICATION = "test_load_progress"
LOGGER = "ora_pg_etl.core.load_progress"
SEQUENCE = "SELECT last_value, is_called FROM etl.run_log_run_id_seq"
TAIL = "SELECT coalesce(max(run_id), 0) FROM etl.run_log"
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
MICROSECOND = timedelta(microseconds=1)
CODES = [
    "validate", "target_lock", "relation_lock", "prepare", "read_source",
    "delete_candidates", "check_keys", "deduplicate", "compare", "delete_missing",
    "delete_target", "insert", "upsert", "history", "verify", "finish",
]
SOURCE = [
    (1, 1, "old", "2024-01-01 00:00:00"),
    (1, 2, "new", "2025-02-01 00:00:00"),
    (1, 3, "add", "2025-03-01 00:00:00"),
]


def one(cursor, query, args=None):
    """Требует ровно одну строку. Для одной колонки возвращает само значение."""
    cursor.execute(query, args)
    row, = cursor.fetchall()
    return row[0] if len(row) == 1 else row


def wait_for(predicate, timeout=5):
    """Возвращает первое истинное значение проверки или прерывает ожидание по таймауту."""
    end = monotonic() + timeout
    while monotonic() < end:
        if result := predicate():
            return result
        sleep(0.02)
    raise TimeoutError("Не дождались проверяемого состояния")


def hold(cursor, table="crm.clients"):
    """Удерживает штатную блокировку цели до окончания транзакции теста."""
    cursor.execute("SELECT pg_advisory_xact_lock(4543564, %s::regclass::oid::int)", (table,))


class ProgressLab:
    """Проверяет стенд и загружает тестовые пароли из контейнера только в память."""

    def __init__(self):
        root = Path(__file__).resolve().parents[2]
        if os.getenv("R11_DISPOSABLE") != str(root) or (root / ".git").exists():
            raise SystemExit("Нужна одноразовая копия с R11_DISPOSABLE")
        assert Path.cwd() == root / "docker" and os.environ["COMPOSE_PROJECT_NAME"]
        assert Path(runtime.__file__).resolve() == root / "etl/airflow_dags/ora_pg_etl/core/runtime.py"
        assert os.environ["LAB_IMAGE"] == "gvenzl/oracle-xe:21-slim-faststart"
        assert os.environ["LAB_SETUP"] == "/container-entrypoint-initdb.d"
        assert sys.version_info[:3] == (3, 12, 4)
        self.mode = os.getenv("R12_MODE", "split")
        assert self.mode in ("split", "single") and not compose("ps", "-q", "airflow")
        self.port = int(os.environ["PG_PORT"])
        assert compose("port", "postgres", "5432") == f"127.0.0.1:{self.port}"
        assert not any(k.startswith("PG") and k != "PG_PORT" for k in os.environ)
        verify_mounts(os.environ["LAB_SETUP"], airflow=False)
        version = oracle("select version_full from product_component_version where product like 'Oracle Database%';")
        assert version.startswith("21.") and pg("SHOW server_version_num;") == "170005"
        self.cluster = pg("SELECT system_identifier FROM pg_catalog.pg_control_system();")
        self.accounts = {
            "admin": ("postgres", "POSTGRES_PASSWORD"),
            "owner": ("r10_crm_admin", "ADMIN_PASS"),
            "runner": ("r10_crm", "RUN_PASS"),
        }
        if self.mode == "single":
            self.accounts["owner"] = self.accounts["runner"] = ("airflow_fdw", "SINGLE_PASS")
        self.passwords = {key: execute("postgres", "printenv", key) for _, key in set(self.accounts.values())}
        self.grant = SimpleNamespace(rule=SimpleNamespace(
            identity=(self.cluster, "dwh"), role_mode=self.mode,
            runner_sha256=sha256(self.accounts["runner"][0].encode()).hexdigest(),
        ))
        with self.cur() as owner:
            actual = one(owner, "SELECT release_version, schema_revision, role_mode FROM etl.core_version")
            assert actual == ("0.6.0", 4, self.mode)
            assert one(owner, "SELECT etl.load_step_codes()") == CODES
            assert one(owner, "SELECT count(*) FROM oracle_crm.clients") == 2
        print("Oracle XE", version, "PostgreSQL 17.5", *actual)

    def connect(self, kind="runner", *, application_name=APPLICATION, target_session_attrs=None):
        """Возвращает открытый сеанс после сверки кластера, БД и логина. При ошибке закрывает."""
        login, key = self.accounts[kind]
        conn = psycopg2.connect(
            host="127.0.0.1", port=self.port, dbname="dwh", user=login, password=self.passwords[key],
            connect_timeout=3, application_name=application_name,
            target_session_attrs=target_session_attrs,
            options="-c statement_timeout=48000 -c lock_timeout=30000",
        )
        try:
            with conn.cursor() as cur:
                assert one(cur, """SELECT system_identifier::text, current_database(), session_user, current_user
                                   FROM pg_catalog.pg_control_system()""") == (self.cluster, "dwh", login, login)
                if kind == "owner" and self.mode == "split":
                    cur.execute("SET ROLE etl_owner")
                if kind == "runner":
                    runtime.verify_runner(cur, self.grant)
            conn.commit()
            return conn
        except BaseException:
            conn.close()
            raise

    @contextmanager
    def cur(self, kind="owner", *, auto=True):
        """Выдаёт курсор до выхода из контекста. Незавершённую транзакцию не фиксирует."""
        with closing(self.connect(kind)) as conn, conn.cursor() as cursor:
            conn.autocommit = auto
            yield cursor


class Guard:
    """Временный признак обязательной сверки одной загрузки без metastore Airflow."""

    marker = None

    def pending(self):
        """Показывает, остался ли запрет повтора."""
        return self.marker is not None

    def hold(self, started_at, phase):
        """Запоминает попытку, для которой потребуется подтверждение исхода."""
        assert not self.pending()
        self.marker = started_at, phase

    def release(self):
        """Снимает запрет после подтверждения COMMIT."""
        assert self.pending()
        self.marker = None


def _access(lab):
    with lab.cur("runner") as runner:
        assert not one(runner, "SELECT pg_has_role(current_user, 'pg_read_all_stats', 'USAGE')")
        for name in ("active_loads", "load_activity", "run_log", "load_progress", "load_step_history"):
            allowed = one(runner, "SELECT has_table_privilege(current_user, %s, 'SELECT')", ("etl." + name,))
            assert allowed == (lab.mode == "single")
        if lab.mode == "split":
            assert one(runner, """SELECT array_agg(proname::text ORDER BY proname) FROM pg_proc
                       WHERE pronamespace='etl'::regnamespace AND has_function_privilege(oid, 'EXECUTE')
                       """) == ["load", "log_load_error", "retention", "retention_batch"]
            for name in ("load_progress", "load_step_history", "sample_loads()", "load_step_codes()"):
                try:
                    runner.execute(f"SELECT * FROM etl.{name}")
                except psycopg2.errors.InsufficientPrivilege:
                    continue
                raise AssertionError("Исполнитель получил доступ к мониторингу")
    print("Права исполнителя проверены", lab.mode)


@dataclass(frozen=True)
class Case:
    flow: str
    profile: str
    check: str
    target: str

    @property
    def direction(self):
        """Направление штатной фикстуры по её префиксу."""
        return "pg2oracle" if self.flow.startswith("out") else "oracle2pg"


def _variants():
    yield Case("in_history_diff", "History-diff", "by_hash", "app_schema.history_diff_dst")
    yield Case("in_history_generation", "History-generation", "generation", "app_schema.history_generation_dst")
    for prefix, schema in (("in", "app_schema"), ("out", "oracle_write")):
        for suffix in ("", "_empty"):
            yield Case(prefix + suffix, "State-replace", "none", schema + ".catalog_dst")
        yield Case(prefix + "_event", "Event-append", "none", schema + ".event_dst")
        target = "filter_crm.progress_keyed" if prefix == "in" else "oracle_write.keyed_dst"
        for profile in ("State-incremental", "State-full"):
            for check in ("none", "by_key_full", "by_key_period"):
                yield Case(prefix + "_case", profile, check, target)


def _fixtures(lab):
    # Сверка требует отдельного приёмника даже среди отключённых потоков.
    # Владельцу уже разрешено создать таблицу в своей схеме фильтров.
    with lab.cur(auto=False) as owner:
        owner.execute("""CREATE TABLE filter_crm.progress_keyed(
                         region_id int, id int, label text, changed_at timestamp, PRIMARY KEY(region_id, id))""")
        owner.execute("UPDATE etl.table_config SET target='filter_crm.progress_keyed' WHERE id='in_case'")
        owner.execute("DELETE FROM etl.table_config WHERE id IN ('out_peer', 'out_case_full')")
        assert owner.rowcount == 2
        assert one(owner, "SELECT count(*) FROM etl.oracle_bindings WHERE id='out_case'") == 1
        owner.connection.commit()
    seed_rows(SOURCE)


def _prepare(owner, admin, case):
    # Имена таблиц только из _variants. Одинаковые данные до каждого из двух путей вызова.
    table = case.target
    owner.execute("DELETE FROM etl.table_state WHERE id=%s", (case.flow,))
    owner.execute("DELETE FROM etl.row_state WHERE id=%s", (case.flow,))
    owner.execute("UPDATE etl.table_config SET enabled=true WHERE id=%s AND target=%s::regclass",
                  (case.flow, table))
    assert owner.rowcount == 1
    if table == "oracle_write.event_dst":
        # У фикстуры Event нет ключа для построчного DELETE через FDW.
        oracle("delete from event_dst;\ncommit;")
    else:
        writer = admin if table.startswith("app_schema.") else owner
        writer.execute(f"DELETE FROM {table}")
    if case.flow.endswith("_case"):
        period = case.check == "by_key_period"
        incremental = case.profile == "State-incremental"
        owner.execute("""UPDATE etl.table_config SET profile=%s, load_mode=%s, watermark_col=%s,
                         delete_check_mode=%s, delete_check_col=%s, delete_check_interval=%s WHERE id=%s""",
                      (case.profile, "incremental" if incremental else "full", "changed_at" if incremental else None,
                       case.check, "changed_at" if period else None, "20 years" if period else None, case.flow))
        if incremental:
            owner.execute("INSERT INTO etl.table_state(id,last_watermark) VALUES(%s,'2025-01-01')", (case.flow,))
        owner.execute(f"""INSERT INTO {table}(region_id,id,label,changed_at) VALUES
                          (1,1,'old','2024-01-01'), (1,2,'prior','2024-02-01'), (1,4,'gone','2025-02-01')""")
        if period and incremental and case.direction == "oracle2pg":
            # 501 пропавший ключ требует нескольких порций, но только одного шага check_keys.
            owner.execute(f"""INSERT INTO {table} SELECT 1, i, 'gone', '2025-02-01'
                              FROM generate_series(5,504) i""")
    elif case.profile == "State-replace":
        owner.execute(f"INSERT INTO {table}(id,label) VALUES (90,'prior')")
    assert one(owner, "SELECT profile, delete_check_mode FROM etl.table_config WHERE id=%s",
               (case.flow,)) == (case.profile, case.check)
    owner.connection.commit()


def _check_rows(owner, admin, case, counts, run_id):
    table = case.target
    reader = admin if table.startswith("app_schema.") else owner
    watermark = None
    load_id = None
    if case.flow.endswith("_case"):
        reader.execute(f"SELECT region_id,id,label,changed_at FROM {table} ORDER BY id")
        expected = [(*row[:3], datetime.fromisoformat(row[3])) for row in SOURCE]
        if case.check == "none":
            expected.append((1, 4, "gone", datetime(2025, 2, 1)))
        assert reader.fetchall() == expected
        batches = (case.direction, case.profile, case.check) == ("oracle2pg", "State-incremental", "by_key_period")
        assert counts == (1, 1, 501 if batches else int(case.check != "none"), 0)
        if case.profile == "State-incremental":
            watermark = datetime(2025, 3, 1)
    elif case.profile == "State-replace":
        reader.execute(f"SELECT id,label FROM {table} ORDER BY id")
        expected = [(11, "birch"), (12, None)] if case.flow == "in" else [(21, "pine"), (22, None)]
        if case.flow.endswith("_empty"):
            expected = []
        assert reader.fetchall() == expected and counts == (len(expected), 0, 1, 0)
    elif case.profile == "Event-append":
        reader.execute(f"SELECT label,changed_at FROM {table} ORDER BY label")
        assert reader.fetchall() == [(f"sample-{i}", datetime(2025, 1, 1, 0, 0, i)) for i in (1, 2, 3)]
        assert counts == (3, 0, 0, 0)
        watermark = datetime(2025, 1, 1, 0, 0, 3)
    else:
        reader.execute(f"SELECT label,load_id,loaded_at IS NOT NULL FROM {table} ORDER BY label")
        assert reader.fetchall() == [("leaf", 1, True), ("stone", 1, True)]
        assert counts == (2, 0, 0, 2 if case.profile == "History-diff" else 0)
        load_id = 1
    assert one(owner, "SELECT last_run_id,last_watermark,last_load_id FROM etl.table_state WHERE id=%s",
               (case.flow,)) == (run_id, watermark, load_id)


def _expected_steps(case):
    branches = {
        "State-replace": "read_source delete_target insert verify",
        "Event-append": "read_source insert verify",
        "History-diff": "read_source history insert verify history",
        "History-generation": "read_source insert verify",
    }
    joint = None
    if case.profile in branches:
        branch = branches[case.profile]
    else:
        assert case.profile in ("State-incremental", "State-full")
        incoming = case.direction == "oracle2pg"
        if case.check == "none":
            branch = "read_source deduplicate"
        elif case.profile == "State-full":
            branch = "read_source delete_candidates deduplicate delete_missing"
        else:
            branch = "delete_candidates read_source"
            if incoming:
                branch += " check_keys"
            else:
                # В одном операторе с чтением дельты, под общим снимком.
                joint = "check_keys"
            branch += " deduplicate delete_missing"
        branch += " compare upsert verify" if incoming else " compare delete_target insert verify"
    codes = f"validate target_lock relation_lock prepare {branch} finish".split()
    return [(code, joint if code == "read_source" else None) for code in codes]


def _history(owner, case, run_id, steps, started, finished, live):
    expected = _expected_steps(case)
    assert [(s["code"], s.get("joint")) for s in steps] == expected
    owner.execute("""SELECT step_no, step_name, joint, started_at, finished_at, duration, step_status
                     FROM etl.load_step_history WHERE run_id=%s AND id=%s AND status='ok' ORDER BY step_no""",
                  (run_id, case.flow))
    prior = started
    short = 0
    for n, (step, row) in enumerate(zip(steps, owner.fetchall(), strict=True), 1):
        start = EPOCH + step["start_us"] * MICROSECOND
        end = EPOCH + step["end_us"] * MICROSECOND
        assert step["n"] == n and start == prior
        duration = end - start if end >= start else None
        assert row == (n, *expected[n - 1], start, end, duration, "completed")
        if n == live.step_no:
            assert (step["code"], start) == (live.step_name, live.started_at)
        elif duration is not None and duration < timedelta(seconds=2):
            short += 1
        prior = end
    assert prior == finished and short > 0
    return short


def _backwards_clock(owner):
    # Границы меняются только в тестовой записи под откатом. Часы стенда не меняем.
    owner.execute("""INSERT INTO etl.run_log(run_id,id,profile,direction,status,started_at,finished_at,
                                         inserted,updated,deleted,new_versions,steps)
                     OVERRIDING SYSTEM VALUE VALUES
                     (-1,'crm__clock','State-replace','oracle2pg','ok',now(),now(),0,0,0,0,
                      '[{"n":1,"code":"validate","start_us":1700000000000001,"end_us":1700000000000000}]')""")
    assert one(owner, """SELECT started_at - finished_at, duration
                         FROM etl.load_step_history WHERE run_id=-1""") == (MICROSECOND, None)
    owner.connection.rollback()
    assert not one(owner, "SELECT count(*) FROM etl.run_log WHERE run_id=-1")
    print("Обратный ход часов на 1 мкс, duration IS NULL")


def _progress(cursor):
    cursor.execute("SELECT * FROM etl.load_progress")
    names = [col.name for col in cursor.description]
    rows = [SimpleNamespace(**dict(zip(names, row, strict=True))) for row in cursor.fetchall()]
    by_pid = {row.pid: row for row in rows}
    assert len(by_pid) == len(rows)
    return by_pid


def _waiting(admin, pid, event="advisory"):
    return one(admin, """SELECT EXISTS (
        SELECT FROM pg_stat_activity a JOIN pg_locks l ON a.pid=l.pid
        WHERE a.datname=current_database() AND a.pid=%s AND a.state='active' AND a.wait_event=%s
          AND NOT l.granted AND l.waitstart IS NOT NULL)""", (pid, event))


def _check_progress(admin, visible, flow, blocker, *, masked=False, relation=False):
    start, event, wait, pids, label = one(admin, """
        SELECT a.query_start, a.wait_event, l.waitstart, pg_blocking_pids(a.pid), a.application_name
        FROM pg_stat_activity a JOIN pg_locks l ON a.pid=l.pid AND NOT l.granted
        WHERE a.datname=current_database() AND a.state='active' AND a.pid=%s""", (visible.pid,))
    assert re.fullmatch("E2:[0-9a-f]{16}:[0-9]{16}:[0-9]{16}:[0-9]{2}:[0-9]{2}", label)
    assert event == ("relation" if relation else "advisory")
    assert visible.id == flow and visible.load_started_at == start
    assert (visible.step_no, visible.step_name) == ((3, "relation_lock") if relation else (2, "target_lock"))
    assert start <= visible.started_at <= wait <= visible.observed_at
    assert visible.duration == visible.observed_at - visible.started_at
    assert visible.load_elapsed == visible.observed_at - start
    assert visible.wait_event_type == "Lock" and visible.wait_event == (None if masked else event)
    assert visible.wait_started_at == wait
    assert sorted(visible.blocking_pids) == sorted(pids) and blocker in pids


def _direct(conn, flow, *, commit=True):
    with conn.cursor() as cur:
        cur.execute("CALL etl.load(%s)", (flow,))
        assert one(cur, "SHOW application_name") == APPLICATION
    if commit:
        conn.commit()


def _airflow(lab, conn, case):
    guard = Guard()
    sessions = []

    def verify(cur):
        started = runtime.verify_runner(cur, lab.grant)
        session = cur.connection if hasattr(cur, "connection") else cur.cursor.connection
        attrs = session.info.dsn_parameters["target_session_attrs"]
        sessions.append(one(cur, """SELECT pg_backend_pid(), current_setting('application_name'),
                                           current_setting('transaction_read_only'), pg_is_in_recovery()""") + (attrs,))
        return started

    run_load(lambda: conn if not conn.closed else lab.connect(), guard=guard, flow_id=case.flow,
             profile=case.profile, base_direction=case.direction,
             verify_session=verify,
             before_call=lambda cur: runtime.lock_runner(cur, case.flow))
    assert not guard.pending() and conn.closed
    writer, observer = sessions
    assert writer[0] != observer[0]
    assert writer[1:] == (APPLICATION, "off", False, "read-write")
    assert observer[1:] == ("etl_load_observer", "on", False, "primary")


def _check_log(log, live):
    message, = log.records
    text = message.getMessage()
    measured = datetime.fromisoformat(text.split(" измерение=")[1].split()[0])
    assert measured >= live.wait_started_at
    elapsed = (measured - live.started_at).total_seconds()
    waited = (measured - live.wait_started_at).total_seconds()
    step_start = live.started_at.astimezone(timezone.utc).isoformat()
    wait_start = live.wait_started_at.astimezone(timezone.utc).isoformat()
    assert text == (
        f"Поток {live.id} PID={live.pid} шаг=2 target_lock начало={step_start} "
        f"измерение={measured.isoformat()} длительность={elapsed:.3f} с ожидание={waited:.3f} с "
        f"начало_ожидания={wait_start} blocking_pids={live.blocking_pids}"
    )


def _observers(admin):
    admin.execute("""SELECT usename FROM pg_stat_activity WHERE datname=current_database()
                     AND application_name='etl_load_observer'""")
    return admin.fetchall()


def _attempt(lab, case, client, pool, owner, admin, gate):
    _prepare(owner, admin, case)
    before, tail = one(admin, SEQUENCE), one(owner, TAIL)
    hold(gate, case.target)
    blocker = gate.connection.get_backend_pid()
    airflow = client == "run_load"
    # read-write должен дойти до libpq основного сеанса. Его наследование
    # блокировало вход наблюдателя ещё до первой проверки прав.
    with (closing(lab.connect(target_session_attrs="read-write" if airflow else None)) as conn,
          (TestCase().assertLogs(LOGGER, "INFO") if airflow else nullcontext()) as log):
        pid = conn.get_backend_pid()
        started = monotonic()
        if airflow:
            job = pool.submit(_airflow, lab, conn, case)
        else:
            job = pool.submit(_direct, conn, case.flow, commit=False)
        try:
            wait_for(lambda: job.done() or _waiting(admin, pid))
            if job.done():
                job.result()
                raise AssertionError("Загрузка не дождалась освобождения цели")
            visible, full = _progress(owner), _progress(admin)
            assert set(visible) == {pid} == set(full)
            live = visible[pid]
            _check_progress(admin, live, case.flow, blocker, masked=lab.mode == "split")
            _check_progress(admin, full[pid], case.flow, blocker)
            assert live.blocking_pids == [blocker]
            if airflow:
                # Отпускаем цель только после реального сообщения наблюдателя.
                wait_for(lambda: log.records)
                delay = monotonic() - started
                assert 2 <= delay <= 5
                _check_log(log, live)
                assert _observers(admin) == [(lab.accounts["runner"][0],)]
            assert not job.done() and one(admin, SEQUENCE) == before and one(owner, TAIL) == tail
        finally:
            gate.connection.rollback()
        job.result(timeout=30)
        assert not _progress(owner) and not _progress(admin)
        if airflow:
            _, outcome = log.records
            assert re.fullmatch(rf"Поток {case.flow} CALL [0-9]+\.[0-9]{{3}} с, COMMIT подтверждён, "
                                r"ожидание ответа [0-9]+\.[0-9]{3} с", outcome.getMessage())
        else:
            assert one(owner, TAIL) == tail
            conn.commit()
            assert conn.get_parameter_status("application_name") == APPLICATION
    wait_for(lambda: not _observers(admin))
    assert all(t.name != "etl_load_observer" for t in threading.enumerate())
    result = one(owner, """SELECT run_id,id,profile,direction,status,error,steps,started_at,finished_at,
                                  inserted,updated,deleted,new_versions
                           FROM etl.run_log WHERE run_id>%s""", (tail,))
    run_id, flow, profile, direction, status, error, steps, start, end, *counts = result
    assert (flow, profile, direction, status, error) == (case.flow, case.profile, case.direction, "ok", None)
    short = _history(owner, case, run_id, steps, start, end, live)
    _check_rows(owner, admin, case, tuple(counts), run_id)
    owner.connection.commit()
    print(client, direction, flow, profile, case.check, "run_id", run_id, counts, "steps", len(steps),
          "short", short, "blocker", blocker, "log_ms", round(delay * 1000) if airflow else None)
    return run_id, [step["code"] for step in steps]


def _parallel(lab, owner, admin):
    prefix = "crm__" + "a" * 180
    first, twin = prefix + "1", prefix + "2"
    for flow in (first, twin):
        owner.execute("""INSERT INTO etl.table_config
                         (id,source,target,profile,load_mode,write_mode,delete_check_mode)
                         VALUES (%s,'oracle_crm.clients','crm.clients','State-replace','full','replace','none')""",
                      (flow,))
    owner.connection.commit()
    before, tail = one(admin, SEQUENCE), one(owner, TAIL)
    jobs = {}
    with (ExitStack() as sessions, ThreadPoolExecutor(3) as pool,
          lab.cur("admin", auto=False) as gate, lab.cur("admin", auto=False) as table):
        hold(gate)
        table.execute("LOCK TABLE ONLY crm.clients IN SHARE MODE")
        for flow in (first, first, twin):
            conn = sessions.enter_context(closing(lab.connect()))
            pid = conn.get_backend_pid()
            job = pool.submit(_direct, conn, flow)
            jobs[pid] = flow, job
            wait_for(lambda: job.done() or _waiting(admin, pid))
            assert not job.done()
        visible, full = _progress(owner), _progress(admin)
        assert set(visible) == set(full) == set(jobs)
        assert len({row.load_started_at for row in visible.values()}) == 3
        for pid, (flow, _) in jobs.items():
            blocker = gate.connection.get_backend_pid()
            _check_progress(admin, visible[pid], flow, blocker, masked=lab.mode == "split")
            _check_progress(admin, full[pid], flow, blocker)
        assert one(admin, SEQUENCE) == before and one(owner, TAIL) == tail

        # В том же сеансе владельца и той же транзакции меняется именно шаг.
        # Начало запроса и PID должны остаться прежними, блокирующий процесс меняется.
        gate.connection.rollback()
        first_pid = next(iter(jobs))
        wait_for(lambda: _waiting(admin, first_pid, "relation"))
        current = _progress(owner)[first_pid]
        _check_progress(admin, current, first, table.connection.get_backend_pid(),
                        masked=lab.mode == "split", relation=True)
        assert current.load_started_at == visible[first_pid].load_started_at
        assert current.observed_at > visible[first_pid].observed_at
        assert one(admin, SEQUENCE) == before and one(owner, TAIL) == tail
        table.connection.rollback()
        for _, job in jobs.values():
            job.result(timeout=30)
    assert not _progress(owner) and not _progress(admin)
    owner.execute("""SELECT id, status, inserted, steps FROM etl.run_log WHERE run_id>%s ORDER BY run_id""", (tail,))
    runs = owner.fetchall()
    assert len(runs) == 3
    waiting = {(live.id, live.started_at) for live in visible.values()}
    for flow, status, inserted, steps in runs:
        assert (status, inserted, len(steps)) == ("ok", 2, 9)
        started = EPOCH + steps[1]["start_us"] * MICROSECOND
        waiting.remove((flow, started))
        if started == visible[first_pid].started_at:
            assert EPOCH + steps[2]["start_us"] * MICROSECOND == current.started_at
    assert not waiting
    print("Три попытки, длина ID", len(first), "PID", list(jobs), "target_lock -> relation_lock")


def main():
    """Проверяет на XE два клиента и все сочетания §5.2–5.3, останавливается при первом расхождении."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--xe", action="store_true", required=True)
    parser.parse_args()
    lab = ProgressLab()
    _access(lab)
    _fixtures(lab)
    cases = list(_variants())
    assert len(cases) == len(set(cases)) == 20
    runs = set()
    with (lab.cur(auto=False) as owner, lab.cur("admin") as admin,
          ThreadPoolExecutor(1) as pool, lab.cur("admin", auto=False) as gate):
        assert one(admin, """SELECT cache_size FROM pg_sequences
                             WHERE schemaname='etl' AND sequencename='run_log_run_id_seq'""") == 1
        _backwards_clock(owner)
        _parallel(lab, owner, admin)
        for client in ("direct", "run_load"):
            codes = []
            for case in cases:
                run_id, steps = _attempt(lab, case, client, pool, owner, admin, gate)
                assert run_id not in runs
                runs.add(run_id)
                codes.extend(steps)
            assert len(codes) == 214 and set(codes) == set(CODES)
            print(client, len(cases), "загрузок,", len(codes), "интервалов,", len(set(codes)), "кодов")
    assert len(runs) == 40
    print("OK", lab.mode, "Oracle XE 21c")


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        # Не переносим сообщения драйверов или параметры подключения в протокол.
        print(type(exc).__name__, getattr(exc, "pgcode", None),
              [(Path(f.filename).name, f.lineno, f.name) for f in traceback.extract_tb(exc.__traceback__)])
        raise SystemExit(1)
