"""Наблюдение за CALL без Airflow, сервера БД и изменения часов машины."""

from datetime import datetime, timezone
from hashlib import md5, sha256
import logging
import socket
from threading import Event, enumerate as threads
from types import SimpleNamespace
import unittest
from unittest.mock import ANY, MagicMock, Mock, call, patch

from psycopg2 import OperationalError
from psycopg2.extensions import POLL_OK, POLL_READ, POLL_WRITE, make_dsn, parse_dsn

from etl.airflow_dags.ora_pg_etl.core import etl_load, load_progress as progress, runtime


FLOW = "crm__" + "a" * 180
PID = 1350
VXID = "10/123"
QUERY = 1735689600000000
TX = datetime(2024, 12, 31, 23, 59, tzinfo=timezone.utc)
FACTS = ("1000", "dwh", "runner", "runner")
# Вымышленный тестовый пароль. Метки проверяют отсутствие исходного текста в журнале.
SECRET = "private-test-only"


def row(*, number=2, code=2, started=10, now=15, wait=11, blocking=(4567,), query=QUERY,
        vxid=VXID, flow=FLOW, backend=TX, pid=PID, kind="advisory"):
    token = md5(f"{flow}:{pid}:{vxid}".encode(), usedforsecurity=False).hexdigest()[:16]
    label = f"E2:{token}:{query}:{QUERY + started * 10**6}:{number:02}:{code:02}"
    return (backend, vxid, label, query, QUERY + now * 10**6, kind if blocking is not None else None,
            QUERY + wait * 10**6 if wait is not None else None, blocking)


def confirmation(sample):
    backend, vxid, label, query, _, kind, start, _ = sample
    return backend, vxid, label, query, kind, start


class Samples(unittest.TestCase):
    def test_every_code_has_a_fixed_number(self):
        codes = ("validate target_lock relation_lock prepare read_source delete_candidates check_keys "
                 "deduplicate compare delete_missing delete_target insert upsert history verify finish")
        for i, code in enumerate(codes.split(), 1):
            with self.subTest(code=code):
                sample = progress._sample([row(code=i)], FLOW, PID, None)
                self.assertEqual(sample.code, code)

    def test_missing_inconsistent_or_stale_sample(self):
        current = row()
        previous = progress._sample([current], FLOW, PID, None)
        invalid = [[], [current, current]]
        for marker in (None, "", SECRET, current[2].replace("E2", "E1"), current[2] + "0"):
            invalid.append([(*current[:2], marker, *current[3:])])
        invalid.append([(*current[:3], QUERY + 1, *current[4:])])
        for options in (
            dict(code=0), dict(code=17), dict(number=0), dict(started=-1), dict(started=16),
            dict(flow=FLOW + "b"), dict(pid=PID + 1), dict(blocking=[SECRET]), dict(vxid=""),
        ):
            invalid.append([row(**options)])
        for rows in invalid:
            with self.subTest(rows=rows):
                self.assertIsNone(progress._sample(rows, FLOW, PID, None))
        for change in (
            dict(backend=TX.replace(year=2023)), dict(vxid="10/124"), dict(query=QUERY + 1),
            dict(now=14), dict(number=1), dict(number=3, started=9), dict(started=11), dict(code=3),
        ):
            with self.subTest(change=change):
                self.assertIsNone(progress._sample([row(**change)], FLOW, PID, previous))

    def test_wait_is_distinct_from_step_and_may_be_unknown(self):
        for wait in (None, 9, 16, 11):
            sample = progress._sample([row(wait=wait)], FLOW, PID, None)
            with self.subTest(wait=wait), self.assertLogs(progress.__name__, "INFO") as logs:
                progress._report(FLOW, PID, sample)
            message, = logs.output
            self.assertIn("шаг=2 target_lock начало=2025-01-01T00:00:10+00:00", message)
            self.assertIn("измерение=2025-01-01T00:00:15+00:00 длительность=5.000 с", message)
            self.assertIn("blocking_pids=[4567]", message)
            self.assertIn("ожидание=4.000 с начало_ожидания=2025-01-01T00:00:11+00:00"
                          if wait == 11 else "ожидание=неизвестно", message)

    def test_only_stable_lock_wait_is_attributed_to_the_measured_step(self):
        current = row()
        first = confirmation(current)
        later = row(number=3, code=3, started=14, wait=14, kind="relation", blocking=(4720,))
        checks = [[], [first, first], [confirmation(later)]]
        for change in (dict(backend=TX.replace(year=2023)), dict(vxid="10/124"), dict(query=QUERY + 1),
                       dict(code=3), dict(number=3), dict(kind="relation"), dict(wait=12), dict(wait=None)):
            checks.append([confirmation(row(**change))])
        for check in checks:
            with self.subTest(check=check):
                reader = Mock()
                reader.fetchall.side_effect = [[current], check]
                sample = progress._sample(progress._read(reader, PID, TX), FLOW, PID, None)
                self.assertEqual(sample.event, (2, False, None, ()))
                with self.assertLogs(progress.__name__, "INFO") as logs:
                    progress._report(FLOW, PID, sample)
                message, = logs.output
                self.assertIn("шаг=2 target_lock", message)
                self.assertNotIn("ожидание", message)
                self.assertNotIn("blocking_pids", message)
        self.assertNotIn("pg_blocking_pids", progress._CHECK_WAIT)

    def test_poll_schedule_transitions_and_reminders(self):
        self.assertEqual((progress.START_DELAY, progress.POLL_INTERVAL, progress.REMINDER_INTERVAL),
                         (2, 5, 60))
        # Время клиента растёт на пять секунд за опрос. Напоминание
        # не зависит от частоты обновления серверных часов.
        samples = [row()] * 13 + [row(blocking=(4580,)), row(wait=12, blocking=(4580,)),
                                  row(blocking=None), row(number=5, code=5, blocking=None)]
        reader = Mock()
        results, queries = [], []
        for value in samples:
            results.append([value])
            queries.append(call(progress._POLL, (PID, TX)))
            if value[5]:
                results.append([confirmation(value)])
                queries.append(call(progress._CHECK_WAIT, (PID, TX)))
        reader.fetchall.side_effect = results
        observer = progress.LoadProgress(FLOW, Mock())
        observer.stopped = Mock()
        observer.stopped.is_set.side_effect = [False] * (len(samples) * 2) + [True]
        ticks = [5 * i + delta for i in range(len(samples)) for delta in (0, 0.5)]
        with (patch.object(progress, "monotonic", side_effect=ticks),
              patch.object(progress, "_report") as report):
            observer._observe(reader, PID, TX)
        self.assertEqual(reader.execute.call_args_list, queries)
        self.assertEqual(observer.stopped.wait.call_args_list, [call(4.5)] * len(samples))
        events = [args.args[2].event for args in report.call_args_list]
        self.assertEqual(events, [progress._sample([samples[i]], FLOW, PID, None).event
                                  for i in (0, 12, 13, 14, 15, 16)])


class Observer(unittest.TestCase):
    """Настоящие run_load, verify_runner и поток с имитацией обмена psycopg2."""

    def setUp(self):
        self.guard = Mock()
        self.guard.pending.return_value = False
        self.rule = SimpleNamespace(identity=FACTS[:2],
                                    login_sha256=sha256(FACTS[2].encode()).hexdigest())
        self.main, self.journal = Mock(), Mock()
        self.connect = Mock(side_effect=[self.main, self.journal])
        self.cursor = self.main.cursor.return_value
        for conn in (self.main, self.journal):
            conn.cursor.return_value.fetchone.side_effect = [FACTS, (True, TX)]
            conn.cursor.return_value.fetchall.return_value = [(FACTS[2], True)]
        # В песочнице запрещён getpeername даже для локальной пары сокетов.
        # Отдельно проверяем, что код обращается только к копии дескриптора.
        self.os = self.enterContext(patch.object(progress, "os"))
        self.os.dup.return_value = 51
        self.socket = self.enterContext(patch.object(progress, "socket", AF_INET=socket.AF_INET,
                                                     AF_INET6=socket.AF_INET6, AF_UNIX=socket.AF_UNIX))
        peer = self.socket.socket.return_value
        peer.family = socket.AF_INET
        peer.getpeername.return_value = ("192.0.2.1", 5432)
        self.main.info = SimpleNamespace(
            backend_pid=PID, dsn_parameters={"application_name": "original", "sslmode": "require"},
            socket=15, host="pg.example.invalid", port=5432,
            options="-c lock_timeout=30000", password=SECRET)
        self.observer = MagicMock(autocommit=True)
        self.observer.poll.return_value = POLL_OK
        self.reader = self.observer.cursor.return_value.__enter__.return_value
        self.reader.connection = self.observer
        self.reader.fetchone.side_effect = [FACTS, (True, TX), ("on",)]
        self.reader.fetchall.side_effect = [[(FACTS[2], True)], [row()], [confirmation(row())]]
        self.open = self.enterContext(patch("psycopg2.connect", return_value=self.observer))
        self.enterContext(patch.object(progress, "START_DELAY", 0))
        self.ready = Event()
        self.cursor.execute.side_effect = self._execute
        self.failure = None

    def _execute(self, statement, *args):
        if statement.startswith("CALL etl.load("):
            if not self.ready.wait(2):
                raise AssertionError("Наблюдатель не дошёл до контрольной точки")
            if self.failure:
                raise self.failure

    def _load(self):
        grant = SimpleNamespace(rule=self.rule)
        etl_load.run_load(self.connect, guard=self.guard, flow_id=FLOW, profile="State-replace",
                          base_direction="oracle2pg", before_call=Mock(),
                          verify_session=lambda cursor: runtime.verify_runner(cursor, grant))

    def tearDown(self):
        self.assertFalse(any(t.name == "etl_load_observer" for t in threads()))

    def test_short_call_does_not_connect_or_query_statistics(self):
        self.ready.set()
        with (patch.object(progress, "START_DELAY", 2), self.assertLogs(progress.__name__, "INFO") as logs,
              patch.object(etl_load, "monotonic", side_effect=[20.0, 20.25, 22.0, 22.125])):
            self._load()
        self.open.assert_not_called()
        self.assertEqual(self.cursor.execute.call_args_list, [
            call(runtime.access.SESSION_SQL), call(runtime.access.OWNER_SQL), call(runtime.access.VERSION_SQL),
            call("CALL etl.load(%s, %s, %s, %s)", (FLOW, None, None, None))])
        self.assertIn("CALL 0.250 с, COMMIT подтверждён, ожидание ответа 0.125 с", logs.output[0])

    def test_socket_constructor_failure_closes_only_the_duplicate_descriptor(self):
        self.socket.socket.side_effect = OSError(SECRET)
        self.ready.set()
        with self.assertLogs(progress.__name__, "INFO") as logs:
            self._load()
        self.os.close.assert_called_once_with(51)
        self.assertNotIn(SECRET, str(logs.output))
        self.open.assert_not_called()
        self.main.commit.assert_called_once()
        self.guard.release.assert_called_once()

    def test_long_call_checks_verified_readonly_session_and_confirms_after_commit(self):
        original = parse_dsn(
            "postgresql://runner@standby.example.invalid:5440,pg.example.invalid:5432/dwh"
            "?hostaddr=192.0.2.2,192.0.2.1&sslmode=require&application_name=original"
            "&options=-c%20lock_timeout%3D30000&target_session_attrs=read-write")
        self.main.info.dsn_parameters = original.copy()

        def emit(*args):
            self.assertFalse(self.main.commit.called)
            self.ready.set()

        with patch.object(progress, "_report", side_effect=emit) as report:
            self._load()
        self.assertEqual(self.reader.execute.call_args_list, [
            call(runtime.access.SESSION_SQL, None), call(runtime.access.OWNER_SQL, None), call(runtime.access.VERSION_SQL, None),
            call("SHOW transaction_read_only", None), call(progress._POLL, (PID, TX)),
            call(progress._CHECK_WAIT, (PID, TX))])
        self.assertEqual(self.open.call_count, 1)
        opts = self.open.call_args.kwargs
        self.assertEqual(opts["target_session_attrs"], "primary")
        self.assertEqual(self.main.info.dsn_parameters, original)
        self.assertEqual((opts["async_"], opts["application_name"], opts["password"], opts["sslmode"]),
                         (True, "etl_load_observer", SECRET, "require"))
        self.assertEqual(opts["connect_timeout"], 3)
        self.os.dup.assert_called_once_with(15)
        self.socket.socket.assert_called_once_with(fileno=51)
        self.assertEqual((opts["host"], opts["hostaddr"], opts["port"]),
                         ("pg.example.invalid", "192.0.2.1", 5432))
        self.assertEqual((opts["user"], opts["dbname"]), ("runner", "dwh"))
        self.assertTrue(opts["options"].startswith(original["options"] + " "))
        for setting in ("default_transaction_read_only=on", "statement_timeout=1200", "lock_timeout=500",
                        "idle_session_timeout=15s"):
            self.assertIn(setting, opts["options"])
        self.assertNotIn("etl.", progress._POLL)
        report.assert_called_once_with(FLOW, PID, ANY)
        self.assertEqual(report.call_args.args[-1].blockers, (4567,))
        self.main.commit.assert_called_once()
        self.guard.release.assert_called_once()
        self.observer.close.assert_called_once()
        self.observer.commit.assert_not_called()
        self.connect.assert_called_once()

    def test_read_write_observer_uses_ipv6_peer_with_default_port(self):
        peer = self.socket.socket.return_value
        peer.family = socket.AF_INET6
        peer.getpeername.return_value = ("2001:db8::1", 5432, 0, 0)
        info = self.main.info
        info.port = None
        info.dsn_parameters = parse_dsn("host=pg.example.invalid sslmode=verify-full "
                                        "target_session_attrs=read-write")
        params = parse_dsn(make_dsn(**progress._parameters(info)))
        self.assertEqual((params["sslmode"], params["target_session_attrs"]), ("verify-full", "primary"))
        self.assertEqual((params["host"], params["hostaddr"], params["port"]),
                         ("pg.example.invalid", "2001:db8::1", "5432"))

    def test_read_write_observer_uses_selected_unix_socket_only(self):
        self.socket.socket.return_value.family = socket.AF_UNIX
        info = self.main.info
        info.host = "/run/postgresql"
        for port in ("5441", ""):
            with self.subTest(port=port):
                info.port = int(port) if port else None
                original = parse_dsn("host=pg.example.invalid,/run/postgresql hostaddr=192.0.2.1, "
                                     f"port=5432,{port} target_session_attrs=read-write")
                info.dsn_parameters = original.copy()
                params = parse_dsn(make_dsn(**progress._parameters(info)))
                self.assertEqual(params["target_session_attrs"], "primary")
                self.assertEqual(info.dsn_parameters, original)
                self.assertEqual((params["host"], params["hostaddr"], params["port"]), (info.host, "", port))
                self.assertIn("default_transaction_read_only=on", params["options"])

    def test_other_target_session_attrs_are_preserved(self):
        self.assertNotIn("target_session_attrs", progress._parameters(self.main.info))
        for target in ("any", "primary", "read-only", "standby", "prefer-standby"):
            with self.subTest(target=target):
                self.main.info.dsn_parameters = parse_dsn(f"target_session_attrs={target}")
                params = parse_dsn(make_dsn(**progress._parameters(self.main.info)))
                self.assertEqual(params["target_session_attrs"], target)
                self.assertIn("default_transaction_read_only=on", params["options"])

    def test_rejected_observer_does_not_poll_and_releases_connection(self):
        for fields in [(*FACTS[:i], SECRET, *FACTS[i + 1:]) for i in range(4)] + [FACTS]:
            with self.subTest(fields=fields):
                self.observer.reset_mock()
                self.reader.fetchone.side_effect = [fields, (True, TX), ("off",)]
                self.main.cursor.return_value.fetchone.side_effect = [FACTS, (True, TX)]
                self.connect.side_effect = [self.main]
                self.ready.clear()
                self.observer.close.side_effect = self.ready.set
                with self.assertLogs(progress.__name__, "INFO") as logs:
                    self._load()
                self.assertNotIn(SECRET, str(logs.output))
                self.assertNotIn(call(progress._POLL, (PID, TX)), self.reader.execute.call_args_list)
                self.observer.close.assert_called_once()
        self.assertEqual(self.main.commit.call_count, 5)

    def _wait_for_warning(self):
        warn = progress._warn

        def warned():
            warn()
            self.ready.set()

        self.enterContext(patch.object(progress, "_warn", warned))

    def test_observation_failure_warns_without_server_text(self):
        self._wait_for_warning()
        self.open.side_effect = OSError(SECRET)
        with self.assertLogs(progress.__name__, "INFO") as logs:
            self._load()
        self.assertIn("Прогресс загрузки недоступен", logs.output[0])
        self.assertNotIn(SECRET, str(logs.output))
        self.main.commit.assert_called_once()
        self.guard.release.assert_called_once()

    def test_rejected_async_connection_closes_and_preserves_call_error(self):
        self._wait_for_warning()
        self.main.info.dsn_parameters["target_session_attrs"] = "read-write"
        self.observer.poll.side_effect = OperationalError(SECRET)
        self.failure = RuntimeError("call")
        with self.assertLogs(progress.__name__, "INFO") as logs, self.assertRaises(RuntimeError) as raised:
            self._load()
        self.assertIs(raised.exception, self.failure)
        self.assertEqual(self.open.call_args.kwargs["target_session_attrs"], "primary")
        self.observer.cursor.assert_not_called()
        self.observer.close.assert_called_once()
        self.assertIn("Прогресс загрузки недоступен", logs.output[0])
        self.assertNotIn(SECRET, str(logs.output))
        self.main.commit.assert_not_called()
        self.main.rollback.assert_called_once()
        self.guard.hold.assert_not_called()
        self.assertEqual(self.journal.cursor.return_value.execute.call_args.args[1][2:4], ("error", "call"))

    def _slow_read(self, result):
        """Опрос не успевает вернуть данные до COMMIT либо ROLLBACK."""
        finished = Event()

        def wait(*args):
            self.ready.set()
            self.assertTrue(finished.wait(1), "Ожидание наблюдателя задержало основное соединение")

        self.observer.poll.return_value = POLL_READ
        self.enterContext(patch.object(progress, "select", side_effect=wait))

        def outcome():
            self.assertFalse(self.observer.close.called)
            finished.set()
            if isinstance(result, BaseException):
                raise result

        getattr(self.main, "rollback" if self.failure else "commit").side_effect = outcome

    def test_cancel_during_read_rolls_back_before_join_and_records_original_message(self):
        self.failure = KeyboardInterrupt("cancelled")
        self._slow_read(None)
        with self.assertRaises(KeyboardInterrupt) as raised:
            self._load()
        self.assertIs(raised.exception, self.failure)
        self.observer.close.assert_called_once()
        self.main.rollback.assert_called_once()
        self.guard.hold.assert_not_called()
        self.assertEqual(self.journal.cursor.return_value.execute.call_args.args[1][2:4],
                         ("error", "cancelled"))

    def test_lost_commit_during_read_keeps_guard_and_no_success(self):
        self._slow_read(OSError("lost"))
        with self.assertLogs(progress.__name__, "INFO") as logs, self.assertRaises(etl_load.UncertainLoad):
            self._load()
        self.observer.close.assert_called_once()
        self.assertIn("исход COMMIT неизвестен", str(logs.output))
        self.assertNotIn("COMMIT подтверждён", str(logs.output))
        self.guard.hold.assert_called_once_with(ANY, "COMMIT")
        self.guard.release.assert_not_called()
        self.assertEqual(self.journal.cursor.return_value.execute.call_args.args[1][2:4],
                         ("unknown", "lost"))

    def test_timeout_or_stop_interrupts_connection_and_sql(self):
        conn = Mock()
        conn.poll.side_effect = [POLL_READ, POLL_WRITE, POLL_READ]
        stop = Event()
        with (patch.object(progress, "monotonic", side_effect=[0, 0.51, 1]),
              patch.object(progress, "select") as select, self.assertRaises(TimeoutError)):
            progress._wait(conn, stop, 1)
        self.assertEqual(select.call_args_list, [
            call([conn], [], [], 0.1), call([], [conn], [], 0.1)])
        stop.set()
        with self.assertRaises(InterruptedError):
            progress._Cursor(conn.cursor(), stop).execute(progress._POLL)
        conn.cursor.return_value.execute.assert_not_called()

    def test_interrupted_cleanup_waits_for_closed_resources(self):
        observer = progress.LoadProgress(FLOW, Mock())
        observer.thread = Mock()
        observer.finished = Mock()
        observer.finished.wait.side_effect = [KeyboardInterrupt, True]
        self.assertTrue(observer.close())
        self.assertTrue(observer.stopped.is_set())
        self.assertEqual(observer.finished.wait.call_count, 2)
        observer.thread.join.assert_called_once_with(timeout=ANY)

    def test_stalled_handler_does_not_block_release_or_trigger_another_message(self):
        ready, resume, done, records = self.ready, Event(), Event(), []

        class Delayed(logging.Handler):
            def emit(self, record):
                records.append(record)
                ready.set()
                resume.wait(2)
                done.set()

        logger = logging.Logger("test", logging.INFO)
        logger.addHandler(Delayed())
        with patch.object(progress, "_LOG", logger), patch.object(progress, "CLOSE_TIMEOUT", 0.05):
            try:
                self._load()
                self.guard.release.assert_called_once()
                self.assertFalse(done.is_set())
                self.assertEqual(len(records), 1)
                self.assertIn("target_lock", records[0].getMessage())
            finally:
                resume.set()
                for thread in threads():
                    if thread.name == "etl_load_observer":
                        thread.join(1)
        self.observer.close.assert_called_once()


class Timing(unittest.TestCase):
    def _load(self, trace, ticks):
        trace.guard.pending.return_value = False
        trace.connect.side_effect = [trace.main, trace.journal]
        with patch.object(etl_load, "monotonic", side_effect=ticks):
            etl_load.run_load(trace.connect, guard=trace.guard, flow_id=FLOW, profile="State-replace",
                              base_direction="oracle2pg", before_call=Mock(), verify_session=Mock())

    def _check_journal(self, trace, status, message):
        self.assertEqual(trace.journal.cursor.return_value.execute.call_args.args[1][2:4], (status, message))
        trace.journal.commit.assert_called_once()

    def test_clock_failure_never_prevents_commit(self):
        for point in (1, 2, 3, 4, "all"):
            trace = Mock()
            ticks = [OSError(SECRET) if point in (i, "all") else float(i) for i in range(1, 5)]
            with self.subTest(point=point), self.assertLogs(progress.__package__) as logs:
                self._load(trace, ticks)
                trace.main.cursor.return_value.execute.assert_called_once()
                trace.guard.hold.assert_called_once_with(ANY, "COMMIT")
                trace.main.commit.assert_called_once()
                trace.main.rollback.assert_not_called()
                trace.guard.release.assert_called_once()
                trace.connect.assert_called_once()
                elapsed = "недоступно" if point in (1, 2, "all") else "1.000 с"
                wait = "недоступно" if point in (3, 4, "all") else "1.000 с"
                self.assertIn(logging.WARNING, [record.levelno for record in logs.records])
                self.assertIn(f"CALL {elapsed}, COMMIT подтверждён, ожидание ответа {wait}", str(logs.output))
                self.assertNotIn(SECRET, str(logs.output))

    def test_clock_failure_preserves_call_error(self):
        trace = Mock()
        trace.main.cursor.return_value.execute.side_effect = original = RuntimeError("call")
        with self.assertRaises(RuntimeError) as raised:
            self._load(trace, OSError(SECRET))
        self.assertIs(raised.exception, original)
        trace.main.rollback.assert_called_once()
        trace.main.commit.assert_not_called()
        trace.guard.hold.assert_not_called()
        self._check_journal(trace, "error", "call")

    def test_clock_failure_or_cancellation_preserves_lost_commit(self):
        for ticks in (OSError(SECRET), [1, 2, 3, BaseException("cancelled")]):
            trace = Mock()
            trace.main.commit.side_effect = lost = OSError("lost")
            with (self.subTest(persistent=isinstance(ticks, OSError)),
                  self.assertLogs(progress.__package__) as logs):
                with self.assertRaises(etl_load.UncertainLoad) as raised:
                    self._load(trace, ticks)
                self.assertIs(raised.exception.__cause__, lost)
                trace.guard.hold.assert_called_once_with(ANY, "COMMIT")
                trace.guard.release.assert_not_called()
                trace.main.rollback.assert_not_called()
                self._check_journal(trace, "unknown", "lost")
                self.assertIn("исход COMMIT неизвестен", str(logs.output))
                self.assertNotIn("COMMIT подтверждён", str(logs.output))
                self.assertNotIn(SECRET, str(logs.output))

    def test_cancellation_before_commit_releases_marker_only_after_rollback(self):
        for point in (1, 2, 3):
            trace = Mock()
            cancelled = BaseException("cancelled")
            with self.subTest(point=point):
                with self.assertRaises(BaseException) as raised:
                    self._load(trace, [*range(1, point), cancelled])
                self.assertIs(raised.exception, cancelled)
                trace.main.commit.assert_not_called()
                trace.main.rollback.assert_called_once()
                self._check_journal(trace, "error", "cancelled")
                if point == 3:
                    trace.guard.hold.assert_called_once_with(ANY, "COMMIT")
                    trace.guard.release.assert_called_once()
                    self.assertLess(trace.mock_calls.index(call.main.rollback()),
                                    trace.mock_calls.index(call.guard.release()))
                else:
                    trace.guard.hold.assert_not_called()
                    trace.guard.release.assert_not_called()

    def test_cancellation_after_hold_preserves_marker_if_rollback_fails(self):
        trace = Mock()
        trace.main.rollback.side_effect = OSError("lost")
        with self.assertRaises(etl_load.UncertainLoad) as raised:
            self._load(trace, [1, 2, BaseException("cancelled")])
        self.assertEqual(raised.exception.phase, "ROLLBACK")
        trace.main.commit.assert_not_called()
        trace.guard.hold.assert_called_once_with(ANY, "COMMIT")
        trace.guard.release.assert_not_called()
        self._check_journal(trace, "unknown", "lost")

    def test_cancellation_after_commit_stops_retry(self):
        trace = Mock()
        cancelled = BaseException("cancelled")
        with self.assertLogs(progress.__name__), self.assertRaises(etl_load.LoadStopped) as raised:
            self._load(trace, [1, 2, 3, cancelled])
        self.assertIs(raised.exception.__cause__, cancelled)
        trace.main.commit.assert_called_once()
        trace.main.rollback.assert_not_called()
        trace.guard.release.assert_called_once()
        trace.connect.assert_called_once()


class Failures(unittest.TestCase):
    def test_commit_notification_follows_release_or_unknown_journal(self):
        for lost in (False, True):
            guard, first, second = Mock(), Mock(), Mock()
            guard.pending.return_value = False
            trace = []
            first.commit.side_effect = OSError("lost") if lost else None
            guard.release.side_effect = lambda: trace.append("release")
            second.commit.side_effect = lambda: trace.append("journal")

            def notify(call_seconds, commit_seconds, *, confirmed):
                trace.append((call_seconds, commit_seconds, confirmed))

            with (self.subTest(lost=lost),
                  patch.object(etl_load, "monotonic", side_effect=[10.0, 11.0, 12.0, 12.25]),
                  patch.object(progress.LoadProgress, "commit_result", side_effect=notify)):
                options = dict(guard=guard, flow_id=FLOW, profile="State-replace", base_direction="oracle2pg",
                               verify_session=Mock(), before_call=Mock())
                connect = Mock(side_effect=[first, second])
                if lost:
                    with self.assertRaises(etl_load.UncertainLoad):
                        etl_load.run_load(connect, **options)
                else:
                    etl_load.run_load(connect, **options)
                self.assertEqual(trace, ["journal" if lost else "release", (1.0, 0.25, not lost)])

    def test_cancel_during_diagnostic_warning_aborts_before_commit(self):
        class TaskTimeout(BaseException):
            pass

        for method in ("start", "stop"):
            for error in (KeyboardInterrupt, TaskTimeout):
                guard, first, second = Mock(), Mock(), Mock()
                guard.pending.return_value = False
                cancellation = error("cancelled")
                with (self.subTest(method=method, error=error),
                      patch.object(progress.LoadProgress, method, side_effect=RuntimeError(SECRET)),
                      patch.object(progress._LOG, "warning", side_effect=cancellation),
                      self.assertRaises(error) as raised):
                    etl_load.run_load(Mock(side_effect=[first, second]), guard=guard, flow_id=FLOW,
                                      profile="State-replace", base_direction="oracle2pg",
                                      before_call=Mock(), verify_session=Mock())
                self.assertIs(raised.exception, cancellation)
                self.assertEqual(first.cursor.return_value.execute.call_count, int(method == "stop"))
                first.commit.assert_not_called()
                guard.hold.assert_not_called()
                first.rollback.assert_called_once()
                self.assertEqual(second.cursor.return_value.execute.call_args.args[1][2:4],
                                 ("error", "cancelled"))

    def test_cancellation_during_stop_preserves_original_call_failure(self):
        for interrupted_call in (True, False):
            guard, first, second = Mock(), Mock(), Mock()
            guard.pending.return_value = False
            original, cancelled = RuntimeError("call"), KeyboardInterrupt("stop")
            if interrupted_call:
                first.cursor.return_value.execute.side_effect = original
            expected = original if interrupted_call else cancelled
            with (self.subTest(interrupted_call=interrupted_call),
                  patch.object(progress.LoadProgress, "stop", side_effect=cancelled),
                  patch.object(progress._LOG, "warning"), self.assertRaises(type(expected)) as raised):
                etl_load.run_load(Mock(side_effect=[first, second]), guard=guard, flow_id=FLOW,
                                  profile="State-replace", base_direction="oracle2pg",
                                  before_call=Mock(), verify_session=Mock())
            self.assertIs(raised.exception, expected)
            first.commit.assert_not_called()
            first.rollback.assert_called_once()
            self.assertEqual(second.cursor.return_value.execute.call_args.args[1][2:4],
                             ("error", str(expected)))

    def test_observer_or_log_handler_failure_never_decides_outcome(self):
        for method in ("start", "stop", "commit_result", "close"):
            for result in ("ok", "error", "COMMIT", "ROLLBACK"):
                guard, first, second = Mock(), Mock(), Mock()
                guard.pending.return_value = False
                original = RuntimeError("call")
                if result in ("error", "ROLLBACK"):
                    first.cursor.return_value.execute.side_effect = original
                if result in ("COMMIT", "ROLLBACK"):
                    getattr(first, result.lower()).side_effect = OSError(result)
                # Отмену до исхода проверяем отдельно. Здесь предупреждение
                # прерывается при сохранении исходной ошибки или после COMMIT.
                cancelling = method in ("commit_result", "close") or (
                    method == "stop" and result in ("error", "ROLLBACK"))
                with (self.subTest(method=method, result=result),
                      patch.object(progress.LoadProgress, method, side_effect=RuntimeError(SECRET)),
                      patch.object(progress._LOG, "warning",
                                   side_effect=KeyboardInterrupt if cancelling else OSError(SECRET)),
                      patch.object(progress._LOG, "info", side_effect=KeyboardInterrupt)):
                    connect = Mock(side_effect=[first, second])
                    options = dict(guard=guard, flow_id=FLOW, profile="State-replace",
                                   base_direction="oracle2pg", before_call=Mock(), verify_session=Mock())
                    if result == "ok":
                        etl_load.run_load(connect, **options)
                        first.commit.assert_called_once()
                        guard.release.assert_called_once()
                        connect.assert_called_once()
                    elif result == "error":
                        with self.assertRaises(RuntimeError) as raised:
                            etl_load.run_load(connect, **options)
                        self.assertIs(raised.exception, original)
                        self.assertEqual(second.cursor.return_value.execute.call_args.args[1][2:4],
                                         ("error", "call"))
                    else:
                        with self.assertRaises(etl_load.UncertainLoad) as raised:
                            etl_load.run_load(connect, **options)
                        self.assertEqual(raised.exception.phase, result)
                        guard.release.assert_not_called()
                        guard.hold.assert_called_once_with(ANY, result)
                        self.assertEqual(second.cursor.return_value.execute.call_args.args[1][2:4],
                                         ("unknown", result))
