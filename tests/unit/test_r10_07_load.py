"""Р10.07. Исполнитель из временной поставки с подстановками Airflow и PostgreSQL."""

from route_fixture import demo_route

from importlib import import_module
from dataclasses import replace
from pathlib import Path
import shutil
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import ANY, MagicMock, Mock, call, patch




DAGS = Path(__file__).resolve().parents[2] / "etl/airflow_dags"
LOAD = "CALL etl.load(%s, %s, %s, %s)"
LOG = "CALL etl.log_load_error(%s, %s, %s, %s, %s, %s)"
SESSION = dict(isolation_level="READ COMMITTED", autocommit=False)
CLIENT = "crm__clients"
EXPORT = "crm__export_results"
FACTS = ("7400000000000000001", "dwh", "airflow_fdw", "airflow_fdw")
SINGLE = ("7400000000000000002", "analytics", "airflow_fdw", "airflow_fdw")


class Stopped(Exception):
    pass


def connection(facts=FACTS, *, allowed=True):
    conn = Mock()
    conn.cursor.return_value.fetchone.side_effect = [facts, (allowed, None)]
    if facts:
        conn.cursor.return_value.fetchall.return_value = [(facts[2], True)]
    return conn


class Factory(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name) / "dags"
        shutil.copytree(DAGS, self.root)
        self.variable = Mock(return_value="DEV")
        self.hook, self.operator = Mock(), Mock()
        self.connect = self.hook.return_value.get_conn
        modules = {
            "airflow": SimpleNamespace(DAG=MagicMock()),
            "airflow.models": SimpleNamespace(Variable=SimpleNamespace(get=self.variable)),
            "airflow.exceptions": SimpleNamespace(AirflowFailException=Stopped),
            "airflow.operators.python": SimpleNamespace(PythonOperator=self.operator),
            "airflow.providers.postgres.hooks.postgres": SimpleNamespace(PostgresHook=self.hook),
            "airflow.timetables.trigger": SimpleNamespace(CronTriggerTimetable=Mock()),
            "pendulum": SimpleNamespace(datetime=Mock()),
        }
        self.enterContext(patch.dict(sys.modules, modules))
        self.enterContext(patch.object(sys, "path", [str(self.root), *sys.path]))
        for name in list(sys.modules):
            if name == "ora_pg_etl" or name.startswith("ora_pg_etl."):
                del sys.modules[name]
        self.factory = import_module("ora_pg_etl.core.factory")
        self.runtime = self.factory.runtime
        self.enterContext(patch.object(self.runtime, "verify_registered_route"))
        self.active = self.enterContext(patch.object(self.runtime, "active", return_value=True))
        self.records = self.enterContext(patch.object(self.runtime, "records"))
        self.lock = self.enterContext(patch.object(self.runtime, "lock_runner"))
        self.probe = self.runtime.access.SESSION_SQL
        self.executor = self.runtime.access.OWNER_SQL
        self.metadata = self.enterContext(patch.object(self.runtime, "_metadata"))
        self.guard_cls = self.enterContext(patch.object(self.factory, "Guard"))
        self.guard = self.guard_cls.return_value
        self.guard.pending.return_value = False

    def prepare(self, uid=CLIENT, *, project="crm", conf=None, kind="manual"):
        directory = self.root / project / "etl/config"
        snapshot = self.runtime.parse_projects(self.root, only=project)
        self.records.return_value = {
            f.table.id: replace(self.runtime.candidate(f, snapshot.policy, demo_route(f)), phase="ready")
            for f in snapshot.flows
        }
        self.operator.reset_mock()
        self.factory.build_project_dags(directory.parent / f"dag_{project}_etl.py")
        task = next(c.kwargs for c in self.operator.call_args_list if c.kwargs["op_kwargs"]["flow_id"] == uid)
        self.assertEqual(task["op_kwargs"], dict(project=project, flow_id=uid, config_dir=str(directory)))
        self.ti = SimpleNamespace(dag_id=f"{project}_load_{uid.removeprefix(project + '__')}",
                                  task_id="load", run_id="run", try_number=2)
        self.run = self.runtime.Run("run", kind, conf or {})
        self.metadata.return_value = self.run, {"load": task["task_display_name"]}
        self.execute = lambda: task["python_callable"](**task["op_kwargs"], ti=self.ti)

    def test_rejected_and_superseded(self):
        self.prepare()
        old = self.records.return_value[CLIENT]
        for change in (dict(phase="pending"), dict(generation="b"*32), dict(registration=""),
                       dict(database="b"*64), dict(env="STAGE"), dict(flow_id=EXPORT)):
            self.records.return_value[CLIENT] = replace(old, **change)
            with self.assertRaises(Stopped):
                self.execute()
        self.records.return_value.clear()
        with self.assertRaises(Stopped):
            self.execute()
        self.hook.assert_not_called()

    def test_pause_after_connect(self):
        self.prepare()
        self.active.side_effect = [True, False]
        conn = self.connect.return_value = connection()
        with self.assertRaises(Stopped):
            self.execute()
        self.lock.assert_called_once()
        self.assertEqual(conn.cursor.return_value.execute.call_args_list,
                         [call(self.probe), call(self.executor), call(self.runtime.access.VERSION_SQL)])
        conn.close.assert_called_once()

    def test_scheduled_inbound_and_manual_outbound(self):
        for uid, run, conf, params in (
            (CLIENT, "scheduled", {}, (None, None, None)),
            (CLIENT, "manual", dict(direction=None, delete_check=None, load_mode=None), (None, None, None)),
            (EXPORT, "manual", dict(direction="pg2oracle", load_mode="full", delete_check="none"),
             ("full", "none", "pg2oracle")),
        ):
            with self.subTest(uid=uid, kind=run):
                self.prepare(uid, conf=conf, kind=run)
                conn = self.connect.return_value = connection()
                self.assertIsNone(self.execute())
                self.metadata.assert_called_with(self.ti.dag_id, "run")
                self.guard_cls.assert_called_with("DEV", uid, "run", 2)
                self.hook.assert_called_once_with(postgres_conn_id="pg_dwh_dev")
                self.assertEqual(conn.mock_calls, [
                    call.set_session(**SESSION), call.cursor(), call.cursor().execute(self.probe),
                    call.cursor().fetchone(), call.cursor().execute(self.executor),
                    call.cursor().fetchone(), call.cursor().execute(self.runtime.access.VERSION_SQL),
                    call.cursor().fetchall(), call.cursor().execute(LOAD, (uid, *params)),
                    call.commit(), call.cursor().close(), call.close()])
                self.assertEqual(self.guard.mock_calls, [call.pending(), call.hold(ANY, "COMMIT"), call.release()])
                self.hook.reset_mock()
                self.guard.reset_mock()

    def test_second_database(self):
        self.variable.return_value = "PROD"
        self.prepare("billing__payments", project="billing")
        self.connect.return_value = connection(("7400000000000000003", "analytics", "airflow_fdw", "airflow_fdw"))
        self.execute()
        self.guard_cls.assert_called_once_with("PROD", "billing__payments", "run", 2)
        self.hook.assert_called_once_with(postgres_conn_id="pg_analytics_prod")
        self.connect.return_value.cursor.return_value.execute.assert_called_with(
            LOAD, ("billing__payments", None, None, None))

    def test_single_load_and_independent_error_session(self):
        self.variable.return_value = "STAGE"
        self.prepare("billing__payments", project="billing")
        for outcome in ("ok", "error", "unknown"):
            with self.subTest(outcome=outcome):
                self.hook.reset_mock()
                self.guard.reset_mock()
                first, journal = connection(SINGLE), connection(SINGLE)
                self.connect.side_effect = [first, journal]
                if outcome == "ok":
                    self.execute()
                    first.commit.assert_called_once_with()
                    self.guard.release.assert_called_once_with()
                    journal.cursor.assert_not_called()
                else:
                    if outcome == "error":
                        first.cursor.return_value.execute.side_effect = [None, None, None, RuntimeError("CALL")]
                    else:
                        first.commit.side_effect = OSError("COMMIT")
                    with self.assertRaises(Stopped if outcome == "unknown" else RuntimeError):
                        self.execute()
                    self.assertEqual(first.rollback.call_count, int(outcome == "error"))
                    self.guard.release.assert_not_called()
                    self.assertEqual(journal.cursor.return_value.execute.call_args_list, [
                        call(self.probe), call(self.executor), call(self.runtime.access.VERSION_SQL),
                        call(LOG, ("billing__payments", ANY, outcome, ANY, "oracle2pg", "State-incremental")),
                    ])
                    journal.commit.assert_called_once_with()
                    journal.close.assert_called_once_with()
                first.close.assert_called_once_with()
                self.assertEqual(first.cursor.return_value.execute.call_args_list, [
                    call(self.probe), call(self.executor), call(self.runtime.access.VERSION_SQL),
                    call(LOAD, ("billing__payments", None, None, None)),
                ])
                self.assertEqual(self.hook.call_args_list,
                                 [call(postgres_conn_id="pg_analytics_stage")] * (1 if outcome == "ok" else 2))

    def test_unchanged_login_cannot_change_role_or_generation(self):
        for env, facts in (("DEV", FACTS), ("STAGE", SINGLE)):
            self.variable.return_value = env
            key = CLIENT if env == "DEV" else "billing__payments"
            self.prepare(key, project=key.split("__")[0])
            for allowed in (False, True):
                with self.subTest(env=env, allowed=allowed):
                    conn = self.connect.return_value = connection(facts, allowed=allowed)
                    self.lock.reset_mock()
                    # При смене поколения уже после открытия сеанса под блокировкой
                    # сверяется тот же DagRun, что и перед запросом Connection.
                    old = self.records.return_value[key]
                    self.lock.side_effect = lambda *args: self.records.return_value.update(
                        {key: replace(old, generation="a" * 32)})
                    with self.assertRaises(Stopped):
                        self.execute()
                    self.assertEqual(self.lock.call_count, int(allowed))
                    self.assertEqual(conn.cursor.return_value.execute.call_count, 2 + int(allowed))
                    conn.commit.assert_not_called()
                    conn.close.assert_called_once()
            self.guard.hold.assert_not_called()

    def test_old_or_inconsistent_version_with_same_owner(self):
        self.variable.return_value = "STAGE"
        self.prepare("billing__payments", project="billing")
        owner = SINGLE[2]
        version = (owner, True)
        for rows in ([], [version, version], [("other", True)], [(owner, False)],
                     [("split", owner, "runner", True)], [("single", owner, owner, True)]):
            conn = self.connect.return_value = connection(SINGLE)
            conn.cursor.return_value.fetchall.return_value = rows
            with self.subTest(rows=rows), self.assertRaises(Stopped):
                self.execute()
            self.assertEqual(conn.cursor.return_value.execute.call_args_list, [
                call(self.probe), call(self.executor), call(self.runtime.access.VERSION_SQL)])
            conn.commit.assert_not_called()
            conn.close.assert_called_once()
        self.lock.assert_not_called()
        self.guard.hold.assert_not_called()

    def test_single_substituted_journal_keeps_unknown_blocked(self):
        self.variable.return_value = "STAGE"
        self.prepare("billing__payments", project="billing")
        first, journal = connection(SINGLE), connection(SINGLE, allowed=False)
        first.commit.side_effect = OSError("private")
        self.connect.side_effect = [first, journal]
        with self.assertLogs("ora_pg_etl.core.etl_load") as messages, self.assertRaisesRegex(Stopped, "COMMIT"):
            self.execute()
        self.assertIn("PolicyError", messages.output[0])
        self.assertNotIn("private", messages.output[0])
        self.assertEqual(journal.cursor.return_value.execute.call_args_list,
                         [call(self.probe), call(self.executor)])
        journal.commit.assert_not_called()
        self.guard.hold.assert_called_once_with(ANY, "COMMIT")
        self.guard.release.assert_not_called()
        self.guard.pending.return_value = True
        with self.assertRaisesRegex(Stopped, "сверка"):
            self.execute()
        self.assertEqual(self.connect.call_count, 2)

    def test_binding_environment_and_sources_before_guard(self):
        self.prepare()
        self.variable.side_effect = [KeyError("private"), "PROD"]
        for _ in range(2):
            with self.assertRaises(Stopped) as failure:
                self.execute()
            self.assertNotIn("private", str(failure.exception))
        self.variable.side_effect = None
        for name, old, new in (("ora_pg_etl/core/factory.py", b"load", b"load2"),
                               ("crm/etl/config/flows/crm__clients.yaml", b"0 9 ", b"0 8 "),
                               ("crm/etl/config/flows/crm__clients.yaml", b"crm.clients", b"crm.other")):
            path = self.root / name
            content = path.read_bytes()
            path.write_bytes(content.replace(old, new))
            with self.subTest(path=name), self.assertRaises(Stopped):
                self.execute()
            path.write_bytes(content)
        self.guard_cls.assert_not_called()
        self.hook.assert_not_called()

    def test_conf_and_task_cannot_choose_route(self):
        self.prepare()
        for key in ("project", "flow_id", "id", "postgres", "role", "env", "environment", "config_dir",
                    "conn_id", "postgres_conn_id", "admin_conn_id", "role_mode", "profile", "source", "target"):
            self.run.conf[key] = "private"
            with self.subTest(key=key), self.assertRaises(Stopped) as failure:
                self.execute()
            self.assertNotIn("private", str(failure.exception))
            self.run.conf.clear()
        for conf in (dict(load_mode=True), dict(load_mode="full"), dict(delete_check="by_hash"),
                     dict(delete_check=[]), dict(direction="pg2oracle"), dict(direction={})):
            self.run.conf.update(conf)
            with self.subTest(conf=conf), self.assertRaises(Stopped):
                self.execute()
            self.run.conf.clear()
        self.prepare(kind="scheduled", conf={"load_mode": "incremental"})
        with self.assertRaises(Stopped):
            self.execute()
        self.prepare()
        self.ti.dag_id = "billing_load_clients"
        with self.assertRaises(Stopped):
            self.execute()
        self.guard_cls.assert_not_called()
        self.hook.assert_not_called()

    def test_guard_stops_before_hook(self):
        self.prepare()
        self.guard.pending.side_effect = [True, OSError("private")]
        for _ in range(2):
            with self.assertRaises(Stopped) as error:
                self.execute()
            self.assertNotIn("private", str(error.exception))
        self.guard.hold.assert_not_called()
        self.guard.release.assert_not_called()
        self.hook.assert_not_called()

    def test_wrong_session_before_call(self):
        self.prepare()
        for index in range(4):
            facts = list(FACTS)
            facts[index] = SINGLE[0] if index == 0 else "other"
            conn = self.connect.return_value = connection(tuple(facts))
            with self.subTest(index=index), self.assertRaisesRegex(Stopped, "БД или роли"):
                self.execute()
            self.assertEqual(conn.mock_calls, [
                call.set_session(**SESSION), call.cursor(), call.cursor().execute(self.probe),
                call.cursor().fetchone(), call.cursor().close(), call.close()])
        self.assertEqual(self.connect.call_count, 4)
        self.guard.hold.assert_not_called()

    def test_rollback_same_route_and_effective_direction(self):
        # Политика допускает чтение CRM. Несовместимость фактических
        # объектов с обратным направлением проверит ядро при CALL.
        self.prepare(EXPORT, conf=dict(direction="oracle2pg"))
        first, second = connection(), connection()
        self.connect.side_effect = [first, second]
        first.cursor.return_value.execute.side_effect = [None, None, None, RuntimeError("private SQL")]
        with self.assertRaises(RuntimeError) as error:
            self.execute()
        self.assertNotIn("private", str(error.exception))
        self.assertTrue(error.exception.__suppress_context__)
        self.assertEqual(self.hook.call_args_list, [call(postgres_conn_id="pg_dwh_dev")] * 2)
        first.cursor.return_value.execute.assert_called_with(LOAD, (EXPORT, None, None, "oracle2pg"))
        first.rollback.assert_called_once_with()
        first.commit.assert_not_called()
        first.close.assert_called_once_with()
        self.assertEqual(second.mock_calls, [
            call.set_session(**SESSION), call.cursor(), call.cursor().execute(self.probe),
            call.cursor().fetchone(), call.cursor().execute(self.executor),
            call.cursor().fetchone(), call.cursor().execute(self.runtime.access.VERSION_SQL),
            call.cursor().fetchall(), call.cursor().execute(LOG, (EXPORT, ANY, "error", "private SQL", "oracle2pg", "State-full")),
            call.commit(), call.cursor().close(), call.close()])

    def test_wrong_journal_session_after_rollback_or_lost_commit(self):
        self.prepare()
        for unknown in (False, True):
            first, second = connection(), connection(("other", *FACTS[1:]))
            self.connect.side_effect = [first, second]
            if unknown:
                first.commit.side_effect = OSError("COMMIT")
            else:
                first.cursor.return_value.execute.side_effect = [None, None, None, RuntimeError("CALL")]
            with self.subTest(unknown=unknown), self.assertLogs("ora_pg_etl.core.etl_load") as logs:
                with self.assertRaises(Stopped if unknown else RuntimeError):
                    self.execute()
                status = "unknown" if unknown else "error"
                self.assertIn(f"Запись {status} в etl.run_log не подтверждена (PolicyError)", logs.output[0])
            second.cursor.return_value.execute.assert_called_once_with(self.probe)
            second.commit.assert_not_called()
            second.cursor.return_value.close.assert_called_once_with()
            second.close.assert_called_once_with()
        self.guard.hold.assert_called_once_with(ANY, "COMMIT")
        self.guard.release.assert_not_called()

    def test_lost_commit_and_rollback(self):
        self.prepare(EXPORT)
        for phase in ("COMMIT", "ROLLBACK"):
            first, second = connection(), connection()
            self.connect.side_effect = [first, second]
            if phase == "ROLLBACK":
                first.cursor.return_value.execute.side_effect = [None, None, None, RuntimeError("CALL")]
            getattr(first, phase.lower()).side_effect = OSError("lost")
            with self.subTest(phase=phase), self.assertRaisesRegex(Stopped, phase):
                self.execute()
            self.guard.hold.assert_called_with(ANY, phase)
            self.guard.release.assert_not_called()
            self.assertEqual(second.cursor.return_value.execute.call_args_list, [
                call(self.probe), call(self.executor), call(self.runtime.access.VERSION_SQL),
                call(LOG, (EXPORT, ANY, "unknown", "lost", "pg2oracle", "State-full"))])
            second.commit.assert_called_once_with()

    def test_failed_guard_write_and_unknown_journal(self):
        self.prepare(EXPORT)
        first = connection()
        self.connect.side_effect = [first, OSError("private journal")]
        first.cursor.return_value.execute.side_effect = [None, None, None, RuntimeError("CALL")]
        first.rollback.side_effect = OSError("private rollback")
        self.guard.hold.side_effect = OSError("private metadata")
        with self.assertLogs("ora_pg_etl.core.etl_load") as logs, self.assertRaises(Stopped) as error:
            self.execute()
        self.assertIn("Сохранение признака сверки не подтверждено", logs.output[0])
        self.assertIn("Запись unknown в etl.run_log не подтверждена", logs.output[1])
        self.assertNotIn("private", str(logs.output) + str(error.exception))
        self.assertTrue(error.exception.__suppress_context__)

    def test_unavailable_log_handler_cannot_enable_retry(self):
        self.prepare()
        first = connection()
        first.commit.side_effect = OSError("private commit")
        self.connect.side_effect = [first, OSError("private journal")]
        with patch("logging.Logger.warning", side_effect=BaseException("handler")):
            with self.assertRaisesRegex(Stopped, "COMMIT"):
                self.execute()
        self.guard.hold.assert_called_once_with(ANY, "COMMIT")
        self.guard.release.assert_not_called()
