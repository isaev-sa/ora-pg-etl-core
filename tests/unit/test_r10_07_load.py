"""Р10.07. Исполнитель из временной поставки с подстановками Airflow и PostgreSQL."""

from importlib import import_module
import os
from pathlib import Path
import shutil
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import ANY, MagicMock, Mock, call, patch

from etl.airflow_dags.ora_pg_etl.core.scripts.catalog import compile_catalog


FIXTURES = Path(__file__).resolve().parents[1] / "fixtures/r10"
LOAD = "CALL etl.load(%s, %s, %s, %s)"
LOG = "CALL etl.log_load_error(%s, %s, %s, %s, %s, %s)"
SESSION = dict(isolation_level="READ COMMITTED", autocommit=False)
CLIENT = "crm__clients"
EXPORT = "crm__export_results"
FACTS = ("r10-dev-dwh", "dwh", "r10_crm", "r10_crm")


class Stopped(Exception):
    pass


def connection(facts=FACTS):
    conn = Mock()
    conn.cursor.return_value.fetchone.return_value = facts
    return conn


class Factory(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name) / "dags"
        built = compile_catalog(FIXTURES / "02/shared", FIXTURES / "03/policy.json", self.root)
        self.assertFalse(built.errors)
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
        self.enterContext(patch.dict(os.environ, ETL_ENV="wrong"))
        self.factory = import_module("ora_pg_etl.core.factory")
        self.runtime = self.factory.runtime
        self.probe = self.runtime.access.SESSION_SQL
        self.metadata = self.enterContext(patch.object(self.runtime, "_metadata"))
        self.guard_cls = self.enterContext(patch.object(self.factory, "Guard"))
        self.guard = self.guard_cls.return_value
        self.guard.pending.return_value = False

    def prepare(self, uid=CLIENT, *, project="crm", conf=None, kind="manual"):
        directory = self.root / project / "etl/config"
        self.factory.build_load(project, uid, directory)
        task = self.operator.call_args.kwargs
        self.assertEqual(task["op_kwargs"], dict(project=project, flow_id=uid, config_dir=str(directory)))
        self.ti = SimpleNamespace(dag_id=f"{project}_load_{uid.removeprefix(project + '__')}",
                                  task_id="load", run_id="run", try_number=2)
        self.run = self.runtime.Run("run", kind, conf or {})
        self.metadata.return_value = self.run, {"load": task["task_display_name"]}
        self.execute = lambda: task["python_callable"](**task["op_kwargs"], ti=self.ti)

    def test_parse_and_disabled(self):
        self.variable.assert_not_called()
        self.prepare()
        self.variable.assert_called_once_with("environment")
        self.assertIsNone(self.factory.build_load("billing", "billing__payments", self.root / "billing/etl/config"))
        self.operator.assert_called_once()
        self.variable.side_effect = KeyError()
        with self.assertRaises(self.runtime.ConfigError):
            self.factory.build_load("crm", CLIENT, self.root / "crm/etl/config")
        self.metadata.assert_not_called()
        self.guard_cls.assert_not_called()
        self.hook.assert_not_called()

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
                self.hook.assert_called_once_with(postgres_conn_id="pg_crm_dev")
                self.assertEqual(conn.mock_calls, [
                    call.set_session(**SESSION), call.cursor(), call.cursor().execute(self.probe),
                    call.cursor().fetchone(), call.cursor().execute(LOAD, (uid, *params)),
                    call.commit(), call.cursor().close(), call.close()])
                self.assertEqual(self.guard.mock_calls, [call.pending(), call.hold(ANY, "COMMIT"), call.release()])
                self.hook.reset_mock()
                self.guard.reset_mock()

    def test_second_database(self):
        self.variable.return_value = "PROD"
        self.prepare("billing__payments", project="billing")
        self.connect.return_value = connection(("r10-prod-analytics", "analytics", "r10_analytics", "r10_analytics"))
        self.execute()
        self.guard_cls.assert_called_once_with("PROD", "billing__payments", "run", 2)
        self.hook.assert_called_once_with(postgres_conn_id="pg_analytics_prod")
        self.connect.return_value.cursor.return_value.execute.assert_called_with(
            LOAD, ("billing__payments", None, None, None))

    def test_binding_environment_and_sources_before_guard(self):
        self.prepare()
        self.variable.side_effect = [KeyError("private"), "PROD"]
        for _ in range(2):
            with self.assertRaises(Stopped) as failure:
                self.execute()
            self.assertNotIn("private", str(failure.exception))
        self.variable.side_effect = None
        for name in ("ora_pg_etl/catalog/version", "ora_pg_etl/catalog/policy.json",
                     "ora_pg_etl/core/factory.py", "crm/etl/config/envs/dev.yaml"):
            path = self.root / name
            content = path.read_bytes()
            path.write_bytes(content + b" ")
            with self.subTest(path=name), self.assertRaises(Stopped):
                self.execute()
            path.write_bytes(content)
        # Заменяем каталог полноценной следующей сборкой и оставляем
        # привязку созданного ранее запуска в метаданных.
        projects = shutil.copytree(FIXTURES / "02/shared", self.root.with_name("projects"))
        yaml = projects / "crm/etl/config/envs/dev.yaml"
        yaml.write_bytes(yaml.read_bytes() + b"\n")
        self.root.rename(self.root.with_name("previous"))
        built = compile_catalog(projects, FIXTURES / "03/policy.json", self.root)
        self.assertFalse(built.errors)
        with self.assertRaisesRegex(Stopped, "DagRun"):
            self.execute()
        self.guard_cls.assert_not_called()
        self.hook.assert_not_called()

    def test_conf_and_task_cannot_choose_route(self):
        self.prepare()
        for key in ("project", "flow_id", "id", "postgres", "role", "env", "environment", "config_dir",
                    "conn_id", "postgres_conn_id", "admin_conn_id", "profile", "source", "target"):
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
            facts[index] = "other"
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
        first.cursor.return_value.execute.side_effect = [None, RuntimeError("private SQL")]
        with self.assertRaises(RuntimeError) as error:
            self.execute()
        self.assertNotIn("private", str(error.exception))
        self.assertTrue(error.exception.__suppress_context__)
        self.assertEqual(self.hook.call_args_list, [call(postgres_conn_id="pg_crm_dev")] * 2)
        first.cursor.return_value.execute.assert_called_with(LOAD, (EXPORT, None, None, "oracle2pg"))
        first.rollback.assert_called_once_with()
        first.commit.assert_not_called()
        first.close.assert_called_once_with()
        self.assertEqual(second.mock_calls, [
            call.set_session(**SESSION), call.cursor(), call.cursor().execute(self.probe),
            call.cursor().fetchone(),
            call.cursor().execute(LOG, (EXPORT, ANY, "error", "private SQL", "oracle2pg", "State-full")),
            call.commit(), call.cursor().close(), call.close()])

    def test_wrong_journal_session_after_rollback_or_lost_commit(self):
        self.prepare()
        for unknown in (False, True):
            first, second = connection(), connection(("other", *FACTS[1:]))
            self.connect.side_effect = [first, second]
            if unknown:
                first.commit.side_effect = OSError("COMMIT")
            else:
                first.cursor.return_value.execute.side_effect = [None, RuntimeError("CALL")]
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
                first.cursor.return_value.execute.side_effect = [None, RuntimeError("CALL")]
            getattr(first, phase.lower()).side_effect = OSError("lost")
            with self.subTest(phase=phase), self.assertRaisesRegex(Stopped, phase):
                self.execute()
            self.guard.hold.assert_called_with(ANY, phase)
            self.guard.release.assert_not_called()
            self.assertEqual(second.cursor.return_value.execute.call_args_list, [
                call(self.probe), call(LOG, (EXPORT, ANY, "unknown", "lost", "pg2oracle", "State-full"))])
            second.commit.assert_called_once_with()

    def test_failed_guard_write_and_unknown_journal(self):
        self.prepare(EXPORT)
        first = connection()
        self.connect.side_effect = [first, OSError("private journal")]
        first.cursor.return_value.execute.side_effect = [None, RuntimeError("CALL")]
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
