"""Р11.08. Административные запросы и допуск без Airflow и сервера PostgreSQL."""

from route_fixture import demo_route

from contextlib import redirect_stdout
from dataclasses import replace
from io import StringIO
import os
import runpy
import json
from pathlib import Path
from shutil import copytree
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, Mock, patch

from etl.airflow_dags.ora_pg_etl.core import admin, reconcile, runtime, sync
from etl.airflow_dags.ora_pg_etl.core.scripts.project_db import GroupResult

DAGS = Path(__file__).resolve().parents[2] / "etl/airflow_dags"
_APPLY = dict(project="billing", operation="apply")
_RELEASE = dict(project="billing", operation="reconcile_release", flow_id="billing__payments",
                attempt_id="a" * 32, confirmed=True)
_STATUS = dict(project="billing", operation="reconcile_status", flow_id="billing__payments")


class TestAdmin(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory())) / "dags"
        copytree(DAGS, self.root)
        self.enterContext(patch.object(runtime, "__file__", str(self.root / "ora_pg_etl/core/runtime.py")))
        self.env = self.enterContext(patch.object(runtime, "_environment", return_value="DEV"))
        self.metadata = self.enterContext(patch.object(runtime, "_metadata"))
        snapshot = runtime.parse_projects(self.root)
        payments = next(f for f in snapshot.flows if f.table.id == _STATUS["flow_id"])
        # При неизвестном исходе сверка нужна и после отзыва допуска.
        record = replace(runtime.candidate(payments, snapshot.policy, demo_route(payments)), phase="blocked")
        self.records = self.enterContext(patch.object(runtime, "records", return_value={record.flow_id: record}))
        self.names = {}
        self.bind()
        self.connect = self.enterContext(patch.object(admin, "_connect", side_effect=RuntimeError("private")))
        self.log = self.enterContext(redirect_stdout(StringIO()))

    def bind(self):
        binding = runtime.parse_projects(self.root).binding
        self.names["admin"] = binding.task_display_name("admin")

    def invoke(self, conf, kind="manual"):
        self.log.seek(0)
        self.log.truncate()
        self.metadata.return_value = (runtime.Run("run", kind, conf), self.names)
        self.assertIsNone(admin._run(self.root, "run"))
        self.metadata.assert_called_with("ora_pg_etl_admin", "run")
        return self.results()

    def results(self):
        return [json.loads(line.removeprefix("ETL_ADMIN ")) for line in self.log.getvalue().splitlines()]

    def reject(self, conf, kind="manual"):
        with self.assertRaises(admin._Rejected) as exc:
            self.invoke(conf, kind)
        self.assertNotIn("private", str(exc.exception) + self.log.getvalue())
        self.connect.assert_not_called()

    def test_untrusted_conf(self):
        for key in ("sql", "path", "role", "operator", "env", "environment", "conn_id",
                    "admin_conn_id", "role_mode", "python", "attempt_id", "confirmed"):
            with self.subTest(key=key):
                self.reject(_APPLY | {key: "private"})
        for options in (
            dict(project="../crm"), dict(project=None), dict(project=""), dict(operation=[]),
            dict(operation="validate", postgres="dwh"), dict(operation="delete"),
            dict(operation="reconcile_status"), dict(operation="generate_ddl"),
            dict(operation="generate_ddl", flow_id="billing__export_balances"),
            dict(flow_id="crm__clients"), dict(flow_id="clients"), dict(flow_id=None),
            dict(flow_id="billing__clients", postgres="dwh"), dict(postgres="pg_billing_dev_admin"),
            dict(postgres=["dwh"]), dict(flow_id="{{ private }}"),
        ):
            with self.subTest(options=options):
                self.reject(_APPLY | options)
        for conf in ({}, [], None, {"project": "billing"}, {"operation": "validate"}):
            self.reject(conf)
        self.reject(_APPLY, kind="scheduled")
        self.reject({}, kind="scheduled")

    def test_validate_without_driver(self):
        with patch.object(admin, "_database") as db:
            self.assertEqual(self.invoke(dict(project="billing", operation="validate")),
                             [dict(project="billing", status="ok", flows=3)])
            self.connect.assert_not_called()
            db.assert_not_called()

    def test_admin_and_sync_python(self):
        operator = Mock()
        modules = {
            "airflow": SimpleNamespace(DAG=MagicMock()),
            "airflow.operators.python": SimpleNamespace(ExternalPythonOperator=operator),
            "airflow.timetables.trigger": SimpleNamespace(CronTriggerTimetable=Mock()),
            "pendulum": SimpleNamespace(datetime=Mock()),
        }
        with patch.dict(sys.modules, modules), patch.dict(os.environ):
            os.environ.pop("ORA_PG_ETL_ADMIN_PYTHON", None)
            for build in (admin.build_admin, sync.build_sync):
                with self.subTest(build=build.__name__):
                    build(self.root)
                    self.assertEqual(operator.call_args.kwargs["python"], sys.executable)
                    self.assertEqual(operator.call_args.kwargs["op_args"], [str(self.root)])
                    with patch.dict(os.environ, ORA_PG_ETL_ADMIN_PYTHON="/test/python"):
                        build(self.root)
                        self.assertEqual(operator.call_args.kwargs["python"], "/test/python")
                    for invalid in ("", "bin/python"):
                        with patch.dict(os.environ, ORA_PG_ETL_ADMIN_PYTHON=invalid):
                            with self.assertRaises(runtime.ConfigError):
                                build(self.root)
        self.connect.assert_not_called()

    def test_project_errors_at_parse_and_execution(self):
        yaml = self.root / "crm/etl/config/envs/dev.yaml"
        yaml.write_text("private", encoding="utf-8")
        request = dict(project="billing", operation="validate")
        for state in ("changed", "missing"):
            if state == "missing":
                yaml.unlink()
            with self.subTest(state=state):
                self.bind()
                error, ok = self.invoke(request)
                self.assertEqual((error["project"], error["status"]), ("crm", "unavailable"))
                self.assertIn("envs/dev.yaml", error["message"])
                self.assertEqual(ok["status"], "ok")
                self.reject(_APPLY | dict(project="crm"))
        self.assertIn("envs/dev.yaml", self.description())
        self.connect.assert_not_called()

    def description(self):
        dag, operator = Mock(), Mock()
        dag.return_value.__enter__ = Mock(return_value=object())
        dag.return_value.__exit__ = Mock(return_value=False)
        with patch.dict(os.environ, ORA_PG_ETL_ADMIN_PYTHON="/test/python"), patch.dict(sys.modules, {
                                     "airflow": SimpleNamespace(DAG=dag),
                                     "ora_pg_etl.core.admin": admin,
                                     "airflow.operators.python": SimpleNamespace(ExternalPythonOperator=operator)}):
            entry = self.root / "ora_pg_etl/etl_admin/dag_ora_pg_etl_admin.py"
            self.assertIs(runpy.run_path(str(entry))["dag"], dag.return_value.__enter__.return_value)
        self.assertFalse(dag.call_args.kwargs["is_paused_upon_creation"])
        self.assertIsNone(dag.call_args.kwargs["schedule"])
        self.assertEqual(operator.call_args.kwargs["python"], "/test/python")
        self.assertEqual(operator.call_args.kwargs["op_args"], [str(self.root)])
        self.assertIn("crm/etl/config", dag.call_args.kwargs["doc_md"])
        self.assertIs(dag.call_args.kwargs["auto_register"], False)
        self.assertEqual(operator.call_args.kwargs["task_display_name"], self.names["admin"])
        return dag.call_args.kwargs["doc_md"]

    def test_ignore_other_environment(self):
        (self.root / "crm/etl/config/envs/prod.yaml").unlink()
        self.assertEqual(self.invoke(dict(project="billing", operation="validate")),
                         [dict(project="billing", status="ok", flows=3)])
        self.connect.assert_not_called()

    def test_guarded_run(self):
        with patch.object(reconcile, "reconcile_release") as release:
            self.env.return_value = "PROD"
            self.reject(_RELEASE)
            self.env.return_value = "DEV"
            with patch.dict(self.names, {"extra": "another version"}):
                self.reject(_RELEASE)
            dev = self.root / "billing/etl/config/flows/billing__payments.yaml"
            dev.write_text(dev.read_text().replace("0 * ", "0 11 "), encoding="utf-8")
            self.reject(_RELEASE)
            (self.root / "ora_pg_etl/policy.json").write_text("private", encoding="utf-8")
            self.reject(_RELEASE)
            release.assert_not_called()

    def test_all_flows_selected_scope_partial_commit(self):
        db, manage = Mock(), Mock()
        manage.return_value = (GroupResult("dwh", "committed", ()), GroupResult("analytics", "busy", ()))
        with patch.object(admin, "_database", return_value=db) as load, patch.dict(
                sys.modules, {admin.__package__ + ".sync": SimpleNamespace(manage=manage)}):
            self.reject(_APPLY)
            self.assertEqual([r["status"] for r in self.results()], ["committed", "busy"])
            manage.assert_called_once_with(runtime.parse_projects(self.root), db, self.connect, operation="apply",
                                           project="billing", flow_id=None, postgres=None)
            load.assert_called_once_with("check")
            manage.return_value = (GroupResult("analytics", "ok", ()),)
            self.invoke(dict(project="billing", operation="check", postgres="analytics"))
            manage.assert_called_with(runtime.parse_projects(self.root), db, self.connect, operation="check",
                                      project="billing", flow_id=None, postgres="analytics")
            db.run_groups.assert_not_called()

    def test_ddl_and_status(self):
        db = Mock()
        db.run_groups.return_value = (GroupResult("dwh", "ok", ("CREATE TABLE",)),)
        with patch.object(admin, "_database", return_value=db), patch.object(
                reconcile, "reconcile_status", return_value={"status": "absent"}) as status:
            self.invoke(dict(project="crm", operation="generate_ddl", flow_id="crm__products"))
            snap = runtime.parse_projects(self.root)
            db.run_groups.assert_called_once_with(
                "generate_ddl", snap.flows, snap.policy, self.connect,
                project="crm", flow_id="crm__products", postgres=None)
            self.invoke(_STATUS)
            status.assert_called_once_with("DEV", "billing__payments", read_session=db.read_session.return_value)

    def test_reconcile_requires_original_database(self):
        path = self.root / "billing/etl/config/flows/billing__payments.yaml"
        path.write_text(path.read_text().replace("postgres: analytics", "postgres: dwh"), encoding="utf-8")
        self.bind()
        snapshot = runtime.parse_projects(self.root)
        flow = next(f for f in snapshot.flows if f.table.id == _STATUS["flow_id"])
        self.assertEqual(runtime.config.grant_for(snapshot.policy, flow).rule.database, "dwh")
        with patch.object(admin, "_database") as db, patch.object(reconcile, "reconcile_release") as release:
            for request in (_STATUS, _RELEASE):
                with self.subTest(operation=request["operation"]):
                    self.reject(request)
            db.assert_not_called()
            release.assert_not_called()

    def test_reconcile_requires_known_registration(self):
        self.records.return_value = {}
        with patch.object(admin, "_database") as db, patch.object(reconcile, "reconcile_release") as release:
            self.reject(_STATUS)
            self.reject(_RELEASE)
            db.assert_not_called()
            release.assert_not_called()

    def test_missing_dependencies_and_connection_failure(self):
        with patch.object(admin, "version", side_effect=ImportError("private")) as lookup:
            self.reject(_APPLY | dict(operation="check"))
            lookup.assert_called_once_with("pglast")
            self.assertEqual([r["status"] for r in self.results()], ["failed", "failed"])
        for parser, driver in (("6.0", "2.9.9"), ("8.0", "2.9.9"), ("7.25", "2.9.8"),
                               ("7.25", "3.0.0"), ("7.25", "unknown")):
            with self.subTest(parser=parser, driver=driver), patch.object(
                    admin, "version", side_effect=[parser, driver]):
                self.reject(_APPLY)
                self.assertIn("psycopg2-binary>=2.9.9,<3", self.log.getvalue())
        with patch.object(admin, "version", return_value="2.9.13") as lookup:
            with self.assertRaises(admin._Rejected) as exc:
                self.invoke(dict(project="billing", operation="preview", flow_id="billing__payments"))
            lookup.assert_called_once_with("psycopg2-binary")
            self.connect.assert_called_once_with("pg_analytics_dev")
            self.assertNotIn("private", self.log.getvalue() + str(exc.exception))

    def test_supported_driver_versions(self):
        for driver in ("2.9.9", "2.9.10", "2.9.13"):
            with self.subTest(driver=driver), patch.object(admin, "version", side_effect=["7.25", driver]):
                self.assertTrue(callable(admin._database("check").run_groups))
        self.connect.assert_not_called()

    def test_release_is_explicit_and_no_etl(self):
        with patch.object(reconcile, "reconcile_release") as release, patch.object(admin, "_database") as db:
            with patch.dict(self.records.return_value, {"billing__payments": Mock(project="other")}):
                self.reject(_RELEASE)
            for options in (dict(confirmed="true"), dict(confirmed=1), dict(confirmed=False),
                            dict(attempt_id="A" * 32), dict(attempt_id=None), dict(postgres="analytics"),
                            dict(flow_id="crm__clients")):
                self.reject(_RELEASE | options)
            for key in ("confirmed", "flow_id", "attempt_id"):
                self.reject({k: v for k, v in _RELEASE.items() if k != key})
            release.assert_not_called()
            release.return_value = {"status": "released"}
            self.invoke(_RELEASE)
            release.assert_called_once_with("DEV", "billing__payments", attempt_id="a" * 32, confirmed=True)
            release.side_effect = reconcile.ReconcileError("attempt_mismatch")
            with self.assertRaisesRegex(admin._Rejected, "attempt_mismatch"):
                self.invoke(_RELEASE)
            db.assert_not_called()
            self.connect.assert_not_called()
