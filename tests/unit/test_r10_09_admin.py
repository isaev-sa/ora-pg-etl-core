"""Р10.09. Административные запросы и допуск без Airflow и сервера PostgreSQL."""

from contextlib import redirect_stdout
from io import StringIO
import json
from pathlib import Path
from shutil import copytree
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from etl.airflow_dags.ora_pg_etl.core import admin, reconcile, runtime
from etl.airflow_dags.ora_pg_etl.core.scripts.catalog import compile_catalog
from etl.airflow_dags.ora_pg_etl.core.scripts.project_db import GroupResult

_FIXTURES = Path(__file__).resolve().parents[1] / "fixtures/r10"
_APPLY = dict(project="billing", operation="apply")
_RELEASE = dict(project="billing", operation="reconcile_release", flow_id="billing__payments",
                attempt_id="a" * 32, confirmed=True)


class TestAdmin(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory())) / "dags"
        build = compile_catalog(_FIXTURES / "02/shared", _FIXTURES / "03/policy.json", self.root)
        self.assertFalse(build.errors)
        self.env = self.enterContext(patch.object(runtime, "_environment", return_value="DEV"))
        self.metadata = self.enterContext(patch.object(runtime, "_metadata"))
        self.names = {"admin": runtime.Binding("DEV", build.version).task_display_name("admin")}
        self.connect = self.enterContext(patch.object(admin, "_connect", side_effect=RuntimeError("private")))
        self.log = self.enterContext(redirect_stdout(StringIO()))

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
                    "admin_conn_id", "python", "attempt_id", "confirmed"):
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

    def test_project_errors_at_parse_and_execution(self):
        yaml = self.root / "crm/etl/config/envs/dev.yaml"
        yaml.write_text("private", encoding="utf-8")
        request = dict(project="billing", operation="validate")
        for state in ("changed", "missing"):
            if state == "missing":
                yaml.unlink()
            with self.subTest(state=state):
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
        with patch.dict(sys.modules, {"airflow": SimpleNamespace(DAG=dag),
                                     "airflow.operators.python": SimpleNamespace(ExternalPythonOperator=operator)}):
            admin.build_admin(self.root)
        self.assertIn("crm/etl/config", dag.call_args.kwargs["doc_md"])
        self.assertIs(dag.call_args.kwargs["auto_register"], False)
        self.assertEqual(operator.call_args.kwargs["task_display_name"], self.names["admin"])
        return dag.call_args.kwargs["doc_md"]

    def test_report_unavailable_project_in_other_environment(self):
        projects = copytree(_FIXTURES / "02/shared", self.root.parent / "projects")
        (projects / "crm/etl/config/envs/prod.yaml").unlink()
        self.root = self.root.parent / "partial"
        build = compile_catalog(projects, _FIXTURES / "03/policy.json", self.root)
        self.assertEqual(set(build.errors), {"crm"})
        self.names["admin"] = runtime.Binding("DEV", build.version).task_display_name("admin")
        error, ok = self.invoke(dict(project="billing", operation="validate"))
        self.assertEqual((error["project"], error["status"]), ("crm", "unavailable"))
        for note in (error["message"], self.description()):
            self.assertIn("envs/prod.yaml", note)
            self.assertNotIn("envs/dev.yaml", note)
        self.assertEqual(ok["status"], "ok")
        self.connect.assert_not_called()

    def test_guarded_run(self):
        with patch.object(reconcile, "reconcile_release") as release:
            self.env.return_value = "PROD"
            self.reject(_RELEASE)
            self.env.return_value = "DEV"
            with patch.dict(self.names, {"extra": "another version"}):
                self.reject(_RELEASE)
            (self.root / "ora_pg_etl/catalog/policy.json").write_text("private", encoding="utf-8")
            self.reject(_RELEASE)
            release.assert_not_called()

    def test_all_flows_selected_scope_partial_commit(self):
        db = Mock()
        db.run_groups.return_value = (GroupResult("dwh", "committed", ()), GroupResult("analytics", "busy", ()))
        with patch.object(admin, "_database", return_value=db):
            self.reject(_APPLY)
            self.assertEqual([r["status"] for r in self.results()], ["committed", "busy"])
            db.run_groups.assert_called_once()
            (operation, flows, policy, connect), scope = db.run_groups.call_args
            self.assertEqual(scope, dict(project="billing", flow_id=None, postgres=None))
            self.assertEqual(operation, "apply")
            self.assertTrue(policy)
            self.assertIs(connect, self.connect)
            self.assertEqual([f.table.id for f in flows], [
                "billing__clients", "billing__payments", "billing__export_balances",
                "crm__clients", "crm__export_results",
            ])
            self.assertFalse(flows[1].table.enabled)
            db.run_groups.return_value = (GroupResult("analytics", "ok", ()),)
            self.invoke(dict(project="billing", operation="check", postgres="analytics"))
            self.assertEqual(db.run_groups.call_args.kwargs["postgres"], "analytics")

    def test_missing_dependencies_and_connection_failure(self):
        with patch.object(admin, "version", side_effect=ImportError("private")) as lookup:
            self.reject(_APPLY | dict(operation="check"))
            lookup.assert_called_once_with("pglast")
            self.assertEqual([r["status"] for r in self.results()], ["failed", "failed"])
        with patch.object(admin, "version", return_value="2.9.9") as lookup:
            self.reject(_APPLY)
            lookup.assert_called_once_with("psycopg2-binary")
        with patch.object(admin, "version", return_value="2.9.13") as lookup:
            with self.assertRaises(admin._Rejected) as exc:
                self.invoke(dict(project="billing", operation="preview", flow_id="billing__payments"))
            lookup.assert_called_once_with("psycopg2-binary")
            self.connect.assert_called_once_with("pg_analytics_dev")
            self.assertNotIn("private", self.log.getvalue() + str(exc.exception))

    def test_release_is_explicit_and_no_etl(self):
        with patch.object(reconcile, "reconcile_release") as release, patch.object(admin, "_database") as db:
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
