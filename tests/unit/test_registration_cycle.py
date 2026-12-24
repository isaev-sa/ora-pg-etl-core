"""Отказы всего цикла admin и sync на демопроектах с подстановкой сеансов."""

from route_fixture import demo_route

from contextlib import redirect_stderr, redirect_stdout
from dataclasses import replace
from io import StringIO
import json
from pathlib import Path
import sys
import traceback
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, patch

import psycopg2

from etl.airflow_dags.ora_pg_etl.core import admin, runtime, sync
from etl.airflow_dags.ora_pg_etl.core.scripts import project_db

ROOT = Path(__file__).resolve().parents[2] / "etl/airflow_dags"
MARKER = "test_private_metastore"


class RegistrationCycle(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.object(runtime, "_environment", return_value="DEV"))
        self.snapshot = runtime.parse_projects(ROOT)
        self.memory = {flow.table.id: replace(runtime.candidate(flow, self.snapshot.policy, demo_route(flow)), phase="ready")
                       for flow in self.snapshot.flows}
        self.metadata = self.enterContext(patch.object(runtime, "_metadata"))
        self.records = self.enterContext(patch.object(runtime, "records", side_effect=lambda env, **kw:
                                         self.memory if env == "DEV" else {}))
        self.transition = self.enterContext(patch.object(runtime, "transition", side_effect=self.save))
        self.enterContext(patch.object(sync, "_running", return_value=False))
        self.enterContext(patch.object(sync, "marker", return_value=None))
        self.connect = self.enterContext(patch.object(admin, "_connect", side_effect=RuntimeError(MARKER)))
        self.groups = self.enterContext(patch.object(project_db, "run_groups", wraps=project_db.run_groups))
        self.execute = self.enterContext(patch.object(project_db, "_execute",
                                         return_value=project_db.GroupResult("dwh", "ok", (), confirmed={f.table.id: demo_route(f) for f in self.snapshot.flows})))
        engine = MagicMock()
        self.lock = engine.begin.return_value.__enter__.return_value.execute
        self.scalar = self.lock.return_value.scalar
        self.scalar.return_value = True
        self.enterContext(patch.dict(sys.modules, {
            "airflow": SimpleNamespace(settings=SimpleNamespace(engine=engine)),
            "sqlalchemy": SimpleNamespace(text=str),
        }))

    def save(self, pairs):
        for old, new in pairs:
            self.assertEqual(self.memory[new.flow_id], old)
            self.memory[new.flow_id] = new

    def capture(self, func, task, *, fails):
        out, err = StringIO(), StringIO()
        expected = runtime.ConfigError if task == "sync" else admin._Rejected
        failed = False
        with redirect_stdout(out), redirect_stderr(err):
            try:
                func()
            except expected:
                failed = True
                traceback.print_exc()
        self.assertNotIn(MARKER, out.getvalue() + err.getvalue())
        self.assertEqual(failed, fails)
        self.assertEqual(err.getvalue().count("Traceback"), int(fails))
        prefix = "ETL_" + task.upper() + " "
        self.assertNotIn(prefix, err.getvalue())
        rows = []
        for line in out.getvalue().splitlines():
            self.assertTrue(line.startswith(prefix))
            rows.append(json.loads(line.removeprefix(prefix)))
        return rows

    def invoke(self, operation, *, fails):
        if operation == "sync":
            task, func = "sync", sync._run
            run = runtime.Run("run", "scheduled", {})
        else:
            task, func = "admin", admin._run
            run = runtime.Run("run", "manual", dict(project="crm", operation=operation))
        self.metadata.return_value = run, {task: self.snapshot.binding.task_display_name(task)}
        rows = self.capture(lambda: func(ROOT, "run"), task, fails=fails)
        self.metadata.assert_called_with("ora_pg_etl_" + task, "run")
        return rows

    def stopped(self, operation, status, stage):
        rows = self.invoke(operation, fails=True)
        self.assertTrue(all("ids" in c.kwargs for c in self.records.call_args_list))
        self.transition.assert_not_called()
        self.groups.assert_not_called()
        self.connect.assert_not_called()
        self.assertEqual(len(rows), 1)
        result, = rows
        self.assertEqual((result["project"], result["postgres"], result["status"]),
                         ("metadata", "metadata", status))
        message, = result["messages"]
        self.assertTrue(message.startswith(f"цикл — {operation} / {stage} — "))
        return message

    def test_competing_writer_stops_each_task_until_lock_released(self):
        before = self.memory.copy()
        self.scalar.return_value = False
        for operation in ("sync", "apply", "check"):
            with self.subTest(operation=operation):
                message = self.stopped(operation, "busy", "registration")
                self.assertIn("Уже выполняется сверка регистрации", message)
                self.assertIn("Дождитесь", message)
        self.lock.assert_called_with("SELECT pg_try_advisory_xact_lock(4543564, -11)")
        self.assertEqual(self.scalar.call_count, 3)
        self.scalar.return_value = True
        for operation, status in (("sync", "ok"), ("apply", "committed"), ("check", "ok")):
            rows = self.invoke(operation, fails=False)
            self.assertEqual([r["status"] for r in rows], [status] * (6 if operation == "sync" else 3))
        self.assertEqual(self.memory, before)
        self.transition.assert_not_called()
        self.assertEqual([c.args[0] for c in self.groups.call_args_list], ["check"] * 6)

    def test_metadata_error_does_not_identify_a_competing_writer_or_dependency(self):
        for operation in ("sync", "apply", "check"):
            for error in (runtime.ConfigError("Уже выполняется сверка регистрации"), ImportError(MARKER), None):
                with self.subTest(operation=operation, error=type(error)):
                    self.scalar.side_effect = [error]
                    message = self.stopped(operation, "failed", "registration")
                    self.assertNotIn("Уже выполняется", message)
                    self.assertIn("Проверьте", message)

    def test_direct_manage_keeps_config_error_and_hides_driver_traceback(self):
        def manage():
            sync.manage(self.snapshot, project_db, self.connect)

        for response, status in ((False, "busy"), (psycopg2.OperationalError(MARKER), "failed")):
            with self.subTest(status=status):
                self.scalar.side_effect = [response]
                row, = self.capture(manage, "sync", fails=True)
                self.assertEqual(row["status"], status)
        self.transition.assert_not_called()
        self.groups.assert_not_called()

    def test_dagrun_metadata_error_is_not_a_dependency_failure(self):
        self.metadata.side_effect = ImportError(MARKER)
        for operation in ("sync", "apply", "check"):
            with self.subTest(operation=operation):
                rows = self.invoke(operation, fails=True)
                self.assertNotIn("busy", str(rows))
                self.assertNotIn("dependencies", str(rows))
        self.lock.assert_not_called()
        self.groups.assert_not_called()

    def test_sync_dependency_failure_precedes_registration(self):
        for versions in (["6.0.0"], ["7.25", "2.9.8"], ["7.25", MARKER], [ImportError(MARKER)]):
            with self.subTest(), patch.object(admin, "version", side_effect=versions):
                message = self.stopped("sync", "failed", "dependencies")
                self.assertIn("psycopg2-binary>=2.9.9,<3", message)
                self.assertIn("pglast>=7,<8", message)
                self.lock.assert_not_called()
        self.assertEqual([r["status"] for r in self.invoke("sync", fails=False)], ["ok"] * 6)
        self.lock.assert_called_once()

    def test_unknown_still_requires_manual_check_after_writer_is_released(self):
        key = "crm__clients"
        self.memory[key] = held = replace(self.memory[key], phase="unknown")
        self.scalar.side_effect = [False, True, True, True]
        self.stopped("sync", "busy", "registration")
        rows = self.invoke("sync", fails=True)
        result, = [row for row in rows if row["flow_id"] == key]
        self.assertEqual(result["status"], "unknown")
        self.assertIn(key + " — sync / transaction", result["messages"][0])
        self.assertEqual(self.memory[key], held)
        self.assertEqual([c.args[0] for c in self.groups.call_args_list], ["check"])
        self.assertEqual(self.invoke("check", fails=False)[0]["status"], "ok")
        self.assertEqual(self.memory[key].phase, "ready")
        self.assertEqual([r["status"] for r in self.invoke("sync", fails=False)], ["ok"] * 6)
        # Ручной check сверяет выбранные ID отдельно, без повторного apply.
        group = {r.flow_id for r in self.memory.values() if r.project == "crm"}
        self.assertEqual([(c.args[0], c.kwargs["ids"]) for c in self.groups.call_args_list],
                         [("check", {key})] + [("check", {fid}) for fid in sorted(group)])

    def test_local_busy_still_allows_other_groups_and_next_sync(self):
        key = "crm__clients"
        self.memory[key] = replace(self.memory[key], phase="pending")
        with patch.object(sync, "_running", return_value=True):
            rows = self.invoke("sync", fails=False)
        self.assertEqual(sorted((r["project"], r["status"]) for r in rows),
                         [("billing", "ok")] * 3 + [("crm", "busy"), ("crm", "ok"), ("crm", "ok")])
        self.groups.assert_not_called()
        self.assertEqual(self.memory[key].phase, "pending")
        self.execute.side_effect = [project_db.GroupResult("dwh", status, (), confirmed={f.table.id: demo_route(f) for f in self.snapshot.flows}) for status in ("committed", "ok")]
        rows = self.invoke("sync", fails=False)
        self.assertEqual([r["status"] for r in rows if r["flow_id"] == key], ["committed"])
        self.assertEqual(self.memory[key].phase, "ready")
        self.assertEqual([c.args[0] for c in self.groups.call_args_list], ["apply", "check"])
