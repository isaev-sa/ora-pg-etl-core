"""Циклы sync на настоящем YAML с подстановкой обеих БД."""

from contextlib import nullcontext, redirect_stdout
from dataclasses import replace
from io import StringIO
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from etl.airflow_dags.ora_pg_etl.core import runtime, sync
from etl.airflow_dags.ora_pg_etl.core.scripts.project_db import GroupResult


ROOT = Path(__file__).resolve().parents[2] / "etl/airflow_dags"


class Cycles(unittest.TestCase):
    def setUp(self):
        self.enterContext(redirect_stdout(StringIO()))
        self.enterContext(patch.object(runtime, "_environment", return_value="DEV"))
        self.snapshot = runtime.parse_projects(ROOT)
        self.memory, self.calls, self.paused = {}, [], set()
        self.enterContext(patch.object(sync, "_writer", nullcontext))
        self.enterContext(patch.object(runtime, "transition", self.transition))
        self.enterContext(patch.object(runtime, "records", return_value=self.memory))
        self.running = self.enterContext(patch.object(sync, "_running", return_value=False))
        self.marker = self.enterContext(patch.object(sync, "marker", return_value=None))
        self.fresh = self.enterContext(patch.object(runtime, "parse_projects", return_value=self.snapshot))
        self.status = {}
        self.db = SimpleNamespace(GroupResult=GroupResult, run_groups=self.run_db)

    def transition(self, changes, *, pause=True):
        for old, new in changes:
            self.assertEqual(self.memory.get(new.flow_id), old)
            self.memory[new.flow_id] = new
            if pause:
                self.paused.add(new.flow_id)

    def run_db(self, op, flows, policy, connect, *, project, postgres, ids):
        self.calls.append((op, project, postgres, ids))
        status = self.status.get((op, postgres), "committed" if op == "apply" else "ok")
        return (GroupResult(postgres, status, ()),)

    def cycle(self, **kwargs):
        self.calls.clear()
        self.paused.clear()
        self.fresh.return_value = self.snapshot
        return sync.manage(self.snapshot, self.db, Mock(), **kwargs)

    def edit_crm(self, **kwargs):
        billing, crm = self.snapshot.projects
        clients, *others = crm.flows
        self.snapshot = replace(self.snapshot, projects=(
            billing, replace(crm, flows=(replace(clients, **kwargs), *others))))

    def test_noop_schedule_and_registration(self):
        self.assertTrue(all(r.ok for r in self.cycle()))
        self.assertEqual(len(self.memory), 6)
        self.assertEqual(len(self.calls), 6)
        self.assertEqual(self.paused, set(self.memory))
        self.cycle()
        self.assertFalse(self.calls or self.paused)
        old = self.memory["crm__clients"]
        clients = self.snapshot.projects[1].flows[0]
        self.edit_crm(planning=replace(clients.planning, timezone="UTC"))
        self.cycle()
        self.assertFalse(self.calls or self.paused)
        self.assertEqual(old.generation, self.memory[old.flow_id].generation)
        self.edit_crm(table=replace(clients.table, retention_batch=500))
        self.cycle()
        self.assertEqual(self.paused, {old.flow_id})
        self.assertEqual([c[3] for c in self.calls], [{old.flow_id}]*2)
        self.assertNotEqual(self.memory[old.flow_id].generation, old.generation)

    def test_partial_failure_check_first(self):
        self.status["check", "analytics"] = "failed"
        self.assertFalse(all(r.ok for r in self.cycle()))
        self.status.clear()
        self.cycle()
        self.assertEqual(self.calls, [("check", "billing", "analytics", {"billing__payments"})])

    def test_damaged_metadata_blocks_only_its_group(self):
        def read(env, *, corrupt):
            corrupt.add(runtime.record_key(env, "crm__clients"))
            return self.memory

        with patch.object(runtime, "records", side_effect=read):
            self.assertEqual(sum(not r.ok for r in self.cycle()), 1)
            self.assertEqual({c[1] for c in self.calls}, {"billing"})
            self.assertTrue(all(r.ok for r in self.cycle(operation="check", project="billing")))
            self.assertEqual(len(self.calls), 2)
            self.assertEqual({c[1] for c in self.calls}, {"billing"})
            self.assertNotIn("crm__clients", self.memory)

    def test_unknown_until_manual_check(self):
        self.status["apply", "analytics"] = "unknown"
        self.cycle()
        self.status.clear()
        self.cycle()
        self.assertEqual(self.memory["billing__payments"].phase, "unknown")
        self.assertEqual([c[0] for c in self.calls], ["check"])
        self.cycle(operation="check", project="billing", postgres="analytics")
        self.assertEqual(self.memory["billing__payments"].phase, "ready")
        self.assertEqual(self.paused, {"billing__payments"})

    def test_busy_and_reconcile(self):
        self.running.return_value = True
        self.cycle()
        self.assertFalse(self.calls)
        self.running.return_value = False
        self.marker.return_value = {"attempt_id": "pending"}
        self.cycle()
        self.assertFalse(self.calls)
        self.marker.return_value = None
        self.status["apply", "analytics"] = "busy"
        self.cycle()
        self.status.clear()
        self.cycle()
        self.assertEqual([c[0] for c in self.calls], ["apply", "check"])
        self.assertEqual(self.paused, {"billing__payments"})

    def test_lifecycle(self):
        original = self.snapshot
        self.cycle()
        old = self.memory["crm__clients"]
        self.edit_crm(table=replace(original.projects[1].flows[0].table, enabled=False))
        self.cycle()
        self.assertEqual(self.memory[old.flow_id].phase, "disabled")
        self.snapshot = original
        self.cycle()
        self.assertNotEqual(self.memory[old.flow_id].generation, old.generation)
        billing, crm = original.projects
        for errors, phase in (((), "removed"), (("unavailable",), "blocked")):
            self.snapshot = replace(original, projects=(billing, replace(crm, flows=(), errors=errors)))
            self.cycle()
            self.assertFalse(self.calls)
            self.assertEqual(self.memory[old.flow_id].phase, phase)
            self.assertEqual(self.paused, {f.table.id for f in crm.flows})
