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
        self.other = {}
        self.enterContext(patch.object(runtime, "records", side_effect=lambda env, **kw:
                                       {"DEV": self.memory, "STAGE": self.other}.get(env, {})))
        self.running = self.enterContext(patch.object(sync, "_running", return_value=False))
        self.marker = self.enterContext(patch.object(sync, "marker", return_value=None))
        self.fresh = self.enterContext(patch.object(runtime, "parse_projects", return_value=self.snapshot))
        self.status = {}
        self.db = SimpleNamespace(GroupResult=GroupResult, run_groups=self.run_db)

    def transition(self, changes, *, pause=True):
        for old, new in changes:
            memory = self.memory if new.env == "DEV" else self.other
            self.assertEqual(memory.get(new.flow_id), old)
            memory[new.flow_id] = new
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

    def test_role_mode_change_only_replaces_affected_generations(self):
        original = self.snapshot
        billing, crm = original.projects
        key = "billing__payments"
        # Имя БД и подключение исполнителя прежние. Меняются режим и
        # административное подключение только у analytics.
        flows = tuple(replace(f, role_mode="single", admin_conn_id=f.planning.postgres_conn_id)
                      if f.table.id == key else f for f in billing.flows)
        policy = tuple(replace(r, role_mode="single", admin_conn_id=r.conn_id, admin_sha256=r.runner_sha256)
                       if r.env == "DEV" and r.postgres == "analytics" else r for r in original.policy)
        single = replace(original, projects=(replace(billing, flows=flows), crm), policy=policy)
        self.cycle()
        for snapshot in (single, original):
            previous = self.memory.copy()
            self.snapshot = snapshot
            self.assertTrue(all(r.ok for r in self.cycle()))
            self.assertEqual([c[0] for c in self.calls], ["apply", "check"])
            self.assertEqual(self.paused, {key})
            self.assertEqual({k for k in previous if previous[k] != self.memory[k]}, {key})
            self.assertEqual(self.memory[key].phase, "ready")
            self.assertNotEqual(self.memory[key].generation, previous[key].generation)
            self.assertNotEqual(self.memory[key].registration, previous[key].registration)
            self.cycle()
            self.assertFalse(self.calls or self.paused)

    def test_partial_failure_check_first(self):
        self.status["check", "analytics"] = "failed"
        self.assertFalse(all(r.ok for r in self.cycle()))
        self.status.clear()
        self.cycle()
        self.assertEqual(self.calls, [("check", "billing", "analytics", {"billing__payments"})])

    def test_damaged_metadata_blocks_only_its_group(self):
        def read(env, *, corrupt):
            if env != "DEV":
                return {}
            corrupt.add(runtime.record_key(env, "crm__clients"))
            return self.memory

        with patch.object(runtime, "records", side_effect=read):
            self.assertEqual(sum(not r.ok for r in self.cycle()), 1)
            self.assertEqual({c[1] for c in self.calls}, {"billing"})
            self.assertTrue(all(r.ok for r in self.cycle(operation="check", project="billing")))
            self.assertEqual(len(self.calls), 2)
            self.assertEqual({c[1] for c in self.calls}, {"billing"})
            self.assertNotIn("crm__clients", self.memory)

    def test_changing_environment_revokes_previous_generation(self):
        self.cycle()
        flow_id = "crm__clients"
        self.other[flow_id] = replace(self.memory[flow_id], env="STAGE")
        self.cycle()
        self.assertEqual(self.other[flow_id].phase, "blocked")
        self.assertEqual(self.paused, {flow_id})
        self.assertEqual(self.memory[flow_id].phase, "ready")
        self.assertFalse(self.calls)

    def test_removed_record_still_belongs_to_its_project(self):
        flow = self.snapshot.projects[1].flows[0]
        key = "crm__region__clients"
        self.edit_crm(table=replace(flow.table, id=key), dag_id="crm_load_region__clients")
        self.cycle()
        for phase in ("removed", "blocked", "unknown"):
            self.memory[key] = replace(self.memory[key], phase=phase, project="crm__region",
                                       dag_id="crm__region_load_clients")
            result, = self.cycle(flow_id=key)
            self.assertEqual(result.status, "rejected")
            self.assertFalse(self.calls)
            self.assertEqual(self.memory[key].project, "crm__region")
            if phase == "unknown":
                self.assertEqual(self.memory[key].phase, phase)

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

    def test_manual_check_revokes_stale_registration(self):
        self.cycle()
        old = self.memory["crm__clients"]
        self.db.run_groups = Mock(return_value=(GroupResult("dwh", "failed", (), (old.flow_id,)),))
        self.cycle(operation="check", project="crm")
        self.assertEqual(self.paused, {old.flow_id})
        self.assertEqual(self.memory[old.flow_id].phase, "blocked")
        self.db.run_groups = self.run_db
        self.cycle()
        self.assertEqual([call[0] for call in self.calls], ["apply", "check"])
        self.assertEqual(self.paused, {old.flow_id})
        self.assertNotEqual(self.memory[old.flow_id].generation, old.generation)

    def test_manual_apply_repairs_only_reported_drift(self):
        self.cycle()
        before = self.memory.copy()
        group = {f.table.id for f in self.snapshot.projects[1].flows}
        for failed, expected in [(("crm__clients",), {"crm__clients"}), ((), group)]:
            with self.subTest(failed=failed):
                self.db.run_groups = Mock(side_effect=[
                    (GroupResult("dwh", "failed", (), failed),),
                    (GroupResult("dwh", "committed", ()),),
                    (GroupResult("dwh", "ok", ()),),
                ])
                result, = self.cycle(operation="apply", project="crm")
                self.assertTrue(result.ok)
                self.assertEqual(self.paused, expected)
                self.assertEqual({key for key in before if before[key] != self.memory[key]}, expected)
                self.assertEqual([c.kwargs["ids"] for c in self.db.run_groups.call_args_list],
                                 [group, expected, expected])

    def test_missing_registration_with_marker_cannot_acquire_new_database(self):
        self.marker.return_value = {"attempt_id": "pending"}
        for operation in ("sync", "apply"):
            with self.subTest(operation=operation):
                result, = self.cycle(operation=operation, flow_id="billing__payments")
                self.assertEqual(result.status, "rejected")
                self.assertFalse(self.memory or self.calls)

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
