"""Раздельные версии регистрации и планирования, отказ при потере допуска."""

from dataclasses import asdict, replace
import json
from pathlib import Path
import unittest
from unittest.mock import Mock, patch

from etl.airflow_dags.ora_pg_etl.core import runtime


ROOT = Path(__file__).resolve().parents[2] / "etl/airflow_dags"


class Versions(unittest.TestCase):
    def setUp(self):
        with patch.object(runtime, "_environment", return_value="DEV"):
            self.snapshot = runtime.parse_projects(ROOT)
        self.flow = self.snapshot.flows[0]
        self.approved = replace(runtime.candidate(self.flow, self.snapshot.policy), phase="ready")

    def test_schedule_only(self):
        flow = replace(self.flow, planning=replace(self.flow.planning, timezone="UTC"))
        new = runtime.candidate(flow, self.snapshot.policy)
        self.assertNotEqual(new.schedule, self.approved.schedule)
        self.assertEqual(new.registration, self.approved.registration)
        self.assertNotEqual(runtime.binding(self.snapshot, self.flow, self.approved),
                            runtime.binding(self.snapshot, flow, self.approved, require=True))

    def test_registration_or_generation(self):
        flow = replace(self.flow, table=replace(self.flow.table, safety_lag="6 minutes"))
        with self.assertRaises(runtime.ConfigError):
            runtime.binding(self.snapshot, flow, self.approved, require=True)
        for record in (None, replace(self.approved, phase="unknown")):
            with self.assertRaises(runtime.ConfigError):
                runtime.binding(self.snapshot, self.flow, record, require=True)
        new = replace(runtime.candidate(self.flow, self.snapshot.policy), phase="ready")
        self.assertNotEqual(runtime.binding(self.snapshot, self.flow, self.approved),
                            runtime.binding(self.snapshot, self.flow, new))

    def test_change_remote_system_requires_new_confirmation(self):
        flow = next(f for f in self.snapshot.flows if f.table.id == "crm__export_results")
        before = runtime.candidate(flow, self.snapshot.policy)
        for field in ("system", "pdb"):
            raw = json.loads((ROOT / "ora_pg_etl/policy.json").read_bytes())
            crm = next(r for r in raw if r["project"] == "crm" and r["env"] == "DEV")
            crm["writes"][0][field] = "OTHER"
            policy = runtime.access.parse_policy(json.dumps(raw).encode())
            self.assertNotEqual(runtime.candidate(flow, policy).registration, before.registration)
            self.assertEqual(runtime.candidate(self.flow, policy).registration, self.approved.registration)

    def test_foreign_dag_does_not_prevent_revocation(self):
        model = Mock(fileloc="/other/dag.py", is_paused=False)
        for phase in ("blocked", "removed"):
            runtime._pause(model, replace(self.approved, phase=phase))
        with self.assertRaises(runtime.ConfigError):
            runtime._pause(model, self.approved)
        self.assertFalse(model.is_paused)
        project = self.approved.project
        model.fileloc = ROOT / project / "etl" / f"dag_{project}_etl.py"
        runtime._pause(model, self.approved)
        self.assertTrue(model.is_paused)

    def test_no_lock_no_call(self):
        cursor = Mock()
        cursor.fetchone.return_value = (False,)
        with self.assertRaises(runtime.ConfigError):
            runtime.lock_runner(cursor, "crm__clients")
        self.assertIn("pg_try_advisory_lock_shared", cursor.execute.call_args.args[0])

    def test_damaged_confirmation(self):
        for field in ("phase", "generation", "database", "schedule", "registration"):
            damaged = replace(self.approved, **{field: "invalid"})
            row = Mock(key=damaged.key, val=json.dumps(asdict(damaged)))
            with self.subTest(field=field), self.assertRaises(runtime.ConfigError):
                runtime._decode(row, damaged.env)
