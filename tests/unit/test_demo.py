"""Демонстрационные проекты и привязки сред в рабочем дереве DAG."""

from dataclasses import asdict
from pathlib import Path
import unittest

from etl.airflow_dags.ora_pg_etl.core.scripts.project_config import (
    ENVIRONMENTS, name_conflicts, projects, read_policy,
)


DAGS = Path(__file__).resolve().parents[2] / "etl/airflow_dags"


class Demo(unittest.TestCase):
    def setUp(self):
        policy = read_policy(DAGS)
        self.rows = {}
        for env in ENVIRONMENTS:
            for project in projects(DAGS, env, policy):
                self.assertFalse(project.errors, project.errors)
                self.rows[project.project, env] = {f.table.id: f for f in project.flows}

    def test_connections_and_schedules(self):
        self.assertEqual(len(self.rows), 6)
        flows = [f for rows in self.rows.values() for f in rows.values()]
        self.assertEqual(len(flows), 18)
        self.assertEqual(name_conflicts(flows), {})
        for entry in flows:
            self.assertTrue(entry.table.enabled)
            self.assertTrue(asdict(entry.table).keys().isdisjoint(
                {"postgres", "role_mode", "admin_conn_id", "project", "env", "dag_id", *asdict(entry.planning)}))
            self.assertEqual(entry.retention_task_id, "clean_" + entry.table.id)
            analytics = entry.table.id == "billing__payments"
            connection = "analytics" if analytics else entry.project
            self.assertEqual(entry.postgres, "analytics" if analytics else "dwh")
            self.assertEqual(entry.planning.postgres_conn_id, f"pg_{connection}_{entry.env.lower()}")
            single = analytics and entry.env == "STAGE"
            self.assertEqual(entry.role_mode, "single" if single else "split")
            self.assertEqual(entry.admin_conn_id, entry.planning.postgres_conn_id + ("" if single else "_admin"))
        for env, schedule, interval, batch in (("DEV", "0 9 * * *", "3 days", 1000),
                                                ("STAGE", "0 */3 * * *", "7 days", 10000),
                                                ("PROD", "*/15 * * * *", "365 days", 50000)):
            crm = self.rows["crm", env]["crm__clients"]
            self.assertEqual((crm.planning.schedule, crm.table.retention_interval, crm.table.retention_batch),
                             (schedule, interval, batch))
        self.assertEqual(self.rows["billing", "PROD"]["billing__payments"].planning.schedule, "*/5 * * * *")

    def test_both_directions(self):
        for (project, env), rows in self.rows.items():
            with self.subTest(project=project, env=env):
                outgoing = "results" if project == "crm" else "balances"
                other = "products" if project == "crm" else "payments"
                self.assertEqual({f.dag_id for f in rows.values()},
                                 {f"{project}_load_{short}" for short in ("clients", other, f"export_{outgoing}")})
                self.assertEqual([f.table.id for f in rows.values() if f.table.direction == "pg2oracle"],
                                 [f"{project}__export_{outgoing}"])
                out = rows[f"{project}__export_{outgoing}"].table
                self.assertEqual((out.source, out.target),
                                 (f"{project}.{outgoing}", f"oracle_{project}.{outgoing}"))
                for short in ("clients", other):
                    entry = rows[f"{project}__{short}"].table
                    self.assertEqual(entry.direction, "oracle2pg")
                    self.assertEqual(entry.target, f"{project}.{short}")
