"""Границы допуска при замене OID источника с накопленным состоянием."""
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, patch

from etl.airflow_dags.ora_pg_etl.core.scripts import apply_config as registration
from etl.airflow_dags.ora_pg_etl.core.scripts.config_db import DatabaseError, Project


class RecreatedViews(unittest.TestCase):
    def setUp(self):
        self.table = SimpleNamespace(id="crm__snapshot")
        self.grant = SimpleNamespace(direction="oracle2pg", source=("filters", "clients"))
        route = dict(source_oid=123, target_oid=2, source=["filters", "clients"], target=["crm", "clients"],
                     oid=8, relation=["oracle_crm", "clients"], server="read", server_oid=3,
                     endpoint="e" * 64, schema="OWNER", table="CLIENTS", mapping=5, mapping_role=6)
        self.row = dict(id=self.table.id, profile="State-replace", direction="oracle2pg", source=123,
                        target=2, key_cols=None, watermark_col=None, enabled=True, registered_route=route)
        self.old = dict(self.row, source=33, registered_route=dict(route, source_oid=33))

    def plan(self, old):
        key = self.table.id
        cur = MagicMock()
        cur.fetchall.return_value = [(key,)]
        with (patch.object(registration, "check_objects", return_value=({key: Project(self.row, [])}, {})),
              patch.object(registration, "binding_issue", return_value=None),
              patch.object(registration, "registered", return_value={key: old})):
            return registration._plan(cur, [self.table], {key: self.grant}, dry_run=True)

    def test_only_view_oid_may_change(self):
        _, changes, report = self.plan(self.old)
        self.assertEqual(len(changes), 1)
        self.assertIn("пересозданного представления", report[0])
        for fields in (dict(source=["other", "clients"]), dict(source=["filters", "other"]),
                       dict(oid=33), dict(mapping=99), dict(server_oid=91), dict(endpoint="other"),
                       dict(target_oid=101), dict(table="OTHER"), dict(source_oid=100)):
            with self.subTest(fields=fields), self.assertRaises(DatabaseError):
                self.plan(dict(self.old, registered_route=self.old["registered_route"] | fields))
        for field in self.old["registered_route"]:
            incomplete = self.old["registered_route"].copy()
            del incomplete[field]
            with self.subTest(missing=field), self.assertRaises(DatabaseError):
                self.plan(dict(self.old, registered_route=incomplete))

    def test_other_protected_fields_and_profiles_still_reject(self):
        for fields in (dict(direction="pg2oracle"), dict(target=7), dict(profile="State-full"),
                       dict(key_cols=["id"]), dict(watermark_col="updated_at")):
            with self.subTest(fields=fields), self.assertRaises(DatabaseError):
                self.plan(self.old | fields)
        self.row["profile"] = "State-full"
        with self.assertRaises(DatabaseError):
            self.plan(dict(self.old, profile="State-full"))
