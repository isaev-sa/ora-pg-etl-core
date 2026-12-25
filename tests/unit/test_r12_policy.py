"""Р12.5. Форматы подключений, физическая БД и совместимость регистрации."""

from dataclasses import replace
from hashlib import sha256
from pathlib import Path
from shutil import copytree
from tempfile import TemporaryDirectory
import unittest

import yaml

from etl.airflow_dags.ora_pg_etl.core import runtime
from etl.airflow_dags.ora_pg_etl.core.scripts import project_config as config


DAGS = Path(__file__).resolve().parents[2] / "etl/airflow_dags"
LOGIN = "Р12 Оператор@STAGE"
DIGEST = sha256(LOGIN.encode("utf-8")).hexdigest()


class Settings(unittest.TestCase):
    def setUp(self):
        temp = self.enterContext(TemporaryDirectory())
        self.root = copytree(DAGS, Path(temp) / "dags")
        self.directory = self.root / "billing/etl/config"
        self.path = self.directory / "envs/dev.yaml"
        self.dev = yaml.safe_load(self.path.read_bytes())

    def payments(self, settings):
        self.dev["postgres"]["analytics"] = settings
        self.path.write_text(yaml.safe_dump(self.dev), encoding="utf-8")
        rows = config.load_project("billing", "DEV", self.directory)
        return next(f for f in rows if f.table.id == "billing__payments")

    def test_strict_yaml(self):
        current = self.dev["postgres"]["analytics"]
        for field, value in (("role_mode", "single"), ("role_mode", "split"),
                             ("role_mode", "secret_marker"), ("admin_conn_id", "secret_marker"),
                             ("login_sha256", DIGEST), ("conn_id", "postgres://secret_marker")):
            with self.subTest(field=field), self.assertRaises(config.ConfigError) as exc:
                self.payments(dict(current, **{field: value}))
            for label in ("dev.yaml", field):
                self.assertIn(label, str(exc.exception))
            self.assertNotIn("secret_marker", str(exc.exception))

    def test_connection_change_updates_only_registration(self):
        first = self.payments(dict(conn_id="pg_first"))
        other = self.payments(dict(conn_id="pg_other"))
        self.assertEqual(config.grant_for(other).rule.conn_id, "pg_other")
        self.assertNotEqual(runtime.candidate(first).registration, runtime.candidate(other).registration)
