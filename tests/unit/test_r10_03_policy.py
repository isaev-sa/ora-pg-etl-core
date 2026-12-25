"""Разбор имён прикладных объектов перед открытием соединения."""

import unittest
from etl.airflow_dags.ora_pg_etl.core.scripts import routes


class Names(unittest.TestCase):
    def test_quoted_names(self):
        self.assertEqual(routes.relation('CRM."Camel""Case"'), ("crm", 'Camel"Case'))

    def test_system_schema_refused(self):
        for name in ("etl.run_log", "pg_catalog.pg_class", "information_schema.tables"):
            with self.subTest(name=name), self.assertRaises(routes.RouteError):
                routes.relation(name)
