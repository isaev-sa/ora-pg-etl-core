"""CLI без подключений и Д4 на планах oracle_fdw."""

import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest

import yaml

from etl.airflow_dags.ora_pg_etl.core.scripts.pushdown import Source, Unconfirmed, verify_pushdown
if __package__:
    from .test_profiles import BASE, MATRIX
else:
    from test_profiles import BASE, MATRIX


ROOT = Path(__file__).resolve().parents[2]
CUTOFF = "2025-01-01 02:46:35.123456"
DELTA = f" WHERE changed_at > TIMESTAMP '{CUTOFF}'"
SOURCE = Source("oracle_read", "state_src", "DEMO_DATA", "STATE_SRC",
                {"id": "int4", "label": "text", "changed_at": "timestamp"},
                "SELECT id, label, changed_at FROM oracle_read.state_src WHERE (id > 50);")


class Offline(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name)
        (self.path / "envs").mkdir()
        rows = []
        for index, (direction, profile, mode, write, _) in enumerate(MATRIX):
            row = BASE | dict(id=f"flow{index}", direction=direction, profile=profile)
            if mode == "incremental":
                row["watermark_col"] = "stamp"
            if write == "upsert":
                row["key_cols"] = ["id"]
            rows.append(row)
        (self.path / "integrations.base.yaml").write_text(yaml.safe_dump(rows), encoding="utf-8")
        self.override = self.path / "envs/dev.yaml"
        self.override.write_text("- id: flow0\n  enabled: false\n", encoding="utf-8")

    def cli(self, *args, code=0):
        # С -S в sys.path не попадают site-packages. Открываем только
        # автономные библиотеки и запрещаем попытки сетевого подключения.
        isolated = """
import importlib.util, runpy, sys
def audit(event, args):
    if event in ('socket.connect', 'socket.getaddrinfo'):
        raise RuntimeError(event)
sys.addaudithook(audit)
sys.path[:0] = [sys.argv.pop(1), 'etl/airflow_dags/ora_pg_etl/core/scripts']
for module in ('airflow', 'psycopg', 'psycopg2', 'pglast'):
    assert importlib.util.find_spec(module) is None
runpy.run_path('etl/airflow_dags/ora_pg_etl/core/scripts/check.py', run_name='__main__')
"""
        from importlib.util import find_spec
        for name in ("yaml", "croniter", "dateutil", "six", "pytz", "tzdata"):
            spec = find_spec(name)
            if spec and spec.origin:
                src = Path(spec.origin)
                if spec.submodule_search_locations:
                    src = src.parent
                link = self.path / src.name
                if not link.exists():
                    link.symlink_to(src)
        result = subprocess.run([sys.executable, "-S", "-c", isolated, self.path,
                                 "--config-dir", self.path, "--env", "dev", "--offline", *args],
                                cwd=ROOT, text=True, capture_output=True, timeout=15)
        self.assertEqual(result.returncode, code, result.stderr)
        self.assertNotIn("Traceback", result.stderr)
        if not code:
            self.assertEqual(result.stderr, "")
        return result

    def test_matrix_and_disabled(self):
        result = self.cli()
        self.assertIn("pushdown не проверялись", result.stdout)
        self.assertIn("успешно 10, отключено 1, ошибок 0", result.stdout)
        selected = self.cli("--id", "flow0")
        self.assertIn("отключён, OK", selected.stdout)
        self.assertNotIn("flow1", selected.stdout)

    def test_id(self):
        self.assertIn("Неизвестный id", self.cli("--id", "unknown", code=1).stderr)
        self.cli("--id", "flow1", "--id", "flow2", code=2)

    def test_errors_across_rows(self):
        self.override.write_text(yaml.safe_dump([
            dict(id="flow0", enabled=False, schedule="invalid"), dict(id="flow1", timezone="No/Zone"),
            dict(id="flow2", enabled=42), dict(id="flow3", watermark_col=None),
            dict(id="flow4", password="secret-marker"), dict(id="absent")]), encoding="utf-8")
        result = self.cli(code=1)
        self.assertIn("успешно 5, отключено 0, ошибок 6", result.stdout)
        self.assertNotIn("secret-marker", result.stdout + result.stderr)
        for name in ("schedule", "timezone", "enabled", "watermark_col", "password", "absent"):
            self.assertIn(name, result.stderr)

    def test_invalid_selected_row(self):
        for fields in (dict(schedule="invalid", timezone="No/Zone", safety_lag="-1", source="broken"),
                       dict(enabled=42, row_hash=17, key_cols="id")):
            with self.subTest(fields=fields):
                self.override.write_text(yaml.safe_dump([dict(id="flow0", **fields)]), encoding="utf-8")
                result = self.cli("--id", "flow0", code=1)
                self.assertIn(f"ошибок {len(fields)}", result.stdout)
                self.assertNotIn("Неизвестный id", result.stderr)
                for field in fields:
                    self.assertIn(field, result.stderr)


class Pushdown(unittest.TestCase):
    def setUp(self):
        path = ROOT / "tests/acceptance/delta-plan.json"
        self.plan = json.loads(path.read_text(encoding="utf-8"))
        self.node = self.plan[0]["Plan"]
        self.sql = self.node["Oracle query"]

    def verify(self, query, source=SOURCE, delta=DELTA, **changes):
        node = self.node | {"Oracle query": query} | changes
        verify_pushdown([{"Plan": {"Node Type": "Result", "Plans": [node]}}], source, delta)

    def test_saved(self):
        verify_pushdown(self.plan, SOURCE, DELTA)
        self.verify(self.sql.replace("r2", '"New ""alias"').replace(" > 50", " > 50.00"))
        self.verify(self.sql.replace('r2."ID" > 50', '50 < r2."ID"'))

    def test_xe_trace(self):
        path = ROOT / "tests/acceptance/r8-check-plan.json"
        plan = json.loads(path.read_text(encoding="utf-8"))
        source = Source(SOURCE.schema, SOURCE.relation, SOURCE.owner, SOURCE.table, SOURCE.columns,
                        """SELECT p.id, p.label, p.changed_at AS "Clock ""T"
                           FROM oracle_read.state_src p
                           WHERE p.id > 50 AND (p.id = 9996 OR p.id > 9996)""")
        delta = DELTA.replace("changed_at", '"Clock ""T"')
        verify_pushdown(plan, source, delta)
        query = plan[0]["Plan"]["Oracle query"]
        for old, new in ((" OR ", " AND "), ("9996", "9995"), (CUTOFF, "1970-01-01 00:00:00")):
            with self.subTest(new=new), self.assertRaises(Unconfirmed):
                self.verify(query.replace(old, new), source, delta)

    def test_each_predicate_required(self):
        select, where = self.sql.split(" WHERE ")
        a, b = where.split(" AND ")
        for keep, remove in ((a, b), (b, a)):
            for local in ("", remove):
                with self.subTest(keep=keep, local=local), self.assertRaises(Unconfirmed):
                    self.verify(f"{select} WHERE {keep}", Filter=local)
        with self.assertRaises(Unconfirmed):
            self.verify(select.replace(" FROM ", f", {where} FROM "))
        scans = [self.node | {"Oracle query": f"{select} WHERE {term}"} for term in (a, b)]
        with self.assertRaises(Unconfirmed):
            verify_pushdown([{"Plan": {"Node Type": "Append", "Plans": scans}}], SOURCE, DELTA)

    def test_mutations(self):
        for original, changed in (
            ("STATE_SRC", "OTHER"), ("DEMO_DATA", "OTHER"), (" > 50", " >= 50"),
            (" > 50", " > 500"), (" > 50", " > '50'"), (" AND ", " OR "),
            ('"CHANGED_AT" >', '"ID" >'), ('"CHANGED_AT" >', '"CHANGED_AT" >='),
            (" > (CAST", " < (CAST"), (CUTOFF, CUTOFF[:-1] + "7"), (f"'{CUTOFF} AD'", ":p1"),
            (f"'{CUTOFF} AD'", "$1"), ("AS TIMESTAMP", "AS TIMESTAMP(0)"),
            (" > 50", " > 50 OR 1=1"), ('r2."ID" >', 'r3."ID" >'), (" WHERE ", " -- WHERE "),
            ('"ID" >', '"id" >'), (" > 50", " > 0 /* > 50 */"),
        ):
            self.assertIn(original, self.sql)
            with self.subTest(changed=changed), self.assertRaises(Unconfirmed):
                self.verify(self.sql.replace(original, changed))

    def test_plan_and_binding(self):
        for field, value in (("Schema", "other"), ("Relation Name", "active_state"),
                             ("Oracle query", None), ("Node Type", "Seq Scan")):
            with self.subTest(field=field), self.assertRaises(Unconfirmed):
                self.verify(self.sql, **{field: value})
        for plan in (None, [], [{}], [{"Plan": {}}], [{"Plan": {"Node Type": "Foreign Scan"}}]):
            with self.assertRaises(Unconfirmed):
                verify_pushdown(plan, SOURCE, DELTA)

    def test_alias_cast_nested_or_and_string(self):
        source = Source("Other", "Items", "Lab", "Mixed Tbl",
                        {"Amount": "numeric", "kind": "varchar", "ts": "timestamp"},
                        """SELECT p.ts AS "when", p."Amount" FROM "Other"."Items" p
                           WHERE ((p.kind)::text = 'a''b AND c'::text OR p.kind IS NULL)
                             AND (p."Amount" <= '-1.50'::numeric)""")
        remote = """SELECT u."Amount", u."TS" FROM "Lab"."Mixed Tbl" u
                    WHERE u."Amount" <= -1.5 AND (u."KIND" IS NULL OR u."KIND" = 'a''b AND c')"""
        self.verify(remote, source, "", **{"Relation Name": "Items"})
        both = remote + """ AND u."TS" > CAST('1970-01-01 00:00:00.000000 AD' AS TIMESTAMP)"""
        self.verify(both, source, """ WHERE "when" > TIMESTAMP '1970-01-01 00:00:00'""",
                    **{"Relation Name": "Items"})
        for old, new in ((" OR ", " AND "), ("a''b", "a''B"), ("-1.5", "1.5"),
                         (" IS NULL", " IS NOT NULL"), ("u.\"Amount\" <=", "CAST(u.\"Amount\" AS int) <=")):
            with self.subTest(new=new), self.assertRaises(Unconfirmed):
                self.verify(remote.replace(old, new), source, "", **{"Relation Name": "Items"})

    def test_full_and_unfiltered(self):
        select, where = self.sql.split(" WHERE ")
        business, watermark = where.split(" AND ")
        direct = Source(SOURCE.schema, SOURCE.relation, SOURCE.owner, SOURCE.table, SOURCE.columns)
        self.verify(select, direct, "")
        self.verify(select + " WHERE " + watermark, direct)
        self.verify(select + " WHERE " + business, SOURCE, "")
        with self.assertRaises(Unconfirmed):
            self.verify(select, SOURCE, "")

    def test_lossy_integer_cast(self):
        source = Source("s", "state_src", "O", "T", {"id": "numeric"},
                        "SELECT id FROM s.state_src WHERE id > 1.5")
        select = 'SELECT r."ID" FROM "O"."T" r WHERE r."ID" > '
        self.verify(select + "1.50", source, "")
        for literal in ("'1.5'", "1.5"):
            with self.subTest(literal=literal), self.assertRaises(Unconfirmed):
                self.verify(select + f"CAST({literal} AS INTEGER)", source, "")

    def test_unsupported_view(self):
        for clause in ("WHERE abs(id) > 50", "JOIN src.other USING(id)", "WHERE id>50 LIMIT 2",
                       "WHERE id>50 UNION SELECT id FROM src.other"):
            source = Source(SOURCE.schema, SOURCE.relation, SOURCE.owner, SOURCE.table, SOURCE.columns,
                            "SELECT id, changed_at FROM oracle_read.state_src " + clause)
            with self.assertRaises(Unconfirmed):
                self.verify(self.sql, source)
