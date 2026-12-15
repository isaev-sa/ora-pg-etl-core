"""Р8.5. Отдельные процессы CLI и проверка CREATE TABLE только на новой цели."""

import argparse
from contextlib import closing, contextmanager
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from unittest.mock import patch

import psycopg2

from config_objects import ROOT, fixtures, lab_names, saved, write_yaml
from fixtures import snapshot
from lab import pg
from etl.scripts import config_db
from etl.scripts.config import select_tables
from etl.scripts.generate_ddl import generate_ddl


NEW = '"R85 Schema"."Order ""Details"'
EXISTING = '"R85 Schema"."Existing"'
FIELDS = {
    'Part "A"': "integer",
    "select": "character varying(37)",
    "Amount": "numeric(12,3)",
    "At time": "timestamp(4) without time zone",
    "UTC": "timestamp(2) with time zone",
    "clock": "time(5) without time zone",
}
KEYS = ["Amount", 'Part "A"']
EXPLICIT = ["select", 'Part "A"', "Amount"]
# В PostgreSQL 17 помещаются 1600 колонок. Для History-diff нужны ещё три.
WIDE = [f"field_{i}" for i in range(1598)]


@contextmanager
def objects():
    """Занимает только свободные имена на выделенном стенде и снимает фикстуры при выходе."""
    assert not pg("""
        SELECT id FROM etl.table_config WHERE starts_with(id, 'r85_')
        UNION ALL SELECT id FROM etl.table_state WHERE id = 'r85_probe'
        UNION ALL SELECT id FROM etl.row_state WHERE id = 'r85_probe'
        UNION ALL SELECT id FROM etl.run_log WHERE id = 'r85_probe';
    """)
    width = ", ".join(f"id AS {name}" for name in WIDE)
    pg(f'''
        BEGIN;
        CREATE SCHEMA "R85 Schema" AUTHORIZATION :"app_owner";
        SET LOCAL ROLE :"app_owner";
        CREATE TABLE "R85 Schema"."Existing" (
            "Amount" int, extra text, "select" text, load_id int, loaded_at timestamp, row_hash text);
        INSERT INTO "R85 Schema"."Existing" VALUES (8, 'preserve', 'leaf', 5, '2026-01-01', 'hash');
        RESET ROLE;
        INSERT INTO etl.table_state (id,last_load_id) VALUES ('r85_probe',5);
        INSERT INTO etl.row_state VALUES ('r85_probe','hash',1,5);
        INSERT INTO etl.run_log (run_id,id,status) OVERRIDING SYSTEM VALUE VALUES (-85,'r85_probe','ok');
        SET LOCAL ROLE :"owner";
        CREATE VIEW :"filt"."R85 ""source" AS
            SELECT id AS "Part ""A""", label::varchar(37) AS "select", id::numeric(12,3) AS "Amount",
                   changed_at::timestamp(4) AS "At time", changed_at::timestamptz(2) AS "UTC",
                   changed_at::time(5) AS clock, id AS load_id, changed_at AS loaded_at, label AS row_hash
            FROM :"src".state_src WHERE id > 0;
        CREATE VIEW :"filt".r85_limits AS
            SELECT id AS ctid, to_json(id) AS k, {width} FROM :"src".state_src;
        COMMIT;
    ''')
    try:
        yield
    finally:
        pg("""
            BEGIN;
            DROP VIEW :"filt"."R85 ""source";
            DROP VIEW :"filt".r85_limits;
            DROP TABLE "R85 Schema"."Existing";
            DROP SCHEMA "R85 Schema";
            DELETE FROM etl.table_state WHERE id = 'r85_probe';
            DELETE FROM etl.row_state WHERE id = 'r85_probe';
            DELETE FROM etl.run_log WHERE id = 'r85_probe';
            COMMIT;
        """)


def inventory():
    """Снимает через независимые сеансы данные, метаданные и структуру объектов стенда."""
    result = saved() | snapshot()
    result["objects"] = pg("""
        SELECT n.oid, n.nspname, c.oid, c.relname, c.relkind, c.relowner, c.relacl,
               CASE WHEN c.relkind = 'v' THEN pg_get_viewdef(c.oid)
                    WHEN c.relkind = 'i' THEN pg_get_indexdef(c.oid) END,
               (SELECT jsonb_agg(to_jsonb(a) ORDER BY a.attnum) FROM pg_attribute a
                WHERE a.attrelid = c.oid AND a.attnum > 0),
               (SELECT jsonb_agg(pg_get_constraintdef(k.oid) ORDER BY k.oid)
                FROM pg_constraint k WHERE k.conrelid = c.oid)
        FROM pg_namespace n LEFT JOIN pg_class c ON c.relnamespace = n.oid
        WHERE n.nspname !~ '^pg_' AND n.nspname <> 'information_schema'
        ORDER BY n.oid, c.oid;
    """)
    result["existing"] = pg('SELECT to_jsonb(t), xmin FROM "R85 Schema"."Existing" t;')
    return result


def cli(directory, flow_id, error=None, *, repeat_id=False, **env):
    """Проверяет статус, разделение потоков вывода и отсутствие реквизитов."""
    args = [] if flow_id is None else ["--id", flow_id]
    if repeat_id:
        args.extend(["--id", "out"])
    result = subprocess.run(
        [sys.executable, "etl/scripts/generate_ddl.py", "--env", "test", "--config-dir", directory, *args],
        cwd=ROOT, env=os.environ | env, text=True, capture_output=True, timeout=25)
    secret = os.getenv("PGPASSWORD")
    if secret and secret in result.stdout + result.stderr:
        raise AssertionError("В вывод попали реквизиты доступа")
    if error:
        assert result.returncode == (2 if flow_id is None or repeat_id else 1), result
        assert not result.stdout and error in result.stderr and "Traceback" not in result.stderr, result
        return
    assert result.returncode == 0 and not result.stderr, result
    return result.stdout


def quote(name):
    """Независимый эталон идентификатора в тексте CLI."""
    return '"' + name.replace('"', '""') + '"'


def expected(target, columns, keys=(), service=()):
    """Строит эталон из заданных в фикстуре типов, без вызова кода генератора."""
    lines = [f"{quote(name)} {typ}" for name, typ in columns.items()]
    lines.extend(f"{quote(name)} {typ} NOT NULL" for name, typ in service)
    if keys:
        lines.append("PRIMARY KEY (" + ", ".join(map(quote, keys)) + ")")
    return f"CREATE TABLE {target} (\n    " + ",\n    ".join(lines) + "\n);\n"


def profiles(directory, names):
    """Проверяет два запуска каждой формы всех профилей и возвращает SQL только для NEW."""
    source = f'{names[3]}."R85 ""source"'
    examples = fixtures(names)
    drafts = []
    for key in ("in_full", "in_state", "in", "in_event", "in_history_generation", "in_history_diff"):
        row = examples[key] | dict(id="r85_new", source=source, target=NEW)
        keys = KEYS if key in ("in_full", "in_state") else []
        if keys or key == "in":
            row["key_cols"] = KEYS
        if "watermark_col" in row:
            row["watermark_col"] = "At time"
        service = []
        if key.startswith("in_history"):
            service = [("load_id", "bigint"), ("loaded_at", "timestamptz")]
        if key == "in_history_diff":
            service.append(("row_hash", "text"))
        for load in (None, EXPLICIT):
            fields = FIELDS if load is None else {name: FIELDS[name] for name in load}
            write_yaml(directory, [examples["out"], row], [dict(id=row["id"], load_cols=load)])
            ddl = cli(directory, row["id"])
            assert ddl == expected(NEW, fields, keys, service), ddl
            assert cli(directory, row["id"]) == ddl
            drafts.append((ddl, fields, keys, service))
    print("6 profiles x 2 projections x 2 runs OK")
    return drafts


def execute_new(drafts):
    """Только владелец тестовой схемы проверяет SQL для NEW. Каждый опыт откатывается."""
    owner = pg("SELECT quote_ident(:'app_owner');")
    with closing(psycopg2.connect("")) as conn, conn.cursor() as cur:
        for ddl, fields, keys, service in drafts:
            assert ddl == expected(NEW, fields, keys, service)
            cur.execute(f"SET LOCAL ROLE {owner}")
            cur.execute("SELECT to_regclass(%s), nspowner = current_user::regrole "
                        "FROM pg_namespace WHERE nspname = 'R85 Schema'", (NEW,))
            assert cur.fetchone() == (None, True)
            cur.execute(ddl)
            cur.execute("""
                SELECT attname, format_type(atttypid, atttypmod), attnotnull
                FROM pg_attribute WHERE attrelid = %s::regclass AND attnum > 0 ORDER BY attnum
            """, (NEW,))
            columns = [(n, t, n in keys) for n, t in fields.items()]
            columns.extend((n, "timestamp with time zone" if n == "loaded_at" else t, True)
                           for n, t in service)
            assert cur.fetchall() == columns
            cur.execute("SELECT contype, conkey FROM pg_constraint WHERE conrelid = %s::regclass", (NEW,))
            pk = [list(fields).index(name) + 1 for name in keys]
            assert cur.fetchall() == ([("p", pk)] if keys else [])
            conn.rollback()
    print(len(drafts), "owner CREATE TABLE, catalog types, NOT NULL, PK order and rollback OK")


def other_targets(directory, names):
    """Проверяет готовую цель, новую схему и прямую foreign table без исполнения SQL."""
    examples = fixtures(names)
    row = examples["in"] | dict(id="r85_existing", source=f'{names[3]}."R85 ""source"', target=EXISTING)
    write_yaml(directory, [row])
    assert cli(directory, row["id"]) == expected(EXISTING, {n: FIELDS[n] for n in ("Amount", "select")})
    write_yaml(directory, [row | dict(load_cols=EXPLICIT)])
    assert cli(directory, row["id"]) == expected(EXISTING, {n: FIELDS[n] for n in EXPLICIT})
    direct = examples["in_full"] | dict(id="r85_direct", target='R85_Absent."Weird""; --"')
    write_yaml(directory, [direct])
    assert cli(directory, direct["id"]) == expected(
        '"r85_absent"."Weird""; --"', dict(id="integer", label="text", changed_at="timestamp without time zone"),
        ["id"])
    print("existing target intersection and explicit override, new schema, foreign table OK")


def failures(directory, names):
    """Каждый отказ должен быть адресным, без SQL в stdout."""
    examples = fixtures(names)
    row = examples["in"] | dict(id="r85_error", target=NEW)
    write_yaml(directory, [row, examples["out"]])
    cli(directory, None, "--id")
    cli(directory, row["id"], "ровно один раз", repeat_id=True)
    cli(directory, "r85_missing", "Неизвестный id")
    cli(directory, "out", "pg2oracle")
    cli(directory, row["id"], "ETL_OWNER", ETL_OWNER="r85_wrong_owner")
    limits = f"{names[3]}.r85_limits"
    cases = [
        (dict(source=f"{names[1]}.r85_absent"), "source"),
        (dict(source=f"{names[0]}.state_src"), "доверенный"),
        (dict(source=f"{names[2]}.state_dst"), "доверенный"),
        (dict(source=limits, load_cols=["ctid"]), "несистемное"),
        (dict(source=limits, profile="State-full", key_cols=["k"], load_cols=["k"]), "B-tree"),
        (dict(source=limits, profile="State-full", key_cols=WIDE[:33], load_cols=WIDE[:33]), "32"),
        (dict(source=limits, profile="History-diff", load_cols=WIDE), "1600"),
        (dict(target=f"{names[2]}.state_dst"), "target"),
        (dict(target="etl.r85_private"), "target"),
        (dict(target=EXISTING), "непустая проекция"),
        (dict(load_cols=["id", "unknown"]), "load_cols"),
        (dict(load_cols=["id", "id"]), "load_cols"),
        (dict(load_cols=[]), "load_cols"),
        (dict(write_mode="generation"), "write_mode"),
        (dict(profile="State-full", key_cols=["id"], load_cols=["label"]), "key_cols"),
        (dict(profile="State-full", key_cols=["id", "id"]), "key_cols"),
        (dict(profile="State-full", key_cols=["id"], target=f"{names[0]}.event_dst"), "key_cols"),
        (dict(profile="Event-append", watermark_col="missing"), "watermark_col"),
        (dict(profile="Event-append", watermark_col="label"), "watermark_col"),
        (dict(profile="State-full", key_cols=["id"], retention_col="label",
              retention_interval="1 month"), "retention_col"),
    ]
    for field in ("load_id", "loaded_at", "row_hash"):
        cases.append((dict(profile="History-diff", load_cols=["label", field]), "служебные"))
    for changes, error in cases:
        write_yaml(directory, [row | changes])
        cli(directory, row["id"], error)
    print(len(cases) + 5, "failures with empty stdout OK")


def replace_target(directory, names):
    """Подменяет тестовую цель из другого сеанса сразу после чтения её OID."""
    target = '"R85 Schema".moving'
    row = fixtures(names)["in"] | dict(id="r85_moving", target=target)
    write_yaml(directory, [row])
    table, = select_tables("test", config_dir=directory, flow_id=row["id"])
    lookup = config_db._lookup
    replaced = False

    def concurrent_lookup(cur, name, field):
        nonlocal replaced
        result = lookup(cur, name, field)
        if field == "target" and not replaced:
            cur.execute("SHOW transaction_read_only")
            assert cur.fetchone() == ("on",)
            pg("""
                BEGIN;
                SET LOCAL ROLE :"app_owner";
                ALTER TABLE "R85 Schema".moving RENAME TO old_target;
                ALTER TABLE "R85 Schema".old_target ADD label text;
                CREATE TABLE "R85 Schema".moving (label text);
                COMMIT;
            """)
            replaced = True
        return result

    pg('SET ROLE :"app_owner"; CREATE TABLE "R85 Schema".moving (id int);')
    try:
        with patch.object(config_db, "_lookup", concurrent_lookup):
            try:
                generate_ddl(table)
            except config_db.DatabaseError as exc:
                assert replaced and "объект изменился" in str(exc), exc
            else:
                raise AssertionError("Не обнаружена замена цели")
    finally:
        pg('DROP TABLE IF EXISTS "R85 Schema".moving, "R85 Schema".old_target;')
    print("READ ONLY, target OID change rejected OK")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--xe", action="store_true")
    names = lab_names(parser.parse_args().xe)
    with objects(), TemporaryDirectory() as folder:
        directory = Path(folder)
        before = inventory()
        drafts = profiles(directory, names)
        other_targets(directory, names)
        failures(directory, names)
        assert inventory() == before
        print("objects, OIDs, structure, data, config, states, log and sequence unchanged", before["sequence"])
        execute_new(drafts)
        assert inventory() == before
        replace_target(directory, names)
        assert inventory() == before


if __name__ == "__main__":
    main()
