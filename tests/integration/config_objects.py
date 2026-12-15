"""Р8.3. Проверка объектов без регистрации на отдельном проекте Compose."""

import argparse
from contextlib import closing
from dataclasses import replace
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from unittest.mock import patch

import psycopg2
import yaml

from fixtures import snapshot
from lab import pg, prepare

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from etl.scripts.config import load_config
from etl.scripts.config_db import assume_owner, check_objects, differences, registered, transaction


def lab_names(xe):
    """Исключает подключение к другой базе до изменения фикстур через libpq."""
    identity = "SELECT system_identifier, current_database() FROM pg_control_system()"
    with closing(psycopg2.connect("")) as conn, conn.cursor() as cur:
        cur.execute(identity)
        assert "|".join(map(str, cur.fetchone())) == pg(identity + ";")
    prepare(xe)
    return json.loads(pg("""
        SELECT json_build_array(quote_ident(:'app'), quote_ident(:'src'), quote_ident(:'dst'),
            quote_ident(:'filt'), quote_ident(:'owner'), quote_ident(:'ws'), :'runner');
    """))


def fixtures(names):
    """Возвращает независимые от table_config описания десяти сочетаний и двух соседей."""
    app, src, dst, filt, *_ = names
    rows = {}

    def add(flow, source, target, profile, **options):
        rows[flow] = dict(id=flow, source=source, target=target, profile=profile,
                          schedule="0 * * * *", timezone="UTC", **options)

    for prefix, a, b in (("in", src, app), ("out", app, dst)):
        incoming = prefix == "in"
        direction = "oracle2pg" if incoming else "pg2oracle"
        add(prefix, f"{filt if incoming else a}.catalog", f"{b}.catalog_dst", "State-replace",
            direction=direction, load_cols=None if incoming else ["label", "id"])
        opts = dict(direction=direction, enabled=False)
        add(prefix + "_event", f"{a}.event_src", f"{b}.event_dst", "Event-append",
            watermark_col="changed_at", **opts)
        add(prefix + "_full", f"{a}.state_src", f"{b}.state_dst", "State-full",
            key_cols=["id"], **opts)
        add(prefix + "_state", f"{filt}.active_state" if incoming else f"{a}.state_src",
            f"{b}.state_dst", "State-incremental", watermark_col="changed_at", key_cols=["id"], **opts)
    for suffix in ("diff", "generation"):
        add("in_history_" + suffix, f"{src}.history_src", f"{app}.history_{suffix}_dst",
            "History-" + suffix, enabled=False)
    for suffix in ("", "_full"):
        add("in_retention" + suffix, f"{src}.case_src", f"{app}.retention_dst",
            "State-full" if suffix else "State-incremental", key_cols=["region_id", "id"],
            watermark_col=None if suffix else "changed_at", retention_col="changed_at",
            retention_interval="30 days", enabled=False)
    return rows


def write_yaml(directory, rows, overrides=()):
    """Готовит временные файлы в формате Р8.1."""
    (directory / "envs").mkdir(exist_ok=True)
    for path, values in (("integrations.base.yaml", rows), ("envs/test.yaml", overrides)):
        (directory / path).write_text(yaml.safe_dump(list(values)), encoding="utf-8")


def saved():
    """Сверяет обе стороны через новый сеанс, включая состояние, журнал и номер запуска."""
    result = snapshot({
        ':"app"': ("state_dst", "catalog_dst", "event_dst", "history_generation_dst",
                   "history_diff_dst", "retention_dst", "state_src", "catalog", "event_src"),
        ':"src"': ("catalog_src", "state_src", "case_src", "event_src", "history_src"),
        ':"dst"': ("catalog_dst", "state_dst", "event_dst"),
    })
    result["sequence"] = pg("SELECT last_value,is_called FROM etl.run_log_run_id_seq;")
    return result


def accepted(cur, *tables):
    """Требует проект для каждого переданного id без единой ошибки."""
    projects, errors = check_objects(cur, list(tables))
    assert not errors and set(projects) == {t.id for t in tables}, errors
    return projects


def rejected(cur, table, reason):
    """Сверяет адрес ошибки и причину отказа."""
    _, errors = check_objects(cur, [table])
    assert table.id in errors and table.id in errors[table.id] and reason in errors[table.id], errors


def check_flows(tables, names):
    """Проверяет настоящую транзакцию READ ONLY и совместное изменение соседей."""
    app, src, dst, *_ = names
    with transaction() as cur:
        cur.execute("SHOW transaction_read_only")
        assert cur.fetchone() == ("on",)
        projects = accepted(cur, *tables.values())
        old = registered(cur)
        for key, project in projects.items():
            assert not differences(project, old[key]), key
        assert projects["out"].columns == ["label", "id"]
        assert projects["in_state"].columns == ["id", "label", "changed_at"]
        fresh = replace(tables["in_full"], id="r83_fresh")
        assert fresh.id not in old
        assert len(differences(accepted(cur, fresh)[fresh.id], None)) == 18
        bad = [replace(fresh, id="missing", target=f"{app}.no_table"),
               replace(fresh, id="source", source=f"{app}.state_src"),
               replace(fresh, id="target", target=f"{dst}.state_dst"),
               replace(fresh, id="keys", key_cols=("label",)),
               replace(fresh, id="projection", load_cols=("id", "absent")),
               replace(tables["out_full"], id="fdw", target=f"{src}.state_src"),
               replace(tables["out"], id="key", target=f"{dst}.event_dst"),
               replace(tables["out_full"], id="local", source=f"{src}.state_src"),
               replace(tables["in_state"], id="mark", watermark_col="label"),
               replace(tables["in_state"], id="lag", safety_lag="99999999999999 days"),
               replace(tables["in_history_diff"], id="diff", target=f"{app}.event_dst"),
               replace(tables["in_history_generation"], id="generation"),
               replace(tables["in_retention"], id="date", retention_col="label"),
               replace(tables["in_retention"], id="tiny", retention_interval="0.1 microsecond")]
        valid, errors = check_objects(cur, bad + [fresh])
        assert list(valid) == [fresh.id] and set(errors) == {t.id for t in bad}, errors
        assert all(t.id in errors[t.id] and t.target in errors[t.id] for t in bad)
        assert "date, timestamp или timestamptz, получено text" in errors["date"], errors["date"]
        assert "timestamp without time zone" in errors["mark"] and "получено text" in errors["mark"]
        a, b = (replace(tables[k], retention_interval="1 month")
                for k in ("in_retention", "in_retention_full"))
        rejected(cur, a, "30 days")
        assert accepted(cur, a, b)[a.id].row["retention_interval"] == "1 mon"
        rejected(cur, replace(tables["in"], source=a.source, target=a.target), "State-upsert")
        generation = tables["in_history_generation"]
        move = replace(tables["in_history_diff"], id=generation.id)
        accepted(cur, move, replace(generation, id="r83_next"))
        _, errors = check_objects(cur, [generation, replace(generation, id="r83_next")])
        assert set(errors) == {generation.id, "r83_next"}, errors
        for mode, term in (("calendar_month", "2 months"), ("calendar_year", "12 months")):
            accepted(cur, *(replace(t, retention_interval=term, retention_mode=mode) for t in (a, b)))
        with patch.dict("os.environ", WRITE_SERVER="r83_wrong"):
            rejected(cur, tables["out"], "WRITE_SERVER")
    print("READ ONLY: 12 rows, 10 combinations, new id, 14 separate errors, shared rules OK")


def check_ddl(tables, names):
    """Все временные DDL, отказы прав и mapping откатываются даже при ошибке теста."""
    app, src, dst, filt, owner, server, _ = names
    with closing(psycopg2.connect("")) as conn, conn.cursor() as cur:
        cur.execute(f"""
            SET LOCAL ROLE {owner};
            CREATE VIEW {filt}."r83.a" AS
                SELECT id AS "k""1", label, changed_at AS wm, label AS row_hash,
                       id AS load_id, changed_at AS loaded_at FROM {src}.state_src;
            RESET ROLE;
            CREATE TABLE {app}."r83.b" (
                label varchar(40), "k""1" bigint, note text NOT NULL DEFAULT 'x',
                serial_no bigint GENERATED ALWAYS AS IDENTITY,
                calc bigint GENERATED ALWAYS AS ("k""1" + 1) STORED,
                row_hash text, load_id int, loaded_at timestamp, UNIQUE ("k""1") INCLUDE (label));
            GRANT SELECT, INSERT, UPDATE, MAINTAIN ON {app}."r83.b" TO {owner};
        """)
        assume_owner(cur)
        flow = replace(tables["in_state"], id="r83", source=f'{filt}."r83.a"',
                       target=f'{app}."r83.b"', key_cols=('k"1',), watermark_col="wm")
        assert accepted(cur, flow)[flow.id].columns == ["label", 'k"1']
        explicit = replace(flow, load_cols=('k"1', "wm", "label"))
        assert accepted(cur, explicit)[flow.id].columns == ['k"1', "label"]
        for command, candidate, reason in (
            (f'ALTER TABLE {flow.target} ADD UNIQUE ("k""1") DEFERRABLE', flow, "ON CONFLICT"),
            (f"ALTER TABLE {flow.target} ADD missing int NOT NULL", flow, "NOT NULL"),
            (f"ALTER TABLE {flow.target} ADD counter serial", flow, "последовательности"),
            (f"ALTER TABLE {flow.target} ALTER label TYPE uuid USING NULL", flow, "типы"),
            (f'ALTER TABLE {flow.target} ALTER "k""1" SET NOT NULL, '
             'ALTER "k""1" ADD GENERATED ALWAYS AS IDENTITY', flow, "identity"),
            (f'ALTER TABLE {flow.target} ADD wm timestamp GENERATED ALWAYS AS '
             "(timestamp '2026-01-01') STORED", flow, "generated"),
            (f"REVOKE UPDATE ON {flow.target} FROM {owner}", flow, "UPDATE"),
            (f"REVOKE MAINTAIN ON {app}.event_dst FROM {owner}", tables["in_event"], "EXCLUSIVE"),
            (f"REVOKE DELETE ON {app}.retention_dst FROM {owner}", tables["in_retention"], "DELETE=f"),
            (f"ALTER TABLE {app}.history_diff_dst ALTER row_hash TYPE varchar",
             tables["in_history_diff"], "row_hash типа text, получено character varying"),
            (f"ALTER FOREIGN TABLE {dst}.state_dst ALTER id OPTIONS (DROP key)",
             tables["out_full"], "key="),
            (f"ALTER FOREIGN TABLE {dst}.catalog_dst ALTER id OPTIONS (DROP key)",
             tables["out"], "key="),
            (f"DROP USER MAPPING FOR {owner} SERVER {server}", tables["out"], "mapping"),
            (f"REVOKE SELECT ON {app}.state_src FROM {owner}; "
             f"GRANT SELECT(id,label,changed_at) ON {app}.state_src TO {owner}",
             tables["out_full"], "ACCESS SHARE"),
            (f"REVOKE SELECT ON {src}.state_src FROM {owner}", tables["in_state"], "SELECT"),
            (f"REVOKE SELECT ON {dst}.event_dst FROM {owner}", tables["out_event"], "SELECT"),
        ):
            cur.execute("SAVEPOINT ddl; RESET ROLE")
            cur.execute(command)
            assume_owner(cur)
            rejected(cur, candidate, reason)
            cur.execute("ROLLBACK TO ddl")
    print("quoted identifiers, INCLUDE, DEFERRABLE, watermark, types, generated, grants, mapping OK")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--xe", action="store_true")
    names = lab_names(parser.parse_args().xe)
    with TemporaryDirectory() as directory:
        write_yaml(Path(directory), fixtures(names).values())
        tables = {f.table.id: f.table for f in load_config("test", config_dir=directory)}
    before = saved()
    check_flows(tables, names)
    check_ddl(tables, names)
    assert saved() == before
    print("data, configuration, both states, log and sequence unchanged", before["sequence"])


if __name__ == "__main__":
    main()
