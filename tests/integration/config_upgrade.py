"""Р8.8. Сохранность заполненных томов Р7 при обновлении и применении dev."""

import argparse
from hashlib import sha256
import json
from pathlib import Path

from access import check_contract
from fixtures import oracle_admin, seed_case, snapshot
from lab import initialize, pg, prepare, verify_mounts
from servers import check_catalogs

TABLES = {
    ':"app"': ("state_src", "versions_src", "case_src", "event_src", "catalog", "catalog_empty",
               "catalog_bad", "state_dst", "keyed_dst", "event_dst", "catalog_dst", "history_diff_dst",
               "history_generation_dst", "history_generation_current", "retention_dst"),
    ':"src"': ("state_src", "versions_src", "case_src", "event_src", "history_src", "catalog_src"),
    ':"dst"': ("state_dst", "keyed_dst", "event_dst", "catalog_dst"),
}


def catalog():
    """Снимает определения и выдачи отдельно от строк конфигурации и данных."""
    return pg("""
        SELECT n.nspname, c.oid, c.relname, c.relkind, c.relowner, c.relacl, c.relfilenode,
               CASE WHEN c.relkind='v' THEN pg_get_viewdef(c.oid)
                    WHEN c.relkind='i' THEN pg_get_indexdef(c.oid) END, f.ftserver, f.ftoptions,
               (SELECT jsonb_agg(to_jsonb(a) ORDER BY a.attnum) FROM pg_attribute a
                WHERE a.attrelid=c.oid AND a.attnum>0),
               (SELECT jsonb_agg(pg_get_constraintdef(k.oid) ORDER BY k.oid)
                FROM pg_constraint k WHERE k.conrelid=c.oid),
               (SELECT jsonb_agg(pg_get_expr(d.adbin,d.adrelid) ORDER BY d.adnum)
                FROM pg_attrdef d WHERE d.adrelid=c.oid)
        FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
        LEFT JOIN pg_foreign_table f ON f.ftrelid=c.oid
        WHERE n.nspname IN (:'app', :'src', :'dst', :'filt')
           OR (n.nspname='etl' AND c.relkind IN ('r','S','i'))
        ORDER BY n.oid,c.oid;
        SELECT oid, pg_get_function_arguments(oid), proowner, prosecdef, proacl
        FROM pg_proc WHERE pronamespace='etl'::regnamespace AND proname IN
            ('load','retention','retention_batch','log_load_error') ORDER BY oid;
    """)


def fingerprint(rows):
    """Возвращает SHA-256 упорядоченного снимка без записи строк на диск."""
    return sha256(json.dumps(rows, sort_keys=True, ensure_ascii=False).encode()).hexdigest()


def capture(stage):
    """Сохраняет порядок и дубли, различает изменения данных и перезапись настроек."""
    rows = snapshot(TABLES)
    result = {key: fingerprint(value) for key, value in rows.items() if key != "etl.table_config"}
    result["config"] = {r["id"]: r for r in json.loads(rows["etl.table_config"])}
    result["xmin"] = dict(line.split("|") for line in pg(
        "SELECT id,xmin FROM etl.table_config ORDER BY id;").splitlines())
    result["catalog"] = fingerprint(catalog())
    result["postgres"] = pg("SELECT system_identifier,current_database() FROM pg_control_system();")
    result["oracle"] = oracle_admin("select dbid from v$database;")
    result["sequence"] = pg("SELECT last_value,is_called FROM etl.run_log_run_id_seq;")
    print(stage, fingerprint(result), "catalog", result["catalog"], "sequence", result["sequence"])
    return result


def seed(path, xe):
    """Заполняет только чистый проект с SQL Р7. Снимок создаётся один раз."""
    assert not path.exists()
    # До повторной установки старого SQL проверяем, что том ещё не обновляли.
    verify_mounts("/container-entrypoint-initdb.d" if xe else "/opt/oracle/scripts/setup")
    assert pg("""
        SELECT to_regprocedure('etl.retention_column(etl.table_config)') IS NULL,
               count(*),count(*) FILTER (WHERE enabled) FROM etl.table_config;
        SELECT (SELECT count(*) FROM etl.table_state), (SELECT count(*) FROM etl.row_state),
               (SELECT count(*) FROM etl.run_log), (SELECT count(*) FROM :"app".case_src),
               (SELECT count(*) FROM :"app".retention_dst),
               (SELECT count(*) FROM :"app".history_diff_dst),
               (SELECT count(*) FROM :"app".history_generation_dst);
        SELECT last_value,is_called FROM etl.run_log_run_id_seq;
    """) == "t|24|6\n0|0|0|0|0|0|0\n1|f"
    assert oracle_admin("select count(*) from case_src;") == "0"
    assert oracle_admin("select count(*) from keyed_dst;") == "0"
    prepare(xe)
    check_contract()
    check_catalogs()
    seed_case("composite")
    pg("""
        UPDATE etl.table_config SET enabled=true WHERE id IN
          ('in_retention','out_case','in_history_diff','in_history_generation');
        UPDATE etl.table_config SET safety_lag='9 minutes' WHERE id IN ('out_case','in_retention');
        SET ROLE :"runner";
        CALL etl.load('in_retention');
        CALL etl.load('out_case');
        CALL etl.load('in_history_diff');
        CALL etl.load('in_history_generation');
        RESET ROLE;
        UPDATE etl.table_config SET enabled=false WHERE id IN
          ('in_retention','in_history_diff','in_history_generation');
    """)
    actual = pg("""
        SELECT run_id,id,status,inserted,updated,deleted,new_versions
        FROM etl.run_log ORDER BY run_id;
        SELECT count(*),count(last_watermark),count(last_load_id) FROM etl.table_state;
        SELECT count(*) FROM etl.row_state;
    """)
    print(actual)
    assert actual.splitlines() == [
        "1|in_retention|ok|3|0|0|0", "2|out_case|ok|3|0|0|0",
        "3|in_history_diff|ok|2|0|0|2", "4|in_history_generation|ok|2|0|0|0",
        "4|2|2", "2"]
    data = capture("R7")
    with path.open("x", encoding="utf-8") as stream:
        json.dump(data, stream, sort_keys=True)


def compare(expected, stage):
    """При несовпадении указывает изменившиеся части снимка."""
    actual = capture(stage)
    assert expected == actual, [k for k in expected if actual.get(k) != expected[k]]


def upgrade(path, xe):
    """Сравнивает тома до init, после установки Р8, записи единственного отличия и повтора."""
    # Эти модули появляются только в Р8. Подготовка выполняется из копии Р7.
    from config_demo import cli
    from config_objects import lab_names

    setup = "/container-entrypoint-initdb.d" if xe else "/opt/oracle/scripts/setup"
    expected = json.loads(path.read_text(encoding="utf-8"))
    verify_mounts(setup)
    compare(expected, "remounted")
    assert pg("SELECT to_regprocedure('etl.retention_column(etl.table_config)') IS NULL;") == "t"
    lab_names(xe)
    assert pg("""
        SELECT to_regprocedure('etl.retention_column(etl.table_config)') IS NOT NULL,
               to_regprocedure('etl.validate_relations(etl.table_config,text[])') IS NOT NULL;
    """) == "t|t"
    check_contract()
    check_catalogs()
    compare(expected, "R8")
    cli("check", "--offline")
    cli("generate_ddl", "--id", "in_state")
    compare(expected, "DDL preview")
    preview = cli("apply_config", "--dry-run")
    assert preview.count("без изменений") == 11 and "in_retention — изменение" in preview
    compare(expected, "dry run")
    report = cli("apply_config")
    assert preview.splitlines()[1:] == report.splitlines()[1:]
    updated = capture("applied")
    key = "in_retention"
    assert expected["config"][key]["safety_lag"] == "00:09:00"
    assert updated["xmin"][key] != expected["xmin"][key]
    expected["config"][key]["safety_lag"] = "00:05:00"
    expected["xmin"][key] = updated["xmin"][key]
    assert expected == updated, [k for k in expected if expected[k] != updated[k]]
    assert cli("apply_config").count("без изменений") == 12
    cli("check")
    compare(expected, "repeated")
    initialize(setup)
    check_contract()
    compare(expected, "init again")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--xe", action="store_true")
    phase = parser.add_mutually_exclusive_group(required=True)
    phase.add_argument("--seed", type=Path, help="из Р7 создать снимок в новом файле")
    phase.add_argument("--upgrade", type=Path, help="из Р8 сверить со снимком Р7")
    args = parser.parse_args()
    if args.seed:
        seed(args.seed, args.xe)
    else:
        upgrade(args.upgrade, args.xe)


if __name__ == "__main__":
    main()
