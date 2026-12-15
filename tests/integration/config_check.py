"""Р8.6. CLI, сохранность стенда и сравнение EXPLAIN с реальным чтением ядра."""

import argparse
from contextlib import contextmanager, redirect_stderr, redirect_stdout
from io import StringIO
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from unittest.mock import patch

from config_objects import ROOT, accepted, fixtures, lab_names, saved, write_yaml
from delta import CUTOFF
from lab import pg
from load_trace import TRACE, source_scan, traced_pg
from etl.scripts import check, check_db
from etl.scripts.check_db import explain_source
from etl.scripts.config import select_tables
from etl.scripts.config_db import transaction


@contextmanager
def examples(names):
    """Устанавливает отдельные тестовые потоки, удаляет только собственные фикстуры."""
    assert not pg("""
        SELECT id FROM etl.table_config WHERE starts_with(id,'r86_')
        UNION ALL SELECT id FROM etl.table_state WHERE starts_with(id,'r86_')
        UNION ALL SELECT id FROM etl.row_state WHERE starts_with(id,'r86_')
        UNION ALL SELECT id FROM etl.run_log WHERE starts_with(id,'r86_');
    """)
    pg("""
        BEGIN;
        SET LOCAL ROLE :"owner";
        CREATE VIEW :"filt"."R86 active" AS
            SELECT p.id, p.label, p.changed_at AS "Clock ""T" FROM :"src".state_src AS p
            WHERE p.id > 50 AND (p.id = 9996 OR p.id > 9996);
        CREATE VIEW :"filt".r86_local AS
            SELECT * FROM :"src".state_src WHERE id::numeric > 1.5;
        CREATE VIEW :"filt".r86_error AS
            SELECT * FROM :"src".state_src WHERE id > 1/0;
        INSERT INTO etl.table_config
            (id, source, target, profile, key_cols, load_mode, write_mode, delete_check_mode,
             watermark_col, safety_lag, load_cols)
        VALUES ('r86_alias', format('%I.%I', :'filt', 'R86 active')::regclass,
            format('%I.state_dst', :'app')::regclass, 'State-incremental', ARRAY['id'],
            'incremental', 'upsert', 'none', 'Clock "T', interval '4 minutes 59.999999 seconds',
            ARRAY['label','id']);
        INSERT INTO etl.table_state(id,last_watermark)
            VALUES ('r86_alias','2025-01-01 02:51:35.123455');
        INSERT INTO etl.table_config
            (id, source, target, profile, load_mode, write_mode, delete_check_mode, row_hash, load_cols)
        VALUES ('r86_diff', format('%I.%I', :'filt', 'R86 active')::regclass,
            format('%I.history_diff_dst', :'app')::regclass, 'History-diff',
            'full', 'diff_append', 'by_hash', true, ARRAY['label']);
        INSERT INTO etl.table_config
            (id, source, target, profile, key_cols, load_mode, write_mode, delete_check_mode)
        SELECT name, format('%I.%I', :'filt', name)::regclass,
            format('%I.state_dst', :'app')::regclass, 'State-full', ARRAY['id'], 'full', 'upsert', 'none'
        FROM unnest(ARRAY['r86_local','r86_error']) name;
        COMMIT;
    """)
    try:
        rows = fixtures(names)
        source = f'{names[3]}."R86 active"'
        rows["r86_alias"] = rows["in_state"] | dict(
            id="r86_alias", source=source, watermark_col='Clock "T', enabled=True,
            safety_lag="4 minutes 59.999999 seconds", load_cols=["label", "id"])
        rows["r86_diff"] = rows["in_history_diff"] | dict(
            id="r86_diff", source=source, enabled=True, load_cols=["label"])
        yield rows
    finally:
        pg("""
            BEGIN;
            DELETE FROM etl.table_state WHERE id='r86_alias';
            DELETE FROM etl.table_config WHERE id IN ('r86_alias','r86_diff','r86_error','r86_local');
            DROP VIEW :"filt"."R86 active", :"filt".r86_error, :"filt".r86_local;
            COMMIT;
        """)


def inventory():
    """Снимок структур, данных обеих сторон, состояний, журнала и последовательности."""
    return saved() | {"objects": pg("""
        SELECT n.oid, c.oid, c.relname, c.relkind, c.relowner, c.relacl,
               CASE WHEN c.relkind='v' THEN pg_get_viewdef(c.oid) END, f.ftoptions,
               (SELECT jsonb_agg(to_jsonb(a) ORDER BY a.attnum) FROM pg_attribute a
                WHERE a.attrelid=c.oid AND a.attnum>0)
        FROM pg_namespace n LEFT JOIN pg_class c ON c.relnamespace=n.oid
        LEFT JOIN pg_foreign_table f ON f.ftrelid=c.oid
        WHERE n.nspname IN ('etl', :'app', :'filt', :'src', :'dst') ORDER BY n.oid,c.oid;
        SELECT id,xmin FROM etl.table_config ORDER BY id;
    """)}


def cli(directory, *args, errors=(), **env):
    """Запускает CLI в отдельном сеансе, сверяет код выхода и оба потока вывода."""
    result = subprocess.run([sys.executable, "etl/scripts/check.py", "--env", "test",
                             "--config-dir", directory, *args], cwd=ROOT, env=os.environ | env,
                            capture_output=True, text=True, timeout=30)
    for secret in (os.getenv("PGPASSWORD"), env.get("PGPASSWORD")):
        if secret and secret in result.stdout + result.stderr:
            raise AssertionError("В вывод попали реквизиты доступа")
    assert result.returncode == int(bool(errors)) and "Traceback" not in result.stderr, result
    assert bool(result.stderr) == bool(errors), result
    for reason in errors:
        assert reason in result.stderr, result
    return result.stdout


def missing_predicates(directory):
    """Д4. Подменяет только ответ EXPLAIN, сохраняя реальную сверку YAML и БД."""
    for missing in ("watermark", "статический фильтр view"):
        def modified(cur, project):
            query, plan, delta = explain_source(cur, project)
            node = plan[0]["Plan"]
            select, where = node["Oracle query"].split(" WHERE ")
            business, mark = where.rsplit(" AND ", 1)
            assert CUTOFF in mark and "9996" in business
            local, remote = (mark, business) if missing == "watermark" else (business, mark)
            node.update({"Oracle query": select + " WHERE " + remote, "Filter": local})
            return query, plan, delta

        stdout, stderr = StringIO(), StringIO()
        with patch.object(check_db, "explain_source", modified), redirect_stdout(stdout), redirect_stderr(stderr):
            code = check.main(["--config-dir", str(directory), "--env", "test", "--id", "r86_alias"])
        assert code == 1 and "ошибок 1" in stdout.getvalue() and missing in stderr.getvalue(), stderr.getvalue()
        print("Д4", missing, "rejected")


def check_cli(directory, names, rows):
    """Сверяет все сочетания, отказы полей и сохранность после полного и автономного CLI."""
    overrides = [dict(id="in_state", postgres_conn_id="other", timezone="Europe/Moscow",
                      schedule="*/15 * * * *", safety_lag="300 seconds",
                      source=f'{names[3]}."active_state"')]
    write_yaml(directory, rows.values(), overrides)
    before = inventory()
    for args in (("--offline",), ()):
        report = cli(directory, *args)
        assert "успешно 14, отключено 10, ошибок 0" in report, report
        single = cli(directory, *args, "--id", "in_state")
        assert "отключён, OK" in single and "успешно 1" in single and "in_full" not in single, single
        cli(directory, *args, "--id", "missing", errors=["Неизвестный id"])
    cli(directory, errors=["ETL_OWNER"], ETL_OWNER="r86_wrong")
    cli(directory, errors=["соединение"], PGHOST=str(directory), PGPASSWORD="test-only-marker")
    missing_predicates(directory)

    wrong = [rows["in_full"] | dict(id=name, enabled=True, source=f"{names[3]}.{name}")
             for name in ("r86_error", "r86_local")]
    wrong += [rows["in_state"] | dict(id="r86_missing"),
              rows["in_event"] | dict(watermark_col="label"),
              rows["in_retention"] | dict(retention_interval="1 month", key_cols=["id", "region_id"]),
              rows["out"] | dict(load_cols=["id", "label"]),
              rows["in_full"] | dict(source=rows["in_state"]["source"], safety_lag=None, enabled=True),
              rows["out_full"] | dict(target=f"{names[2]}.no_target"),
              rows["out_event"] | dict(safety_lag="99999999999999 days"),
              rows["in_state"]]
    write_yaml(directory, wrong)
    report = cli(directory, errors=[
        "r86_error", "SQLSTATE 22012", "r86_local", "статический фильтр view",
        "r86_missing", "запись отсутствует", "timestamp without time zone",
        "etl.table_config.retention_interval", "1 mon", "30 days", "in_retention_full",
        "etl.table_config.key_cols", "etl.table_config.load_cols", "etl.table_config.source",
        "etl.table_config.safety_lag — ожидается NULL", "etl.table_config.enabled",
        "объект отсутствует", "SQLSTATE 22015"])
    assert "успешно 1" in report and "отключён, OK" in report, report
    assert inventory() == before
    print("CLI 14 flows, 10 combinations, 9 separate failures, unchanged objects/data/state/log/sequence",
          before["sequence"])
    write_yaml(directory, rows.values(), overrides)


def compare_trace(directory, flow):
    """Сопоставляет SELECT и Oracle query со снимком реальной загрузки при тех же настройках."""
    table, = select_tables("test", config_dir=directory, flow_id=flow)
    with transaction() as cur:
        cur.execute("SHOW transaction_read_only")
        assert cur.fetchone() == ("on",)
        project = accepted(cur, table)[flow]
        query, plan, delta = explain_source(cur, project)
    if flow == "r86_alias":
        assert query.startswith('SELECT label, id, "Clock ""T" FROM ') and CUTOFF in delta, query
    else:
        assert query.startswith("SELECT * FROM ") and delta == "", query
    # Только независимый контрольный опыт выполняет загрузку. ROLLBACK
    # восстанавливает данные и журнал, но два номера run_id расходуются.
    stdout, trace = traced_pg(f"""
        BEGIN;
        {TRACE}
        SET LOCAL ROLE :"runner";
        CALL etl.load('{flow}');
        RESET ROLE;
        SET LOCAL auto_explain.log_min_duration=-1;
        SELECT run_id FROM etl.run_log WHERE id='{flow}' AND status='ok';
        ROLLBACK;
    """)
    actual, scan = source_scan(trace, int(stdout), "state_src", 5)
    assert query == actual, (query, actual)
    assert scan["Oracle query"] == plan[0]["Plan"]["Oracle query"], plan
    print(flow, stdout, query)
    print(json.dumps(plan, ensure_ascii=False, indent=2))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--xe", action="store_true")
    names = lab_names(parser.parse_args().xe)
    before = inventory()
    with TemporaryDirectory() as temp, examples(names) as rows:
        directory = Path(temp)
        check_cli(directory, names, rows)
        compare_trace(directory, "r86_alias")
        compare_trace(directory, "r86_diff")
    after = inventory()
    print("trace run ids", before.pop("sequence"), after.pop("sequence"))
    assert before == after
    print("fixtures restored")


if __name__ == "__main__":
    main()
