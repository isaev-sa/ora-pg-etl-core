"""Р8.4. Реальный CLI и независимый наблюдатель на выделенном стенде."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory

from config_objects import ROOT, fixtures, lab_names, saved, write_yaml
from lab import execute, pg
from relations import session, wait_for_lock


def cli(directory, *args, error=None, **env):
    """Запускает отдельный процесс и проверяет код выхода и адресную причину отказа."""
    result = subprocess.run(
        [sys.executable, "etl/scripts/apply_config.py", "--env", "test",
         "--config-dir", directory, *args],
        cwd=ROOT, env=os.environ | env, text=True, capture_output=True, timeout=25)
    for secret in (os.environ.get("PGPASSWORD"), env.get("PGPASSWORD")):
        if secret and secret in result.stdout + result.stderr:
            raise AssertionError("В вывод попали реквизиты доступа")
    if error:
        assert result.returncode == 1 and error in result.stderr and not result.stdout, result
        return result.stderr
    assert result.returncode == 0 and not result.stderr, result
    return result.stdout.splitlines()


def configs():
    """Включает xmin, чтобы заметить даже UPDATE с теми же значениями."""
    return json.loads(pg("""
        SET IntervalStyle = postgres;
        SELECT jsonb_object_agg(id, to_jsonb(c) || jsonb_build_object(
            'xmin', xmin::text, 'source', source::oid::bigint, 'target', target::oid::bigint))
        FROM etl.table_config c;
    """))


def writes():
    """Номер меняется даже при ROLLBACK, если на таблице срабатывал триггер."""
    return int(pg("SELECT CASE WHEN is_called THEN last_value ELSE 0 END FROM etl.r84_writes;"))


def protected():
    """Снимок всех проверяемых данных, кроме конфигурации, из независимых соединений."""
    result = saved()
    del result["etl.table_config"]
    result["extra"] = pg("""
        SELECT to_jsonb(t) FROM :"app".r84_pair t ORDER BY id;
        SELECT to_jsonb(t) FROM :"app".r84_dst t ORDER BY id;
    """)
    return result


@contextmanager
def experiment():
    """Занимает свободный префикс r84_ и восстанавливает стенд при выходе."""
    assert not pg("""
        SELECT id FROM etl.table_config WHERE starts_with(id,'r84_')
        UNION ALL SELECT id FROM etl.table_state WHERE starts_with(id,'r84_')
        UNION ALL SELECT id FROM etl.row_state WHERE starts_with(id,'r84_')
        UNION ALL SELECT id FROM etl.run_log WHERE starts_with(id,'r84_');
    """)
    pg("""
        BEGIN;
        CREATE TABLE :"app".r84_pair (
            region_id int, id int UNIQUE, label text, changed_at timestamp,
            PRIMARY KEY (region_id,id));
        CREATE TABLE :"app".r84_dst (id int PRIMARY KEY, label text);
        INSERT INTO :"app".r84_pair VALUES (10,1,'preserve','2020-01-01');
        INSERT INTO :"app".r84_dst VALUES (80,'old');
        GRANT SELECT, INSERT, UPDATE, DELETE ON :"app".r84_pair, :"app".r84_dst TO :"owner";
        INSERT INTO etl.row_state VALUES ('r84_orphan','orphan',2,4);
        INSERT INTO etl.table_state(id,last_run_id) VALUES ('r84_lost',-1);
        CALL etl.log_load_error('r84_marker',now(),'error','preserve');
        SET LOCAL ROLE :"owner";
        CREATE SEQUENCE etl.r84_writes;
        CREATE FUNCTION etl.r84_probe() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            PERFORM nextval('etl.r84_writes');
            IF NEW.id='r84_fail' AND EXISTS (
                SELECT FROM etl.table_config WHERE id='r84_first'
            ) THEN
                RAISE EXCEPTION 'отказ после первой вставки' USING ERRCODE='P8401';
            END IF;
            IF NEW.id='r84_rewrite' AND NEW.enabled THEN
                UPDATE etl.table_config SET enabled=false WHERE id=NEW.id;
            END IF;
            IF current_setting('application_name')='r84_pause' THEN
                PERFORM pg_advisory_xact_lock(8400,84);
            END IF;
            RETURN NEW;
        END;
        $$;
        CREATE TRIGGER r84_write AFTER INSERT OR UPDATE ON etl.table_config
            FOR EACH ROW EXECUTE FUNCTION etl.r84_probe();
        COMMIT;
    """)
    try:
        yield
    finally:
        pg("""
            BEGIN;
            DROP TRIGGER r84_write ON etl.table_config;
            DROP FUNCTION etl.r84_probe();
            DROP SEQUENCE etl.r84_writes;
            DELETE FROM etl.table_config WHERE starts_with(id,'r84_');
            DELETE FROM etl.row_state WHERE starts_with(id,'r84_');
            DELETE FROM etl.table_state WHERE starts_with(id,'r84_');
            DELETE FROM etl.run_log WHERE starts_with(id,'r84_');
            DROP TABLE :"app".r84_pair, :"app".r84_dst;
            COMMIT;
        """)


def lifecycle(directory, examples, names):
    """Проверяет предварительный просмотр, --id, повтор, отключение и откат набора."""
    before, original = protected(), configs()
    a = examples["in_full"] | dict(id="r84_in", enabled=True, safety_lag="1 month")
    b = examples["out"] | dict(id="r84_out")
    write_yaml(directory, [a, b])
    preview = cli(directory, "--dry-run", "--id", a["id"])
    assert "r84_in — новый" in preview and not any("r84_out" in line for line in preview)
    assert any(a["target"] in line and "OID" in line for line in preview)
    assert "  load_cols  NULL" in preview
    cli(directory, "--id", "unknown", error="Неизвестный id")
    cli(directory, "--dry-run", "--id", "unknown", error="Неизвестный id")
    cli(directory, error="ETL_OWNER", ETL_OWNER="r84_mismatch")
    runner = dict(PGUSER=names[-1], PGPASSWORD=execute("postgres", "printenv", "RUNNER_PASS"))
    for args in ((), ("--dry-run",)):
        cli(directory, *args, error="42501", **runner)
    assert configs() == original and writes() == 0
    assert cli(directory, "--id", a["id"])[1:] == preview[1:]
    first = configs()
    assert first.keys() - original.keys() == {a["id"]} and writes() == 1
    assert first[a["id"]]["safety_lag"] == "1 mon" and first[a["id"]]["retention_batch"] == 10000
    cli(directory)
    both = configs()
    assert writes() == 2 and both[a["id"]] == first[a["id"]]
    assert both[b["id"]]["load_cols"] == ["label", "id"]
    write_yaml(directory, [a, b], [dict(id=b["id"], load_cols=["id", "label"],
                                        safety_lag=None, retention_batch=None),
                                   dict(id=a["id"], enabled=False, safety_lag="30 days")])
    preview = cli(directory, "--dry-run")
    assert "r84_in — отключение" in preview and "r84_out — изменение" in preview
    assert any("дозагрузки" in line for line in preview)
    assert configs() == both and writes() == 2
    assert cli(directory)[1:] == preview[1:]
    changed = configs()
    assert writes() == 4 and changed[a["id"]]["safety_lag"] == "30 days"
    assert not changed[a["id"]]["enabled"]
    out = changed[b["id"]]
    assert out["load_cols"] == ["id", "label"] and out["safety_lag"] is out["retention_batch"] is None
    assert cli(directory)[1:] == ["r84_in — без изменений", "r84_out — без изменений"]
    assert configs() == changed and writes() == 4

    write_yaml(directory, [a | dict(id="r84_first"), b | dict(id="r84_fail")])
    cli(directory, "--dry-run")
    assert writes() == 4
    cli(directory, error="P8401")
    assert configs() == changed and writes() == 6
    write_yaml(directory, [a, b | dict(enabled=False, target="missing.no_table")])
    cli(directory, error="missing.no_table")
    assert configs() == changed and writes() == 6
    write_yaml(directory, [a | dict(id="r84_rewrite")])
    cli(directory, error="отличаются от проекта")
    assert configs() == changed and writes() == 8
    write_yaml(directory, [a])
    cli(directory)
    current = configs()
    assert current[b["id"]] == out and current[a["id"]]["enabled"]
    assert all(current[k] == v for k, v in original.items()) and protected() == before
    print("CLI, preview, --id, runner denied, exact intervals, NULL, repeat, rollback P8401 OK")


def state_checks(directory, examples, names):
    """Проверяет защиту каждой таблицы состояния и замены по тому же имени."""
    app = names[0]
    a = examples["in_retention"] | dict(id="r84_pair", target=f"{app}.r84_pair", enabled=True)
    b = a | dict(id="r84_peer", enabled=False)
    out = examples["out_full"] | dict(id="r84_out_state")
    write_yaml(directory, [a, b, out])
    cli(directory)
    pg("""
        INSERT INTO etl.table_state(id,last_watermark) VALUES ('r84_pair','2025-01-01');
        INSERT INTO etl.row_state VALUES ('r84_out_state','seen',1,2);
    """)
    before = protected()
    current, n = configs(), writes()
    for row, field in [
        (a | dict(id="r84_orphan"), "без конфигурации"),
        (a | dict(id="r84_lost"), "без конфигурации"),
        (a | dict(target=f"{app}.retention_dst"), "target"),
        (a | dict(profile="State-full"), "profile"),
        (a | dict(key_cols=["id"]), "key_cols"),
        (out | dict(source=f"{app}.versions_src"), "source"),
        (examples["in_full"] | dict(id=out["id"]), "direction"),
        (out | dict(watermark_col="changed_at"), "watermark_col"),
    ]:
        write_yaml(directory, [row])
        for args in ((), ("--dry-run",)):
            error = cli(directory, *args, error="новый id")
            assert field in error and "миграци" in error, error
    a |= dict(enabled=False, key_cols=["id", "region_id"], safety_lag="0",
              retention_interval="1 month", retention_mode="calendar_month",
              load_cols=["region_id", "id", "changed_at"])
    b |= dict(retention_interval="1 month", retention_mode="calendar_month")
    write_yaml(directory, [a, b])
    cli(directory, "--id", a["id"], error="retention")
    assert configs() == current and writes() == n
    assert any("дозагрузки" in line for line in cli(directory))
    updated = configs()
    assert updated[a["id"]]["key_cols"] == ["id", "region_id"]
    assert updated[a["id"]]["retention_interval"] == updated[b["id"]]["retention_interval"] == "1 mon"
    assert not updated[a["id"]]["enabled"] and updated[a["id"]]["safety_lag"] == "00:00:00"
    alias = a | dict(target=f'{app}."r84_pair"', schedule="0 2 * * *",
                     timezone="Europe/Moscow", postgres_conn_id="different")
    write_yaml(directory, [alias])
    assert cli(directory)[1:] == ["r84_pair — без изменений"]
    assert configs() == updated and protected() == before
    pg("""
        BEGIN;
        ALTER TABLE :"app".r84_pair RENAME TO r84_old;
        CREATE TABLE :"app".r84_pair (LIKE :"app".r84_old INCLUDING ALL);
        GRANT SELECT, INSERT, UPDATE, DELETE ON :"app".r84_pair TO :"owner";
        COMMIT;
    """)
    try:
        cli(directory, error="нельзя менять target")
        assert configs() == updated
    finally:
        pg('BEGIN; DROP TABLE :"app".r84_pair; ALTER TABLE :"app".r84_old RENAME TO r84_pair; COMMIT;')
    assert protected() == before
    write_yaml(directory, [a | dict(enabled=True)])
    cli(directory)
    with session() as batch:
        result = batch("""SET LOCAL ROLE :"runner";
            SELECT count(*) FROM etl.retention_batch('r84_pair',NULL,NULL);""", fetch=True)
        assert result == "1"
        cli(directory, error="заняты")
    assert protected() == before
    print("orphan states, guarded fields, key permutation, shared target, OID change OK")


def concurrency(directory, examples, names):
    """Доказывает ожидания через pg_locks, включая первую загрузку до создания состояния."""
    flow = examples["in"] | dict(id="r84_load", target=f"{names[0]}.r84_dst")
    write_yaml(directory, [flow])
    cli(directory)
    oid = configs()[flow["id"]]["target"]
    before = protected()
    write_yaml(directory, [flow | dict(safety_lag="10 minutes")])
    with ThreadPoolExecutor() as pool, session() as gate:
        gate("DO $$ BEGIN PERFORM pg_advisory_xact_lock(8400,84); END $$;")
        pending = pool.submit(cli, directory, PGAPPNAME="r84_pause")
        wait_for_lock("classid=8400 AND objid=84")
        cli(directory, error="заняты")
        gate("COMMIT;")
        assert "r84_load — изменение" in pending.result()
    assert configs()[flow["id"]]["safety_lag"] == "00:10:00"
    with session() as writer:
        writer("UPDATE etl.table_config SET enabled=false WHERE id='r84_load';")
        cli(directory, error="заняты")
    with session() as writer:
        writer("INSERT INTO etl.table_state(id) VALUES ('r84_load');")
        cli(directory, error="заняты")
    assert protected() == before
    write_yaml(directory, [flow | dict(source=f"{names[3]}.catalog_empty")])
    with ThreadPoolExecutor() as pool, session() as gate:
        gate(f"DO $$ BEGIN PERFORM pg_advisory_xact_lock(4543564,{oid}); END $$;")
        pending = pool.submit(pg, """SET ROLE :"runner"; CALL etl.load('r84_load');""")
        wait_for_lock(f"classid=4543564 AND objid={oid}")
        assert not pg("SELECT id FROM etl.table_state WHERE id='r84_load';")
        cli(directory, error="заняты")
        gate("COMMIT;")
        pending.result()
    assert pg("""
        SELECT inserted,deleted,status FROM etl.run_log l JOIN etl.table_state s
          ON s.id=l.id AND s.last_run_id=l.run_id WHERE l.id='r84_load';
    """) == "2|1|ok"
    after = protected()
    cli(directory, error="нельзя менять source")
    assert protected() == after
    print("two applies, concurrent UPDATE and first load before state OK, OID", oid)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--xe", action="store_true")
    names = lab_names(parser.parse_args().xe)
    examples = fixtures(names)
    before = saved()
    with TemporaryDirectory() as tmp, experiment():
        directory = Path(tmp)
        lifecycle(directory, examples, names)
        state_checks(directory, examples, names)
        concurrency(directory, examples, names)
    after = saved()
    seq = before.pop("sequence"), after.pop("sequence")
    last, called = seq[0].split("|")
    # При is_called=false первый nextval вернёт само начальное значение.
    assert seq[1] == f"{int(last) + (2 if called == 't' else 1)}|t", seq
    assert before == after
    print("fixtures restored, marker and first load consumed run ids", seq)


if __name__ == "__main__":
    main()
