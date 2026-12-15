"""Р8.7. Демонстрационный комплект и подключение подготовленной пары через YAML."""

import argparse
from contextlib import closing, contextmanager
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory

import psycopg2
import yaml

from config_apply import configs
from config_check import inventory
from config_objects import ROOT, accepted, fixtures, lab_names, saved
from fixtures import oracle_admin
from lab import check_log, execute, initialize, last_run_id, pg, state
from etl.scripts.config import load_config
from etl.scripts.config_db import differences, registered, transaction

CONFIG = ROOT / "etl/config"
FLOW = "r87_new"


def cli(script, *args, directory=CONFIG, error=None):
    """Выполняет CLI из etl/scripts, проверяет оба канала и ожидаемый код выхода."""
    options = [] if directory == CONFIG else ["--config-dir", directory]
    result = subprocess.run([sys.executable, script + ".py", "--env", "dev", *options, *args],
                            cwd=ROOT / "etl/scripts", text=True, capture_output=True, timeout=45)
    secret = os.getenv("PGPASSWORD")
    if secret and secret in result.stdout + result.stderr:
        raise AssertionError("Утечка реквизитов в вывод CLI")
    if error:
        assert result.returncode == 1 and error in result.stderr and not result.stdout, result
    else:
        assert result.returncode == 0 and not result.stderr, result
    print(script, *args, "rc", result.returncode, (result.stderr or result.stdout).strip())
    return result.stdout


def demo(directory, names):
    """Сверяет dev со всеми двенадцатью строками init до первого применения."""
    rows = fixtures(names)
    if names[:4] != ["app_schema", "oracle_read", "oracle_write", "oracle_filt"]:
        # Имена берём из самого стенда. Расписание и enabled остаются из dev.
        path = directory / "envs/dev.yaml"
        overrides = {row["id"]: row for row in yaml.safe_load(path.read_text(encoding="utf-8"))}
        for key, row in rows.items():
            overrides.setdefault(key, {"id": key}).update(source=row["source"], target=row["target"])
        path.write_text(yaml.safe_dump(list(overrides.values())), encoding="utf-8")
    else:
        directory = CONFIG
    tables = [f.table for f in load_config("dev", config_dir=directory)]
    with transaction() as cur:
        projects = accepted(cur, *tables)
        actual = registered(cur)
        assert actual.keys() >= projects.keys() == rows.keys() and FLOW not in actual
        for key, project in projects.items():
            assert not differences(project, actual[key]), key
        assert projects["in"].columns == ["id", "label"]
        assert projects["out"].columns == ["label", "id"]
    before = inventory()
    for script, args in (("check", ["--offline"]), ("apply_config", ["--dry-run"]),
                         ("apply_config", []), ("check", [])):
        report = cli(script, *args, directory=directory)
        if script == "check":
            assert "успешно 12, отключено 10, ошибок 0" in report
        else:
            assert report.count("без изменений") == 12
    assert "успешно 1," in cli("check", "--id", "in_state", directory=directory)
    assert inventory() == before
    ddl = cli("generate_ddl", "--id", "in_state", directory=directory)
    schema = pg("""SELECT '"' || replace(:'app','"','""') || '"';""")
    assert ddl == f'''CREATE TABLE {schema}."state_dst" (
    "id" integer,
    "label" text,
    "changed_at" timestamp without time zone,
    PRIMARY KEY ("id")
);
'''
    cli("generate_ddl", "--id", "out", directory=directory, error="pg2oracle")
    assert inventory() == before


@contextmanager
def prepared():
    """Создаёт изолированные объекты до регистрации, удаляет только свои фикстуры."""
    assert not pg("""
        SELECT 1 FROM etl.table_config WHERE id='r87_new'
        UNION ALL SELECT 1 FROM etl.table_state WHERE id IN ('r87_new','in_history_diff','in_history_generation')
        UNION ALL SELECT 1 FROM etl.row_state WHERE id IN ('r87_new','in_history_diff','in_history_generation')
        UNION ALL SELECT 1 FROM etl.run_log WHERE id IN ('r87_new','in_history_diff','in_history_generation')
        UNION ALL SELECT 1 FROM :"app".history_diff_dst
        UNION ALL SELECT 1 FROM :"app".history_generation_dst
        LIMIT 1;
    """)
    reader = execute("oracle", "printenv", "LAB_READER")
    assert re.fullmatch("[A-Z][A-Z0-9_]{0,29}", reader)
    oracle_admin("create table r87_src (id number(9), label varchar2(30), changed_at timestamp);")
    try:
        oracle_admin(f"""
            grant select on r87_src to {reader};
            insert into r87_src values (1,'fern',timestamp '2026-01-02 00:00:00');
            insert into r87_src values (2,null,timestamp '2026-01-03 00:00:00');
            commit;
        """)
        pg(r"""
            BEGIN;
            SET LOCAL ROLE :"owner";
            SELECT option_value AS ora FROM pg_foreign_table, pg_options_to_table(ftoptions)
            WHERE ftrelid=format('%I.state_src', :'src')::regclass AND option_name='schema' \gset
            CREATE FOREIGN TABLE :"src".r87_src (id int, label text, changed_at timestamp)
                SERVER :"rs" OPTIONS (schema :'ora', table 'R87_SRC');
            SET LOCAL ROLE :"app_owner";
            CREATE TABLE :"app".r87_dst (id int PRIMARY KEY, label text, changed_at timestamp);
            INSERT INTO :"app".r87_dst VALUES (1,'old','2026-01-01');
            GRANT SELECT, INSERT, UPDATE ON :"app".r87_dst TO :"owner";
            COMMIT;
        """)
        try:
            yield
        finally:
            pg("""
                BEGIN;
                DELETE FROM etl.run_log WHERE id IN ('r87_new','in_history_diff','in_history_generation');
                DELETE FROM etl.row_state WHERE id IN ('r87_new','in_history_diff','in_history_generation');
                DELETE FROM etl.table_state WHERE id IN ('r87_new','in_history_diff','in_history_generation');
                DELETE FROM etl.table_config WHERE id='r87_new';
                DELETE FROM :"app".history_diff_dst;
                DELETE FROM :"app".history_generation_dst;
                DROP TABLE :"app".r87_dst;
                DROP FOREIGN TABLE :"src".r87_src;
                COMMIT;
            """)
    finally:
        oracle_admin("drop table r87_src purge;")


def load_new(runner):
    """Фиксирует один CALL от runner и независимо проверяет данные, состояние и журнал."""
    last = last_run_id()
    password = execute("postgres", "printenv", "RUNNER_PASS")
    with closing(psycopg2.connect("", user=runner, password=password)) as conn:
        conn.set_session(isolation_level="READ COMMITTED")
        with conn, conn.cursor() as cur:
            cur.execute("SELECT current_user, current_setting('transaction_isolation')")
            assert cur.fetchone() == (runner, "read committed")
            cur.execute("CALL etl.load(%s)", (FLOW,))
    log = check_log(last, FLOW, "State-incremental", "oracle2pg", (1, 1, 0, 0))
    current = state(FLOW)
    assert current["last_run_id"] == log["run_id"] and current["last_load_id"] is None
    assert current["last_watermark"] == "2026-01-03T00:00:00" and current["updated_at"]
    rows = pg('SELECT json_agg(t ORDER BY id) FROM :"app".r87_dst t;')
    assert json.loads(rows) == [dict(id=1, label="fern", changed_at="2026-01-02T00:00:00"),
                                dict(id=2, label=None, changed_at="2026-01-03T00:00:00")]
    assert not pg("SELECT 1 FROM etl.row_state WHERE id='r87_new';")
    print("runner", runner, log, current, rows)


def fill_history():
    """Получает непустые поколения и row_state, не публикуя включённые потоки."""
    for key in ("in_history_diff", "in_history_generation"):
        pg(f"""
            BEGIN ISOLATION LEVEL READ COMMITTED;
            UPDATE etl.table_config SET enabled=true WHERE id='{key}';
            SET LOCAL ROLE :"runner";
            CALL etl.load('{key}');
            RESET ROLE;
            UPDATE etl.table_config SET enabled=false WHERE id='{key}';
            COMMIT;
        """)
        current = state(key)
        assert current["last_load_id"] == 1
        print(key, current)
    assert pg("SELECT count(*) FROM etl.row_state WHERE id='in_history_diff';") == "2"
    assert pg('SELECT count(*) FROM :"app".history_generation_dst WHERE load_id=1;') == "2"


def contents():
    """Снимает также независимую пару, каталог и xmin конфигурации."""
    return inventory() | {"new": pg("""
        SELECT jsonb_agg(t ORDER BY id) FROM :"app".r87_dst t;
        SET ROLE :"owner";
        SELECT jsonb_agg(t ORDER BY id) FROM :"src".r87_src t;
    """)}


def connect_flow(directory, names, setup):
    """Добавляет только YAML, проверяет повтор, запрет смены источника и оба init."""
    baseline = configs()
    assert FLOW not in baseline and FLOW not in {f.table.id for f in load_config("dev", config_dir=directory)}
    path = directory / "integrations.base.yaml"
    row = dict(id=FLOW, direction="oracle2pg", source=f"{names[1]}.r87_src",
               target=f"{names[0]}.r87_dst", profile="State-incremental",
               key_cols=["id"], watermark_col="changed_at", enabled=True,
               schedule="0 9 * * *", timezone="UTC", postgres_conn_id="lab")
    original = path.read_text(encoding="utf-8")
    path.write_text(original + "\n" + yaml.safe_dump([row]), encoding="utf-8")
    before = contents()
    single = ["--id", FLOW]
    cli("check", "--offline", *single, directory=directory)
    preview = cli("apply_config", "--dry-run", *single, directory=directory)
    assert "r87_new — новый" in preview and contents() == before
    applied = cli("apply_config", *single, directory=directory)
    assert applied.splitlines()[1:] == preview.splitlines()[1:]
    cli("check", *single, directory=directory)
    after = configs()
    assert after.keys() - baseline.keys() == {FLOW} and all(after[k] == v for k, v in baseline.items())
    registered_pair = contents()
    # Измениться могли только записи конфигурации и их xmin в снимке каталога.
    assert all(registered_pair[k] == v for k, v in before.items()
               if k not in ("etl.table_config", "objects"))
    assert state(FLOW) is None
    load_new(names[-1])
    fill_history()
    filled = contents()
    assert cli("apply_config", directory=directory).count("без изменений") == 13
    assert contents() == filled
    path.write_text(original + "\n" + yaml.safe_dump([row | dict(source=f"{names[1]}.state_src")]),
                    encoding="utf-8")
    cli("apply_config", directory=directory, error="нельзя менять source")
    assert contents() == filled
    initialize(setup)
    assert contents() == filled
    print("repeat, incompatible change and init preserved data, config, states, log and catalog")


def code():
    """Возвращает контрольные суммы модулей CLI и файлов ядра."""
    return {p.name: sha256(p.read_bytes()).hexdigest()
            for pattern in ("sql/*.sql", "scripts/*.py") for p in (ROOT / "etl").glob(pattern)}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--xe", action="store_true")
    xe = parser.parse_args().xe
    names = lab_names(xe)
    before, hashes = saved(), code()
    with TemporaryDirectory() as temp:
        directory = Path(temp) / "config"
        shutil.copytree(CONFIG, directory)
        demo(directory, names)
        with prepared():
            connect_flow(directory, names, "/container-entrypoint-initdb.d" if xe else "/opt/oracle/scripts/setup")
    after = saved()
    seq = before.pop("sequence"), after.pop("sequence")
    last, called = seq[0].split("|")
    assert seq[1] == f"{int(last) + (3 if called == 't' else 2)}|t", seq
    assert before == after and hashes == code()
    print("fixtures restored, SQL and CLI unchanged, sequence", seq)


if __name__ == "__main__":
    main()
