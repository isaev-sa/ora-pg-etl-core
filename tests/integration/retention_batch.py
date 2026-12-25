"""Р7.2. Прямые вызовы одной порции от runner на выделенном стенде."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
import json

from access import check_contract
from fixtures import seed_case, snapshot
from lab import pg, prepare
from relations import session, wait_for_lock
from retention_fixtures import FLOWS, TABLES, UTC, configure, experiment, seed_target, target_rows


FLOW, PEER = FLOWS
T = datetime(2025, 3, 1, tzinfo=UTC)
TARGET = ':"app".retention_dst'
# 30 суток в UTC не зависят от переходов на летнее время в сессии проверки.
BOUND = "statement_timestamp() - interval '720 hours'"


def saved():
    """Снимок вне проверяемой сессии. Отдельно учитываем неоткатываемый nextval."""
    data = snapshot(TABLES)
    data["sequence"] = pg("SELECT last_value,is_called FROM etl.run_log_run_id_seq;")
    return data


def literal(value):
    """Экранирует возвращённый маркер и ISO-значения для psql."""
    return "NULL" if value is None else "'" + str(value).replace("'", "''") + "'"


def call(flow, cutoff, rule=None):
    """Один вызов даже для составного результата. Проверяет также DEFAULT p_rule."""
    args = f"{literal(flow)}, {literal(cutoff)}"
    if rule is not None:
        args += ", " + literal(rule)
    return f"""
        SELECT json_build_array(b.p_cutoff AT TIME ZONE 'UTC', b.p_rule, b.p_deleted,
                                b.p_cutoff = {BOUND})
        FROM etl.retention_batch({args}) AS b;
    """


def batch(flow, cutoff, rule, expected, count, *, rollback=False, alternate=False):
    """Сверяет все поля результата, полное содержимое цели, источники и §7."""
    before = saved()
    settings = ("SET LOCAL TimeZone='America/Los_Angeles'; SET LOCAL DateStyle='German, DMY';"
                "SET LOCAL IntervalStyle='iso_8601';" if alternate else
                "SET LOCAL TimeZone='Asia/Tokyo'; SET LOCAL DateStyle='ISO, MDY';")
    result = pg(f"""
        BEGIN;
        {settings}
        SET LOCAL ROLE :"runner";
        {call(flow, cutoff, rule)}
        {'ROLLBACK' if rollback else 'COMMIT'};
    """)
    stamp, marker, deleted, automatic = json.loads(result)
    actual = datetime.fromisoformat(stamp).replace(tzinfo=UTC)
    assert automatic if cutoff is None else actual == cutoff, result
    assert marker and (rule is None or marker == rule) and deleted == count, result
    after = saved()
    if not rollback:
        for data in (before, after):
            del data[TARGET]
    assert before == after and target_rows() == expected, result
    return actual, marker


def boundaries():
    """Проверяет независимые порядки ключей, смену настроек сессии и возврат нуля."""
    for flow, column, cutoff, order in [
        (FLOW, "changed_at", T, [0, 1, 2, 3, 4]),
        (PEER, "observed_at", T, [1, 0, 2, 3, 6]),
        (FLOW, "business_date", T, [0, 1, 2, 3, 4]),
        (FLOW, "business_date", T + timedelta(hours=12), [0, 1, 2, 3, 4, 5]),
    ]:
        for name in FLOWS:
            configure(name, column=column, batch=2 if name == flow else 3, enabled=name == flow)
        rows = seed_target(T)
        rule = None
        counts = []
        for offset in range(0, len(order) + 2, 2):
            count = len(order[offset:offset + 2])
            remaining = [row for i, row in enumerate(rows) if i not in order[:offset + 2]]
            cutoff, rule = batch(flow, cutoff, rule, remaining, count, alternate=offset % 4 == 0)
            counts.append(count)
        print(flow, column, cutoff, counts, "remaining", [row[:2] for row in remaining])

    # При лимите 2 перестановка первых двух ключей незаметна.
    configure(FLOW, column="observed_at", batch=1)
    configure(PEER, column="observed_at", enabled=False)
    rows = seed_target(T)
    batch(FLOW, T, None, rows[:1] + rows[2:], 1)
    print("oldest observed_at removed first (1,2)")

    configure(FLOW)
    configure(PEER, enabled=False)
    rows = seed_target(T)
    cutoff, rule = batch(FLOW, None, None, rows, 2, rollback=True, alternate=True)
    batch(FLOW, cutoff, rule, rows[2:], 2)
    seed_target(T, "empty")
    batch(FLOW, None, None, [], 0)
    print("statement cutoff UTC, rollback, retry, empty OK", cutoff)


def change(assignments, flow=FLOW):
    """Возвращает SQL для пробы. Транзакцией и восстановлением управляет вызывающий код."""
    return f"UPDATE etl.table_config SET {assignments} WHERE id='{flow}';"


def after_wait():
    """Меняет настройку после выбора OID, пока первый батч ждёт ключ цели."""
    oid = int(pg(f"SELECT target::oid FROM etl.table_config WHERE id='{FLOW}';"))
    rows = seed_target(T)
    sql = """SET statement_timeout='30s'; SET ROLE :"runner";""" + call(FLOW, T)
    for update, reason in [
        ("enabled=false", "отключён"),
        ("target=source", "сменил приёмник"),
        ("retention_batch=0", "положительный retention_batch"),
        ("retention_batch=1", None),
    ]:
        before = saved()
        try:
            with ThreadPoolExecutor(max_workers=1) as pool, session() as holding:
                holding(f"DO $$ BEGIN PERFORM pg_advisory_xact_lock(4543564,{oid}); END $$;")
                pid = int(holding("SELECT pg_backend_pid();", fetch=True))
                future = pool.submit(pg, sql, failure=reason is not None)
                wait_for_lock(f"classid=4543564 AND objid={oid} AND objsubid=2 "
                              f"AND {pid}=ANY(pg_blocking_pids(pid))")
                holding(change(update) + "COMMIT;")
                result = future.result()
        finally:
            pg(change(f"enabled=true, target={oid}::regclass, retention_batch=2"))
        after = saved()
        if reason:
            assert f"Поток {FLOW}:" in result and reason in result, result
        else:
            assert json.loads(result)[2] == 1 and target_rows() == rows[1:], result
            for data in (before, after):
                del data[TARGET]
        assert before == after, update
    print("after advisory wait: disabled, changed OID, invalid limit rejected, new limit 1 applied")


def reject(reason, setup="", *, flow=FLOW, cutoff=T, rule=None):
    """Проверяет отказ конкретной операции с контекстом id и откат всей пробы."""
    error = pg(f"""
        BEGIN;
        {setup}
        SET LOCAL ROLE :"runner";
        {call(flow, cutoff, rule)}
        ROLLBACK;
    """, failure=True)
    assert f"Поток {flow}:" in error and reason in error, error


def invalid_rules(rule):
    """Проверяет ограничения явного вызова, в том числе при наличии подлинного маркера."""
    reject("не найден", flow="r72_missing")
    reject("отключён", flow=PEER)
    reject("READ COMMITTED", "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;")
    reject("одна операция", 'SET LOCAL ROLE :"runner";' + call(FLOW, T))
    reject("маркер без порога", cutoff=None, rule=rule)
    for cutoff in ("infinity", "-infinity", "now"):
        reject("недопустимый порог", cutoff=cutoff, rule=rule)
    reject("изменилось правило", rule="fake")
    # Сортировка текстового аргумента не должна менять выбор потока и маркер.
    for flow, token, reason in [
        (FLOW.upper(), None, "не найден"), (FLOW, rule.upper(), "изменилось правило"),
    ]:
        error = pg(f"""
            BEGIN;
            CREATE COLLATION etl.r72_ci (provider=icu, locale='und-u-ks-level2', deterministic=false);
            SET LOCAL ROLE :"runner";
            SELECT b.p_cutoff, b.p_rule, b.p_deleted
            FROM etl.retention_batch('{flow}' COLLATE etl.r72_ci, '{T}', {literal(token)}) AS b;
            ROLLBACK;
        """, failure=True)
        assert f"Поток {flow}:" in error and reason in error, error
    reject("изменилось правило", change("retention_batch=1"), rule=rule)
    reject("изменилось правило", """
        UPDATE etl.table_config SET retention_interval=interval '1 month'
        WHERE id IN ('in_retention','in_retention_full');
    """, rule=rule)
    for values in [
        "direction='pg2oracle'", "profile='History-diff'", "profile='History-generation'",
        "profile='Event-append'", "profile='State-replace'", "load_mode='full'",
        "profile='State-full'", "profile='State-replace', load_mode='full', write_mode='replace'",
        "profile='Event-append', write_mode='append_only'",
        "profile='History-diff', load_mode='full', write_mode='diff_append', delete_check_mode='by_hash'",
        "write_mode='replace'", "delete_check_mode='by_hash'",
    ]:
        reject("State-upsert", change(values))
    for values in [
        "direction='pg2oracle'", "profile='Event-append'", "write_mode='replace'",
        "retention_col=NULL", "retention_interval=NULL", "retention_col='observed_at'",
        "retention_interval=interval '1 month'", "retention_interval=interval '31 days'",
    ]:
        reject("общей цели", change(values, PEER))
    for value in ("NULL", "0", "-1"):
        reject("положительный retention_batch", change(f"retention_batch={value}"))
    for value in ("NULL", "interval '0'", "interval '-1 day'", "interval 'infinity'"):
        reject("положительный retention_interval", change(f"retention_interval={value}"))
    for value in ("NULL", "''"):
        reject("требуются retention_col", change(f"retention_col={value}"))
    clear = change("retention_col=NULL, retention_interval=NULL", PEER)
    # PostgreSQL считает год за 360 дней при сравнении, календарный год длиннее.
    reject("в прошлое", clear + change("retention_interval=interval '-1 year 361 days'"))
    for column in ("missing", "ctid", "Changed_at", "label", "id"):
        reject("недопустимая колонка", clear + change(f"retention_col='{column}'"))
    print("isolation, profiles, axes, shared rules, intervals, limits, columns, cutoff and marker OK")


def invalid_targets(rule):
    """Проверяет локальность, запрет побочных изменений и повторную проверку прав."""
    local = "обычный локальный приёмник"
    for target in ["'etl.run_log'", "'pg_catalog.pg_class'", "format('%I.case_src', :'src')"]:
        reject(local, change(f"target={target}::regclass"))
    for ddl in [
        'CREATE VIEW :"app".other AS SELECT * FROM ' + TARGET,
        'CREATE TABLE :"app".other () INHERITS (' + TARGET + ')',
        'CREATE TABLE :"app".other (changed_at timestamp) PARTITION BY RANGE(changed_at)',
    ]:
        reject(local, ddl + ";" + change("target=format('%I.other', :'app')::regclass"))
    reject(local, f'CREATE TABLE :"app".child () INHERITS ({TARGET});')
    reject("без RLS", f"ALTER TABLE {TARGET} ENABLE ROW LEVEL SECURITY;")
    for privilege in ("SELECT", "DELETE"):
        reject("SELECT и DELETE", f'REVOKE {privilege} ON {TARGET} FROM :"owner";', rule=rule)
    reject("правило или триггер", f"CREATE RULE r AS ON DELETE TO {TARGET} DO INSTEAD NOTHING;")
    reject("правило или триггер", f"""
        CREATE FUNCTION :"app".noop() RETURNS trigger LANGUAGE plpgsql AS
        $$ BEGIN RETURN OLD; END $$;
        CREATE TRIGGER r AFTER DELETE ON {TARGET} FOR EACH ROW EXECUTE FUNCTION :"app".noop();
    """)
    for action in ("CASCADE", "SET NULL", "SET DEFAULT"):
        reject("входящий внешний ключ", f"""
            CREATE TABLE :"app".child (r int, i int, FOREIGN KEY (r,i)
                REFERENCES {TARGET} ON DELETE {action});
            INSERT INTO :"app".child VALUES (1,1);
        """)
    # Старейшая строка (1,1) имеет свежего потомка (2,3), не входящего в порцию.
    reject("входящий внешний ключ", f"""
        ALTER TABLE {TARGET} ADD COLUMN r int, ADD COLUMN i int,
            ADD FOREIGN KEY (r,i) REFERENCES {TARGET} ON DELETE CASCADE;
        UPDATE {TARGET} SET r=1, i=1 WHERE region_id=2 AND id=3;
    """)
    print("locality, inheritance, RLS, privileges, rule, trigger, incoming and self FK OK")


def unusual_names():
    """Проверяет точное экранирование идентификаторов и соседа без срока."""
    table = ':"app"."Odd ""table;--"'
    rename = f'ALTER TABLE {TARGET} RENAME TO "Odd ""table;--";'
    reject("Изменилось локальное имя приёмника", rename)
    output = pg(f"""
        BEGIN;
        {rename}
        UPDATE etl.table_config SET registered_route=etl.flow_route(source,target,direction) WHERE id='{FLOW}';
        ALTER TABLE {table} RENAME changed_at TO "Date ""UTC;--";
        DROP USER MAPPING FOR :"owner" SERVER :"rs";
        {change('retention_col=NULL, retention_interval=NULL', PEER)}
        UPDATE etl.table_config SET retention_col='Date "UTC;--' WHERE id='{FLOW}';
        SET LOCAL ROLE :"runner";
        {call(FLOW, T)}
        RESET ROLE;
        SELECT json_agg(label ORDER BY region_id,id) FROM {table};
        ROLLBACK;
    """)
    record, rows = map(json.loads, output.splitlines())
    assert record[2] == 2 and rows == [r[2] for r in target_rows()[2:]], output
    print("quoted identifiers and unconfigured peer OK")


def main():
    """Проверяет прямой API и восстановление фикстур после отдельных транзакций."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--xe", action="store_true")
    prepare(parser.parse_args().xe)
    check_contract()
    for query in (f"TABLE {TARGET}", "TABLE etl.table_config", "SELECT etl.retention_target(NULL)"):
        assert "permission denied" in pg(f'SET ROLE :"restricted"; {query};', failure=True)
    with experiment() as marker:
        seed_case("anchor")
        pg(f"""
            BEGIN;
            INSERT INTO etl.table_state VALUES ('{marker}','2025-01-01',3,-1,now());
            INSERT INTO etl.row_state VALUES ('{marker}','preserve',1,3);
            CALL etl.log_load_error('{marker}',now(),'error','batch marker');
            COMMIT;
        """)
        boundaries()
        after_wait()
        rows = seed_target(T)
        before = saved()
        _, rule = batch(FLOW, T, None, rows, 2, rollback=True)
        invalid_rules(rule)
        invalid_targets(rule)
        unusual_names()
        assert saved() == before
    print("target, sources, metadata and sequence checked, fixtures restored OK")


if __name__ == "__main__":
    main()
