"""Сверка State-профилей на выделенной копии. Заменяет case_src, keyed_dst и состояния case."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import json
import re

from concurrency import wait_for_target
from fixtures import oracle_audit, seed_case, seed_rows
from incremental import target
from lab import oracle, pg, prepare, state
from load_trace import TRACE, nodes, traced_pg
from relations import session


RECENT = (datetime.now(timezone.utc) - timedelta(hours=2)).strftime("%Y-%m-%d %H:%M:%S")
OLD = "2001-01-01 00:00:00"
FUTURE = "2099-01-01 00:00:00"
ROWS = [(1, 1, "unchanged", OLD), (1, 2, "new", RECENT), (2, 2, "insert", RECENT)]


def seed():
    """Два пропавших ключа внутри периода, три за его пределами. Один ключ есть только вне дельты."""
    rows = [(1, 1, "unchanged", RECENT), (1, 2, "old", OLD), (2, 1, "gone", RECENT),
            (2, 3, "gone", RECENT), (3, 1, "null", None), (3, 2, "old", OLD), (3, 3, "future", FUTURE)]
    values = []
    for region, key, label, stamp in rows:
        value = f"timestamp '{stamp}'" if stamp else "NULL"
        values.append(f"({region}, {key}, '{label}', {value})")
    pg(f"""
        BEGIN;
        DELETE FROM :"app".keyed_dst;
        INSERT INTO :"app".keyed_dst(region_id,id,label,changed_at) VALUES {','.join(values)};
        DELETE FROM etl.table_state WHERE id IN ('in_case','out_case','in_case_full','out_case_full');
        INSERT INTO etl.table_state(id,last_watermark)
        VALUES ('in_case','2020-01-01'), ('out_case','2020-01-01');
        COMMIT;
    """)
    oracle("delete from keyed_dst;\n" + "\n".join(
        f"insert into keyed_dst(region_id,id,label,changed_at) values {v};" for v in values) + "\ncommit;")


def attempt(flow, mode, *, calendar=False, peers=False, setup="", override="", trace=False, rollback=False,
            inspect_sql=""):
    """Изолирует регистрацию только на время транзакции, восстанавливает соседей и привязки."""
    prefix = flow.split("_")[0]
    ids = f"'{prefix}_case','{prefix}_case_full','{prefix}_peer'"
    period = ""
    if mode == "by_key_period":
        kind = "calendar_month" if calendar else "rolling"
        period = f""",delete_check_col='changed_at', delete_check_interval='2 months',
                     delete_check_period_mode='{kind}'"""
    remove = "" if peers else f"DELETE FROM etl.table_config WHERE id IN ({ids}) AND id<>'{flow}';"
    return f"""
        BEGIN;
        CREATE TEMP TABLE saved ON COMMIT DROP AS SELECT * FROM etl.table_config WHERE id IN ({ids});
        CREATE TEMP TABLE bindings ON COMMIT DROP AS SELECT * FROM etl.oracle_bindings WHERE id IN ({ids});
        {remove}
        GRANT DELETE ON :"app".keyed_dst TO :"owner";
        UPDATE etl.table_config SET enabled=true,delete_check_mode='{mode}'{period} WHERE id='{flow}';
        {setup}
        {TRACE if trace else ""}
        SET LOCAL ROLE :"runner";
        CALL etl.load('{flow}'{override});
        RESET ROLE;
        SELECT inserted,updated,deleted,new_versions,status FROM etl.run_log r
        JOIN etl.table_state s ON r.run_id=s.last_run_id AND r.id=s.id WHERE r.id='{flow}';
        {inspect_sql}
        DELETE FROM etl.table_config WHERE id IN ({ids});
        INSERT INTO etl.table_config TABLE saved;
        INSERT INTO etl.oracle_bindings TABLE bindings;
        REVOKE DELETE ON :"app".keyed_dst FROM :"owner";
        {"ROLLBACK" if rollback else "COMMIT"};
    """


def run(flow, mode, counts, **options):
    """Проверяет счётчики конкретной попытки и возвращает фактические ключи и метки приёмника."""
    sql = attempt(flow, mode, **options)
    result = pg(sql)
    assert result == "|".join(map(str, (*counts, 0, "ok"))), (result, counts)
    rows, _ = target(flow.removesuffix("_full"))
    assert len(set(r[:2] for r in rows)) == len(rows)
    print(flow, mode, state(flow)["last_run_id"], result)
    return {r[:2]: r[2] for r in rows}


def matrix():
    """12 сочетаний, повтор, пустая дельта и пустой снимок при наличии строк в приёмнике."""
    for suffix in ("", "_full"):
        for mode, deleted in (("none", 0), ("by_key_full", 5), ("by_key_period", 2)):
            seed_rows(ROWS)
            seed()
            expected = {(1, 1): "unchanged", (1, 2): "new", (2, 2): "insert"}
            if mode != "by_key_full":
                expected.update({(3, 1): "null", (3, 2): "old", (3, 3): "future"})
            if mode == "none":
                expected.update({(2, 1): "gone", (2, 3): "gone"})
            for prefix in ("in", "out"):
                flow = prefix + "_case" + suffix
                options = dict(calendar=bool(suffix))
                counts = (1, 2 if suffix else 1, deleted)
                if prefix == "out":
                    with oracle_audit("keyed_dst") as audit:
                        actual = run(flow, mode, counts, **options)
                        audit(inserted=sum(counts[:2]), deleted=sum(counts[1:]))
                else:
                    actual = run(flow, mode, counts, **options)
                assert actual == expected, (actual, expected)
                assert run(flow, mode, (0, 0, 0), **options) == expected
            seed_case("empty")
            for prefix in ("in", "out"):
                flow = prefix + "_case" + suffix
                old = state(flow)["last_watermark"]
                keep = dict(expected)
                if mode == "by_key_full":
                    keep.clear()
                if mode == "by_key_period":
                    for key in [(1, 2), (2, 2)] + ([] if suffix else [(1, 1)]):
                        del keep[key]
                assert run(flow, mode, (0, 0, len(expected)-len(keep)), calendar=bool(suffix)) == keep
                assert state(flow)["last_watermark"] == old
            if mode != "none":
                seed_rows([(1, 2, "return", FUTURE)])
                for prefix in ("in", "out"):
                    flow = prefix + "_case" + suffix
                    assert run(flow, mode, (1, 0, 0)) == keep | {(1, 2): "return"}


def guards():
    """Неверная конфигурация, ошибка записи после DELETE и повторная проверка из другой сессии."""
    seed()
    seed_case("error")
    for flow in ("in_case", "out_case"):
        before = target(flow), state(flow)
        server = "rs" if flow == "in_case" else "ws"
        isolation = f"""ALTER SERVER :"{server}" OPTIONS (ADD isolation_level 'read_committed');"""
        for message, options in (
            ("отдельного приёмника", dict(peers=True)),
            ("единый снимок", dict(setup=isolation)),
            ("DELETE без RLS", dict(setup='REVOKE DELETE ON :"app".keyed_dst FROM :"owner";')
             if flow == "in_case" else dict(setup='REVOKE DELETE ON :"dst".keyed_dst FROM :"owner";')),
            ("при регистрации", dict(override=",p_delete_check=>'by_key_full'")),
            ("delete_check_col", dict(setup=f"UPDATE etl.table_config SET delete_check_col='id' WHERE id='{flow}';")),
            ("положительный", dict(setup=f"UPDATE etl.table_config SET delete_check_interval='0 days' WHERE id='{flow}';")),
            ("check constraint" if flow == "in_case" else "ORA-02290", {}),
        ):
            error = pg(attempt(flow, "by_key_period", **options), failure=True)
            assert message in error, error
            assert (target(flow), state(flow)) == before
        print(flow, "rollback OK")

    alias = """
        SET LOCAL ROLE :"owner";
        CREATE FOREIGN TABLE :"dst".other_name (id int OPTIONS (key 'true'))
            SERVER :"ws" OPTIONS (schema :'ora', table 'KEYED_DST');
        INSERT INTO etl.table_config (id,enabled,direction,profile,source,target,load_mode,write_mode,delete_check_mode)
            VALUES ('out_alias',false,'pg2oracle','State-replace',format('%I.case_src', :'app')::regclass,
                    format('%I.other_name', :'dst')::regclass,'full','replace','none');
        SELECT etl.confirm_oracle_target('out_alias',format('%I.other_name', :'dst')::regclass,
                                         :'ws', :'ora', 'KEYED_DST');
        RESET ROLE;
    """
    before = target("out_case"), state("out_case")
    error = pg(attempt("out_case", "by_key_full", setup=alias), failure=True)
    assert "общую foreign table для одного назначения Oracle" in error, error
    assert (target("out_case"), state("out_case")) == before
    print("second foreign table on the same Oracle receiver rejected")
    for ddl in (
        'CREATE RULE skip_delete AS ON DELETE TO :"app".keyed_dst DO INSTEAD NOTHING;',
        """CREATE TABLE child(region_id int, id int,
            FOREIGN KEY(region_id, id) REFERENCES :"app".keyed_dst(region_id, id) ON DELETE CASCADE);""",
    ):
        error = pg(attempt("in_case", "by_key_full", setup=ddl, rollback=True), failure=True)
        assert "триггер, правило или каскад DELETE" in error, error
    print("DELETE rule and cascade rejected")


def key_lookup():
    """Проверяет дату в составном ключе, пробу плана при регистрации и имя источника c."""
    seed_case("anchor")
    for style in ("German, MDY", "SQL, YMD"):
        setup = f"""
            DELETE FROM :"app".keyed_dst;
            INSERT INTO :"app".keyed_dst(region_id,id,label,changed_at)
                VALUES (2,1,'anchor',timestamp '2025-02-01 12:05:00');
            ALTER TABLE :"app".keyed_dst ADD UNIQUE (id, changed_at);
            UPDATE etl.table_config SET key_cols=ARRAY['id','changed_at'],delete_check_interval='100 years'
                WHERE id='in_case';
            UPDATE etl.table_state SET last_watermark='2099-01-01' WHERE id='in_case';
            SET LOCAL DateStyle='{style}';
        """
        result = pg(attempt("in_case", "by_key_period", setup=setup, rollback=True))
        assert result == "0|0|0|0|ok", result
    # Локальное вычисление ключа помешает передаче условия в Oracle.
    # Для проверки допуска не нужны ни дельта, ни кандидаты на удаление.
    setup = """
        CREATE VIEW :"filt".local_key WITH (security_invoker=true) AS
            SELECT region_id, hashtext(label) AS id, label, changed_at FROM :"src".case_src;
        GRANT SELECT ON :"filt".local_key TO :"owner";
        UPDATE etl.table_config SET source=format('%I.local_key', :'filt')::regclass WHERE id='in_case';
        SET LOCAL ROLE :"owner";
        SELECT etl.load_columns(c) FROM etl.table_config c WHERE id='in_case';
        RESET ROLE;
    """
    error = pg(attempt("in_case", "by_key_period", setup=setup, rollback=True), failure=True)
    assert "Не подтверждена передача условий" in error, error
    # В real соседние целые 16777216 и 16777217 представлены одним числом.
    # Сверка по округлённому значению пропустила бы ключ, который есть в Oracle.
    seed_rows([(2, 16777217, "wide", OLD)])
    setup = """
        DELETE FROM :"app".keyed_dst;
        ALTER TABLE :"app".keyed_dst ALTER COLUMN id TYPE real;
        ALTER FOREIGN TABLE :"src".case_src ALTER COLUMN id TYPE numeric;
        INSERT INTO :"app".keyed_dst(region_id,id,label,changed_at) VALUES (2,16777217,'wide',current_date);
        UPDATE etl.table_state SET last_watermark='2099-01-01' WHERE id='in_case';
    """
    error = pg(attempt("in_case", "by_key_period", setup=setup, rollback=True), failure=True)
    assert "потери точности ключа" in error, error
    seed_case("empty")
    oracle("delete from keyed_dst;\ncommit;")
    setup = """
        CREATE TABLE :"app".c (LIKE :"app".case_src INCLUDING ALL);
        GRANT SELECT ON :"app".c TO :"owner";
        UPDATE etl.table_config SET source = format('%I.c', :'app')::regclass WHERE id='out_case';
    """
    result = pg(attempt("out_case", "by_key_period", setup=setup, rollback=True))
    assert result == "0|0|0|0|ok", result
    print("timestamp key, local expression and rounding rejected, source named c OK")


def independent_period():
    """Из 501 заказа с текущей датой в цели один существует в источнике с более ранней датой."""
    seed_case("anchor")
    setup = """
        DELETE FROM :"app".keyed_dst;
        ALTER TABLE :"app".keyed_dst ADD COLUMN created_at date, ADD UNIQUE (id);
        CREATE VIEW :"filt".orders_test WITH (security_invoker=true) AS
            SELECT region_id,id,label,changed_at,changed_at::date AS created_at FROM :"src".case_src;
        GRANT SELECT ON :"filt".orders_test TO :"owner";
        INSERT INTO :"app".keyed_dst(region_id,id,changed_at,created_at)
            SELECT 2,n,timestamp '2025-02-01 12:05:00',current_date FROM generate_series(1,501) n;
        UPDATE etl.table_config SET key_cols=ARRAY['id'],delete_check_col='created_at',
            source=format('%I.orders_test', :'filt')::regclass, load_cols=NULL WHERE id='in_case';
        UPDATE etl.table_state SET last_watermark='2099-01-01' WHERE id='in_case';
    """
    result = pg(attempt("in_case", "by_key_period", setup=setup, rollback=True,
                        inspect_sql='SELECT id FROM :"app".keyed_dst;'))
    assert result == "0|0|500|0|ok\n1", result
    print("created_at independent from changed_at, 500 deleted, id 1 preserved")


def concurrent_retention():
    """Вторая сверка после ожидания видит свежий источник. Для retention действует своя дата."""
    seed_rows([(1, 3, "stay", OLD)])
    oid = int(pg("""
        BEGIN;
        CREATE TABLE :"app".check_wait (
            region_id int, id int, label text, changed_at timestamp, purge_on date, PRIMARY KEY(region_id, id)
        );
        GRANT SELECT,INSERT,UPDATE,DELETE ON :"app".check_wait TO :"owner";
        INSERT INTO :"app".check_wait VALUES (1,1,'gone',now() - interval '1 day',current_date),
            (1,2,'old','2001-01-01',current_date - 365), (1,3,'stay',now() - interval '1 day',current_date);
        INSERT INTO etl.table_config(id,profile,source,target,load_mode,write_mode,key_cols,watermark_col,
                                     delete_check_mode,delete_check_col,delete_check_interval,
                                     retention_col,retention_interval)
        SELECT 'check_wait',profile,source,format('%I.check_wait', :'app')::regclass,
            load_mode,write_mode,key_cols,watermark_col,'by_key_period','changed_at','2 months','purge_on','90 days'
        FROM etl.table_config WHERE id='in_case' RETURNING target::oid;
        INSERT INTO etl.table_state(id,last_watermark) VALUES ('check_wait','2020-01-01');
        COMMIT;
    """))
    load = """SET LOCAL ROLE :"runner"; CALL etl.load('check_wait');"""
    remaining = """SELECT array_agg(id ORDER BY id) FROM :"app".check_wait;"""
    try:
        with session() as second, ThreadPoolExecutor(max_workers=1) as pool, session() as first:
            a = int(first("SELECT pg_backend_pid();", fetch=True))
            b = int(second("SELECT pg_backend_pid();", fetch=True))
            first(load)
            pending = pool.submit(second, load)
            wait_for_target(oid, a, b)
            assert pg(remaining) == "{1,2,3}"
            seed_case("empty")
            first("COMMIT;")
            pending.result(timeout=35)
            assert pg(remaining) == "{2,3}"
            second("COMMIT;")
        assert pg(remaining) == "{2}"
        before = state("check_wait")
        assert before["last_watermark"] == "2020-01-01T00:00:00"
        pg("""SET ROLE :"runner"; CALL etl.retention('check_wait');""")
        assert pg(remaining) == "" and state("check_wait") == before
        assert pg("""SELECT inserted, updated, deleted FROM etl.run_log
                     WHERE id='check_wait' ORDER BY run_id DESC LIMIT 2;""") == "0|0|1\n0|0|1"
        print("concurrent loads 1 + 1, retention 1, watermark unchanged")
    finally:
        pg("""
            BEGIN;
            DELETE FROM etl.table_state WHERE id='check_wait';
            DELETE FROM etl.table_config WHERE id='check_wait';
            DROP TABLE :"app".check_wait;
            COMMIT;
        """)


def batches():
    """Проверяет выполненные запросы Oracle для 501 ключа и полную передачу условий."""
    seed_case("empty")
    setup = """
        DELETE FROM :"app".keyed_dst;
        INSERT INTO :"app".keyed_dst(region_id,id,changed_at)
            SELECT 42,n,clock_timestamp() - interval '1 hour' FROM generate_series(1,501) n;
    """
    result, trace = traced_pg(attempt("in_case", "by_key_period", setup=setup, trace=True, rollback=True))
    assert result == "0|0|501|0|ok", result
    queries = []
    for match in re.finditer(r"duration: [\d.]+ ms  plan:\n", trace):
        plan, _ = json.JSONDecoder().raw_decode(trace, match.end())
        if not plan["Query Text"].startswith("INSERT INTO pg_temp.etl_present_"):
            continue
        for node in nodes(plan["Plan"]):
            if node.get("Relation Name") == "case_src" and node.get("Actual Loops"):
                assert "Filter" not in node
                queries.append(node["Oracle query"].split(" WHERE ")[1])
    assert len(queries) == 2, queries
    assert all('"REGION_ID" = 42' in q for q in queries), queries
    ids = [re.findall(r'"ID" = (\d+)', q) for q in queries]
    assert sorted(map(len, ids)) == [1, 500], ids
    assert sorted(int(n) for group in ids for n in group) == list(range(1, 502))
    print("Oracle query: 500 + 1, both key columns OK")


def boundaries():
    """Сравнивает обе границы периода при часовом поясе сеанса, отличном от UTC и Москвы."""
    for mode, start, finish in (
        ("rolling", "2026-10-17 12:00", "2026-12-17 12:00"),
        ("calendar_month", "2026-11-01 00:00", "2026-12-17 15:00"),
    ):
        for typ in ("date", "timestamp", "timestamptz"):
            shift = "1 day" if typ == "date" else "1 microsecond"
            zone = "+03" if mode == "calendar_month" else "+00"
            suffix = zone if typ == "timestamptz" else ""
            result = pg(f"""
                BEGIN;
                SET LOCAL TIME ZONE 'America/Los_Angeles';
                SET LOCAL ROLE :"owner";
                CREATE TEMP TABLE bounds(id int, stamp {typ});
                INSERT INTO bounds VALUES
                  (1, {typ} '{start}{suffix}' - interval '{shift}'), (2, {typ} '{start}{suffix}'),
                  (3, {typ} '{finish}{suffix}'), (4, {typ} '{finish}{suffix}' + interval '{shift}'),
                  (5, NULL);
                DO $$
                DECLARE v_config etl.table_config;
                BEGIN
                    SELECT * INTO STRICT v_config FROM etl.table_config WHERE id='in_case';
                    v_config.target := 'pg_temp.bounds'::regclass;
                    v_config.key_cols := ARRAY['id'];
                    v_config.delete_check_col := 'stamp';
                    v_config.delete_check_mode := 'by_key_period';
                    v_config.delete_check_interval := '2 months';
                    v_config.delete_check_period_mode := '{mode}';
                    CALL etl.stage_delete_candidates(v_config, 1, '2026-12-17 12:00+00');
                END;
                $$;
                SELECT array_agg(id ORDER BY id) FROM pg_temp.etl_candidates_1;
                ROLLBACK;
            """)
            assert result == "{2,3}", (mode, typ, result)
            print(mode, typ, "both boundaries OK")


def filtered():
    """Даже существующий в Oracle ключ вне фильтра считается исчезнувшим. Проверяем пустую дельту."""
    result = pg("""
        BEGIN;
        DELETE FROM etl.table_config WHERE id IN ('in_full','in_versions');
        GRANT DELETE ON :"app".state_dst TO :"owner";
        DELETE FROM :"app".state_dst;
        INSERT INTO :"app".state_dst VALUES (10, 'hidden', now()),(100, 'visible', now());
        UPDATE etl.table_config SET enabled=true,delete_check_mode='by_key_period',
            delete_check_col='changed_at',delete_check_interval='2 months' WHERE id='in_state';
        DELETE FROM etl.table_state WHERE id='in_state';
        INSERT INTO etl.table_state(id,last_watermark) VALUES ('in_state','2099-01-01');
        SET LOCAL ROLE :"runner";
        CALL etl.load('in_state');
        RESET ROLE;
        SELECT array_agg(id ORDER BY id) FROM :"app".state_dst;
        SELECT inserted,updated,deleted,last_watermark FROM etl.run_log r JOIN etl.table_state s
          ON s.id=r.id AND s.last_run_id=r.run_id WHERE r.id='in_state';
        ROLLBACK;
    """)
    assert result == "{100}\n0|0|1|2099-01-01 00:00:00", result
    print("filtered source, empty delta, watermark OK")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--xe", action="store_true")
    prepare(parser.parse_args().xe)
    matrix()
    guards()
    key_lookup()
    independent_period()
    concurrent_retention()
    batches()
    boundaries()
    filtered()
