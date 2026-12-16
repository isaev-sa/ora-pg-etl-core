"""Р5.9. Сценарии 13 и 22. Заменяет case_src и state_dst в обеих БД стенда."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from itertools import product
import json

from fixtures import seed_rows
from lab import check_log, last_run_id, oracle, pg, prepare, state
from relations import session, wait_for_lock


START = "2025-02-01 10:00:00.123456"
FIRST = "2025-02-01 10:05:00.123456"
SECOND = "2025-02-01 10:06:00.123456"
PROFILES = {"case": "State-incremental", "peer": "State-incremental",
            "full": "State-full", "replace": "State-replace"}


def target(prefix):
    """Сверка всех полей в новой сессии, для Oracle напрямую через SQL*Plus."""
    if prefix == "in":
        data = pg("""
            SELECT json_build_array(id,label,to_char(changed_at,'YYYY-MM-DD HH24:MI:SS.US'))
            FROM :"app".state_dst ORDER BY id;
        """)
    else:
        data = oracle("""
            select json_array(id,label,to_char(changed_at,'YYYY-MM-DD HH24:MI:SS.FF6') null on null)
            from state_dst order by id;
        """)
    return [tuple(json.loads(line)) for line in data.splitlines() if line.strip()]


def configure(prefix, names):
    """Создаёт отдельные id с одним OID. Штатные настройки и состояния не изменяет."""
    source, destination = ("src", "app") if prefix == "in" else ("app", "dst")
    direction = "oracle2pg" if prefix == "in" else "pg2oracle"
    values = ",".join(f"('{flow}','{PROFILES[kind]}')" for kind, flow in names.items())
    oid = pg(f"""
        BEGIN;
        INSERT INTO etl.table_config(id,direction,source,target,profile,load_mode,write_mode,
                                     delete_check_mode,key_cols,watermark_col,safety_lag)
        SELECT id,'{direction}',format('%I.case_src', :'{source}')::regclass,
               format('%I.state_dst', :'{destination}')::regclass,profile,
               CASE WHEN profile='State-incremental' THEN 'incremental' ELSE 'full' END,
               CASE WHEN profile='State-replace' THEN 'replace' ELSE 'upsert' END,
               'none',ARRAY['id'],'changed_at',interval '0'
        FROM (VALUES {values}) AS flows(id,profile);
        SET LOCAL ROLE :"owner";
        SELECT etl.confirm_oracle_target(id, format('%I.state_dst', :'dst')::regclass,
                                         :'ws', :'ora', 'STATE_DST')
        FROM (VALUES {values}) AS flows(id,profile)
        WHERE '{direction}'='pg2oracle';
        RESET ROLE;
        INSERT INTO etl.table_state
        SELECT id,timestamp '{START}',35,-1,'2025-01-01'::timestamptz
        FROM (VALUES {values}) AS flows(id,profile);
        SELECT DISTINCT target::oid FROM etl.table_config JOIN (VALUES {values}) flows(id,p) USING(id);
        COMMIT;
    """)
    return direction, int(oid)


def wait_for_target(oid, holder, waiter):
    """Доказательство ожидания B именно за A на двухкомпонентном ключе ETL."""
    key = f"""database=(SELECT oid FROM pg_database WHERE datname=current_database())
              AND classid=4543564 AND objid={oid} AND objsubid=2 AND mode='ExclusiveLock'"""
    wait_for_lock(f"""
        {key} AND pid={waiter} AND {holder}=ANY(pg_blocking_pids(pid))
        AND EXISTS (SELECT FROM pg_locks WHERE locktype='advisory' AND {key}
                    AND pid={holder} AND granted)
    """)


def check_success(last, flow, kind, direction, counts, before, stamp):
    """Проверяет единственный новый ok и всю строку состояния до следующего COMMIT."""
    log = check_log(last, flow, PROFILES[kind], direction, counts)
    after = state(flow)
    assert after["updated_at"] != before["updated_at"]
    assert after == {**before, "last_watermark": stamp.replace(" ", "T"),
                     "last_run_id": log["run_id"], "updated_at": after["updated_at"]}, after
    return log["run_id"]


def experiment(prefix, sequence, first, second, commit):
    """Новые ключи и id для каждого опыта. Одинаковый id нужен только для пробы watermark."""
    names = {kind: f"r59_{prefix}_{sequence}_{kind}" for kind in (first, second)}
    direction, oid = configure(prefix, names)
    try:
        race(prefix, sequence * 10, first, second, names, direction, oid, commit)
    finally:
        ids = ",".join(f"'{flow}'" for flow in names.values())
        pg(f"""
            BEGIN;
            DELETE FROM etl.table_state WHERE id IN ({ids});
            DELETE FROM etl.table_config WHERE id IN ({ids});
            COMMIT;
        """)


def race(prefix, key, first, second, names, direction, oid, commit):
    """Удерживает A и B после CALL. Снимки наблюдателя отделяют результаты двух транзакций."""
    a, b = names[first], names[second]
    initial = [(key, "old", START), (key + 9, "outside", START)]
    if prefix == "in":
        pg(f"""
            BEGIN;
            DELETE FROM :"app".state_dst;
            INSERT INTO :"app".state_dst VALUES ({key},'old','{START}'),({key+9},'outside','{START}');
            COMMIT;
        """)
    else:
        oracle(f"""
            delete from state_dst;
            insert into state_dst values ({key},'old',timestamp '{START}');
            insert into state_dst values ({key+9},'outside',timestamp '{START}');
            commit;
        """)
    assert target(prefix) == initial
    seed_rows([(1, key, "A", FIRST), (1, key + 1, "shared", FIRST)])
    before_a, before_b, last = state(a), state(b), last_run_id()
    counts_a = (2, 0, 2, 0) if first == "replace" else (1, 1, 0, 0)
    mark_a = FIRST if first == "case" else START
    # Права на DELETE нужны только для локальной замены в A. Выдача и отзыв
    # входят в одну транзакцию, другие сеансы не увидят расширения прав.
    grant = prefix == "in" and first == "replace"
    with session() as waiting, ThreadPoolExecutor(max_workers=1) as pool, session() as holding:
        pid_a = int(holding("SELECT pg_backend_pid();", fetch=True))
        pid_b = int(waiting("SELECT pg_backend_pid();", fetch=True))
        if grant:
            holding('GRANT DELETE ON :"app".state_dst TO :"owner";')
        holding(f"""SET LOCAL ROLE :"runner"; CALL etl.load('{a}'); RESET ROLE;""")
        private = json.loads(holding(f"""
            SELECT json_build_array(run_id,status,inserted,updated,deleted,new_versions,last_watermark)
            FROM etl.run_log r JOIN etl.table_state s USING(id)
            WHERE id='{a}' AND run_id=last_run_id AND run_id>{last};
        """, fetch=True))
        assert private[1:] == ["ok", *counts_a, mark_a.replace(" ", "T")], private
        if grant:
            holding('REVOKE DELETE ON :"app".state_dst FROM :"owner";')
        pending = pool.submit(waiting, f"""SET LOCAL ROLE :"runner"; CALL etl.load('{b}');""")
        wait_for_target(oid, pid_a, pid_b)
        assert last_run_id() == last and state(a) == before_a and target(prefix) == initial
        # C меняет источник только после появления ожидающего PID. При нулевом
        # лаге поздняя строка на границе отличает свежую метку A от старой.
        seed_rows([(1, key + 1, "C", SECOND), (1, key + 2, "boundary", FIRST)])
        wait_for_target(oid, pid_a, pid_b)
        holding("COMMIT;" if commit else "ROLLBACK;")
        pending.result(timeout=35)

        # B ещё не зафиксирован. Для отката A проверяем и отсутствие её ok,
        # и сохранность всех полей состояния, включая updated_at.
        expected = {row[0]: row for row in initial}
        if commit:
            last = check_success(last, a, first, direction, counts_a, before_a, mark_a)
            assert last == private[0]
            if first == "replace":
                expected.clear()
            expected[key] = (key, "A", FIRST)
            expected[key + 1] = (key + 1, "shared", FIRST)
        else:
            assert last_run_id() == last and state(a) == before_a
        assert target(prefix) == sorted(expected.values())
        after_a = state(a)
        if a != b:
            assert state(b) == before_b
        waiting("COMMIT;")

    expected[key + 1] = (key + 1, "C", SECOND)
    if commit and a == b:
        counts_b = (0, 1, 0, 0)
    else:
        expected[key + 2] = (key + 2, "boundary", FIRST)
        counts_b = (1, 1, 0, 0) if commit else (2, 0, 0, 0)
    mark_b = START if second == "full" else SECOND
    run = check_success(last, b, second, direction, counts_b, after_a if a == b else before_b, mark_b)
    if a != b:
        assert state(a) == after_a
    rows = target(prefix)
    assert rows == sorted(expected.values()), rows
    print(direction, "OID", oid, "PID", pid_a, pid_b, a, private[0], counts_a,
          "COMMIT" if commit else "ROLLBACK", b, run, counts_b, rows)


def check_concurrency():
    """Повторяет матрицу с независимыми данными, сохраняя настройки стенда."""
    config = "SELECT to_jsonb(c) FROM etl.table_config c ORDER BY id; TABLE etl.table_state ORDER BY id;"
    saved = pg(config)
    no_delete = """SELECT has_table_privilege(:'owner',format('%I.state_dst', :'app'),'DELETE');"""
    assert pg(no_delete) == "f"
    pairs = [("case", "peer"), ("case", "full"), ("replace", "peer"), ("case", "case")]
    try:
        for i, (prefix, pair, commit) in enumerate(product(("in", "out"), pairs, (True, False)), 1):
            for offset in (0, 100):
                experiment(prefix, i + offset, *pair, commit)
        assert pg(config) == saved and pg(no_delete) == "f"
    finally:
        seed_rows([])


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--xe", action="store_true")
    prepare(parser.parse_args().xe)
    check_concurrency()
