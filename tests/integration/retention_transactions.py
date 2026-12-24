"""Р7.4. Конкуренция и частичная фиксация retention на отдельном стенде."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import datetime, timedelta
import json
from tempfile import TemporaryFile
from time import monotonic, sleep

from access import check_detection
from concurrency import wait_for_target
from fixtures import seed_rows
from lab import initialize, pg, prepare
from relations import session
from retention import failures, hold_row, threshold
from retention_batch import (
    FLOW, PEER, T, TARGET, batch, call, change, invalid_rules, invalid_targets, saved,
)
from retention_calendar import MONTH, YEAR, configure_pair, invalid_rules as invalid_calendar
from retention_fixtures import check_permissions, experiment, seed_target


IDS = f"('{FLOW}','{PEER}')"
OTHER = ':"app".r74_copy'
CALL = f"CALL etl.retention('{FLOW}');"
LOAD = f"""SET LOCAL ROLE :"runner"; CALL etl.load('{PEER}'); RESET ROLE;"""
COUNTERS = ("inserted", "updated", "deleted", "new_versions")
SNAPSHOT = f"""
    SELECT jsonb_build_object(
        'rows', (SELECT jsonb_agg(to_jsonb(t) ORDER BY region_id,id) FROM {TARGET} t),
        'other', (SELECT jsonb_agg(to_jsonb(t) ORDER BY region_id,id) FROM {OTHER} t),
        'config', (SELECT jsonb_object_agg(id,c) FROM etl.table_config c),
        'state', (SELECT jsonb_object_agg(id,s) FROM etl.table_state s),
        'seen', (SELECT jsonb_agg(r ORDER BY id,row_hash) FROM etl.row_state r),
        'log', (SELECT jsonb_agg(l ORDER BY run_id) FROM etl.run_log l),
        'seq', (SELECT jsonb_build_array(last_value,is_called) FROM etl.run_log_run_id_seq));
"""


def read(send=None):
    """Получает согласованный снимок одной командой у писателя или независимого читателя."""
    result = json.loads(send(SNAPSHOT, fetch=True) if send else pg("SET statement_timeout='5s';" + SNAPSHOT))
    for key in ("rows", "other", "log"):
        result[key] = result[key] or []
    result["state"] = result["state"] or {}
    return result


def check(expected, send=None):
    """Сверяет все поля, включая прежние попытки и неоткатываемую последовательность."""
    actual = read(send)
    for key, value in expected.items():
        assert actual[key] == value, (key, actual[key], value)


def verify_load(before, after, flow, rows, counts, mark=None):
    """Разрешает изменения только одного успешного запуска и его состояния."""
    log = after["log"][-1]
    number, called = before["seq"]
    run = number + int(called)
    assert tuple(log[key] for key in COUNTERS) == counts, log
    assert (log["id"], log["run_id"], log["direction"], log["profile"], log["status"], log["error"]) == (
        flow, run, "oracle2pg", "State-full" if flow == PEER else "State-incremental", "ok", None
    ), log
    previous = before["state"].get(flow, {})
    updated = after["state"][flow]["updated_at"]
    assert updated != previous.get("updated_at")
    start, end = (datetime.fromisoformat(log[k]) for k in ("started_at", "finished_at"))
    assert start <= datetime.fromisoformat(updated) <= end, log
    state = dict(id=flow, last_run_id=run, last_load_id=previous.get("last_load_id"),
                 last_watermark=mark or previous.get("last_watermark"), updated_at=updated)
    expected = dict(before, rows=rows, seq=[run, True], log=before["log"] + [log],
                    state={**before["state"], flow: state})
    assert after == expected, (after, expected)
    print("load", flow, run, counts, state, rows)


def pid(send):
    """Возвращает PID закреплённого соединения psql."""
    return int(send("SELECT pg_backend_pid();", fetch=True))


def key(oid):
    """Формирует управляющий захват того же двухкомпонентного ключа, что у ядра."""
    return f"DO $$ BEGIN PERFORM pg_current_xact_id(), pg_advisory_xact_lock(4543564,{oid}); END $$;"


def waiting(oid, holder, waiter):
    """Проверяет обе стороны ожидания и возвращает время начала ожидающей команды."""
    wait_for_target(oid, holder, waiter)
    start, xid = pg(f"""
        SELECT query_start,(SELECT backend_xid FROM pg_stat_activity WHERE pid={holder})
        FROM pg_stat_activity WHERE pid={waiter} AND state='active' AND datname=current_database();
    """).split("|")
    print("key", oid, "holder", holder, "xid", xid, "waiter", waiter, start)
    return datetime.fromisoformat(start)


def row_wait(oid, holder, runner):
    """Связывает незавершённый DELETE с XID держателя строки и выданным ключом ETL."""
    deadline = monotonic() + 15
    while monotonic() < deadline:
        result = pg(f"""
            SELECT a.backend_xid,l.transactionid FROM pg_stat_activity a
            JOIN pg_locks l ON l.pid=a.pid AND l.locktype='transactionid' AND NOT l.granted
            JOIN pg_stat_activity h ON h.backend_xid=l.transactionid AND h.pid={holder}
            JOIN pg_locks k ON k.pid=a.pid AND k.locktype='advisory' AND k.granted
                AND k.database=a.datid AND k.classid=4543564 AND k.objid={oid}
                AND k.objsubid=2 AND k.mode='ExclusiveLock'
            WHERE a.pid={runner} AND {holder}=ANY(pg_blocking_pids(a.pid))
              AND a.datname=current_database() AND a.datid=h.datid;
        """)
        if result:
            xid, blocker = map(int, result.split("|"))
            print("row", runner, xid, "blocked by", holder, blocker)
            return xid
        sleep(0.1)
    raise AssertionError((oid, holder, runner))


@contextmanager
def procedure():
    """Открывает отдельный autocommit-сеанс runner. Сохраняет SQLSTATE и текст отказа."""
    with TemporaryFile() as errors, session(autocommit=True, stderr=errors) as send:
        send(r"\connect - :runner_login")
        send("SET statement_timeout='30s';")
        runner = int(send("SELECT pg_backend_pid() WHERE current_user=:'runner_login';", fetch=True))
        send(r"\set ON_ERROR_STOP off")

        def run(reason=None, code="P0001"):
            status = send(CALL + "\n" + r"\echo :SQLSTATE", fetch=True)
            errors.seek(0)
            message = errors.read().decode()
            if reason:
                assert status == code and f"Поток {FLOW}: {reason}" in message, (status, message)
                print(status, message.splitlines()[0])
            else:
                assert status == "00000", message

        yield runner, run


def row(i, label, stamp):
    """Полная проекция контрольной строки после upsert из case_src."""
    return dict(region_id=1, id=i, label=label, changed_at=stamp, business_date=None, observed_at=None)


OLD = [row(i, f"old{i}", f"2001-01-0{i}T00:00:00") for i in range(1, 6)]
KEEP = row(9, "keep", None)
FRESH = [row(1, "changed", "2099-01-01T00:00:00"), row(6, "added", "2099-01-02T00:00:00")]


def source(rows):
    """Фиксирует снимок Oracle через SQL*Plus до освобождения ключа."""
    seed_rows([(1, r["id"], r["label"], r["changed_at"].replace("T", " ")) for r in rows])


def reset():
    """Готовит пять старых строк, NULL и независимую заполненную копию."""
    configure_pair("rolling", "30 days")
    pg(f"""
        BEGIN;
        {change('enabled=true', PEER)}
        TRUNCATE {TARGET}, {OTHER};
        INSERT INTO {TARGET} SELECT 1,i,'old'||i,date '2001-01-01'+(i-1) FROM generate_series(1,5) i;
        INSERT INTO {TARGET} VALUES (1,9,'keep');
        INSERT INTO {OTHER} SELECT * FROM {TARGET};
        COMMIT;
    """)
    before = read()
    assert before["rows"] == before["other"] == OLD + [KEEP]
    return before


def direct(send):
    """Оставляет ровно одну порцию открытой для наблюдения другими сессиями."""
    send('SET LOCAL ROLE :"runner";')
    cutoff, rule, deleted, automatic = json.loads(send(call(FLOW, None), fetch=True))
    assert rule and deleted == 2 and automatic, (cutoff, rule, deleted)
    send("RESET ROLE;")
    print("direct", cutoff, deleted)


def races(oid, finish):
    """Меняет возраст строки до очистки и снимок Oracle после начала ожидания загрузки."""
    commit = finish == "COMMIT;"
    print("load first", finish)
    before = reset()
    source(FRESH)
    with procedure() as (runner, run), ThreadPoolExecutor() as pool, session() as first:
        first(LOAD)
        private = read(first)
        verify_load(before, private, PEER, FRESH[:1] + OLD[1:] + FRESH[1:] + [KEEP], (1, 1, 0, 0))
        pending = pool.submit(run)
        waiting(oid, pid(first), runner)
        visible = dict(before, seq=private["seq"])
        check(visible)
        first(finish)
        pending.result(timeout=35)
    check(dict(private, rows=FRESH + [KEEP]) if commit else dict(visible, rows=[KEEP]))

    print("retention first", finish)
    before = reset()
    source(OLD[:1])
    with session() as second, ThreadPoolExecutor() as pool, session() as first:
        a, b = pid(first), pid(second)
        direct(first)
        partial = dict(before, rows=OLD[2:] + [KEEP])
        check(partial, first)
        pending = pool.submit(second, LOAD)
        waiting(oid, a, b)
        check(before)
        source(FRESH)
        waiting(oid, a, b)
        check(before)
        first(finish)
        pending.result(timeout=35)
        visible = partial if commit else before
        private = read(second)
        rows = FRESH[:1] + OLD[2 if commit else 1:] + FRESH[1:] + [KEEP]
        verify_load(visible, private, PEER, rows, (2, 0, 0, 0) if commit else (1, 1, 0, 0))
        check(dict(visible, seq=private["seq"]))
        print("waiting load xid", second("SELECT pg_current_xact_id();", fetch=True))
        second("COMMIT;")
    check(private)


def timestamp(value):
    """Повторяет запись ISO в jsonb PostgreSQL без конечных нулей дробной части."""
    if value is None:
        return None
    result = value.isoformat()
    if value.microsecond:
        result = result.replace(f".{value.microsecond:06d}", f".{value.microsecond:06d}".rstrip("0"))
    return result


def boundary_rows(cutoff):
    """Преобразует проверенную фикстуру Р7.1 в представление jsonb снимка."""
    rows = seed_target(cutoff, local_zone=cutoff.tzinfo)
    return [dict(region_id=r, id=i, label=label, changed_at=timestamp(stamp),
                 business_date=day and day.isoformat(), observed_at=timestamp(instant))
            for r, i, label, stamp, day, instant in rows]


def portions(oid, mode, term):
    """Удерживает каждую непустую порцию и пропускает соседний батч между первыми двумя."""
    reset()
    configure_pair(mode, term)
    pg(change("enabled=true", PEER))
    before = read()
    with procedure() as (runner, run), ThreadPoolExecutor() as pool, session() as gate, \
            session() as first, session() as second, session() as third:
        gate(key(oid))
        control = pid(gate)
        pending = pool.submit(run)
        start = waiting(oid, control, runner)
        cutoff = threshold(start, mode)
        rows = boundary_rows(cutoff)
        print(mode, "T", cutoff, rows)
        blockers = [hold_row(send, (1, i)) for send, i in ((first, 2), (second, 4), (third, 5))]
        check(dict(before, rows=rows))
        gate("COMMIT;")
        xids = [row_wait(oid, blockers[0], runner)]
        check(dict(before, rows=rows))

        # Соседу задаём ранний допустимый T. Его нулевой результат сохраняет
        # все пять кандидатов исходного опыта для проверки порций 2/2/1.
        gate('BEGIN; DO $$ BEGIN PERFORM pg_current_xact_id(); END $$; SET LOCAL ROLE :"runner";')
        queued = pool.submit(gate, call(PEER, T.replace(year=2000)), fetch=True)
        waiting(oid, runner, control)
        first("COMMIT;")
        stamp, rule, deleted, _ = json.loads(queued.result(timeout=35))
        assert stamp == "2000-03-01T00:00:00" and rule and deleted == 0
        waiting(oid, control, runner)
        check(dict(before, rows=rows[2:]))
        gate("COMMIT;")
        xids.append(row_wait(oid, blockers[1], runner))
        check(dict(before, rows=rows[2:]))
        second("COMMIT;")
        xids.append(row_wait(oid, blockers[2], runner))
        check(dict(before, rows=rows[4:]))
        assert len(set(xids)) == 3, xids
        queued = pool.submit(gate, "BEGIN;" + key(oid))
        waiting(oid, runner, control)
        third("COMMIT;")
        queued.result(timeout=35)
        waiting(oid, control, runner)
        check(dict(before, rows=rows[5:]))
        gate("COMMIT;")
        pending.result(timeout=35)
    check(dict(before, rows=rows[5:]))
    print(mode, "2/2/1/0", xids)


def failure(oid):
    """Проверяет SQLSTATE немедленного FK, остаток после ошибки и новую границу повтора."""
    before = reset()
    with procedure() as (runner, run), ThreadPoolExecutor() as pool, session() as gate:
        gate(key(oid))
        pending = pool.submit(run, 'update or delete on table "retention_dst" violates foreign key '
                                   'constraint "r74_fk" on table "r74_ref"', "23503")
        cutoff = threshold(waiting(oid, pid(gate), runner), "rolling")
        rows = boundary_rows(cutoff)
        pg(f"""
            BEGIN;
            CREATE TABLE :"app".r74_ref (r int, i int, CONSTRAINT r74_fk FOREIGN KEY(r,i)
                REFERENCES {TARGET} ON DELETE NO ACTION NOT DEFERRABLE);
            INSERT INTO :"app".r74_ref VALUES (1,4);
            COMMIT;
        """)
        try:
            check(dict(before, rows=rows))
            gate("COMMIT;")
            pending.result(timeout=35)
            check(dict(before, rows=rows[2:]))
        finally:
            pg('DROP TABLE :"app".r74_ref;')
        gate("BEGIN;" + key(oid))
        pending = pool.submit(run)
        retry = threshold(waiting(oid, pid(gate), runner), "rolling")
        assert cutoff + timedelta(microseconds=1) < retry < cutoff + timedelta(days=90)
        check(dict(before, rows=rows[2:]))
        gate("COMMIT;")
        pending.result(timeout=35)
    check(dict(before, rows=rows[7:]))
    print("FK", cutoff, retry, rows[7:])


def pair(values):
    """Синхронно меняет правило у обоих соседей по OID."""
    return f"UPDATE etl.table_config SET {values} WHERE id IN {IDS};"


def first_wait(oid, new_oid):
    """После первого ожидания действует новая настройка, маркера продолжения ещё нет."""
    changed = "поток удалён, отключён или сменил приёмник"
    for option, reason in [
        ("retention_batch=1", None),
        ("enabled=false", changed),
        (f"target={new_oid}::regclass", changed),
        ("retention_batch=0", "требуется положительный retention_batch"),
    ]:
        print("first wait", option)
        before = reset()
        with procedure() as (runner, run), ThreadPoolExecutor() as pool, session() as gate, session() as lock:
            gate(key(oid))
            pending = pool.submit(run, reason)
            waiting(oid, pid(gate), runner)
            check(before)
            if not reason:
                blocker = hold_row(lock, (1, 2))
            gate(change(option))
            expected = dict(before, config=read(gate)["config"])
            gate("COMMIT;")
            if not reason:
                row_wait(oid, blocker, runner)
                check(dict(expected, rows=OLD[1:] + [KEEP]))
                lock("COMMIT;")
            pending.result(timeout=35)
        check(expected if reason else dict(expected, rows=[KEEP]))
        pg(change(f"target={oid}::regclass"))


def between(oid, new_oid, name, update):
    """Ставит изменение в очередь до COMMIT, применяет после и проверяет чистый запуск."""
    print("between", name)
    reset()
    if name == "mode":
        # 24 месяца начинаются не позже 1 января предыдущего года.
        pg(pair("retention_interval='2 years', retention_mode='calendar_month'"))
    before = read()
    with procedure() as (runner, run), ThreadPoolExecutor() as pool, session() as gate, session() as lock:
        blocker = hold_row(lock, (1, 2))
        pending = pool.submit(run, "изменилось правило хранения")
        row_wait(oid, blocker, runner)
        check(before)
        control = pid(gate)
        queued = pool.submit(gate, key(oid))
        waiting(oid, runner, control)
        lock("COMMIT;")
        queued.result(timeout=35)
        start = waiting(oid, control, runner)
        expected = dict(before, rows=OLD[2:] + [KEEP])
        check(expected)
        if name == "mode":
            year = threshold(start, YEAR)
            local = start.astimezone(year.tzinfo)
            month = year if local.month == 12 else year.replace(year=local.year-2, month=local.month+1)
            assert month <= year
            print("mode bounds", month, year)
        gate(update)
        expected["config"] = read(gate)["config"]
        if name == "name":
            expected["rows"] = [r.copy() for r in expected["rows"]]
            for record in expected["rows"]:
                record["r74_stamp"] = record.pop("changed_at")
        if name == "type":
            expected["rows"] = [dict(r, changed_at=r["changed_at"] + "+00:00") for r in OLD[2:]] + [KEEP]
        check(expected, gate)
        gate("COMMIT;")
        pending.result(timeout=35)
        check(expected)
        run()
    if name == "oid":
        assert int(pg(f"SELECT target::oid FROM etl.table_config WHERE id='{FLOW}';")) == new_oid
        check(dict(expected, other=[KEEP]))
    else:
        check(dict(expected, rows=expected["rows"][-1:]))


def changes(oid, new_oid):
    """Проверяет валидные замены правила по одному признаку за опыт."""
    for name, update, undo in [
        ("oid", pair(f"target={new_oid}::regclass"), pair(f"target={oid}::regclass")),
        ("name", f"ALTER TABLE {TARGET} RENAME changed_at TO r74_stamp;" + pair("retention_col='r74_stamp'"),
         f"ALTER TABLE {TARGET} RENAME r74_stamp TO changed_at;"),
        ("type", f"ALTER TABLE {TARGET} ALTER changed_at TYPE timestamptz;",
         f"ALTER TABLE {TARGET} ALTER changed_at TYPE timestamp;"),
        ("term", pair("retention_interval='29 days'"), ""),
        ("mode", pair("retention_mode='calendar_year'"), ""),
        ("limit", change("retention_batch=1"), ""),
    ]:
        try:
            between(oid, new_oid, name, update)
        finally:
            # При раннем отказе DDL могла остаться в отменённой транзакции.
            if name == "name" and not pg(f"""
                SELECT 1 FROM pg_attribute WHERE attrelid={oid} AND attname='r74_stamp';
            """):
                undo = ""
            if undo:
                pg(undo)


def neighbor(oid):
    """Повторяет отклонённую запись соседа после COMMIT и проверяет отказ следующей очистки."""
    before = reset()
    insert = f"""
        INSERT INTO etl.table_config(id,source,target,profile,load_mode,write_mode,delete_check_mode,
                                     key_cols,watermark_col,retention_col,retention_interval,enabled)
        SELECT 'r74_peer',source,target,profile,load_mode,write_mode,delete_check_mode,
               key_cols,watermark_col,retention_col,interval '1 month',false
        FROM etl.table_config WHERE id='{FLOW}';
    """
    with session() as writer, session() as holding:
        a, b = pid(holding), pid(writer)
        direct(holding)
        print("config holder xid", holding("SELECT pg_current_xact_id();", fetch=True))
        assert pg(f"""
            SELECT 1 FROM pg_locks WHERE database=(SELECT oid FROM pg_database WHERE datname=current_database())
                AND locktype='advisory' AND classid=4543565 AND objid={oid} AND objsubid=2
                AND pid={a} AND granted AND mode='ShareLock';
        """) == "1"
        # lock_timeout страхует тест от старого блокирующего триггера. SQLSTATE
        # таймаута тот же, поэтому проверяем и сообщение о занятой цели.
        writer(f"""
            SET LOCAL lock_timeout='2s';
            DO $probe$ BEGIN
                {insert}
                RAISE EXCEPTION 'Изменение общей цели не отклонено';
            EXCEPTION WHEN lock_not_available THEN
                IF SQLERRM <> 'Приёмник {oid} занят' THEN RAISE; END IF;
            END $probe$;
            ROLLBACK;
            BEGIN;
        """)
        check(before)
        holding("COMMIT;")
        writer(insert)
        expected = dict(before, rows=OLD[2:] + [KEEP])
        check(expected)
        config = read(writer)["config"]
        assert config["r74_peer"]["retention_interval"] == "1 mon"
        assert config[FLOW]["retention_interval"] == "30 days"
        writer("COMMIT;")
    print("config SHARE, 55P03, retry committed", a, b, oid)
    check(dict(expected, config=config))
    with procedure() as (runner, run):
        print("neighbor rejected by", runner)
        run("несовместимые профили или правила общей цели")
    check(dict(expected, config=config))
    # Меняем только интервал, чтобы исключить другую причину отказа.
    with session() as valid:
        valid(change("retention_interval='30 days'", "r74_peer"))
        aligned = {**config, "r74_peer": dict(config["r74_peer"], retention_interval="30 days")}
        direct(valid)
        check(dict(expected, rows=OLD[4:] + [KEEP], config=aligned), valid)
        valid("ROLLBACK;")
    check(dict(expected, config=config))
    pg("DELETE FROM etl.table_config WHERE id='r74_peer';")
    check(expected)


def watermark():
    """Сверяет строгую дельту после удаления максимума и возврат строки полным снимком."""
    reset()
    pg(pair("safety_lag='0'") + f"TRUNCATE {TARGET};")
    before = read()
    assert FLOW not in before["state"] and not before["rows"]
    source(OLD[:1])
    pg(f"""SET ROLE :"runner"; CALL etl.load('{FLOW}');""")
    loaded = read()
    verify_load(before, loaded, FLOW, OLD[:1], (1, 0, 0, 0), OLD[0]["changed_at"])
    with procedure() as (_, run):
        run()
    empty = dict(loaded, rows=[])
    check(empty)
    source(OLD[:2])
    check(empty)
    pg(f"""SET ROLE :"runner"; CALL etl.load('{FLOW}');""")
    delta = read()
    verify_load(empty, delta, FLOW, OLD[1:2], (1, 0, 0, 0), OLD[1]["changed_at"])
    before = delta
    for inserted in (1, 2):
        pg(f"""SET ROLE :"runner"; CALL etl.load('{PEER}');""")
        full = read()
        verify_load(before, full, PEER, OLD[:2], (inserted, 0, 0, 0))
        if inserted == 1:
            with procedure() as (_, run):
                run()
            before = dict(full, rows=[])
            check(before)


def rights(setup):
    """Повторяет отрицательные пробы Р7.2–Р7.3 и сверяет выдачи после init."""
    configure_pair("rolling", "30 days")
    rows = seed_target(T)
    # Пробы входящего FK ссылаются на старейший ключ (1,1).
    _, rule = batch(FLOW, T, None, rows, 2, rollback=True)
    before = saved()
    invalid_rules(rule)
    invalid_targets(rule)
    assert saved() == before
    batch(FLOW, T, rule, rows[2:], 2)
    invalid_calendar()
    failures()
    check_permissions()
    check_detection()
    acl = """
        SELECT oid::regprocedure,proacl FROM pg_proc
        WHERE pronamespace='etl'::regnamespace ORDER BY 1;
        SELECT relacl FROM pg_class WHERE oid=format('%I.retention_dst', :'app')::regclass;
    """
    grants = pg(acl)
    before = saved()
    initialize(setup)
    assert saved() == before and pg(acl) == grants
    check_permissions()


def main():
    """Запускает матрицу на пустых фикстурах и восстанавливает всё кроме номеров попыток."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--xe", action="store_true")
    setup = prepare(parser.parse_args().xe)
    with experiment() as marker:
        oid = int(pg(f"SELECT target::oid FROM etl.table_config WHERE id='{FLOW}';"))
        assert not pg(f"SELECT id FROM etl.table_state WHERE id IN {IDS};")
        assert not pg(f"""SELECT id FROM etl.table_config WHERE id IN {IDS}
                         AND safety_lag IS DISTINCT FROM interval '5 minutes';""")
        assert not pg("SELECT id FROM etl.table_config WHERE id='r74_peer';")
        last = int(pg("SELECT coalesce(max(run_id),0) FROM etl.run_log;"))
        new_oid = int(pg(f"""
            BEGIN;
            CREATE TABLE {OTHER} (LIKE {TARGET} INCLUDING ALL);
            GRANT SELECT,INSERT,UPDATE,DELETE ON {OTHER} TO :"owner";
            INSERT INTO etl.row_state VALUES ('{marker}','preserve',1,2);
            SELECT format('%I.r74_copy', :'app')::regclass::oid;
            COMMIT;
        """))
        print("targets", oid, new_oid)
        try:
            for finish in ("COMMIT;", "ROLLBACK;"):
                races(oid, finish)
            for mode, term in (("rolling", "30 days"), (MONTH, "2 months"), (YEAR, "2 years")):
                portions(oid, mode, term)
            failure(oid)
            first_wait(oid, new_oid)
            changes(oid, new_oid)
            neighbor(oid)
            watermark()
            rights(setup)
        finally:
            pg(f"""
                BEGIN;
                {pair(f'target={oid}::regclass, safety_lag=DEFAULT')}
                DELETE FROM etl.table_config WHERE id='r74_peer';
                DELETE FROM etl.table_state WHERE id IN {IDS};
                DELETE FROM etl.run_log WHERE id IN {IDS} AND run_id>{last};
                DROP TABLE {OTHER};
                COMMIT;
            """)
    print("retention transactions OK, fixtures restored")


if __name__ == "__main__":
    main()
