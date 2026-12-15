"""Р6.5. История и журнал из независимых сеансов выделенного контура Compose."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from copy import deepcopy
import json
from pathlib import Path
from tempfile import NamedTemporaryFile

from concurrency import wait_for_target
from history_core import SEQUENCE
from history_diff import digest
from history_fixtures import SNAPSHOTS, TARGETS, check_objects, seed_history
from history_load import broken_source, check_trace, parse_time
from lab import oracle, pg, prepare
from load_trace import TRACE
from relations import session


DIFF = "in_history_diff"
GENERATION = "in_history_generation"
PEER = "r65_other_diff"
FLOWS = {DIFF: "diff", GENERATION: "generation", PEER: "diff"}
IDS = ", ".join(f"'{flow}'" for flow in FLOWS)
COUNTERS = ("inserted", "updated", "deleted", "new_versions")

# Историю читает прикладная роль, метаданные — администратор.
# До завершения обоих запросов тест удерживает пишущие сеансы без COMMIT.
HISTORY = """
    SET LOCAL ROLE :"app_owner";
    SELECT jsonb_build_object(
        'diff', (SELECT jsonb_agg(jsonb_build_array(label,load_id,loaded_at,row_hash))
                 FROM :"app".history_diff_dst),
        'generation', (SELECT jsonb_agg(jsonb_build_array(label,load_id,loaded_at))
                       FROM :"app".history_generation_dst),
        'current', (SELECT jsonb_agg(jsonb_build_array(label,load_id,loaded_at))
                    FROM :"app".history_generation_current));
    RESET ROLE;
"""
METADATA = """
    SELECT jsonb_build_object(
        'config', (SELECT jsonb_object_agg(id,c) FROM etl.table_config c),
        'state', (SELECT jsonb_object_agg(id,s) FROM etl.table_state s),
        'seen', (SELECT jsonb_agg(r) FROM etl.row_state r),
        'log', (SELECT jsonb_agg(l ORDER BY run_id) FROM etl.run_log l));
"""


def read(send=None):
    """Снимает обе истории и все таблицы §7 в транзакции загрузки или в новом сеансе."""
    if send:
        data, meta = (send(query, fetch=True) for query in (HISTORY, METADATA))
    else:
        data, meta = pg("BEGIN; SET LOCAL statement_timeout='5s';" + HISTORY + METADATA + "COMMIT;").splitlines()
    result = json.loads(meta)
    result["log"] = result["log"] or []
    result["state"] = result["state"] or {}
    result["seen"] = {(r["id"], r["row_hash"]): r for r in result["seen"] or []}
    for name, rows in json.loads(data).items():
        result[name] = Counter(map(tuple, rows or []))
    return result


def compare(actual, expected):
    """Локализует расхождение, включая любое изменение прежних попыток или соседнего потока."""
    for name, rows in expected.items():
        assert actual[name] == rows, (name, actual[name], rows)


def check_change(before, after, flow, source, added, *, error=None):
    """Строит ожидаемый результат из прежних строк, заданных сценарием вставок и меток запуска."""
    profile = FLOWS[flow]
    expected = deepcopy(before)
    log = after["log"][-1]
    counts = (len(added), 0, 0, len(added) if profile == "diff" else 0)
    assert tuple(log[key] for key in COUNTERS) == counts, log
    assert (log["id"], log["direction"], log["profile"], log["status"], log["error"]) == (
        flow, "oracle2pg", "History-" + profile, "error" if error else "ok", error
    ), log
    start, end = parse_time(log["started_at"]), parse_time(log["finished_at"])
    assert start <= end, log
    expected["log"].append(log)
    state = expected["state"][flow]
    assert state["last_watermark"] == "2025-01-01T00:00:00", state
    if not error:
        number = (state["last_load_id"] or 0) + 1
        updated = after["state"][flow]["updated_at"]
        assert start <= parse_time(updated) <= end and updated != state["updated_at"], log
        state.update(last_load_id=number, last_run_id=log["run_id"], updated_at=updated)
        if profile == "diff":
            for label in source:
                key = digest(f"({label})")
                row = expected["seen"].setdefault((flow, key), {
                    "id": flow, "row_hash": key, "first_seen_load": number,
                })
                row["last_seen_load"] = number
        if added:
            # При общей цели два id могут иметь одинаковый номер. Метку берём
            # только из разницы мультимножеств, прежние строки сравниваем целиком.
            delta = after[profile] - before[profile]
            stamps = {row[2] for row in delta}
            assert len(stamps) == 1, delta
            stamp = stamps.pop()
            assert start <= parse_time(stamp) <= end, (stamp, log)
            if profile == "diff":
                rows = Counter((label, number, stamp, digest(f"({label})")) for label in added)
            else:
                rows = Counter((label, number, stamp) for label in added)
                expected["current"] = rows
            expected[profile].update(rows)
    compare(after, expected)
    print(flow, "run", log["run_id"], log["status"], counts, "state",
          state["last_load_id"], state["last_run_id"], "total", after[profile].total())
    return log


@contextmanager
def traced_session():
    """Сохраняет планы и NOTICE одного PID до закрытия клиента, в том числе при откате."""
    with NamedTemporaryFile(prefix="r65-", suffix=".stderr", delete=False) as trace:
        print("auto_explain", trace.name)
        with session(stderr=trace) as send:
            yield send, Path(trace.name)


def call(flow):
    """Ограничивает трассу вызовом от runner, без предварительного чтения и проверок теста."""
    return TRACE + f"""
        SET LOCAL ROLE :"runner";
        CALL etl.load('{flow}');
        RESET ROLE;
        SET LOCAL auto_explain.log_min_duration=-1;
    """


def load(flow, name, added, *, rollback=False):
    """Сверяет даже откатываемый успех до завершения транзакции и после из нового сеанса."""
    seed_history(name)
    before = read()
    with traced_session() as (send, trace):
        send(call(flow))
        private = read(send)
        log = check_change(before, private, flow, SNAPSHOTS[name], added)
        compare(read(), before)
        send("ROLLBACK;" if rollback else "COMMIT;")
    compare(read(), before if rollback else private)
    check_trace(trace.read_text(), FLOWS[flow], log["run_id"], "history_src",
                len(SNAPSHOTS[name]), log["inserted"])
    print("rollback" if rollback else "commit", name, "added", added)


def lock_key(flow):
    """Читает OID реального приёмника для наблюдения ожидания и проверки освобождения."""
    return int(pg(f"SELECT target::oid FROM etl.table_config WHERE id='{flow}';"))


def race(flow, second, *, commit, added):
    """Меняет Oracle строго внутри наблюдаемого ожидания B за A на общей цели."""
    load(flow, "next", "D")
    seed_history("initial")
    before, oid = read(), lock_key(flow)
    assert lock_key(second) == oid
    with traced_session() as (b, trace_b), ThreadPoolExecutor(max_workers=1) as pool, \
            traced_session() as (a, trace_a):
        holder = int(a("SELECT pg_backend_pid();", fetch=True))
        waiter = int(b("SELECT pg_backend_pid();", fetch=True))
        a(call(flow))
        private_a = read(a)
        log_a = check_change(before, private_a, flow, "AB", "AB")
        # После ROLLBACK TO локальный сеанс может сохранить старый снимок oracle_fdw.
        old = b("""
            SAVEPOINT prior;
            SET LOCAL ROLE :"owner";
            SELECT jsonb_agg(label ORDER BY label) FROM :"src".history_src;
            ROLLBACK TO prior;
        """, fetch=True)
        assert json.loads(old) == ["A", "B"], old
        pending = pool.submit(b, call(second))
        wait_for_target(oid, holder, waiter)
        compare(read(), before)
        seed_history("changed")
        wait_for_target(oid, holder, waiter)
        print("OID", oid, "PID", holder, waiter, "AB -> AC", "commit" if commit else "rollback")
        a("COMMIT;" if commit else "ROLLBACK;")
        pending.result(timeout=35)
        visible = private_a if commit else before
        compare(read(), visible)
        private_b = read(b)
        log_b = check_change(visible, private_b, second, "AC", added)
        assert log_b["run_id"] > log_a["run_id"]
        b("COMMIT;")
    compare(read(), private_b)
    for trace, log in ((trace_a, log_a), (trace_b, log_b)):
        check_trace(trace.read_text(), FLOWS[flow], log["run_id"], "history_src", 2, log["inserted"])


def abort_after(event, table, reason, *, level="ROW"):
    """Останавливает загрузку после реального DML. Триггер откатывается вместе с попыткой."""
    return f"""
        CREATE FUNCTION pg_temp.abort_history() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN RAISE EXCEPTION '{reason}'; END;
        $$;
        CREATE TRIGGER r65_stop AFTER {event} ON {table}
            FOR EACH {level} EXECUTE FUNCTION pg_temp.abort_history();
    """


def fail(flow, name, setup, reason, writes):
    """Сохраняет первичную ошибку psql и проверяет освобождение цели при живом сеансе."""
    seed_history(name)
    profile = FLOWS[flow]
    before, oid = read(), lock_key(flow)
    with traced_session() as (send, trace):
        started = json.loads(send("SELECT to_jsonb(clock_timestamp());", fetch=True))
        # Только CALL вправе завершиться ошибкой. Продолжаем в том же psql,
        # чтобы ни закрытие соединения, ни текст SQL из CONTEXT не подменили проверку.
        result = send(rf"""
            {setup}
            {TRACE}
            SET LOCAL ROLE :"runner";
            \set ON_ERROR_STOP off
            CALL etl.load('{flow}');
            \set ON_ERROR_STOP on
            ROLLBACK;
            SELECT jsonb_build_array(:'LAST_ERROR_MESSAGE', currval('etl.run_log_run_id_seq'));
        """, fetch=True)
        message, run = json.loads(result)
        assert reason in message, message
        compare(read(), before)
        assert pg(f"""
            BEGIN;
            SET LOCAL lock_timeout='2s';
            SELECT pg_try_advisory_xact_lock(4543564,{oid});
            LOCK TABLE :"app".{TARGETS[profile]} IN SHARE ROW EXCLUSIVE MODE NOWAIT;
            ROLLBACK;
        """) == "t"
    if reason == "history source failure":
        assert "NOTICE:  history " not in trace.read_text()
    else:
        check_trace(trace.read_text(), profile, run, "history_src", len(SNAPSHOTS[name]), writes)
    pg(f"""
        SET ROLE :"runner";
        CALL etl.log_load_error('{flow}','{started}','error','{message.replace("'", "''")}','oracle2pg');
    """)
    log = check_change(before, read(), flow, (), (), error=message)
    assert log["run_id"] > run and log["started_at"] == started, log
    print("aborted", run, message, "rows before rollback", writes, "locks free")


def check_failures(flow):
    """На каждом отказе уже есть история. Новый успех использует следующий свободный номер."""
    profile = FLOWS[flow]
    load(flow, "next", "D")
    load(flow, "empty", "")
    load(flow, "next", "D")
    fail(flow, "initial", broken_source(profile), "history source failure", 0)
    load(flow, "initial", "AB")
    fail(flow, "error", "", f'violates check constraint "history_{profile}_label"', 0)
    load(flow, "next", "D")
    # AFTER-триггеры одного уровня срабатывают в порядке имён.
    # Оба ROW и STATEMENT аудита должны предшествовать r65_stop.
    stop = abort_after("INSERT", f':"app".{TARGETS[profile]}', "after two rows", level="STATEMENT")
    fail(flow, "initial", stop, "after two rows", 2)
    load(flow, "initial", "AB")
    if flow == DIFF:
        fail(flow, "changed", abort_after("INSERT", "etl.row_state", "after row_state"),
             "after row_state", 1)
        load(flow, "changed", "C")
    fail(flow, "next", abort_after("UPDATE", "etl.table_state", "after table_state"),
         "after table_state", 1)
    load(flow, "next", "D")
    load(flow, "initial", "AB", rollback=True)
    load(flow, "initial", "AB")


def check_validation(flow):
    """При каждом отказе публичного входа сверяет данные и неоткатываемую последовательность."""
    profile = FLOWS[flow]
    before, sequence = read(), pg(SEQUENCE)

    def reject(setup="", override="", reason="неподдерживаемые параметры"):
        output = pg(f"""
            BEGIN;
            SET LOCAL statement_timeout='5s';
            {setup}
            SET LOCAL ROLE :"runner";
            CALL etl.load('{flow}'{override});
            ROLLBACK;
        """, failure=True)
        assert f"Поток {flow}:" in output and reason in output, output
        assert pg(SEQUENCE) == sequence, output
        compare(read(), before)
        print("rejected", flow, override or setup.strip(), sequence)

    def change(option):
        return f"UPDATE etl.table_config SET {option} WHERE id='{flow}';"

    for option in ("write_mode='replace'", "load_mode='incremental'",
                   "delete_check_mode='none'", "direction='pg2oracle'"):
        reject(change(option))
    for override in ("p_direction=>'pg2oracle'", "p_load_mode=>'incremental'", "p_delete_check=>'none'"):
        reject(override=", " + override)
    for column, wrong in (("load_id", "int"), ("loaded_at", "timestamp"), ("row_hash", "varchar")):
        reject(change(f"load_cols=ARRAY['label','{column}']"), reason="служебные поля истории")
        if flow == GENERATION and column == "row_hash":
            continue
        # Удаляем зависимое представление только внутри откатываемой пробы с DDL.
        drop = 'DROP VIEW :"app".history_generation_current;' if flow == GENERATION else ""
        for action in (f"DROP COLUMN {column}", f"ALTER COLUMN {column} TYPE {wrong}"):
            reject(f'{drop} ALTER TABLE :"app".{TARGETS[profile]} {action};', reason=f"колонка {column}")
    if flow == GENERATION:
        for enabled in ("true", "false"):
            reject(f"""
                INSERT INTO etl.table_config(id,source,target,profile,load_mode,write_mode,delete_check_mode,enabled)
                SELECT 'r65_conflict',source,target,profile,load_mode,write_mode,delete_check_mode,{enabled}
                FROM etl.table_config WHERE id='{flow}';
            """, reason="History-generation требует отдельный приёмник")


@contextmanager
def fixtures():
    """Резервирует исходно пустые цели, устанавливает общий аудит и восстанавливает наборы."""
    check_objects()
    original = oracle("select json_array(label null on null) from history_src;", reader=True)
    assert sorted(original.splitlines()) in ([], ['["leaf"]', '["stone"]']), original
    saved = read()
    assert all(not saved[name] for name in ("diff", "generation", "current"))
    assert not FLOWS.keys() & saved["state"].keys() and PEER not in saved["config"]
    assert all(flow not in FLOWS for flow, _ in saved["seen"])
    last = max((r["run_id"] for r in saved["log"]), default=0)
    triggers = "".join(f"""
        CREATE TRIGGER r65_operations AFTER INSERT OR UPDATE OR DELETE OR TRUNCATE ON :"app".{table}
            FOR EACH STATEMENT EXECUTE FUNCTION etl.r65_audit();
        CREATE TRIGGER r65_rows AFTER INSERT OR UPDATE OR DELETE ON :"app".{table}
            FOR EACH ROW EXECUTE FUNCTION etl.r65_audit();
    """ for table in TARGETS.values())
    pg(f"""
        BEGIN;
        CREATE FUNCTION etl.r65_audit() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN RAISE NOTICE 'history % %', TG_LEVEL, TG_OP; RETURN NULL; END;
        $$;
        REVOKE EXECUTE ON FUNCTION etl.r65_audit() FROM PUBLIC;
        {triggers}
        INSERT INTO etl.table_config(id,source,target,profile,load_mode,write_mode,delete_check_mode,row_hash)
        SELECT '{PEER}',source,target,profile,load_mode,write_mode,delete_check_mode,row_hash
        FROM etl.table_config WHERE id='{DIFF}';
        UPDATE etl.table_config SET enabled=true WHERE id IN ({IDS});
        INSERT INTO etl.table_state(id,last_watermark,updated_at)
        SELECT id, timestamp '2025-01-01', timestamptz '2025-02-01' FROM etl.table_config WHERE id IN ({IDS});
        INSERT INTO etl.row_state VALUES ('{GENERATION}','r65_marker',1,2);
        COMMIT;
    """)
    try:
        yield
    finally:
        pg(f"""
            BEGIN;
            DROP FUNCTION etl.r65_audit() CASCADE;
            TRUNCATE :"app".history_diff_dst, :"app".history_generation_dst;
            DELETE FROM etl.row_state WHERE id IN ({IDS});
            DELETE FROM etl.table_state WHERE id IN ({IDS});
            DELETE FROM etl.run_log WHERE id IN ({IDS}) AND run_id>{last};
            DELETE FROM etl.table_config WHERE id='{PEER}';
            UPDATE etl.table_config SET enabled=false WHERE id IN ('{DIFF}', '{GENERATION}');
            COMMIT;
        """)
        seed_history("original" if original else "empty")
    compare(read(), saved)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--xe", action="store_true")
    prepare(parser.parse_args().xe)
    with fixtures():
        for flow in (DIFF, GENERATION):
            check_failures(flow)
            check_validation(flow)
            race(flow, flow, commit=True, added="C" if flow == DIFF else "AC")
            race(flow, flow, commit=False, added="AC")
        # Поток с общим приёмником видел только B. Вторая пара для него
        # повторяет AC, хотя снимок первого потока после отката содержит D.
        load(PEER, "other", "B")
        race(DIFF, PEER, commit=True, added="AC")
        race(DIFF, PEER, commit=False, added="")
    print("history transactions OK")
