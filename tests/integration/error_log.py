"""Контекст попытки, отдельная запись runner и наблюдение из другой сессии."""

import argparse
from contextlib import closing
from datetime import datetime, timezone

import psycopg2

from fixtures import snapshot
from lab import execute, pg, prepare

TABLES = {
    ':"app"': ("state_src", "versions_src", "case_src", "event_src", "catalog", "catalog_empty",
               "catalog_bad", "state_dst", "keyed_dst", "event_dst", "catalog_dst", "history_diff_dst",
               "history_generation_dst", "history_generation_current", "retention_dst"),
    ':"src"': ("state_src", "versions_src", "case_src", "event_src", "history_src", "catalog_src"),
    ':"dst"': ("state_dst", "keyed_dst", "event_dst", "catalog_dst"),
}

FLOW = "r92_attempt"
MISSING = "r92_missing"
NAMES = ("p_id", "p_started_at", "p_status", "p_error", "p_direction", "p_profile")
MESSAGE = "Тест 'журнала'\nвторая строка "


def call(runner, values, *, named=False, profile_only=False):
    """Выполняет один CALL с параметрами и фиксирует его в собственной транзакции."""
    names = NAMES[:4] + ("p_profile",) if profile_only else NAMES[:len(values)]
    arguments = ", ".join(f"{name} => %s" if named else "%s" for name in names)
    with runner, runner.cursor() as cur:
        cur.execute(f"CALL etl.log_load_error({arguments})", values)


def _prior_rows(observer, last):
    # До очистки проверяем и временные строки, в том числе пробы с тем же id.
    observer.execute("""
        SELECT (SELECT jsonb_agg(c ORDER BY id) FROM etl.table_config c),
               (SELECT jsonb_agg(s ORDER BY id) FROM etl.table_state s),
               (SELECT jsonb_agg(h ORDER BY id,row_hash) FROM etl.row_state h),
               (SELECT jsonb_agg(r ORDER BY run_id) FROM etl.run_log r WHERE run_id <= %s)
    """, (last,))
    return observer.fetchone()


def record(runner, observer, values, expected, **options):
    """Сверяет ровно одну новую запись, включая исходное сообщение и обе метки времени."""
    flow, started, status, message = values[:4]
    observer.execute("SELECT coalesce(max(run_id),0) FROM etl.run_log")
    last, = observer.fetchone()
    before = _prior_rows(observer, last)
    call(runner, values, **options)
    assert _prior_rows(observer, last) == before
    observer.execute("""
        SELECT run_id,id,started_at,status,error,direction,profile,inserted,updated,deleted,new_versions,
               finished_at BETWEEN started_at AND clock_timestamp()
        FROM etl.run_log WHERE run_id > %s
    """, (last,))
    row, = observer.fetchall()
    counts = (0,) * 4 if status == "error" else (None,) * 4
    assert row[1:] == (flow, started, status, message, *expected, *counts, True), row
    print(row[0], flow, status, "named" if options.get("named") else "positional", len(values),
          *expected, counts)


def changed_config(runner, observer, *, delete, status):
    """После реального отката меняет настройку из другого соединения до записи результата."""
    observer.execute("""
        INSERT INTO etl.table_config(id,direction,profile,source,target,load_mode,write_mode,delete_check_mode)
        SELECT %s,direction,profile,source,target,load_mode,write_mode,delete_check_mode
        FROM etl.table_config WHERE id='in_bad'
        RETURNING direction,profile,clock_timestamp()
    """, (FLOW,))
    direction, profile, started = observer.fetchone()
    assert (direction, profile) == ("oracle2pg", "State-replace")
    observer.execute("SELECT count(*) FROM etl.run_log")
    before = observer.fetchone()
    try:
        with runner.cursor() as cur:
            cur.execute("CALL etl.load(%s, p_direction => %s)", (FLOW, direction))
    except psycopg2.errors.CheckViolation as exc:
        assert exc.diag.constraint_name == "positive_id"
        message = str(exc)
        runner.rollback()
    else:
        runner.rollback()
        raise AssertionError("ожидался отказ INSERT после DELETE")
    observer.execute("SELECT count(*) FROM etl.run_log")
    assert observer.fetchone() == before
    if delete:
        observer.execute("DELETE FROM etl.table_config WHERE id=%s", (FLOW,))
        fallback = (None, None)
    else:
        # Действительный маршрут нужен до ошибки INSERT. После отката другая сессия
        # меняет обе оси, чтобы проверить разницу между контекстом попытки и умолчаниями журнала.
        observer.execute("UPDATE etl.table_config SET direction='pg2oracle', profile='State-full' WHERE id=%s",
                         (FLOW,))
        fallback = ("pg2oracle", "State-full")
    assert observer.rowcount == 1
    # Для unknown проверяем только вход журнала. Сбой между коммитами здесь не создаём.
    if status == "unknown":
        message = "Тест потери ответа при COMMIT"
    base = (FLOW, started, status, message)
    record(runner, observer, (*base, direction, profile), (direction, profile), named=delete)
    # Воспроизводим CR-010 в совместимых формах на том же контексте.
    record(runner, observer, base, fallback, named=delete)
    record(runner, observer, (*base, direction), (direction, fallback[1]), named=delete)
    observer.execute("DELETE FROM etl.table_config WHERE id=%s", (FLOW,))


def compatibility(runner, observer):
    """Проверяет независимые умолчания, пропуск направления по имени и неизвестный id."""
    started = datetime.now(timezone.utc)
    base = (FLOW, started, "error", MESSAGE)
    observer.execute("""
        INSERT INTO etl.table_config(id,direction,profile,source,target,load_mode,write_mode,delete_check_mode)
        SELECT %s,direction,profile,source,target,load_mode,write_mode,delete_check_mode
        FROM etl.table_config WHERE id='in'
    """, (FLOW,))
    record(runner, observer, (*base, None, None), ("oracle2pg", "State-replace"))
    record(runner, observer, (*base, "pg2oracle", None), ("pg2oracle", "State-replace"))
    record(runner, observer, (*base, None, "State-full"), ("oracle2pg", "State-full"), named=True)
    record(runner, observer, (*base, "State-full"), ("oracle2pg", "State-full"),
           named=True, profile_only=True)
    missing = (MISSING, started, "unknown", MESSAGE)
    record(runner, observer, missing, (None, None))
    record(runner, observer, (*missing, "pg2oracle", "Event-append"), ("pg2oracle", "Event-append"))


def rejected(runner):
    """Ошибочный статус или сообщение должны прервать вызов до выдачи номера."""
    sequence = "SELECT last_value,is_called FROM etl.run_log_run_id_seq;"
    before = pg(sequence)
    cases = [("ok", "x"), ("running", "x"), ("other", "x"), (None, "x"),
             ("error", None), ("error", ""), ("unknown", None), ("unknown", "")]
    for status, message in cases:
        try:
            call(runner, (FLOW, datetime.now(timezone.utc), status, message, "oracle2pg", "State-full"))
        except psycopg2.errors.RaiseException as exc:
            assert "требуются статус error/unknown и сообщение" in str(exc)
        else:
            raise AssertionError((status, message))
    assert pg(sequence) == before
    print("rejected before nextval", len(cases))


def check(xe):
    """Занимает два свободных id на отдельном стенде и сверяет полные снимки после очистки."""
    # Убедимся, что libpq попал именно в выделенный стенд Compose.
    with closing(psycopg2.connect("", application_name="etl_error_log_probe")) as conn:
        assert pg(f"SELECT count(*) FROM pg_stat_activity WHERE pid={conn.get_backend_pid()} "
                  "AND datname=current_database() AND application_name='etl_error_log_probe';") == "1"
    prepare(xe)
    runner_name = pg("SELECT :'runner_login';")
    before = snapshot(TABLES)
    assert not pg("""
        SELECT id FROM etl.table_config WHERE starts_with(id,'r92_')
        UNION ALL SELECT id FROM etl.table_state WHERE starts_with(id,'r92_')
        UNION ALL SELECT id FROM etl.row_state WHERE starts_with(id,'r92_')
        UNION ALL SELECT id FROM etl.run_log WHERE starts_with(id,'r92_');
    """)
    key = "SINGLE_PASS"
    password = execute("postgres", "printenv", key)
    with (closing(psycopg2.connect("")) as admin, admin.cursor() as observer,
          closing(psycopg2.connect("", user=runner_name, password=password)) as runner):
        admin.autocommit = True
        try:
            for status in ("error", "unknown"):
                for delete in (False, True):
                    changed_config(runner, observer, delete=delete, status=status)
            compatibility(runner, observer)
            rejected(runner)
        finally:
            observer.execute("DELETE FROM etl.table_config WHERE id=%s", (FLOW,))
            observer.execute("DELETE FROM etl.run_log WHERE id IN (%s,%s)", (FLOW, MISSING))
    assert snapshot(TABLES) == before
    print("data, config, states and previous log unchanged")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--xe", action="store_true")
    check(parser.parse_args().xe)
