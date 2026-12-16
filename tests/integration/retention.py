"""Р7.3. Сценарий 12 на отдельном стенде с пустыми фикстурами Р7.1."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, time, timedelta
from time import monotonic, sleep

from access import check_contract
from concurrency import wait_for_target
from lab import initialize, pg, prepare
from relations import session
from retention_batch import FLOW, PEER, T, TARGET, batch, saved
from retention_calendar import MONTH, MOSCOW, YEAR, configure_pair
from retention_fixtures import UTC, experiment, seed_target, target_rows


def threshold(start, mode):
    """Возвращает ожидаемый T в зоне правила по времени начала заблокированного CALL."""
    if mode == "rolling":
        return start.astimezone(UTC) - timedelta(days=30)
    local = start.astimezone(MOSCOW)
    if mode == YEAR:
        return datetime(local.year - 1, 1, 1, tzinfo=MOSCOW)
    # Последний день предыдущего месяца даёт нужный год даже в январе.
    previous = local.date().replace(day=1) - timedelta(days=1)
    return datetime(previous.year, previous.month, 1, tzinfo=MOSCOW)


def expired(rows, column, cutoff):
    """Выбирает старые строки в порядке удаления, сравнивая даты с точным моментом."""
    def instant(row):
        if column == "business_date":
            return datetime.combine(row[4], time.min, cutoff.tzinfo) if row[4] else None
        if column == "changed_at":
            return row[3].replace(tzinfo=cutoff.tzinfo) if row[3] else None
        return row[5]

    return sorted((r for r in rows if instant(r) is not None and instant(r) < cutoff),
                  key=instant)


def hold_row(send, row):
    """Удерживает ровно один ключ до COMMIT и возвращает PID блокирующей сессии."""
    region, key = row[:2]
    return int(send(f"""
        SELECT pg_backend_pid() FROM {TARGET}
        WHERE region_id={region} AND id={key} FOR KEY SHARE;
    """, fetch=True))


def wait_for_row(holder, runner):
    """Дожидается конфликта DELETE с конкретным держателем FOR KEY SHARE."""
    deadline = monotonic() + 15
    while monotonic() < deadline:
        if pg(f"SELECT {holder}=ANY(pg_blocking_pids({runner}));") == "t":
            return
        sleep(0.1)
    raise AssertionError(f"PID {runner} не ждёт строку у PID {holder}")


def observe(previous, expected):
    """Сверяет все поля из нового снимка после COMMIT и возвращает фактическую убыль."""
    actual = target_rows()
    assert actual == expected, (actual, expected)
    return len(previous) - len(actual)


def boundaries(flow, mode, term, column, zone):
    """Разделяет три удаления и нулевую порцию барьерами без триггеров на цели."""
    configure_pair(mode, term, column, flow)
    before = saved()
    oid = int(pg(f"SELECT target::oid FROM etl.table_config WHERE id='{flow}';"))
    lock = f"DO $$ BEGIN PERFORM pg_advisory_xact_lock(4543564,{oid}); END $$;"
    call = f"CALL etl.retention('{flow}');"
    # При исключении сначала закрываем держателей строк и ключа, затем ждём CALL.
    with session(autocommit=True) as runner, ThreadPoolExecutor(max_workers=2) as pool, \
            session() as gate, session() as second, session() as third:
        runner(r"\connect - :runner_login")
        runner(f"SET statement_timeout='30s'; SET TimeZone='{zone}';")
        pid = int(runner("SELECT pg_backend_pid() WHERE current_user=:'runner_login';", fetch=True))
        gate(lock)
        observer = int(gate("SELECT pg_backend_pid();", fetch=True))
        result = pool.submit(runner, call)
        wait_for_target(oid, observer, pid)
        start = datetime.fromisoformat(pg(f"""
            SELECT query_start AT TIME ZONE 'UTC' FROM pg_stat_activity
            WHERE pid={pid} AND state='active' AND usename=:'runner_login';
        """)).replace(tzinfo=UTC)
        cutoff = threshold(start, mode)
        rows = seed_target(cutoff, local_zone=cutoff.tzinfo)
        old = expired(rows, column, cutoff)
        assert len(old) in (5, 6), old
        after_two, after_four, remaining = [
            [r for r in rows if r not in removed] for removed in (old[:2], old[:4], old)
        ]
        blocker_two = hold_row(second, old[2])
        blocker_three = hold_row(third, old[4])
        gate("COMMIT;")
        wait_for_row(blocker_two, pid)
        counts = [observe(rows, after_two)]
        second("COMMIT;")
        wait_for_row(blocker_three, pid)
        counts.append(observe(after_two, after_four))

        # Встаём в очередь раньше четвёртой порции. После третьего COMMIT
        # тот же CALL должен снова ждать ключ даже при неполной третьей порции.
        queued = pool.submit(gate, "BEGIN; " + lock)
        wait_for_target(oid, pid, observer)
        third("COMMIT;")
        queued.result()
        wait_for_target(oid, observer, pid)
        counts.append(observe(after_four, remaining))
        gate("COMMIT;")
        result.result()
        counts.append(observe(remaining, remaining))
        assert counts == [2, 2, len(old) - 4, 0], counts
        print(flow, mode, column, zone, pid, start, cutoff, counts, [r[:2] for r in remaining])

        # Новый CALL получает новый T. Прежняя граница уже может устареть.
        for name in ("repeat", "empty"):
            expected = seed_target(start, name)
            runner(call)
            assert target_rows() == expected
    after = saved()
    del before[TARGET]
    del after[TARGET]
    assert before == after, (flow, mode, column)


def failures():
    """Проверяет причину отказа и внешний снимок после отката каждой пробы."""
    configure_pair("rolling", "30 days")
    for name in ("empty", "boundary"):
        seed_target(T, name)
        before = saved()
        error = pg(f"""BEGIN; SET LOCAL ROLE :"runner"; CALL etl.retention('{FLOW}');""",
                   failure=True)
        assert "invalid transaction termination" in error, error
        assert saved() == before
        print(name, "explicit BEGIN rejected")
    for setup, reason in [
        ("SET default_transaction_isolation='repeatable read';", "требуется READ COMMITTED"),
        ("SET default_transaction_isolation='serializable';", "требуется READ COMMITTED"),
        (f"BEGIN; UPDATE etl.table_config SET retention_batch=0 WHERE id='{FLOW}';",
         "положительный retention_batch"),
        (f'BEGIN; REVOKE DELETE ON {TARGET} FROM :"owner";', "нужны SELECT и DELETE"),
        ('BEGIN; REVOKE EXECUTE ON FUNCTION etl.retention_batch(text,timestamptz,text) '
         'FROM :"runner";', "permission denied for function retention_batch"),
    ]:
        error = pg(f"""{setup} SET ROLE :"runner"; CALL etl.retention('{FLOW}');""", failure=True)
        assert reason in error, error
        assert saved() == before
        print("rejected", reason)
    error = pg(f"""SET ROLE :"app_owner"; CALL etl.retention('{FLOW}');""", failure=True)
    assert "permission denied" in error, error
    assert saved() == before


def main():
    """Проверяет CALL с состоянием и без него, сохранность при init и восстановление стенда."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--xe", action="store_true")
    setup = prepare(parser.parse_args().xe)
    check_contract()
    with experiment() as marker:
        assert not pg(f"SELECT id FROM etl.table_state WHERE id IN ('{FLOW}','{PEER}');")
        pg(f"""
            INSERT INTO etl.row_state VALUES ('{marker}','preserve',1,3);
            CALL etl.log_load_error('{marker}',now(),'error','retention marker');
        """)
        try:
            for flow, zone in [(FLOW, "America/Los_Angeles"), (PEER, "Asia/Tokyo")]:
                pg(f"""INSERT INTO etl.table_state VALUES ('{flow}','2025-01-01',3,-1,now());""")
                for mode, term in [("rolling", "30 days"), (MONTH, "2 months"), (YEAR, "2 years")]:
                    for column in ("changed_at", "observed_at", "business_date"):
                        boundaries(flow, mode, term, column, zone)
                seed_target(T)
                before = saved()
                initialize(setup)
                assert saved() == before
                check_contract()
                pg(f"DELETE FROM etl.table_state WHERE id='{flow}';")
                boundaries(flow, "rolling", "30 days", "changed_at", zone)
            configure_pair("rolling", "30 days", "business_date")
            rows = seed_target(T)
            rule = None
            for count in (2, 2, 1, 0):
                rows = rows[count:]
                _, rule = batch(FLOW, T, rule, rows, count)
            print("date midnight equality OK", T)
            failures()
        finally:
            pg(f"DELETE FROM etl.table_state WHERE id IN ('{FLOW}','{PEER}');")
    check_contract()
    print("scenario 12 OK, fixtures restored")


if __name__ == "__main__":
    main()
