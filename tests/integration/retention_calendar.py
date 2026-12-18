"""Р7.2а. Московские календарные границы и прямой вызов от runner на отдельном стенде."""

import argparse
from datetime import datetime, timedelta
import json
from zoneinfo import ZoneInfo

from access import check_contract
from fixtures import seed_case
from lab import pg, prepare
from retention_batch import FLOW, PEER, batch, change, reject, saved
from retention_fixtures import UTC, check_init, experiment, seed_target

MOSCOW = ZoneInfo("Europe/Moscow")
MONTH, YEAR = "calendar_month", "calendar_year"
T = datetime(2024, 1, 1, tzinfo=MOSCOW)
US = timedelta(microseconds=1)


def fixed_bounds():
    """Сравнивает расчёт владельца с заданными вручную московскими полуночами."""
    december = "2026-12-15 00:05+03"
    june = "2026-06-15 00:05+03"
    cases = [
        (december, MONTH, "1 month", "2026-12-01"),
        (december, MONTH, "2 months", "2026-11-01"),
        (december, MONTH, "3 months", "2026-10-01"),
        (december, MONTH, "12 months", "2026-01-01"),
        (december, MONTH, "24 months", "2025-01-01"),
        (december, YEAR, "1 year", "2026-01-01"),
        (december, YEAR, "2 years", "2025-01-01"),
        (december, YEAR, "3 years", "2024-01-01"),
        (june, MONTH, "24 months", "2024-07-01"),
        (june, YEAR, "2 years", "2025-01-01"),
        ("2025-12-31 21:00+00", MONTH, "1 month", "2026-01-01"),
        ("2025-12-31 21:00+00", YEAR, "1 year", "2026-01-01"),
        ("2025-12-31 21:05+00", MONTH, "2 months", "2025-12-01"),
        ("2025-12-31 21:05+00", YEAR, "1 year", "2026-01-01"),
        ("2024-02-29 23:59:59.999999+03", MONTH, "1 month", "2024-02-01"),
        ("2024-03-01 00:00+03", MONTH, "2 months", "2024-02-01"),
        ("2012-06-01 00:05+04", MONTH, "1 month", "2012-06-01"),
    ]
    queries = ["SET ROLE :\"owner\";", "SET TimeZone='America/Los_Angeles';"]
    for start, mode, term, _ in cases:
        queries.append(f"""
            SELECT etl.retention_bound('{mode}','{term}','{start}') AT TIME ZONE 'UTC';
        """)
    results = pg("\n".join(queries)).splitlines()
    for case, stamp in zip(cases, results, strict=True):
        expected = datetime.fromisoformat(case[3]).replace(tzinfo=MOSCOW)
        actual = datetime.fromisoformat(stamp).replace(tzinfo=UTC)
        assert actual == expected, (case, actual)
        print(*case[:3], actual.astimezone(MOSCOW))
    error = pg("""
        SET ROLE :"restricted";
        SELECT etl.retention_bound('calendar_year','1 year',now());
    """, failure=True)
    assert "permission denied" in error, error


def configure_pair(mode, term, column="changed_at", flow=FLOW):
    """Настраивает общую цель одной командой, оставляя соседу другой лимит."""
    result = pg(f"""
        UPDATE etl.table_config SET retention_mode='{mode}', retention_interval='{term}',
            retention_col='{column}', enabled=(id='{flow}'),
            retention_batch=CASE WHEN id='{flow}' THEN 2 ELSE 3 END
        WHERE id IN ('{FLOW}','{PEER}') RETURNING id;
    """)
    assert sorted(result.splitlines()) == [FLOW, PEER], result


def automatic(mode, flow):
    """Проверяет два NULL по времени той же команды без вызова внутреннего расчёта."""
    before = saved()
    start, stamp, rule, deleted = json.loads(pg(f"""
        BEGIN;
        SET LOCAL ROLE :"runner";
        SET LOCAL TimeZone='Pacific/Honolulu';
        SELECT json_build_array(statement_timestamp(),b.p_cutoff,b.p_rule,b.p_deleted)
        FROM etl.retention_batch('{flow}',NULL,NULL) AS b;
        ROLLBACK;
    """))
    local = datetime.fromisoformat(start).astimezone(MOSCOW)
    # Для двух периодов нужна полночь первого дня предыдущего месяца или года.
    current = datetime(local.year, local.month if mode == MONTH else 1, 1, tzinfo=MOSCOW)
    previous = current - timedelta(days=1)
    expected = datetime(previous.year, previous.month if mode == MONTH else 1, 1, tzinfo=MOSCOW)
    cutoff = datetime.fromisoformat(stamp)
    assert cutoff == expected and rule and deleted == 2, (start, stamp, expected, deleted)
    assert saved() == before
    print(mode, "automatic rollback", local, cutoff.astimezone(MOSCOW))
    return cutoff, rule


def boundaries(setup):
    """Сверяет порции в разных зонах, откат, повтор и более ранний порог внутри дня."""
    for mode, term, flow in [(MONTH, "2 months", FLOW), (YEAR, "2 years", PEER)]:
        configure_pair(mode, term, flow=flow)
        original = seed_target(T, local_zone=MOSCOW)
        check_init(setup, filled=True)
        cutoff, rule = automatic(mode, flow)
        batch(flow, cutoff, rule, original[2:], 2)
        for column, order in [
            ("changed_at", [0, 1, 2, 3, 4]),
            ("observed_at", [1, 0, 2, 3, 6]),
            ("business_date", [0, 1, 2, 3, 4]),
        ]:
            configure_pair(mode, term, column, flow)
            rows = seed_target(cutoff, local_zone=MOSCOW)
            rule = None
            for offset, count in enumerate((2, 2, 1, 0), start=1):
                remaining = [r for i, r in enumerate(rows) if i not in order[:offset * 2]]
                cutoff, rule = batch(flow, cutoff, rule, remaining, count, alternate=offset % 2 == 1)
            print(flow, column, cutoff.astimezone(MOSCOW), "2 2 1 0", [r[:2] for r in remaining])
        rows = seed_target(T, local_zone=MOSCOW)
        earlier = T + US
        rule = None
        for count in (2, 2, 2, 0):
            rows = rows[count:]
            earlier, rule = batch(flow, earlier, rule, rows, count, alternate=True)
        print(mode, "date within day", earlier, "2 2 2 0")


def invalid_rules():
    """Проверяет отказы с непустой целью, в том числе после фиксации первой порции."""
    configure_pair(MONTH, "2 years")
    rows = seed_target(T, local_zone=MOSCOW)
    cutoff, rule = batch(FLOW, T, None, rows[2:], 2)
    before = saved()
    reject("неизвестный retention_mode", change("retention_mode='Calendar_month'"))
    reject("общей цели", change("retention_mode='calendar_year'", PEER))
    reject("маркер без порога", cutoff=None, rule=rule)
    for late in ("now", "infinity", "-infinity"):
        reject("недопустимый порог", cutoff=late, rule=rule)
    for mode in (MONTH, YEAR):
        for term in ("0", "-1 year", "infinity", "-infinity", "30 days", "1 year 1 day",
                     "1 year 1 microsecond", "1 year 1 day -24 hours", "1.5 months", "13 months"):
            if mode == MONTH and term == "13 months":
                continue
            reject("retention_interval", change(f"retention_mode='{mode}', retention_interval='{term}'"))
    assert saved() == before
    configure_pair(YEAR, "2 years")
    before = saved()
    reject("изменилось правило", cutoff=cutoff, rule=rule)
    assert saved() == before
    batch(FLOW, cutoff, None, rows[4:], 2)
    print("invalid settings, peer, cutoff and mode change rejected, fresh rule OK")


def main():
    """Проверяет расчёт, права и удаление с восстановлением обеих фикстур при выходе."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--xe", action="store_true")
    setup = prepare(parser.parse_args().xe)
    check_contract()
    fixed_bounds()
    with experiment() as marker:
        seed_case("composite")
        pg(f"""
            INSERT INTO etl.table_state VALUES ('{marker}','2025-01-01',3,-1,now());
            INSERT INTO etl.row_state VALUES ('{marker}','preserve',1,3);
            CALL etl.log_load_error('{marker}',now(),'error','calendar marker');
        """)
        boundaries(setup)
        invalid_rules()
    check_contract()
    print("calendar fixtures restored OK")


if __name__ == "__main__":
    main()
