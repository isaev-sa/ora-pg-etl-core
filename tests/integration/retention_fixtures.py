"""Р7.1. Изолированные фикстуры State-upsert для проверок срока хранения."""

import argparse
from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
import json
from uuid import uuid4

from access import check_contract
from fixtures import seed_case, snapshot
from lab import initialize, pg, prepare


FLOWS = ("in_retention", "in_retention_full")
TABLES = {':"app"': ("retention_dst", "case_src"), ':"src"': ("case_src",)}
UTC = timezone.utc


def configure(flow, *, column="changed_at", days=30, batch=2, enabled=True):
    """Меняет правило одного потока стенда. Соседа настраивает вызывающий тест."""
    assert flow in FLOWS and column in ("changed_at", "business_date", "observed_at")
    assert type(days) is int and type(batch) is int and type(enabled) is bool
    updated = pg(f"""
        UPDATE etl.table_config SET enabled={enabled}, retention_col='{column}',
            retention_interval=make_interval(days => {days}), retention_batch={batch}
        WHERE id='{flow}'
        RETURNING id,enabled,retention_col,extract(day FROM retention_interval),retention_batch;
    """)
    flag = "t" if enabled else "f"
    assert updated == f"{flow}|{flag}|{column}|{days}|{batch}", updated


def metadata():
    """Возвращает полные снимки четырёх таблиц §7 без чтения Oracle."""
    return snapshot({})


def target_rows():
    """Читает все поля по ключу. Метки changed_at без зоны, observed_at в UTC."""
    rows = pg("""
        SELECT json_build_array(region_id,id,label,changed_at,business_date,observed_at)
        FROM :"app".retention_dst ORDER BY region_id,id;
    """)
    result = []
    for line in rows.splitlines():
        region, key, label, changed, business, observed = json.loads(line)
        result.append((region, key, label, changed and datetime.fromisoformat(changed),
                       business and date.fromisoformat(business),
                       observed and datetime.fromisoformat(observed)))
    return result


def seed_target(cutoff, name="boundary", *, local_zone=UTC):
    """Заменяет цель относительно T. Для timestamp и date использует local_zone."""
    if cutoff.utcoffset() is None:
        raise ValueError("Для T требуется часовой пояс")
    t = cutoff.astimezone(UTC)
    us = timedelta(microseconds=1)
    day = timedelta(days=1)
    # Даты заданы отдельно от changed_at. У observed_at иной порядок ключей,
    # чтобы чтение неверной колонки меняло результат даже при том же счётчике.
    boundary = [
        (1, 1, "oldest", t - 4 * day, -5, t - 3 * day),
        (1, 2, "older", t - 3 * day, -4, t - 4 * day),
        (1, 3, "old", t - 2 * day, -3, t - 2 * day),
        (1, 4, "yesterday", t - day, -2, t - day),
        (1, 5, "before", t - us, -1, t + us),
        (2, 1, "equal", t, 0, t),
        (2, 2, "after", t + us, 1, t - us),
        (2, 3, "fresh", t + 90 * day, 90, t + 90 * day),
        (2, 4, None, None, None, None),
    ]
    selected = {"boundary": boundary, "repeat": boundary[-2:], "empty": []}[name]
    expected = []
    statements = ['BEGIN;', 'TRUNCATE :"app".retention_dst;']
    for region, key, label, changed, delta, observed in selected:
        stamp = changed and changed.astimezone(local_zone).replace(tzinfo=None)
        business = None if delta is None else t.astimezone(local_zone).date() + delta * day
        expected.append((region, key, label, stamp, business, observed))
        zone = timezone(timedelta(hours=3 if key % 2 else -7))
        local = observed and observed.astimezone(zone)
        # Только значения из фиксированного набора и ISO-представления дат.
        values = ", ".join("NULL" if v is None else f"'{v}'" for v in (label, stamp, business, local))
        statements.append(f'INSERT INTO :"app".retention_dst VALUES ({region},{key},{values});')
    pg("\n".join(statements) + "\nCOMMIT;")
    actual = target_rows()
    assert actual == expected, (actual, expected)
    return expected


def check_objects():
    """Требует ровно два отключённых потока на одном OID и проверяет схему цели."""
    configs = pg("""
        SET ROLE :"owner";
        SELECT c.id,c.profile,c.load_mode,c.watermark_col IS NULL,c.watermark_col,
               etl.load_columns(c),c.target::oid
        FROM etl.table_config c JOIN pg_class t ON t.oid=c.target
        JOIN pg_foreign_table s ON s.ftrelid=c.source
        WHERE c.target=format('%I.retention_dst', :'app')::regclass
          AND t.relkind='r' AND t.relowner=format('%I', :'app_owner')::regrole
          AND c.source=format('%I.case_src', :'src')::regclass
          AND s.ftserver=(SELECT oid FROM pg_foreign_server WHERE srvname=:'rs')
          AND NOT c.enabled AND c.direction='oracle2pg' AND c.write_mode='upsert'
          AND c.delete_check_mode='none' AND c.key_cols=ARRAY['region_id','id']
          AND c.load_cols IS NULL AND NOT c.row_hash AND c.retention_batch=10000
          AND ((c.id='in_retention' AND c.retention_col='changed_at' AND c.retention_interval::text='30 days')
               OR (c.id='in_retention_full' AND c.retention_col IS NULL AND c.retention_interval IS NULL))
          AND c.retention_mode='rolling'
        ORDER BY c.id;
    """)
    oid = pg("""
        SELECT target::oid FROM etl.table_config
        WHERE target=format('%I.retention_dst', :'app')::regclass GROUP BY target HAVING count(*)=2;
    """)
    projection = "region_id, id, label, changed_at"
    assert oid.isdigit() and configs.splitlines() == [
        f"in_retention|State-incremental|incremental|f|changed_at|{projection}|{oid}",
        f"in_retention_full|State-full|full|t||{projection}|{oid}",
    ], configs
    schema = pg(f"""
        SELECT attname,format_type(atttypid,atttypmod),attnotnull FROM pg_attribute
        WHERE attrelid={oid} AND attnum>0 AND NOT attisdropped ORDER BY attnum;
        SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid={oid} AND contype='p';
    """)
    assert schema.splitlines() == [
        "region_id|integer|t", "id|integer|t", "label|text|f",
        "changed_at|timestamp without time zone|f", "business_date|date|f",
        "observed_at|timestamp with time zone|f", "PRIMARY KEY (region_id, id)",
    ], schema
    print("disabled flows, owner, columns and PK OK", configs)


def check_permissions():
    """Сверяет эффективные права и наблюдает блокировку цели от ETL_OWNER."""
    check_contract()
    privileges = pg("""
        SELECT p FROM unnest(ARRAY['SELECT','INSERT','UPDATE','DELETE','MAINTAIN',
                                   'TRIGGER','TRUNCATE','REFERENCES']) p
        WHERE has_table_privilege(:'owner',format('%I.retention_dst', :'app'),p) ORDER BY p;
        SELECT 'extra' WHERE has_any_column_privilege(
            :'owner',format('%I.retention_dst', :'app'),'REFERENCES')
            OR has_table_privilege(:'owner',format('%I.state_dst', :'app'),'DELETE');
    """)
    assert privileges.splitlines() == ["DELETE", "INSERT", "SELECT", "UPDATE"], privileges
    lock = pg("""
        BEGIN;
        SET LOCAL ROLE :"owner";
        SELECT etl.lock_relation(format('%I.retention_dst', :'app')::regclass,true);
        SELECT mode FROM pg_locks WHERE pid=pg_backend_pid() AND granted
          AND relation=format('%I.retention_dst', :'app')::regclass;
        ROLLBACK;
    """)
    assert lock == "ShareRowExclusiveLock", lock
    print("SELECT INSERT UPDATE DELETE, state_dst without DELETE OK", lock)


def check_init(setup, *, filled):
    """Сверяет обе case_src, цель и все таблицы §7 до и после повторного init."""
    before = snapshot(TABLES)
    for table, rows in before.items():
        assert (rows != "[]") == (filled or table.startswith("etl.")), table
    initialize(setup)
    after = snapshot(TABLES)
    for table, rows in before.items():
        assert after[table] == rows, f"init изменил {table}"
    print("repeat init OK", {table: len(json.loads(rows)) for table, rows in before.items()})


@contextmanager
def experiment():
    """Требует пустые цель и источники. Восстанавливает правила и убирает маркеры даже при ошибке."""
    check_objects()
    before = snapshot(TABLES)
    for table, rows in before.items():
        if not table.startswith("etl."):
            assert rows == "[]", f"Нужна пустая {table}"
    marker = "r71_" + uuid4().hex
    try:
        yield marker
    finally:
        try:
            pg(f"""
                BEGIN;
                UPDATE etl.table_config SET enabled=false,
                    retention_col=CASE WHEN id='in_retention' THEN 'changed_at' END,
                    retention_interval=CASE WHEN id='in_retention' THEN interval '30 days' END,
                    retention_batch=DEFAULT,
                    retention_mode=DEFAULT
                WHERE id IN ('in_retention','in_retention_full');
                DELETE FROM etl.table_state WHERE id='{marker}';
                DELETE FROM etl.row_state WHERE id='{marker}';
                DELETE FROM etl.run_log WHERE id='{marker}';
                TRUNCATE :"app".retention_dst;
                COMMIT;
            """)
        finally:
            seed_case("empty")
        assert snapshot(TABLES) == before, "После опыта изменились фикстуры или метаданные"


def main():
    """Проверяет стартовые объекты и устойчивость настроек и данных к повторному init."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--xe", action="store_true")
    setup = prepare(parser.parse_args().xe)
    check_permissions()
    with experiment() as marker:
        configure(FLOWS[0], column="observed_at", days=45)
        configure(FLOWS[1], column="observed_at", days=45, batch=3, enabled=False)
        pg(f"""
            BEGIN;
            INSERT INTO etl.table_state VALUES ('{marker}','2025-01-01',3,-1,now());
            INSERT INTO etl.row_state VALUES ('{marker}','preserve',1,3);
            CALL etl.log_load_error('{marker}',now(),'error','init marker');
            COMMIT;
        """)
        saved = metadata()
        for table in ("table_state", "row_state", "run_log"):
            assert any(row["id"] == marker for row in json.loads(saved["etl." + table])), table
        cutoff = datetime.fromisoformat("2025-03-01T03:00:00+03:00")
        seed_case("composite")
        repeat = seed_target(cutoff, "repeat")
        assert seed_target(cutoff, "repeat") == repeat
        seed_target(cutoff)
        check_init(setup, filled=True)
        seed_target(cutoff, "empty")
        seed_case("empty")
        check_init(setup, filled=False)
        assert metadata() == saved
        check_permissions()
    check_objects()
    print("baseline restored OK")


if __name__ == "__main__":
    main()
