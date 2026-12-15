"""Р6.1. Управление снимками и проверка объектов History на выделенном стенде."""

import argparse
from collections import Counter
import json
from uuid import uuid4

from access import check_contract
from fixtures import oracle_admin, snapshot
from lab import initialize, oracle, pg, prepare


# Каждый набор полностью заменяет снимок. Для повтора и возврата используем
# тот же набор, независимо от того, что оставил предыдущий опыт.
SNAPSHOTS = {
    "initial": ("A", "B"),
    "changed": ("A", "C"),
    "single": ("A",),
    "other": ("B",),
    "next": ("D",),
    "duplicates": ("A", "A"),
    "nulls": (None, None, "A"),
    "empty": (),
    "error": ("valid", "reject"),
    "original": ("leaf", "stone"),
}
TARGETS = {"diff": "history_diff_dst", "generation": "history_generation_dst"}


def _rows(output):
    return Counter(tuple(json.loads(row)) for row in output.splitlines() if row.strip())


def seed_history(name):
    """Фиксирует набор SNAPSHOTS в Oracle и сверяет его через SQL*Plus и FDW."""
    labels = SNAPSHOTS[name]
    statements = ["delete from history_src;"]
    for label in labels:
        value = "null" if label is None else "'" + label.replace("'", "''") + "'"
        statements.append(f"insert into history_src values ({value});")
    oracle_admin("\n".join(statements) + "\ncommit;")
    expected = Counter((label,) for label in labels)
    direct = oracle("select json_array(label null on null) from history_src;", reader=True)
    remote = pg('SET ROLE :"owner"; SELECT json_build_array(label) FROM :"src".history_src;')
    for source, output in (("Oracle", direct), ("FDW", remote)):
        assert _rows(output) == expected, (source, name, output)


def seed_excluded(*, changed):
    """Меняет только Oracle case_src. При load_cols=['label'] различается лишь скрытый id."""
    key = 2 if changed else 1
    oracle_admin(f"""
        delete from case_src;
        insert into case_src values (6,{key},'A',timestamp '2025-03-01 12:00:00');
        commit;
    """)
    direct = oracle("""
        select json_array(region_id,id,label,to_char(changed_at,'YYYY-MM-DD HH24:MI:SS.FF6')
                          null on null) from case_src;
    """, reader=True)
    remote = pg("""
        SET ROLE :"owner";
        SELECT json_build_array(region_id,id,label,to_char(changed_at,'YYYY-MM-DD HH24:MI:SS.US'))
        FROM :"src".case_src;
    """)
    for output in (direct, remote):
        assert _rows(output) == Counter([(6, key, "A", "2025-03-01 12:00:00.000000")]), output


def history_rows(profile):
    """Возвращает Counter полных строк diff или generation, включая время в UTC и дубли."""
    table = TARGETS[profile]
    columns = "label,load_id,loaded_at" + (",row_hash" if profile == "diff" else "")
    return _rows(pg(f'SELECT json_build_array({columns}) FROM :"app".{table};'))


def check_objects():
    """Сверяет отключённые потоки, проекцию, владельца, типы и обязательность полей."""
    configs = pg("""
        SET ROLE :"owner";
        SELECT c.id, c.profile, c.write_mode, c.delete_check_mode, c.row_hash, t.relname,
               etl.load_columns(c)
        FROM etl.table_config c JOIN pg_class t ON t.oid=c.target
        WHERE c.id IN ('in_history_diff','in_history_generation') AND NOT c.enabled
          AND c.direction='oracle2pg' AND c.load_mode='full' AND c.key_cols IS NULL
          AND c.watermark_col IS NULL AND c.load_cols IS NULL
          AND c.source=format('%I.history_src', :'src')::regclass
          AND t.relnamespace=format('%I', :'app')::regnamespace
          AND t.relowner=format('%I', :'app_owner')::regrole AND t.relkind='r'
        ORDER BY c.id;
    """)
    assert configs.splitlines() == [
        "in_history_diff|History-diff|diff_append|by_hash|t|history_diff_dst|label",
        "in_history_generation|History-generation|generation|generation|f|history_generation_dst|label",
    ], configs
    for profile, table in TARGETS.items():
        columns = pg(f"""
            SELECT attname,atttypid::regtype,attnotnull FROM pg_attribute
            WHERE attrelid=format('%I.{table}', :'app')::regclass AND attnum>0 AND NOT attisdropped
            ORDER BY attnum;
        """)
        expected = ["label|text|f", "load_id|bigint|t", "loaded_at|timestamp with time zone|t"]
        if profile == "diff":
            expected.append("row_hash|text|t")
        assert columns.splitlines() == expected, (table, columns)
    print("disabled flows and columns OK", configs)


def check_permissions():
    """Проверяет реальные блокировки и отказ без MAINTAIN для обеих целей PG 17."""
    check_contract()
    for table in TARGETS.values():
        privileges = pg(f"""
            SELECT p FROM unnest(ARRAY['DELETE','TRUNCATE','TRIGGER','MAINTAIN','INSERT']) p
            WHERE has_table_privilege(:'owner',format('%I.{table}', :'app'),p) ORDER BY p;
            SELECT 'extra' WHERE has_any_column_privilege(
                :'owner',format('%I.{table}', :'app'),'SELECT,UPDATE,REFERENCES');
        """)
        assert privileges.splitlines() == ["INSERT", "MAINTAIN"], (table, privileges)
        lock = f"""
            SET LOCAL ROLE :"owner";
            SELECT etl.lock_relation(format('%I.{table}', :'app')::regclass, true);
        """
        error = pg(f'BEGIN; REVOKE MAINTAIN ON :"app".{table} FROM :"owner";' + lock, failure=True)
        assert "permission denied" in error and table in error, error
        assert pg("BEGIN;" + lock + f"""
            SELECT mode FROM pg_locks WHERE pid=pg_backend_pid() AND granted
              AND relation=format('%I.{table}', :'app')::regclass;
            ROLLBACK;
        """) == "ShareRowExclusiveLock"
    print("INSERT, MAINTAIN and ShareRowExclusiveLock OK")


def check_init(setup, *, filled):
    """Сравнивает все поля двух источников, двух целей и четырёх таблиц §7."""
    tables = {':"src"': ("history_src", "case_src"), ':"app"': tuple(TARGETS.values())}
    before = snapshot(tables)
    for table, rows in before.items():
        assert (rows != "[]") == (filled or table.startswith("etl.")), table
    initialize(setup)
    after = snapshot(tables)
    for table, rows in before.items():
        assert after[table] == rows, f"init изменил {table}"
    print("repeat init OK", {name: len(json.loads(rows)) for name, rows in before.items()})


def check_inserts():
    """Проверяет повтор хэша, кратность поколения и откат при нарушении CHECK прямым DML."""
    pg("""
        BEGIN;
        SET LOCAL ROLE :"owner";
        INSERT INTO :"app".history_diff_dst VALUES
          ('A',1,'2025-03-01 00:00+00','same'), ('A',3,'2025-03-03 00:00+00','same');
        INSERT INTO :"app".history_generation_dst VALUES
          (NULL,1,'2025-03-01 00:00+00'), (NULL,1,'2025-03-01 00:00+00');
        COMMIT;
    """)
    first = "2025-03-01T00:00:00+00:00"
    assert history_rows("diff") == Counter([
        ("A", 1, first, "same"), ("A", 3, "2025-03-03T00:00:00+00:00", "same")])
    assert history_rows("generation") == Counter([(None, 1, first)] * 2)
    seed_history("error")
    for profile, table in TARGETS.items():
        before = history_rows(profile)
        extra = ", 'test'" if profile == "diff" else ""
        error = pg(f"""
            SET ROLE :"owner";
            INSERT INTO :"app".{table} SELECT label,4,now(){extra} FROM :"src".history_src;
        """, failure=True)
        assert f"history_{profile}_label" in error, error
        assert history_rows(profile) == before, table
    print("repeated hash, duplicate NULLs and two CHECK failures OK")


def main():
    """Проверяет init на выделенном стенде с исходными настройками и пустыми целями."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--xe", action="store_true")
    setup = prepare(parser.parse_args().xe)
    check_objects()
    check_permissions()
    for table in TARGETS.values():
        assert not pg(f'SELECT 1 FROM :"app".{table} LIMIT 1;'), f"Нужна пустая {table}"
    assert not oracle("select 1 from case_src;", reader=True), "Нужна пустая Oracle case_src"
    original = _rows(oracle("select json_array(label null on null) from history_src;", reader=True))
    assert not original or original == Counter([("leaf",), ("stone",)]), original
    baseline = snapshot({})
    marker = "r61_" + uuid4().hex
    pg(f"""
        BEGIN;
        UPDATE etl.table_config SET source=format('%I.case_src', :'src')::regclass,
            load_cols=ARRAY['label'] WHERE id='in_history_diff';
        UPDATE etl.table_config SET enabled=true WHERE id='in_history_generation';
        INSERT INTO etl.table_state VALUES ('{marker}',NULL,3,-1,now());
        INSERT INTO etl.row_state VALUES ('{marker}','same',1,3);
        CALL etl.log_load_error('{marker}',now(),'error','init marker');
        COMMIT;
    """)
    try:
        for name in ("initial", "initial", "changed", "single", "initial", "other",
                     "next", "duplicates", "nulls", "empty"):
            seed_history(name)
        for changed in (False, True):
            seed_excluded(changed=changed)
            assert pg("""
                SET ROLE :"owner";
                SELECT etl.load_columns(c) FROM etl.table_config c
                WHERE id='in_history_diff' AND source=format('%I.case_src', :'src')::regclass
                  AND load_cols=ARRAY['label'];
            """) == "label"
        print("snapshots and change outside load_cols OK")
        check_inserts()
        check_init(setup, filled=True)
        pg('TRUNCATE :"app".history_diff_dst, :"app".history_generation_dst;')
        seed_history("empty")
        oracle_admin("delete from case_src;\ncommit;")
        check_init(setup, filled=False)
        check_permissions()
    finally:
        pg(f"""
            BEGIN;
            UPDATE etl.table_config SET source=format('%I.history_src', :'src')::regclass,
                load_cols=NULL WHERE id='in_history_diff';
            UPDATE etl.table_config SET enabled=false WHERE id='in_history_generation';
            DELETE FROM etl.table_state WHERE id='{marker}';
            DELETE FROM etl.row_state WHERE id='{marker}';
            DELETE FROM etl.run_log WHERE id='{marker}';
            TRUNCATE :"app".history_diff_dst, :"app".history_generation_dst;
            COMMIT;
        """)
        oracle_admin("delete from case_src;\ncommit;")
        seed_history("original" if original else "empty")
    check_objects()
    assert snapshot({}) == baseline, "После очистки изменились метаданные"


if __name__ == "__main__":
    main()
