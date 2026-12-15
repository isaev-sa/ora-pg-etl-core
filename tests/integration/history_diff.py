"""Р6.3. Сценарий 08 и независимые серии History-diff на выделенном стенде."""

import argparse
from collections import Counter
from contextlib import contextmanager
from datetime import datetime
from hashlib import md5
import json
import re

from access import check_contract
from fixtures import oracle_admin, snapshot
from history_fixtures import SNAPSHOTS, check_objects, history_rows, seed_excluded, seed_history
from lab import check_log, initialize, last_run_id, oracle, pg, prepare, state
from load_trace import TRACE, source_scan, traced_pg


FLOW = "in_history_diff"
TABLES = {':"app"': ("history_diff_dst",), ':"src"': ("history_src", "case_src")}


def digest(record):
    """Хэш известного текста составной строки, независимо от SQL загрузчика."""
    return md5(record.encode("utf-8")).hexdigest()


def parse_time(value):
    """Читает timestamptz из JSON PostgreSQL с нулём или 1–6 знаками после точки."""
    # PostgreSQL опускает конечные нули, а fromisoformat в Python 3.10
    # принимает только 3 или 6 знаков дробной части.
    return datetime.strptime(value, "%Y-%m-%dT%H:%M:%S" + (".%f" if "." in value else "") + "%z")


def seen():
    """Возвращает всю историю наблюдений потока, включая исчезнувшие строки."""
    return json.loads(pg(f"""
        SELECT coalesce(json_object_agg(row_hash, json_build_array(first_seen_load,last_seen_load)), '{{}}')
        FROM etl.row_state WHERE id='{FLOW}';
    """))


def attempt(setup="", cleanup=""):
    """Вызывает публичный вход от runner, снимает планы и аудит только для этой транзакции."""
    return f"""
        BEGIN;
        SET LOCAL statement_timeout='30s';
        {setup}
        CREATE FUNCTION pg_temp.observe() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN RAISE NOTICE 'history % %', TG_LEVEL, TG_OP; RETURN NULL; END;
        $$;
        CREATE TRIGGER operations AFTER INSERT OR UPDATE OR DELETE OR TRUNCATE ON :"app".history_diff_dst
            FOR EACH STATEMENT EXECUTE FUNCTION pg_temp.observe();
        CREATE TRIGGER writes AFTER INSERT OR UPDATE OR DELETE ON :"app".history_diff_dst
            FOR EACH ROW EXECUTE FUNCTION pg_temp.observe();
        {TRACE}
        SET LOCAL ROLE :"runner";
        CALL etl.load('{FLOW}');
        RESET ROLE;
        SET LOCAL auto_explain.log_min_duration=-1;
        DROP TRIGGER writes ON :"app".history_diff_dst;
        DROP TRIGGER operations ON :"app".history_diff_dst;
        {cleanup}
        COMMIT;
    """


class History:
    """Ожидаемые версии и границы наблюдений одной серии, начиная с пустой цели."""

    def __init__(self):
        self.number = 0
        self.versions = Counter()
        self.observations = {}

    def load(self, rows, added, *, source="history_src", setup="", cleanup=""):
        """Сверяет один скан, DML, журнал, обе таблицы состояния и каждую версию после COMMIT."""
        last = last_run_id()
        output, trace = traced_pg(attempt(setup, cleanup))
        self.number += 1
        counts = (len(added), 0, 0, len(added))
        log = check_log(last, FLOW, "History-diff", "oracle2pg", counts)
        run = log["run_id"]
        _, scan = source_scan(trace, run, source, len(rows), unread_target="history_diff_dst")
        assert scan["Node Type"] == "Foreign Scan", scan
        writes = re.findall(r"NOTICE:  history (\w+ \w+)", trace)
        assert writes == (["ROW INSERT"] * len(added) + ["STATEMENT INSERT"] if added else []), writes

        current = state(FLOW)
        assert current["last_load_id"] == self.number and current["last_run_id"] == run, current
        assert current["last_watermark"] is None, current
        start, end = parse_time(log["started_at"]), parse_time(log["finished_at"])
        assert start <= parse_time(current["updated_at"]) <= end, current
        for _, key in rows:
            self.observations.setdefault(key, [self.number, self.number])[1] = self.number
        actual = seen()
        assert actual == self.observations, (actual, self.observations)

        versions = history_rows("diff")
        stamp = None
        if added:
            stamps = {time for _, number, time, _ in versions if number == self.number}
            assert len(stamps) == 1, stamps
            stamp = stamps.pop()
            assert start <= parse_time(stamp) <= end, (log, stamp)
            self.versions.update((label, self.number, stamp, key) for label, key in added)
        assert versions == self.versions, (versions - self.versions, self.versions - versions)
        print(source, "run", run, "ok", counts, "load", self.number, "stamp", stamp,
              "total", versions.total(), "seen", actual)
        return output

    def labels(self, name, *added):
        """Меняет весь одноколоночный снимок. Новые версии задаёт сценарий явно."""
        seed_history(name)

        def row(label):
            return label, digest("()" if label is None else f"({label})")

        self.load([row(label) for label in SNAPSHOTS[name]], [row(label) for label in added])


@contextmanager
def series():
    """Очищает только изначально пустые фикстуры между независимыми сериями."""
    assert not history_rows("diff") and not seen() and state(FLOW) is None, "Нужна пустая история diff"
    last = last_run_id()
    pg(f"UPDATE etl.table_config SET enabled=true WHERE id='{FLOW}';")
    try:
        yield History()
    finally:
        pg(f"""
            BEGIN;
            TRUNCATE :"app".history_diff_dst;
            DELETE FROM etl.row_state WHERE id='{FLOW}';
            DELETE FROM etl.table_state WHERE id='{FLOW}';
            DELETE FROM etl.run_log WHERE id='{FLOW}' AND run_id>{last};
            UPDATE etl.table_config SET enabled=false, source=format('%I.history_src', :'src')::regclass,
                load_cols=NULL WHERE id='{FLOW}';
            COMMIT;
        """)


def check_08(setup):
    """Проверяет возвраты после изменения и пустого снимка, включая повтор init."""
    with series() as history:
        history.labels("single", "A")
        history.labels("single")
        history.labels("other", "B")
        history.labels("single", "A")
        history.labels("empty")
        before = snapshot(TABLES)
        initialize(setup)
        assert snapshot(TABLES) == before, "init изменил историю, источник или метаданные"
        check_contract()
        history.labels("single", "A")
        history.labels("duplicates")
        print("08 versions", history.versions)


def rejected(reason, setup=""):
    """Подтверждает откат из нового сеанса и отдельно сохраняет исходную ошибку от runner."""
    before, last = snapshot(TABLES), last_run_id()
    started = pg("SELECT clock_timestamp();")
    output = pg(attempt(setup), failure=True)
    error = output[output.index("ERROR:"):]
    assert reason in error, error
    assert snapshot(TABLES) == before, "После отката изменились данные или метаданные"
    pg(f"""
        SET ROLE :"runner";
        CALL etl.log_load_error('{FLOW}','{started}','error','{error.replace("'", "''")}');
    """)
    log = check_log(last, FLOW, "History-diff", "oracle2pg", (0, 0, 0, 0), error)
    assert log["error"] == error, log
    after = snapshot(TABLES)
    assert all(after[k] == v for k, v in before.items() if k != "etl.run_log")
    print("error", log["run_id"], reason, state(FLOW))


def check_changes():
    """Проверяет дубли, частичный возврат, NULL и повтор после отказов чтения и записи."""
    with series() as history:
        history.labels("duplicates", "A")
        history.labels("initial", "B")
        history.labels("changed", "C")
        history.labels("nulls", None)
        history.labels("other", "B")
        history.labels("nulls", "A", None)
        seed_history("next")
        rejected("history source failure", f"""
            SET LOCAL ROLE :"owner";
            CREATE FUNCTION :"filt".fail_diff(text) RETURNS text LANGUAGE plpgsql AS $$
                BEGIN RAISE EXCEPTION 'history source failure'; END;
            $$;
            CREATE VIEW :"filt".broken_diff AS SELECT :"filt".fail_diff(label) AS label
                FROM :"src".history_src;
            UPDATE etl.table_config SET source=format('%I.broken_diff', :'filt')::regclass WHERE id='{FLOW}';
            RESET ROLE;
        """)
        history.labels("next", "D")
        seed_history("error")
        rejected('violates check constraint "history_diff_label"')
        seed_history("initial")
        rejected("ожидалось 2 версий, вставлено 1", """
            CREATE FUNCTION pg_temp.skip_one() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN IF NEW.label='B' THEN RETURN NULL; END IF; RETURN NEW; END;
            $$;
            CREATE TRIGGER suppress BEFORE INSERT ON :"app".history_diff_dst
                FOR EACH ROW EXECUTE FUNCTION pg_temp.skip_one();
        """)
        history.labels("initial", "A", "B")


def check_projection():
    """Меняет только id вне load_cols, затем проверяет порядок представления и timestamptz."""
    with series() as history:
        history.labels("empty")
        pg(f"""
            UPDATE etl.table_config SET source=format('%I.case_src', :'src')::regclass,
                load_cols=ARRAY['label'] WHERE id='{FLOW}';
        """)
        for key in (1, 2):
            seed_excluded(changed=key == 2)
            rows = [("A", digest(f'(6,{key},A,"2025-03-01 12:00:00")'))]
            history.load(rows, rows, source="case_src")
        settings = "SET LOCAL DateStyle='SQL, DMY'; SET LOCAL TIME ZONE 'Pacific/Auckland';"
        history.load(rows, [], source="case_src", setup=settings)

        # Имя служебного поля в источнике участвует в хэше, но не в пересечении.
        view = f"""
            SET LOCAL ROLE :"owner";
            CREATE VIEW :"filt".diff_dates AS
                SELECT changed_at AT TIME ZONE 'UTC' AS row_hash, label, id, region_id FROM :"src".case_src;
            UPDATE etl.table_config SET source=format('%I.diff_dates', :'filt')::regclass,
                load_cols=NULL WHERE id='{FLOW}';
            RESET ROLE;
        """
        restore = f"""
            UPDATE etl.table_config SET source=format('%I.case_src', :'src')::regclass WHERE id='{FLOW}';
            DROP VIEW :"filt".diff_dates;
        """
        rows = [("A", digest('("2025-03-01 12:00:00+00",A,2,6)'))]
        history.load(rows, rows, source="case_src", setup=view, cleanup=restore)
        output = history.load(rows, [], source="case_src", setup=view + settings,
                              cleanup=restore + "SHOW DateStyle; SHOW TimeZone;")
        assert output.splitlines() == ["SQL, DMY", "Pacific/Auckland"], output


def check_selection():
    """Различает проекции на одной цели и исключает совпавший хэш другого потока."""
    seed_excluded(changed=True)
    key = digest('(6,2,A,"2025-03-01 12:00:00")')
    before = snapshot(TABLES)
    for cols, expected_id in (("ARRAY['label']", -1), ("NULL", 2)):
        result = pg(f"""
            BEGIN;
            SET LOCAL ROLE :"owner";
            CREATE TEMP TABLE projection (label text, id int DEFAULT -1, load_id bigint,
                                          loaded_at timestamptz, row_hash text);
            UPDATE etl.table_config SET enabled=true, source=format('%I.case_src', :'src')::regclass,
                target='pg_temp.projection', load_cols={cols} WHERE id='{FLOW}';
            INSERT INTO etl.table_state(id,last_load_id,last_watermark) VALUES ('{FLOW}',17,'2025-01-01');
            INSERT INTO etl.row_state VALUES ('other_diff','{key}',1,17);
            SET LOCAL ROLE :"runner";
            CALL etl.load('{FLOW}');
            SET LOCAL ROLE :"owner";
            SELECT label,id,load_id,loaded_at IS NOT NULL,row_hash FROM projection;
            SELECT id,first_seen_load,last_seen_load FROM etl.row_state
                WHERE row_hash='{key}' AND id IN ('{FLOW}','other_diff') ORDER BY id;
            SELECT last_load_id,last_watermark FROM etl.table_state WHERE id='{FLOW}';
            ROLLBACK;
        """)
        assert result.splitlines() == [
            f"A|{expected_id}|18|t|{key}", f"{FLOW}|18|18", "other_diff|1|17", "18|2025-01-01 00:00:00",
        ], result
        assert snapshot(TABLES) == before, "Изменения CALL сохранились после ROLLBACK"
        print(cols, "explicit rollback", result)


def check_formats():
    """Проверяет повтор с другим выводом bytea и различимость близких float8 вне проекции."""
    with series() as history:
        seed_history("single")
        for ratio, change_settings, new in (
            ("1.0000001", False, True),
            ("1.0000001", True, False),
            ("1.0000002", True, True),
        ):
            setup = f"""
                SET LOCAL ROLE :"owner";
                CREATE VIEW :"filt".diff_formats AS
                    SELECT label, convert_to(label,'UTF8') AS raw, {ratio}::float8 AS ratio,
                           1::money AS amount FROM :"src".history_src;
                UPDATE etl.table_config SET source=format('%I.diff_formats', :'filt')::regclass,
                    load_cols=ARRAY['label'] WHERE id='{FLOW}';
                RESET ROLE;
            """
            cleanup = f"""
                UPDATE etl.table_config SET source=format('%I.history_src', :'src')::regclass WHERE id='{FLOW}';
                DROP VIEW :"filt".diff_formats;
                SHOW bytea_output;
                SHOW extra_float_digits;
            """
            if change_settings:
                setup += "SET LOCAL bytea_output='escape'; SET LOCAL extra_float_digits=-12;"
            rows = [("A", digest(rf'(A,"\\x41",{ratio},$1.00)'))]
            output = history.load(rows, rows if new else [], setup=setup, cleanup=cleanup)
            assert output.splitlines() == (["escape", "-12"] if change_settings else ["hex", "1"]), output


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--xe", action="store_true")
    setup = prepare(parser.parse_args().xe)
    check_objects()
    check_contract()
    assert not oracle("select 1 from case_src;", reader=True), "Нужна пустая Oracle case_src"
    original = oracle("select json_array(label null on null) from history_src;", reader=True)
    assert sorted(original.splitlines()) in ([], ['["leaf"]', '["stone"]']), original
    baseline = snapshot(TABLES)
    try:
        check_08(setup)
        check_changes()
        check_projection()
        check_selection()
        check_formats()
    finally:
        oracle_admin("delete from case_src;\ncommit;")
        seed_history("original" if original else "empty")
    assert snapshot(TABLES) == baseline, "Не восстановлены исходные наборы"
