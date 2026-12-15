"""Проверки публичного вызова обоих профилей History на выделенном стенде."""

from datetime import datetime
import json
import re

from fixtures import snapshot
from history_fixtures import TARGETS
from lab import check_log, last_run_id, pg, state
from load_trace import TRACE, source_scan, traced_pg


def parse_time(value):
    """Читает timestamptz из JSON PostgreSQL с нулём или 1–6 знаками после точки."""
    # PostgreSQL опускает конечные нули, а fromisoformat в Python 3.10
    # принимает только 3 или 6 знаков дробной части.
    return datetime.strptime(value, "%Y-%m-%dT%H:%M:%S" + (".%f" if "." in value else "") + "%z")


def attempt(profile, setup="", cleanup=""):
    """Вызывает публичный вход от runner, снимает планы и аудит только для этой транзакции."""
    return f"""
        BEGIN;
        SET LOCAL statement_timeout='30s';
        {setup}
        CREATE FUNCTION pg_temp.observe() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN RAISE NOTICE 'history % %', TG_LEVEL, TG_OP; RETURN NULL; END;
        $$;
        CREATE TRIGGER operations AFTER INSERT OR UPDATE OR DELETE OR TRUNCATE ON :"app".{TARGETS[profile]}
            FOR EACH STATEMENT EXECUTE FUNCTION pg_temp.observe();
        CREATE TRIGGER writes AFTER INSERT OR UPDATE OR DELETE ON :"app".{TARGETS[profile]}
            FOR EACH ROW EXECUTE FUNCTION pg_temp.observe();
        {TRACE}
        SET LOCAL ROLE :"runner";
        CALL etl.load('in_history_{profile}');
        RESET ROLE;
        SET LOCAL auto_explain.log_min_duration=-1;
        DROP TRIGGER writes ON :"app".{TARGETS[profile]};
        DROP TRIGGER operations ON :"app".{TARGETS[profile]};
        {cleanup}
        COMMIT;
    """


def check_trace(trace, profile, run, source, size, inserted):
    """Сверяет единственное исполненное чтение и полный аудит успешной записи с журналом."""
    _, scan = source_scan(trace, run, source, size, unread_target=TARGETS[profile])
    assert scan["Node Type"] == "Foreign Scan", scan
    writes = re.findall(r"NOTICE:  history (\w+ \w+)", trace)
    assert writes == (["ROW INSERT"] * inserted + ["STATEMENT INSERT"] if inserted else []), writes


def checked_load(profile, number, source, size, counts, *, watermark=None, setup="", cleanup=""):
    """Возвращает журнал и вывод после проверки одного чтения, вставок и состояния потока."""
    flow = "in_history_" + profile
    last = last_run_id()
    output, trace = traced_pg(attempt(profile, setup, cleanup))
    log = check_log(last, flow, "History-" + profile, "oracle2pg", counts)
    check_trace(trace, profile, log["run_id"], source, size, log["inserted"])

    current = state(flow)
    assert current["last_load_id"] == number and current["last_run_id"] == log["run_id"], current
    assert current["last_watermark"] == watermark, current
    assert parse_time(log["started_at"]) <= parse_time(current["updated_at"]) <= parse_time(log["finished_at"]), current
    return log, output


def projection_probe(profile, counts, sql):
    """Сверяет журнал пробы проекции до отката и возвращает строки проверяемой цели."""
    # Обе пробы начинают с номера 17. После ROLLBACK запись запуска уже недоступна.
    result = pg(f"""
        BEGIN;
        {sql}
        SELECT json_build_array(r.run_id, s.last_load_id, s.last_watermark, r.profile,
                                r.direction, r.status, r.error, r.inserted, r.updated,
                                r.deleted, r.new_versions)
        FROM etl.table_state s JOIN etl.run_log r ON r.run_id=s.last_run_id AND r.id=s.id
        WHERE s.id='in_history_{profile}' AND r.started_at <= s.updated_at
          AND s.updated_at <= r.finished_at;
        ROLLBACK;
    """)
    *rows, summary = result.splitlines()
    run, *fields = json.loads(summary)
    assert fields == [18, "2025-01-01T00:00:00", "History-" + profile, "oracle2pg",
                      "ok", None, *counts], summary
    print(profile, "projection run", run, fields)
    return rows


def rejected(profile, tables, reason, setup=""):
    """Подтверждает откат из нового сеанса и отдельно сохраняет исходную ошибку от runner."""
    flow = "in_history_" + profile
    before, last = snapshot(tables), last_run_id()
    started = pg("SELECT clock_timestamp();")
    output = pg(attempt(profile, setup), failure=True)
    error = output[output.index("ERROR:"):]
    assert reason in error, error
    assert snapshot(tables) == before, "После отката изменились данные или метаданные"
    pg(f"""
        SET ROLE :"runner";
        CALL etl.log_load_error('{flow}','{started}','error','{error.replace("'", "''")}');
    """)
    log = check_log(last, flow, "History-" + profile, "oracle2pg", (0, 0, 0, 0), error)
    assert log["error"] == error, log
    after = snapshot(tables)
    assert all(after[k] == v for k, v in before.items() if k != "etl.run_log")
    print("error", log["run_id"], reason, state(flow))


def broken_source(profile):
    """Возвращает SQL подмены источника на представление с ошибкой при вычислении поля."""
    return f"""
        SET LOCAL ROLE :"owner";
        CREATE FUNCTION :"filt".fail_history(text) RETURNS text LANGUAGE plpgsql AS $$
            BEGIN RAISE EXCEPTION 'history source failure'; END;
        $$;
        CREATE VIEW :"filt".broken_history AS SELECT :"filt".fail_history(label) AS label
            FROM :"src".history_src;
        UPDATE etl.table_config SET source=format('%I.broken_history', :'filt')::regclass
            WHERE id='in_history_{profile}';
        RESET ROLE;
    """


def read_failure(profile, tables):
    """Вызывает ошибку при вычислении поля в доверенном представлении над FDW."""
    rejected(profile, tables, "history source failure", broken_source(profile))


def skipped_insert(profile, tables, reason):
    """Триггер пропускает B из снимка A,B. Успех с неполной записью недопустим."""
    rejected(profile, tables, reason, f"""
        CREATE FUNCTION pg_temp.skip_one() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN IF NEW.label='B' THEN RETURN NULL; END IF; RETURN NEW; END;
        $$;
        CREATE TRIGGER suppress BEFORE INSERT ON :"app".{TARGETS[profile]}
            FOR EACH ROW EXECUTE FUNCTION pg_temp.skip_one();
    """)
