"""Проверки диспетчера на выделенном контуре. Запуск из docker/."""

import argparse

from lab import last_run_id, oracle, pg, prepare, state
from replace import target


def check_overrides():
    """Проверяет имена и порядок параметров, эффективные оси и неизменность конфига."""
    # Даже при заполненной state_dst обе версии должны соответствовать одному новому ключу.
    free_id = int(oracle("select nvl(max(id),0)+1 from state_dst;"))
    for flow, profile, inserted, direction, other, call in [
        ("in", "State-replace", 2, "oracle2pg", "pg2oracle",
         "p_direction => 'oracle2pg', p_id => 'in', p_delete_check => 'none', p_load_mode => 'full'"),
        ("out", "State-replace", 2, "pg2oracle", "oracle2pg", "'out', 'full', 'none', 'pg2oracle'"),
        ("in_full", "State-full", 10000, "oracle2pg", "pg2oracle",
         "'in_full', 'full', 'none', 'oracle2pg'"),
        ("out_case_full", "State-full", 0, "pg2oracle", "oracle2pg",
         "p_id => 'out_case_full', p_direction => 'pg2oracle', p_load_mode => 'full', p_delete_check => 'none'"),
        ("in_versions", "State-incremental", 1, "oracle2pg", "pg2oracle",
         "'in_versions', 'incremental', 'none', 'oracle2pg'"),
        ("out_versions", "State-incremental", 1, "pg2oracle", "oracle2pg",
         "p_direction => 'pg2oracle', p_load_mode => 'incremental', p_id => 'out_versions', p_delete_check => 'none'"),
        ("in_event", "Event-append", 3, "oracle2pg", "pg2oracle",
         "p_id => 'in_event', p_direction => 'oracle2pg', p_load_mode => 'incremental', p_delete_check => 'none'"),
        ("out_event", "Event-append", 3, "pg2oracle", "oracle2pg",
         "'out_event', 'incremental', 'none', 'pg2oracle'"),
        ("in_history_diff", "History-diff", 2, "oracle2pg", "pg2oracle",
         "'in_history_diff', 'full', 'by_hash', 'oracle2pg'"),
        ("in_history_generation", "History-generation", 2, "oracle2pg", "pg2oracle",
         "'in_history_generation', 'full', 'generation', 'oracle2pg'"),
    ]:
        watermark = {
            "Event-append": "2025-01-01 00:00:03",
            "State-incremental": "2025-01-01 02:46:40",
        }.get(profile, "")
        mode = "full" if profile in ("Event-append", "State-incremental") else "incremental"
        setup = {
            "in_full": 'DELETE FROM :"app".state_dst;',
            "in_versions": 'DELETE FROM :"app".state_dst;',
            "out_versions": f'UPDATE :"app".versions_src SET id={free_id};',
            "out_case_full": 'DELETE FROM :"app".case_src;',
        }.get(flow, "")
        if profile in ("History-diff", "History-generation"):
            # Две известные строки независимо от содержимого изменяемой history_src.
            setup = f"""
                UPDATE etl.table_config SET source=format('%I.catalog', :'filt')::regclass
                    WHERE id='{flow}';
            """
        deleted = len(target(flow)) if profile == "State-replace" else 0
        versions = inserted if profile == "History-diff" else 0
        check = "none" if profile == "History-diff" else "by_hash"
        # Смена направления при регистрации перепривязывает маршрут. Параметр
        # разового вызова не может восстановить прежнее подтверждение.
        denied = pg(f"""
            BEGIN;
            {setup}
            UPDATE etl.table_config SET enabled=true, direction='{other}', load_mode='{mode}',
                delete_check_mode='{check}' WHERE id='{flow}';
            SET LOCAL ROLE :"runner";
            CALL etl.load({call});
        """, failure=True)
        assert "фактический маршрут отличается от зарегистрированного" in denied, denied
        result = pg(rf"""
            BEGIN;
            {setup}
            UPDATE etl.table_config SET enabled=true, load_mode='{mode}',
                delete_check_mode='{check}' WHERE id='{flow}';
            SELECT to_jsonb(c) AS saved_config FROM etl.table_config c WHERE id='{flow}' \gset
            DELETE FROM etl.table_state WHERE id='{flow}';
            SET LOCAL ROLE :"runner";
            CALL etl.load({call});
            RESET ROLE;
            SELECT r.run_id, to_jsonb(c) = :'saved_config'::jsonb, r.profile, r.direction,
                   r.status, r.inserted, r.updated, r.deleted, r.new_versions, s.last_watermark
            FROM etl.table_config c JOIN etl.table_state s USING (id)
            JOIN etl.run_log r ON r.run_id=s.last_run_id AND r.id=c.id
            WHERE c.id='{flow}' AND r.error IS NULL AND r.started_at <= r.finished_at;
            ROLLBACK;
        """)
        run_id, _, fields = result.partition("|")
        assert run_id.isdigit() and fields == (
            f"t|{profile}|{direction}|ok|{inserted}|0|{deleted}|{versions}|{watermark}"
        ), result
        print(flow, result, "unregistered direction rejected")
    print("named and positional overrides OK")


def check_rejections():
    """Даже при откате nextval оставил бы след ранней записи running."""
    sequence = "SELECT last_value, is_called FROM etl.run_log_run_id_seq;"
    before = pg(sequence)
    # Исходный профиль должен остаться в диагностике даже при смене режима.
    cases = [
        ("in", "oracle2pg", "State-incremental", "incremental", "upsert", "none", "full"),
        ("out", "pg2oracle", "State-full", "full", "upsert", "none", "incremental"),
        ("out", "pg2oracle", "State-incremental", "incremental", "upsert", "none", "full"),
        ("out", "pg2oracle", "State-full", "full", "upsert", "by_hash", None),
        ("out", "pg2oracle", "State-full", "full", "append_only", "none", None),
        ("out", "invalid", "State-full", "full", "upsert", "none", None),
        ("in", "oracle2pg", "State-full", "full", "upsert", "none", "incremental"),
        ("in", "oracle2pg", "State-full", "full", "upsert", "by_hash", None),
        ("in", "oracle2pg", "State-incremental", "incremental", "append_only", "none", None),
        ("out", "pg2oracle", "State-incremental", "incremental", "upsert", "by_hash", None),
        ("in", "invalid", "State-incremental", "incremental", "upsert", "none", None),
        ("in", "oracle2pg", "Event-append", "incremental", "append_only", "none", "full"),
        ("out", "pg2oracle", "Event-append", "incremental", "append_only", "none", "full"),
        ("in", "oracle2pg", "Event-append", "incremental", "upsert", "none", None),
        ("out", "pg2oracle", "Event-append", "incremental", "append_only", "by_hash", None),
        ("in", "invalid", "Event-append", "incremental", "append_only", "none", None),
        ("in", "oracle2pg", "History-diff", "full", "diff_append", "by_hash", "incremental"),
        ("in", "oracle2pg", "History-diff", "full", "append_only", "by_hash", None),
        ("in", "oracle2pg", "History-diff", "full", "diff_append", "generation", None),
        ("out", "pg2oracle", "History-diff", "full", "diff_append", "by_hash", None),
        ("in", "oracle2pg", "History-generation", "full", "generation", "generation", "incremental"),
        ("in", "oracle2pg", "History-generation", "full", "diff_append", "generation", None),
        ("in", "oracle2pg", "History-generation", "full", "generation", "by_hash", None),
        ("out", "pg2oracle", "History-generation", "full", "generation", "generation", None),
        ("in", "oracle2pg", "State-full", "full", "replace", "none", None),
        ("out", "pg2oracle", "State-replace", "full", "upsert", "none", None),
        ("in", "invalid", "State-replace", "full", "replace", "none", None),
    ]
    for flow, direction, profile, mode, write, check, override in cases:
        argument = "NULL" if override is None else f"'{override}'"
        error = pg(f"""
            BEGIN;
            UPDATE etl.table_config SET direction='{direction}', profile='{profile}',
                load_mode='{mode}', write_mode='{write}', delete_check_mode='{check}' WHERE id='{flow}';
            SET LOCAL ROLE :"runner";
            CALL etl.load('{flow}', {argument});
            ROLLBACK;
        """, failure=True)
        axes = f"{direction}, {profile}, {override or mode}, {write}, {check}"
        assert f"Поток {flow}: неподдерживаемые параметры {axes}" in error, (axes, error)
    overrides = [
        ("in_case", "p_delete_check => 'by_hash'", "oracle2pg, State-incremental, incremental, upsert, by_hash"),
        ("out_case", "p_direction => 'invalid'", "invalid, State-incremental, incremental, upsert, none"),
        ("in_history_diff", "p_direction => 'pg2oracle'", "pg2oracle, History-diff, full, diff_append, by_hash"),
        ("in_history_diff", "p_delete_check => 'none'", "oracle2pg, History-diff, full, diff_append, none"),
        ("in_history_generation", "p_direction => 'pg2oracle'", "pg2oracle, History-generation, full, generation, generation"),
        ("in_history_generation", "p_delete_check => 'none'", "oracle2pg, History-generation, full, generation, none"),
    ]
    for flow, argument, axes in overrides:
        error = pg(f"""
            BEGIN;
            UPDATE etl.table_config SET enabled=true WHERE id='{flow}';
            SET LOCAL ROLE :"runner";
            CALL etl.load('{flow}', {argument});
        """, failure=True)
        assert f"Поток {flow}: неподдерживаемые параметры {axes}" in error, error
    assert pg(sequence) == before, "проверка профиля выполнена после создания записи running"
    print("rejected before running", len(cases) + len(overrides))


def check_key_requirement():
    """Изолирует проверку способа записи от доступности профиля в диспетчере."""
    setup = """
        BEGIN;
        SET LOCAL ROLE :"owner";
        UPDATE etl.table_config SET target=format('%I.event_dst', :'dst')::regclass,
            write_mode='{mode}' WHERE id='out';
        SELECT etl.validate_pg2oracle(c) FROM etl.table_config c WHERE id='out';
        ROLLBACK;
    """
    for mode in ("replace", "upsert"):
        error = pg(setup.format(mode=mode), failure=True)
        assert "не задан key=true" in error, error
    pg(setup.format(mode="append_only"))
    print("Oracle key requirement OK")


def check_result():
    """Проверяет общий выход на ненулевых счётчиках без добавления тестового профиля."""
    sql = """
        BEGIN;
        SET LOCAL ROLE :"owner";
        DELETE FROM etl.table_state WHERE id='dispatch_probe';
    """
    for candidate in ("2025-02-01", "2025-01-01", "2025-03-01"):
        sql += rf"""
            INSERT INTO etl.run_log(id,status) VALUES ('dispatch_probe','running') RETURNING run_id \gset
            CALL etl.finish_load('dispatch_probe', :run_id,
                ROW(11,22,33,44,timestamp '{candidate}',NULL)::etl.load_result);
            SELECT r.run_id,r.status,r.inserted,r.updated,r.deleted,r.new_versions,
                   r.finished_at IS NOT NULL,s.last_watermark
            FROM etl.run_log r JOIN etl.table_state s ON s.last_run_id=r.run_id AND s.id=r.id
            WHERE r.run_id=:run_id;
        """
    results = pg(sql + "ROLLBACK;").splitlines()
    assert [row.partition("|")[2] for row in results] == [
        "ok|11|22|33|44|t|2025-02-01 00:00:00",
        "ok|11|22|33|44|t|2025-02-01 00:00:00",
        "ok|11|22|33|44|t|2025-03-01 00:00:00",
    ], results
    error = pg("""
        SET ROLE :"owner";
        CALL etl.finish_load('dispatch_probe', -1, ROW(1,NULL,3,4,NULL,7)::etl.load_result);
    """, failure=True)
    assert "не заданы все счётчики" in error, error
    print("four counters and watermark candidate OK", results)


def check_unknown_log():
    """Сверяет эффективное направление и состояние ещё до отката ручной записи unknown."""
    last, saved = last_run_id(), state("out")
    config = "SELECT to_jsonb(c) FROM etl.table_config c WHERE id='out';"
    original = pg(config)
    result = pg(rf"""
        BEGIN;
        UPDATE etl.table_config SET direction='oracle2pg' WHERE id='out';
        INSERT INTO etl.table_state (id,last_watermark,last_load_id,last_run_id,updated_at)
        VALUES ('out','2025-01-01',8,-1,'2025-01-02 00:00+00') ON CONFLICT (id) DO NOTHING;
        SELECT to_jsonb(s) AS saved_state FROM etl.table_state s WHERE id='out' \gset
        SET LOCAL ROLE :"runner";
        CALL etl.log_load_error('out',clock_timestamp(),'unknown','test commit outcome','pg2oracle');
        RESET ROLE;
        SELECT run_id,id,profile,direction,status,error,num_nulls(inserted,updated,deleted,new_versions)
        FROM etl.run_log WHERE run_id>{last} AND started_at <= finished_at
          AND (SELECT to_jsonb(s) FROM etl.table_state s WHERE id='out')=:'saved_state'::jsonb;
        ROLLBACK;
    """)
    run_id, _, fields = result.partition("|")
    assert run_id.isdigit() and fields == "out|State-replace|pg2oracle|unknown|test commit outcome|4", result
    assert last_run_id() == last and state("out") == saved and pg(config) == original
    print("manual unknown, four NULLs, rolled back", run_id)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--xe", action="store_true")
    prepare(parser.parse_args().xe)
    check_overrides()
    check_rejections()
    check_key_requirement()
    check_result()
    check_unknown_log()
