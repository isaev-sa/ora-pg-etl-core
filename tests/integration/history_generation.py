"""Р6.4. Сценарий 09 и проверки History-generation на отдельном стенде."""

import argparse
from collections import Counter
from contextlib import contextmanager
import json

from access import check_contract
from fixtures import snapshot
from history_fixtures import SNAPSHOTS, check_objects, history_rows, seed_history
from history_load import checked_load, parse_time, read_failure, rejected, skipped_insert
from lab import initialize, last_run_id, oracle, pg, prepare, state


FLOW = "in_history_generation"
TABLES = {':"app"': ("history_generation_dst", "history_generation_current"), ':"src"': ("history_src",)}
ROW_STATE = "SELECT row_to_json(s) FROM etl.row_state s ORDER BY id,row_hash;"
WATERMARK = "2025-01-01T00:00:00"


def visible_rows():
    """Читает все поля представления от прикладной роли с сохранением кратности строк."""
    output = pg("""
        SET ROLE :"app_owner";
        SELECT json_build_array(label,load_id,loaded_at) FROM :"app".history_generation_current;
    """)
    return Counter(tuple(json.loads(line)) for line in output.splitlines())


class Generations:
    """Ожидаемая история и последнее непустое поколение по входным снимкам серии."""

    def __init__(self):
        self.number = 0
        self.rows = Counter()
        self.visible = Counter()

    def check(self, labels, log, actual, visible):
        """Сверяет снимок с журналом и сохраняет время для последующих проверок всей истории."""
        self.number += 1
        if labels:
            stamps = {stamp for _, number, stamp in actual if number == self.number}
            assert len(stamps) == 1, stamps
            stamp = stamps.pop()
            assert parse_time(log["started_at"]) <= parse_time(stamp) <= parse_time(log["finished_at"]), log
            self.visible = Counter((label, self.number, stamp) for label in labels)
            self.rows.update(self.visible)
        assert actual == self.rows, (actual - self.rows, self.rows - actual)
        assert visible == self.visible, (visible - self.visible, self.visible - visible)

    def load(self, name, *, watermark=None):
        """Загружает снимок через runner и сверяет результат из новых сеансов после COMMIT."""
        seed_history(name)
        labels = SNAPSHOTS[name]
        counts = (len(labels), 0, 0, 0)
        before = pg(ROW_STATE)
        log, _ = checked_load("generation", self.number + 1, "history_src", len(labels), counts,
                              watermark=watermark)
        assert pg(ROW_STATE) == before, "History-generation изменил row_state"
        self.check(labels, log, history_rows("generation"), visible_rows())
        print(name, "run", log["run_id"], "ok", counts, "load", self.number,
              "total", self.rows.total(), "current", self.visible)


@contextmanager
def series():
    """Включает поток только для пустой цели и очищает тестовые поколения между сериями."""
    assert not history_rows("generation") and not visible_rows(), "Нужна пустая история generation"
    assert state(FLOW) is None, "Нужно пустое состояние generation"
    last = last_run_id()
    # Маркер выявляет в том числе ошибочное удаление прежнего состояния по id.
    pg(f"""
        BEGIN;
        INSERT INTO etl.row_state VALUES ('{FLOW}','r64_marker',1,2);
        UPDATE etl.table_config SET enabled=true WHERE id='{FLOW}';
        COMMIT;
    """)
    try:
        yield Generations()
    finally:
        pg(f"""
            BEGIN;
            TRUNCATE :"app".history_generation_dst;
            DELETE FROM etl.row_state WHERE id='{FLOW}' AND row_hash='r64_marker';
            DELETE FROM etl.table_state WHERE id='{FLOW}';
            DELETE FROM etl.run_log WHERE id='{FLOW}' AND run_id>{last};
            UPDATE etl.table_config SET enabled=false WHERE id='{FLOW}';
            COMMIT;
        """)


def check_09(setup):
    """Проверяет продолжение с номера 5 после пустого снимка и повторной установки."""
    with series() as history:
        for name in ("initial", "changed", "changed", "empty"):
            history.load(name)
        before = snapshot(TABLES)
        initialize(setup)
        assert snapshot(TABLES) == before, "init изменил историю, представление, источник или метаданные"
        check_contract()
        history.load("next")
        print("09 generations", history.rows)


def check_empty_and_errors():
    """Проверяет дубли, NULL, цепочки пустых снимков и номера после подтверждённых откатов."""
    with series() as history:
        history.load("empty")
        pg(f"UPDATE etl.table_state SET last_watermark='{WATERMARK}' WHERE id='{FLOW}';")
        for name in ("empty", "duplicates", "empty", "empty", "nulls"):
            history.load(name, watermark=WATERMARK)
        seed_history("next")
        read_failure("generation", TABLES)
        history.load("next", watermark=WATERMARK)
        seed_history("error")
        rejected("generation", TABLES, 'violates check constraint "history_generation_label"')
        seed_history("initial")
        skipped_insert("generation", TABLES, "в поколении 8 ожидалось 2 строк, вставлено 1")
        history.load("initial", watermark=WATERMARK)


def check_projection():
    """Различает явную проекцию и пересечение с помощью DEFAULT в локальной тестовой цели."""
    before = snapshot(TABLES)
    for cols, ids in (("ARRAY['label']", [-1, -1]), ("NULL", [11, 12])):
        result = pg(f"""
            BEGIN;
            SET LOCAL ROLE :"owner";
            CREATE TEMP TABLE projection (label text, id int DEFAULT -1, load_id bigint, loaded_at timestamptz);
            UPDATE etl.table_config SET enabled=true, source=format('%I.catalog', :'filt')::regclass,
                target='pg_temp.projection', load_cols={cols} WHERE id='{FLOW}';
            INSERT INTO etl.table_state(id,last_load_id,last_watermark) VALUES ('{FLOW}',17,'{WATERMARK}');
            SET LOCAL ROLE :"runner";
            CALL etl.load('{FLOW}');
            SET LOCAL ROLE :"owner";
            SELECT json_build_array(label,id,load_id,loaded_at) FROM projection ORDER BY label NULLS LAST;
            SELECT s.last_load_id,s.last_watermark,r.status,r.inserted,r.updated,r.deleted,r.new_versions
            FROM etl.table_state s JOIN etl.run_log r ON r.run_id=s.last_run_id AND r.id=s.id
            WHERE s.id='{FLOW}';
            ROLLBACK;
        """)
        first, second, summary = result.splitlines()
        rows = [json.loads(first), json.loads(second)]
        assert [row[:3] for row in rows] == [["birch", ids[0], 18], [None, ids[1], 18]], rows
        assert rows[0][3] and rows[0][3] == rows[1][3], rows
        assert summary == "18|2025-01-01 00:00:00|ok|2|0|0|0", summary
        assert snapshot(TABLES) == before, "Изменения пробы сохранились после ROLLBACK"
        print(cols, "projection", result)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--xe", action="store_true")
    setup = prepare(parser.parse_args().xe)
    check_objects()
    check_contract()
    original = oracle("select json_array(label null on null) from history_src;", reader=True)
    assert sorted(original.splitlines()) in ([], ['["leaf"]', '["stone"]']), original
    baseline = snapshot(TABLES)
    try:
        check_09(setup)
        check_empty_and_errors()
        check_projection()
    finally:
        seed_history("original" if original else "empty")
    assert snapshot(TABLES) == baseline, "Не восстановлены исходные наборы"
