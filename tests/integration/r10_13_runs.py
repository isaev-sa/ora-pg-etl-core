"""Р10.13. Восстанавливает подтверждённые строки тестового run_log до снятия фикстур."""

import argparse
import csv
from datetime import datetime
from hashlib import sha256
import json
from pathlib import Path
import re
import sys


COUNTS = ("inserted", "updated", "deleted", "new_versions")
COLUMNS = ("run_id", "id", "profile", "direction", "started_at", "finished_at", "status", *COUNTS)
# Только формат test_decoding на стенде PostgreSQL 17.5. Сами ошибки в CSV не публикуем.
FIELD = re.compile(r"(\w+)\[[^\]]+\]:(null|-?\d+|'(?:[^']|'')*')(?: |$)")


def _decode(line):
    table, operation, fields = json.loads(line).split(": ", 2)
    assert table == "table etl.run_log" and operation in {"INSERT", "UPDATE", "DELETE"}
    row = {}
    while fields:
        match = FIELD.match(fields)
        assert match, "Неизвестный формат test_decoding"
        name, value = match.groups()
        if value.startswith("'"):
            value = value[1:-1].replace("''", "'")
        elif value == "null":
            value = ""
        row[name] = value
        fields = fields[match.end():]
    return operation, row


def _validate(row):
    status = row["status"]
    assert row["id"] and status in ("ok", "error", "unknown")
    assert bool(row["error"]) == (status != "ok")
    if status == "ok":
        assert row["direction"] in ("oracle2pg", "pg2oracle") and row["profile"]
        assert all(int(row[k]) >= 0 for k in COUNTS)
    else:
        assert all(row[k] == ("0" if status == "error" else "") for k in COUNTS)


def _stand(directory):
    stand, database = (directory / "identity").read_text().strip().split("|")
    assert stand and database == "lab"
    records, present = {}, set()
    for suite in (directory / "order").read_text().splitlines():
        for line in (directory / f"{suite}.wal").read_text(encoding="utf-8").splitlines():
            op, row = _decode(line)
            number = int(row["run_id"])
            if op == "DELETE":
                present.remove(number)
                continue
            if op == "INSERT":
                assert number not in records
                present.add(number)
            else:
                assert number in present and records[number][1]["status"] == "running"
            records[number] = suite, row
        # Независимый COPY после каждого набора показывает, что осталось после его уборки.
        with (directory / f"{suite}.csv").open(encoding="utf-8", newline="") as stream:
            observed = csv.DictReader(stream)
            assert observed.fieldnames == list(COLUMNS)
            expected = [{k: records[n][1][k] for k in COLUMNS} for n in sorted(present)]
            assert list(observed) == expected, (stand, suite, "COPY отличается от WAL")
    for number, (suite, row) in sorted(records.items()):
        # Явно вставленная контрольная строка config_ddl не является вызовом API.
        if number == -85 and row["id"] == "r85_probe":
            assert number not in present
            continue
        assert number > 0
        _validate(row)
        digest = sha256(row["error"].encode()).hexdigest() if row["error"] else ""
        code = int((directory / f"{suite}.rc").read_text())
        ordered = datetime.fromisoformat(row["started_at"]) <= datetime.fromisoformat(row["finished_at"])
        assert ordered or code != 0, (stand, suite, number, "Отрицательная длительность в успешном наборе")
        yield (stand, database, suite, *(row[k] for k in COLUMNS), digest, int(number in present),
               code, int(ordered))


def main():
    """Проверяет снимки каждого стенда и печатает CSV только после сверки всех записей."""
    if not __debug__:
        raise SystemExit("Нужен Python без оптимизации")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directories", nargs="+", type=Path)
    parser.add_argument("--time-reversal", action="append", default=[], metavar="STAND:DB:RUN",
                        help="требовать обратный порядок меток в указанной попытке неуспешного набора")
    args = parser.parse_args()
    rows = [r for directory in args.directories for r in _stand(directory)]
    assert len({(r[0], r[1], r[3]) for r in rows}) == len(rows)
    reversed_times = {f"{r[0]}:{r[1]}:{r[3]}" for r in rows if not r[-1]}
    assert reversed_times == set(args.time_reversal), ("Нарушения порядка времени", reversed_times)
    writer = csv.writer(sys.stdout, lineterminator="\n")
    writer.writerow(("stand", "database", "suite", *COLUMNS, "error_sha256", "retained", "suite_rc", "time_ordered"))
    writer.writerows(rows)


if __name__ == "__main__":
    main()
