"""Трассировка одного вызова в выделенной сессии PostgreSQL на тестовом стенде."""

import json
import re
from tempfile import NamedTemporaryFile

from lab import PG_COMMAND, execute


# Настройки применяет администратор внутри BEGIN, до смены роли на runner.
TRACE = """
    LOAD 'auto_explain';
    SET LOCAL client_min_messages=notice;
    SET LOCAL auto_explain.log_nested_statements=on;
    SET LOCAL auto_explain.log_analyze=on;
    SET LOCAL auto_explain.log_timing=off;
    SET LOCAL auto_explain.log_verbose=off;
    SET LOCAL auto_explain.log_format=json;
    SET LOCAL auto_explain.log_level=notice;
    SET LOCAL auto_explain.log_min_duration=0;
"""


def traced_pg(sql):
    """Возвращает stdout и сохранённый stderr отдельно. Без исполнившегося плана тест падает."""
    with NamedTemporaryFile(mode="w+", encoding="utf-8", prefix="etl-", suffix=".stderr",
                            delete=False) as output:
        print("auto_explain", output.name)
        stdout = execute(*PG_COMMAND, sql=sql, stderr_log=output)
        output.seek(0)
        return stdout, output.read()


def nodes(plan):
    """Обходит узлы плана, не смешивая условия разных сканирований."""
    yield plan
    for child in plan.get("Plans", []):
        yield from nodes(child)


def source_scan(trace, run_id, source, count, *, unread_target=None):
    """Проверяет единственный SELECT источника и один цикл, в том числе при пустом результате."""
    scans = []
    for match in re.finditer(r"duration: [\d.]+ ms  plan:\n", trace):
        plan, _ = json.JSONDecoder().raw_decode(trace, match.end())
        query = plan["Query Text"]
        for node in nodes(plan["Plan"]):
            relation = node.get("Relation Name")
            if not relation or relation not in (source, unread_target) or "Scan" not in node["Node Type"]:
                continue
            # lock_relation планирует EXPLAIN без ANALYZE. Отсутствие статистики
            # у другого чтения нельзя принять за ноль циклов.
            if "Actual Loops" not in node:
                assert query.lstrip().startswith("EXPLAIN SELECT FROM ONLY "), (query, node)
            elif node["Actual Loops"]:
                assert relation != unread_target, (query, node)
                scans.append((query, node))
    assert len(scans) == 1, (run_id, source, scans)
    query, scan = scans[0]
    prefix = f"CREATE TEMP TABLE etl_snapshot_{run_id} ON COMMIT DROP AS "
    assert query.startswith(prefix + "SELECT "), query
    assert (scan["Actual Rows"], scan["Actual Loops"]) == (count, 1), scan
    return query.removeprefix(prefix), scan
