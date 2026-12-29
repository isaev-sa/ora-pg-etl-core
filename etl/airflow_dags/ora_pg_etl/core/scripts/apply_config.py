"""Предварительная сверка или атомарное применение выбранных потоков YAML."""

from dataclasses import fields

from psycopg2 import sql
from psycopg2.extras import Json

from .config import TableConfig
from .config_db import (
    Busy, DatabaseError, binding_issue, check_objects, differences,
    expected_binding, group_rule, registered, sql_stage, transaction,
)
from .diagnostics import Issue


def _lock(cur, tables):
    # ID фиксирует прежнюю цель и состояние даже до первого INSERT.
    # Порядок OID общий с триггером прямого DML. Ни одного ожидания
    # занятой цели в единственном процессе регистрации.
    def acquire(statement, params):
        cur.execute(statement, params)
        if cur.fetchone() != (True,):
            raise Busy(Issue("transaction", "busy"))

    for key in sorted(t.id for t in tables):
        acquire("SELECT pg_try_advisory_xact_lock(hashtextextended(%s, 0))", (key,))
    cur.execute("""
        SELECT (etl.resolve_flow_relations(c)).target::oid FROM etl.table_config c WHERE id = ANY(%s)
        UNION
        -- to_regclass до проверки прав скрывает причину отказа при отсутствии USAGE.
        SELECT c.oid FROM unnest(%s::text[]) t
        CROSS JOIN LATERAL parse_ident(t) AS x(parts)
        JOIN pg_namespace n ON n.nspname::text = parts[1]
        JOIN pg_class c ON c.relnamespace = n.oid AND c.relname::text = parts[2]
        ORDER BY 1
    """, ([t.id for t in tables], [t.target for t in tables]))
    targets = {oid for oid, in cur.fetchall() if oid is not None}
    for oid in sorted(targets):
        acquire("SELECT pg_try_advisory_xact_lock(4543564, %s::oid::int)", (oid,))
        acquire("SELECT pg_try_advisory_xact_lock(4543565, %s::oid::int)", (oid,))
    return targets


def _state_errors(previous, row):
    if previous is None:
        return [Issue("state", "orphan_state")]
    protected = ("source", "target", "direction", "profile", "watermark_col")
    changed = [key for key in protected if row[key] != previous[key]]
    old_keys = previous["key_cols"] or []
    if (not all(isinstance(k, str) for k in old_keys)
            or set(old_keys) != set(row["key_cols"] or [])):
        changed.append("key_cols")
    return [Issue("state", "state_change", field) for field in changed]


def _same_snapshot_view(cur, previous, row, grant):
    """Сверяет прежний источник полного снимка после проверки нового объекта под блокировкой."""
    if row["profile"] != "State-replace":
        return False
    # Маршрут из каталога содержит отдельные OID представления и foreign table.
    # Сравнение всего снимка исключает также неполные регистрации старого формата.
    route = row["registered_route"]
    if previous["registered_route"] != dict(route, source_oid=previous["source"]):
        return False
    if grant.direction == "oracle2pg":
        return route["oid"] not in (previous["source"], row["source"])

    # Для локальных VIEW и MATERIALIZED VIEW имя закреплено в oracle_bindings.
    # У локальной таблицы поле source в маршруте содержит её имя.
    if route["source"] is not None:
        return False
    cur.execute("""
        SELECT EXISTS (SELECT FROM etl.oracle_bindings
            WHERE id = %s AND view_source = %s AND view_schema COLLATE "C" = %s
              AND view_name COLLATE "C" = %s AND target = %s
              AND server_name = %s AND remote_schema = %s AND remote_table = %s)
    """, (row["id"], previous["source"], *grant.source, *expected_binding(row)))
    return cur.fetchone()[0]


def _plan(cur, tables, grants, *, dry_run):
    projects, failures = check_objects(cur, tables, grants=grants)
    errors = {key: [issue] for key, issue in failures.items()}
    previous = registered(cur, projects)
    bindings = {key: binding_issue(cur, grants[key], project.row) for key, project in projects.items()}
    recreated_views = set()
    # Начинаем с выбранных id. У осиротевшего состояния строки config нет.
    cur.execute("""
        SELECT id FROM unnest(%s::text[]) AS t(id) WHERE
            EXISTS (SELECT FROM etl.table_state s WHERE s.id = t.id) OR
            EXISTS (SELECT FROM etl.row_state r WHERE r.id = t.id)
    """, (list(projects),))
    for key, in cur.fetchall():
        row = projects[key].row
        issues = _state_errors(previous.get(key), row)
        if (issues == [Issue("state", "state_change", "source")]
                and _same_snapshot_view(cur, previous[key], row, grants[key])):
            issues.clear()
            recreated_views.add(key)
        # ALTER FOREIGN TABLE меняет удалённый объект без смены OID.
        # Без прежней привязки перенос watermark тоже нельзя обосновать.
        before = (previous.get(key) or {}).get("registered_route")
        legacy_local = before and before.get("mode") == "current_fdw"
        if not issues and not legacy_local and bindings[key] and bindings[key].reason == "binding_mismatch":
            issues.append(Issue("state", "state_binding", "target"))
        after = row.get("registered_route")
        if before and after and not legacy_local and any(k in before and before[k] != after.get(k) for k in (
                "oid", "relation", "server", "server_oid", "endpoint", "schema", "table", "mapping", "mapping_role")):
            field = "source" if row["direction"] == "oracle2pg" else "target"
            issues.append(Issue("state", "state_binding", field))
        if issues:
            errors.setdefault(key, []).extend(issues)
    if errors:
        raise DatabaseError(Issue("registration", "db_error"), failures=errors)

    operation = "preview" if dry_run else "apply"
    changes, report = [], []
    for table in tables:
        key = table.id
        project = projects[key]
        old = previous.get(key)
        diff = differences(project, old)
        if old is None:
            status = "новый"
        elif not diff:
            status = "без изменений"
        elif old["enabled"] and not project.row["enabled"]:
            status = "отключение"
        else:
            status = "изменение"
        details = [status]
        if key in recreated_views:
            details.append("Повторная регистрация пересозданного представления")
        elif bindings[key]:
            if bindings[key].reason == "view_binding":
                details.append("Требуется подтверждение локального источника")
            else:
                details.append("Требуется обновление подтверждения маршрута Oracle")
        # Имена полей заданы TableConfig. Значения могут содержать имена
        # объектов, литералы и другие сведения, которых в журнале быть не должно.
        if diff:
            details.append("Изменённые поля — " + ", ".join(diff))
            if old and "load_cols" in diff:
                details.append("Изменение load_cols может потребовать дозагрузки данных")
            changes.append(project)
        report.append(f"{key} — {operation} / registration — " + ". ".join(details) + ".")
    return projects, changes, report


def _write(cur, changes):
    # Явный перечень полей не затрагивает будущие колонки с DEFAULT (ФТ-42).
    names = [field.name for field in fields(TableConfig)] + ["registered_route"]
    columns = sql.SQL(", ").join(map(sql.Identifier, names))
    assignments = sql.SQL(", ").join(
        sql.SQL("{0} = EXCLUDED.{0}").format(sql.Identifier(name)) for name in names if name != "id")
    statement = sql.SQL("""
        INSERT INTO etl.table_config ({columns})
        SELECT {columns} FROM jsonb_populate_record(NULL::etl.table_config, %s)
        ON CONFLICT (id) DO UPDATE SET {assignments}
    """).format(columns=columns, assignments=assignments)
    for project in changes:
        key = project.row["id"]
        with sql_stage("registration", flow_id=key):
            cur.execute(statement, (Json(project.row),))
        if cur.rowcount != 1:
            issue = Issue("registration", "write_failed")
            raise DatabaseError(issue, failures={key: [issue]})
    actual = registered(cur, (project.row["id"] for project in changes))
    for project in changes:
        key = project.row["id"]
        if key not in actual:
            # Без строки сравнение полей невозможно, даже если INSERT вернул 1.
            issue = Issue("registration", "registration_missing")
            raise DatabaseError(issue, failures={key: [issue]})
        diff = differences(project, actual[key])
        if diff:
            issues = [Issue("registration", "write_mismatch", name) for name in names if name in diff]
            if not issues:
                issues = [Issue("registration", "write_mismatch")]
            raise DatabaseError(issues[0], failures={key: issues})


def _confirm(cur, projects, grants):
    # Включаем неизменённые и отключённые записи. Восстановление утраченной
    # привязки возможно даже при полном совпадении полей table_config.
    for key, project in projects.items():
        grant = grants[key]
        confirm = grant.direction == "pg2oracle"
        with sql_stage("binding", "target" if confirm else None, flow_id=key):
            if confirm:
                cur.execute("SELECT etl.confirm_oracle_target(%s, %s::oid, %s, %s, %s)",
                            (key, *expected_binding(project.row)))
            else:
                cur.execute("DELETE FROM etl.oracle_bindings WHERE id = %s", (key,))
    for key, project in projects.items():
        issue = binding_issue(cur, grants[key], project.row)
        if issue:
            raise DatabaseError(issue, failures={key: [issue]})


def apply(tables: list[TableConfig], *, dry_run: bool, connect, grants) -> list[str]:
    """Возвращает отчёт по выбранным потокам только после завершения транзакции.

    В dry_run не выполняет DML. При ошибке сверки или записи возбуждает
    DatabaseError и откатывает весь набор.
    """
    rule = group_rule(tables, grants)
    with transaction(readonly=dry_run, connect=connect, rule=rule) as cur:
        if not dry_run:
            targets = _lock(cur, tables)
        projects, changes, report = _plan(cur, tables, grants, dry_run=dry_run)
        if not dry_run:
            if any(p.row["target"] not in targets for p in projects.values()):
                raise Busy(Issue("transaction", "busy"))
            if changes:
                _write(cur, changes)
            _confirm(cur, projects, grants)
    return report
