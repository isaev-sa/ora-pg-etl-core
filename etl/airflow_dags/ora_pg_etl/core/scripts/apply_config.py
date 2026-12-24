"""Предварительная сверка или атомарное применение выбранных потоков YAML."""

from dataclasses import fields

import psycopg2
from psycopg2 import sql
from psycopg2.extras import Json

from .config import TableConfig
from .config_db import (
    Busy, DatabaseError, binding_matches, check_objects, differences,
    expected_binding, group_rule, registered, sql_stage, transaction,
)
from .diagnostics import Issue


def _lock(cur, tables):
    # load читает config ДО advisory lock, retention берёт SHARE уже ПОСЛЕ него.
    # Не ждём блокировку цели по OID. Даже читатель,
    # ещё не создавший первое состояние, удерживает AccessShare до конца
    # транзакции. Состояние дополнительно защищаем от прямого DML.
    try:
        # Тот же ключ, что у сеанса runner. Удерживаем до COMMIT регистрации.
        for flow_id in sorted(t.id for t in tables):
            cur.execute("SELECT pg_catalog.pg_try_advisory_xact_lock(pg_catalog.hashtextextended(%s, 0))",
                        (flow_id,))
            if cur.fetchone() != (True,):
                issue = Issue("transaction", "busy")
                raise Busy(issue, failures={flow_id: [issue]})
        cur.execute("LOCK TABLE etl.table_config IN ACCESS EXCLUSIVE MODE NOWAIT")
        cur.execute("LOCK TABLE etl.table_state, etl.row_state IN SHARE MODE NOWAIT")
    except psycopg2.errors.LockNotAvailable as exc:
        raise Busy(Issue("transaction", "busy", sqlstate=exc.pgcode)) from None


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


def _plan(cur, tables, grants, *, dry_run):
    projects, failures = check_objects(cur, tables, grants=grants)
    errors = {key: [issue] for key, issue in failures.items()}
    previous = registered(cur, projects)
    # Начинаем с выбранных id. У осиротевшего состояния строки config нет.
    cur.execute("""
        SELECT id FROM unnest(%s::text[]) AS t(id) WHERE
            EXISTS (SELECT FROM etl.table_state s WHERE s.id = t.id) OR
            EXISTS (SELECT FROM etl.row_state r WHERE r.id = t.id)
    """, (list(projects),))
    for key, in cur.fetchall():
        row = projects[key].row
        issues = _state_errors(previous.get(key), row)
        # ALTER FOREIGN TABLE меняет удалённый объект без смены OID.
        # Без прежней привязки перенос watermark тоже нельзя обосновать.
        if (not issues and row["direction"] == "pg2oracle"
                and not binding_matches(cur, grants[key], row["target"])):
            issues.append(Issue("state", "state_binding", "target"))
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
        if not binding_matches(cur, grants[key], project.row["target"]):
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
    names = [field.name for field in fields(TableConfig)]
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
        target = project.row["target"]
        confirm = grant.direction == "pg2oracle"
        with sql_stage("binding", "target" if confirm else None, flow_id=key):
            if confirm:
                cur.execute("SELECT etl.confirm_oracle_target(%s, %s::oid, %s, %s, %s)",
                            (key, *expected_binding(grant, target)))
            else:
                cur.execute("DELETE FROM etl.oracle_bindings WHERE id = %s", (key,))
    for key, project in projects.items():
        if not binding_matches(cur, grants[key], project.row["target"]):
            reason = "binding_mismatch" if grants[key].direction == "pg2oracle" else "binding_unexpected"
            issue = Issue("registration", reason)
            raise DatabaseError(issue, failures={key: [issue]})


def apply(tables: list[TableConfig], *, dry_run: bool, connect, grants) -> list[str]:
    """Возвращает отчёт по выбранным потокам только после завершения транзакции.

    В dry_run не выполняет DML. При ошибке сверки или записи возбуждает
    DatabaseError и откатывает весь набор.
    """
    rule = group_rule(tables, grants)
    with transaction(readonly=dry_run, connect=connect, rule=rule) as cur:
        if not dry_run:
            _lock(cur, tables)
        projects, changes, report = _plan(cur, tables, grants, dry_run=dry_run)
        if not dry_run:
            if changes:
                _write(cur, changes)
            _confirm(cur, projects, grants)
    return report
