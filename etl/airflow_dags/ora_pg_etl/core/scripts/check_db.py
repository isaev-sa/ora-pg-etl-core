"""Полная сверка зарегистрированных потоков от владельца ядра."""

from contextlib import contextmanager
from dataclasses import asdict

from psycopg2.extras import Json

from .config_db import (
    DatabaseError, Project, binding_issue, check_objects, differences,
    group_rule, registered, sql_stage, transaction,
)
from .diagnostics import Issue
from .pushdown import Source, Unconfirmed, verify_pushdown


def _source(cur, oid):
    # etl.oracle_sources разрешает только прямые зависимости view. Опции
    # читаем с foreign table, без обращения к реквизитам сервера и mapping.
    cur.execute("""
        WITH dependencies AS (
            SELECT %s::oid AS oid
            UNION
            SELECT d.refobjid FROM pg_rewrite r
            JOIN pg_depend d ON d.classid = 'pg_rewrite'::regclass AND d.objid = r.oid
                            AND d.refclassid = 'pg_class'::regclass
            WHERE r.ev_class = %s AND r.rulename = '_RETURN'
        )
        SELECT n.nspname, c.relname,
               (SELECT option_value FROM pg_options_to_table(f.ftoptions) WHERE option_name = 'schema'),
               (SELECT option_value FROM pg_options_to_table(f.ftoptions) WHERE option_name = 'table'),
               (SELECT jsonb_object_agg(a.attname, t.typname)
                FROM pg_attribute a JOIN pg_type t ON t.oid = pg_basetype(a.atttypid)
                WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped),
               CASE WHEN c.oid <> %s THEN pg_get_viewdef(%s::oid) END
        FROM dependencies d JOIN pg_foreign_table f ON f.ftrelid = d.oid
        JOIN pg_class c ON c.oid = d.oid JOIN pg_namespace n ON n.oid = c.relnamespace
    """, (oid, oid, oid, oid))
    rows = cur.fetchall()
    if len(rows) != 1 or not rows[0][3] or rows[0][3].startswith("("):
        raise Unconfirmed("pushdown_dependency")
    return Source(*rows[0])


def explain_source(cur, project):
    """Возвращает SELECT снимка, план JSON и границу из состояния.

    Вызов после check_objects в той же транзакции. Использует правила
    stage_history и stage_source. Отказ подготовки снимка даёт DatabaseError,
    ошибки сеанса и самого EXPLAIN передаёт вызывающему коду.
    """
    # Метки исключений ядра распознаём только при подготовке снимка.
    # В EXPLAIN ошибка с такой же меткой может прийти из прикладного VIEW.
    with sql_stage("load_cols"):
        cur.execute("""
            SELECT CASE WHEN c.profile = 'History-diff' THEN '*'
                        WHEN c.load_mode = 'incremental' AND NOT EXISTS (
                            SELECT FROM etl.projected_attributes(c) WHERE attname = c.watermark_col)
                        THEN etl.load_columns(c) || ', ' || quote_ident(c.watermark_col)
                        ELSE etl.load_columns(c) END,
                   quote_ident(n.nspname) || '.' || quote_ident(r.relname),
                   CASE WHEN c.load_mode = 'incremental'
                        THEN etl.delta_predicate(c, s.last_watermark) ELSE '' END
            FROM jsonb_populate_record(NULL::etl.table_config, %s) c
            JOIN pg_class r ON r.oid = c.source JOIN pg_namespace n ON n.oid = r.relnamespace
            LEFT JOIN etl.table_state s ON s.id = c.id
        """, (Json(project.row),))
        projection, relation, delta = cur.fetchone()
    # Все фрагменты сформированы PostgreSQL из идентификаторов каталога
    # и литерала ядра. Никакой подстановки текста YAML или определения view.
    query = f"SELECT {projection} FROM {relation}{delta}"
    cur.execute("EXPLAIN (FORMAT JSON) " + query)
    return query, cur.fetchone()[0], delta


@contextmanager
def _isolate(cur, errors, stage, field):
    cur.execute("SAVEPOINT etl_validator")
    try:
        with sql_stage(stage, field):
            yield
    except (DatabaseError, Unconfirmed) as exc:
        # При потере сеанса или самой точки сохранения нельзя считать отказ
        # локальным и продолжать выдавать заключения по отдельным потокам.
        cur.execute("ROLLBACK TO SAVEPOINT etl_validator")
        if isinstance(exc, Unconfirmed):
            errors.append(Issue(stage, exc.reason, exc.field))
        else:
            errors.append(exc.issue)
    cur.execute("RELEASE SAVEPOINT etl_validator")


def _compare(cur, table, actual, project, errors):
    if actual is None:
        errors.append(Issue("registration", "registration_missing"))
        return
    if project is None:
        # Даже при нарушении прав или отсутствии объекта остальные поля
        # регистрации можно сравнить. Интервалы сохраняют месяцы, дни и время.
        row = asdict(table)
        for field in ("load_cols", "key_cols"):
            if row[field] is not None:
                row[field] = list(row[field])
        for field in ("source", "target", "safety_lag", "retention_interval", "delete_check_interval"):
            with _isolate(cur, errors, "registration", field):
                relation = field in ("source", "target")
                query = ("SELECT to_regclass(%s)::oid" if relation
                         else "SELECT %s::interval::text")
                cur.execute(query, (row.pop(field),))
                value = cur.fetchone()[0]
                # Если имя не разрешилось, нет OID для сравнения с записью.
                if not relation or value is not None:
                    row[field] = value
        project = Project(row, [])
    for field in differences(project, actual):
        if field == "registered_route":
            side = "source" if table.direction == "oracle2pg" else "target"
            errors.append(Issue(side, "route_changed", side))
        else:
            errors.append(Issue("registration", "registration_mismatch", field))


def check_registered(tables, *, connect, grants, confirmed=None) -> dict[str, list[Issue]]:
    """Возвращает ошибки по выбранным id в READ ONLY, включая отключённые.

    Ошибка подключения или общей сверки вызывает DatabaseError. Отказ SQL
    для одного объекта оставляет доступными результаты остальных потоков.
    При отказе проверки объекта сверяет доступные поля регистрации и явно
    отмечает пропуск проверки плана чтения Oracle.
    """
    results = {}
    rule = group_rule(tables, grants)
    with transaction(connect=connect, rule=rule) as cur:
        cur.execute("SET LOCAL DateStyle = 'ISO, YMD'; SET LOCAL standard_conforming_strings = on")
        projects, failures = check_objects(cur, tables, grants=grants)
        actual = registered(cur, [t.id for t in tables])
        for table in tables:
            errors = results[table.id] = []
            project = projects.get(table.id)
            if table.id in failures:
                errors.append(failures[table.id])
            _compare(cur, table, actual.get(table.id), project, errors)
            if project is None:
                if table.id in failures and table.direction == "oracle2pg":
                    errors.append(Issue("pushdown", "pushdown_skipped", "source"))
                continue
            issue = binding_issue(cur, grants[table.id], project.row)
            if issue:
                errors.append(issue)
            if table.direction == "oracle2pg":
                with _isolate(cur, errors, "pushdown", "source"):
                    source = _source(cur, project.row["source"])
                    _, plan, delta = explain_source(cur, project)
                    verify_pushdown(plan, source, delta)
            if confirmed is not None and not errors:
                confirmed[table.id] = project.row["registered_route"]
    return results
