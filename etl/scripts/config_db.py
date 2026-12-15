"""Сверка проектов TableConfig в PostgreSQL без запуска потоков."""

from __future__ import annotations

from collections import defaultdict
from contextlib import closing, contextmanager
from dataclasses import asdict, dataclass
import os
from typing import TYPE_CHECKING, NamedTuple

import psycopg2
from psycopg2 import sql
from psycopg2.extras import Json

if TYPE_CHECKING:
    from .config import TableConfig


class DatabaseError(ValueError):
    """Диагностика, которую можно вывести без реквизитов подключения."""


@contextmanager
def transaction(*, readonly=True):
    """Открывает отдельный сеанс libpq и возвращает курсор владельца ядра.

    Фиксирует при нормальном выходе, при исключении откатывает и закрывает
    соединение. Ошибки подключения и SQL передаёт без текста сервера.
    """
    try:
        with closing(psycopg2.connect("")) as conn:
            conn.set_session(isolation_level="READ COMMITTED", readonly=readonly)
            with conn, conn.cursor() as cur:
                assume_owner(cur)
                yield cur
    except psycopg2.Error as exc:
        code = exc.pgcode or "соединение"
        raise DatabaseError(f"PostgreSQL ({code}). Проверьте подключение, права и состояние БД.") from None


def assume_owner(cur):
    """Устанавливает локальные настройки транзакции. Отклоняет несовпадение владельцев."""
    cur.execute("""
        SET LOCAL search_path = pg_catalog, pg_temp;
        SET LOCAL row_security = off;
        SET LOCAL IntervalStyle = postgres;
        SET LOCAL TimeZone = 'UTC';
        SET LOCAL lock_timeout = '3s';
        SELECT r.rolname FROM pg_proc p
        JOIN pg_roles r ON r.oid = p.proowner
        JOIN pg_namespace n ON n.oid = p.pronamespace AND n.nspowner = p.proowner
        JOIN pg_class c ON c.relnamespace = n.oid AND c.relowner = p.proowner
        WHERE p.oid = 'etl.load(text,text,text,text)'::regprocedure AND p.prosecdef
          AND c.relname = 'table_config' AND c.relkind = 'r'
    """)
    owner = cur.fetchone()
    if not owner or owner[0] != os.getenv("ETL_OWNER", owner[0]):
        raise DatabaseError("ETL_OWNER должен совпадать с владельцем etl, etl.load и etl.table_config")
    cur.execute(sql.SQL("SET LOCAL ROLE {}").format(sql.Identifier(owner[0])))


@dataclass
class Project:
    """Поля БД после приведения типов и фактическая проекция в порядке записи."""

    row: dict
    columns: list[str]


# regclass выводится по-разному при переименовании или смене search_path.
# interval в JSON при IntervalStyle=postgres сохраняет месяцы, дни и время
# по отдельности, а преобразование psycopg2 в timedelta потеряло бы месяцы.
_RECORD = """SELECT to_jsonb(c) || jsonb_build_object(
                 'source', c.source::oid::bigint, 'target', c.target::oid::bigint),
                 etl.retention_profile(c) FROM """


def registered(cur, ids=None) -> dict[str, dict]:
    """Возвращает строки БД по id, включая отключённые. Без фильтра читает все записи."""
    query = _RECORD + "etl.table_config c"
    if ids is None:
        cur.execute(query)
    else:
        cur.execute(query + " WHERE id = ANY(%s::text[])", (list(ids),))
    return {row["id"]: row for row, _ in cur}


def differences(project: Project, previous: dict | None) -> dict:
    """Возвращает изменённые поля с парами до/после. Для новой записи включает и NULL."""
    return {k: ((previous or {}).get(k), v) for k, v in project.row.items()
            if previous is None or previous[k] != v}


def _require(condition, field, expected, actual):
    if not condition:
        raise DatabaseError(f"{field} — ожидается {expected}, получено {actual}")


def _relation(cur, name, field):
    cur.execute("""
        SELECT c.oid, n.nspname, c.relname, c.relkind, has_schema_privilege(n.oid, 'USAGE')
        FROM parse_ident(%s) AS x(parts)
        JOIN pg_namespace n ON n.nspname::text = parts[1]
        JOIN pg_class c ON c.relnamespace = n.oid AND c.relname::text = parts[2]
        WHERE cardinality(parts) = 2 AND c.relpersistence <> 't'
    """, (name,))
    rel = cur.fetchone()
    _require(rel, field, name, "объект отсутствует или временный")
    oid, schema, table, kind, usage = rel
    _require(usage, field, f"USAGE на {schema}", "нет права")
    _require(schema not in ("etl", "information_schema") and not schema.startswith("pg_"),
             field, "прикладная схема", schema)
    _require(kind in ("r", "f", "v"), field, "таблица или представление", f"relkind={kind}")
    identifier = sql.Identifier(schema, table)
    # Разбор удерживает AccessShareLock и для foreign table, где LOCK TABLE
    # недоступен. Проверяем OID после возможного ожидания параллельного DDL.
    if field == "source" and kind != "f":
        try:
            cur.execute(sql.SQL("LOCK TABLE {} IN ACCESS SHARE MODE").format(identifier))
        except psycopg2.errors.InsufficientPrivilege:
            raise DatabaseError(f"source — ожидается SELECT для ACCESS SHARE на {name}, нет права") from None
    else:
        cur.execute(sql.SQL("PREPARE etl_relation AS SELECT FROM {}").format(identifier))
        cur.execute("DEALLOCATE etl_relation")
    cur.execute("SELECT to_regclass(%s)::oid", (name,))
    _require(cur.fetchone()[0] == oid, field, f"OID {oid}", "объект изменился")
    return oid, identifier


def _binding(cur, row):
    writing = row["direction"] == "pg2oracle"
    oid = row["target" if writing else "source"]
    # У обычного представления FDW использует роль владельца представления.
    # Для security_invoker и прямой foreign table действует владелец ядра.
    cur.execute("""
        WITH src AS (
            SELECT c.oid, CASE WHEN c.relkind = 'v' AND NOT coalesce(
                       (SELECT option_value::boolean FROM pg_options_to_table(c.reloptions)
                        WHERE option_name = 'security_invoker'), false)
                   THEN c.relowner ELSE (SELECT oid FROM pg_roles WHERE rolname = current_user) END AS who
            FROM pg_class c WHERE c.oid = %s
        ), deps AS (
            SELECT oid, who, 0 AS col FROM src UNION
            SELECT d.refobjid, src.who, d.refobjsubid FROM src
            JOIN pg_rewrite r ON r.ev_class = src.oid AND r.rulename = '_RETURN'
            JOIN pg_depend d ON d.classid = 'pg_rewrite'::regclass AND d.objid = r.oid
                            AND d.refclassid = 'pg_class'::regclass
        )
        SELECT s.srvname, has_server_privilege(d.who, s.oid, 'USAGE'),
               EXISTS (SELECT FROM pg_user_mappings m WHERE m.srvid = s.oid AND m.umuser = d.who),
               EXISTS (SELECT FROM etl.oracle_sources WHERE oid = f.ftrelid),
               EXISTS (SELECT FROM pg_options_to_table(f.ftoptions)
                       WHERE option_name = 'readonly' AND lower(option_value) IN ('true','yes','on')),
               f.ftrelid::regclass::text,
               CASE WHEN d.col = 0 THEN has_any_column_privilege(d.who, d.oid, 'SELECT')
                    ELSE has_column_privilege(d.who, d.oid, d.col::smallint, 'SELECT') END
        FROM deps d JOIN pg_foreign_table f ON f.ftrelid = d.oid
        JOIN pg_foreign_server s ON s.oid = f.ftserver
    """, (oid,))
    bindings = cur.fetchall()
    _require(bindings, "FDW", "привязка oracle_fdw", "нет сервера")
    for server, usage, mapping, read_server, readonly, relation, read in bindings:
        if writing:
            expected = os.getenv("WRITE_SERVER", "demo_write")
            _require(server == expected and not read_server, "WRITE_SERVER", expected, server)
            _require(not readonly, "target", "запись через FDW", "readonly")
        _require(usage and mapping, "FDW", f"USAGE и mapping на {server}",
                 f"USAGE={usage}, mapping={mapping}")
        # Для блокировки даже append_only ядро планирует SELECT FROM ONLY.
        _require(read, "FDW", f"SELECT на {relation}", "нет права")


class _Attribute(NamedTuple):
    typ: str
    read: bool
    insert: bool
    update: bool
    generated: bool
    required: bool
    sequence_access: bool


def _attributes(cur, oid):
    cur.execute("""
        SELECT a.attname, format_type(a.atttypid, a.atttypmod),
               has_column_privilege(a.attrelid, a.attnum, 'SELECT'),
               has_column_privilege(a.attrelid, a.attnum, 'INSERT'),
               has_column_privilege(a.attrelid, a.attnum, 'UPDATE'),
               a.attgenerated <> '' OR a.attidentity = 'a',
               (a.attnotnull OR t.typnotnull) AND NOT (a.atthasdef OR a.attidentity <> ''
                   OR a.attgenerated <> '' OR t.typdefaultbin IS NOT NULL),
               NOT EXISTS (
                   SELECT FROM pg_attrdef def
                   JOIN pg_depend d ON d.classid = 'pg_attrdef'::regclass AND d.objid = def.oid
                                   AND d.refclassid = 'pg_class'::regclass
                   JOIN pg_class seq ON seq.oid = d.refobjid AND seq.relkind = 'S'
                   WHERE def.adrelid = a.attrelid AND def.adnum = a.attnum
                     AND NOT CASE WHEN seq.relkind = 'S' THEN has_sequence_privilege(
                         seq.oid, 'USAGE,UPDATE') END)
        FROM pg_attribute a JOIN pg_type t ON t.oid = a.atttypid
        WHERE a.attrelid = %s AND a.attnum > 0 AND NOT a.attisdropped
        ORDER BY a.attnum
    """, (oid,))
    return {name: _Attribute(*attr) for name, *attr in cur}


def _permissions(cur, row, cols, source, target):
    local = row["direction"] == "oracle2pg"
    mode = row["write_mode"]
    cur.execute("""
        SELECT has_database_privilege(current_database(), 'TEMP'),
               has_table_privilege(%s::oid, 'UPDATE,DELETE,TRUNCATE,MAINTAIN'),
               has_table_privilege(%s::oid, 'DELETE'),
               row_security_active(%s::oid), row_security_active(%s::oid)
    """, (row["target"], row["target"], row["source"], row["target"]))
    temp, lock, delete, src_rls, dst_rls = cur.fetchone()
    _require(temp, "TEMP", "право создавать снимки", "нет права")
    _require(not src_rls and not dst_rls, "RLS", "нет активной политики", (src_rls, dst_rls))
    if local:
        _require(lock, "target", "право SHARE ROW EXCLUSIVE", "нет права")
    if mode == "replace" or (not local and mode == "upsert"):
        _require(delete, "target", "DELETE", "нет права")
    reads = set(source if mode == "diff_append" else cols)
    if row["load_mode"] == "incremental":
        reads.add(row["watermark_col"])
    for name in reads:
        _require(source[name].read, f"source.{name}", "SELECT", "нет права")
    writes = set(cols)
    if mode in ("generation", "diff_append"):
        writes.update(("load_id", "loaded_at"))
    if mode == "diff_append":
        writes.add("row_hash")
    # Замена старой версии в Oracle заново вставляет также непереносимые поля.
    replacement = not local and mode == "upsert"
    for name, attr in target.items():
        if name not in writes:
            _require(not attr.required, f"target.{name}", "NULL или автоматическое заполнение",
                     "NOT NULL без DEFAULT")
            _require(attr.sequence_access, f"target.{name}", "USAGE или UPDATE последовательности",
                     "нет права")
            if not replacement:
                continue
        _require(attr.insert and not attr.generated, f"target.{name}", "доступная для INSERT колонка",
                 "generated/identity always" if attr.generated else "нет INSERT")
        if mode in ("upsert", "replace"):
            _require(attr.read, f"target.{name}", "SELECT", "нет права")
        if local and mode == "upsert" and name not in row["key_cols"]:
            _require(attr.update, f"target.{name}", "UPDATE", "нет права")


def _types(cur, row, cols, src, dst, source, target):
    # Только синтаксический и семантический разбор PostgreSQL. Без EXECUTE
    # не вычисляются DEFAULT, не запускаются триггеры и не читаются данные FDW.
    names = sql.SQL(", ").join(map(sql.Identifier, cols))
    statements = ["INSERT INTO {dst} ({cols}) SELECT {cols} FROM {src}"]
    if row["write_mode"] in ("replace", "upsert"):
        statements.append("SELECT {cols} FROM {src} EXCEPT ALL SELECT {cols} FROM {dst}")
    for statement in statements:
        try:
            cur.execute(sql.SQL("PREPARE etl_type_check AS " + statement).format(
                src=src, dst=dst, cols=names))
            cur.execute("DEALLOCATE etl_type_check")
        except psycopg2.Error as exc:
            types = ", ".join(f"{n}: {source[n].typ} → {target[n].typ}" for n in cols)
            raise DatabaseError(f"load_cols — ожидаются совместимые типы, получено {types} "
                                f"(SQLSTATE {exc.pgcode})") from None


def _retention(cur, row):
    if row["retention_interval"] is None and row["retention_col"] is None:
        return
    cur.execute("""
        SELECT etl.retention_profile(c), etl.retention_target(c.target),
               etl.retention_bound(c.retention_mode, c.retention_interval, statement_timestamp()),
               etl.retention_column(c)
        FROM jsonb_populate_record(NULL::etl.table_config, %s) c
    """, (Json(row),))
    state, local, _, _ = cur.fetchone()
    _require(state and local and (row["retention_batch"] or 0) > 0, "retention",
             "локальный State-upsert и положительный лимит", (state, local, row["retention_batch"]))


def _project(cur, table, ids):
    values = asdict(table)
    values["source"], src = _relation(cur, table.source, "source")
    values["target"], dst = _relation(cur, table.target, "target")
    cur.execute(_RECORD + "jsonb_populate_record(NULL::etl.table_config, %s) c", (Json(values),))
    row, profile = cur.fetchone()
    cur.execute("""
        SELECT etl.validate_relations(c, %s::text[]), etl.load_columns(c),
               ARRAY(SELECT attname FROM etl.projected_attributes(c)
                     ORDER BY array_position(c.load_cols, attname), attnum),
               isfinite(c.safety_lag) AND c.safety_lag >= interval '0'
        FROM jsonb_populate_record(NULL::etl.table_config, %s) c
    """, (ids, Json(row)))
    _, _, columns, lag = cur.fetchone()
    _require(lag is not False, "safety_lag", "конечный неотрицательный интервал", table.safety_lag)
    _require(set(table.key_cols or ()).issubset(columns), "key_cols", columns, table.key_cols)
    _binding(cur, row)
    source = _attributes(cur, row["source"])
    target = _attributes(cur, row["target"])
    _permissions(cur, row, columns, source, target)
    _types(cur, row, columns, src, dst, source, target)
    _retention(cur, row)
    row = {key: row[key] for key in values}
    return Project(row, columns), profile


def _group_error(group):
    if len(group) > 1 and any(row["profile"] == "History-generation" for row, _ in group):
        return "target — ожидается отдельная цель History-generation"
    rules = {(r["retention_col"], r["retention_interval"], r["retention_mode"])
             for r, _ in group if r["retention_col"] is not None or r["retention_interval"] is not None}
    if rules and (not all(profile for _, profile in group) or len(rules) != 1
                  or any(None in rule for rule in rules)):
        return f"retention — ожидаются State-upsert и одно правило, получено {rules}"
    return None


def check_objects(cur, tables: list[TableConfig]) -> tuple[dict[str, Project], dict[str, str]]:
    """Сверяет выбранные записи load_config и соседей по OID без записи.

    Возвращает проекты и ошибки по id. При любой ошибке набор применять нельзя.
    Используйте курсор transaction(). Сбой сеанса прерывает проверку целиком.
    """
    ids = [table.id for table in tables]
    projects, errors = {}, {}
    groups = defaultdict(list)
    for table in tables:
        context = f"{table.id} ({table.source} → {table.target})"
        cur.execute("SAVEPOINT etl_check")
        try:
            project, profile = _project(cur, table, ids)
        except (DatabaseError, psycopg2.Error) as exc:
            cur.execute("ROLLBACK TO SAVEPOINT etl_check")
            if isinstance(exc, DatabaseError):
                reason = str(exc)
            elif exc.pgcode == "P0001":
                reason = exc.diag.message_primary
            else:
                reason = f"ожидаются допустимые поля PostgreSQL, получен SQLSTATE {exc.pgcode}"
            errors[table.id] = (f"{context} — {reason}. key_cols={table.key_cols}, "
                                f"load_cols={table.load_cols}, safety_lag={table.safety_lag}, "
                                f"retention_col={table.retention_col}, "
                                f"retention_interval={table.retention_interval}")
        else:
            projects[table.id] = project
            groups[project.row["target"]].append((project.row, profile))
        cur.execute("RELEASE SAVEPOINT etl_check")
    cur.execute(_RECORD + "etl.table_config c WHERE c.id <> ALL(%s::text[]) "
                "AND c.target::oid = ANY(%s::oid[])", (ids, list(groups)))
    for row, profile in cur:
        groups[row["target"]].append((row, profile))
    for oid, group in groups.items():
        reason = _group_error(group)
        if reason:
            peers = [(r["id"], r["profile"]) for r, _ in group]
            for row, _ in group:
                if row["id"] in projects:
                    errors[row["id"]] = f"{row['id']} (OID {oid}) — {reason}, потоки {peers}"
    return projects, errors
