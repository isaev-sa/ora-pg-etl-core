"""Сверка проектов TableConfig в PostgreSQL без запуска потоков."""

from __future__ import annotations

from collections import defaultdict
from contextlib import closing, contextmanager, suppress
from dataclasses import asdict, dataclass
from typing import NamedTuple

import psycopg2
from psycopg2 import sql
from psycopg2.extras import Json

from .access_policy import PolicyError
from .config import KEY_CHECKS, TableConfig
from .diagnostics import Issue, describe, lost_session, sql_issue


class DatabaseError(ValueError):
    """Отказ группы либо набор причин для выбранных ID. В журнал идут только Issue."""

    def __init__(self, issue: Issue | str, *, failures=None):
        self.issue = issue if isinstance(issue, Issue) else Issue("objects", "db_error")
        self.failures = failures or {}
        super().__init__(describe(self.issue))


@contextmanager
def sql_stage(stage, field=None, *, flow_id=None):
    """Привязывает отказ PostgreSQL к проверке. Потеря сеанса остаётся общей ошибкой."""
    try:
        yield
    except psycopg2.Error as exc:
        if lost_session(exc):
            raise
        issue = sql_issue(exc, stage, field)
        raise DatabaseError(issue, failures={flow_id: [issue]} if flow_id else None) from None


class Busy(DatabaseError):
    """Конфигурация или состояние заняты другой транзакцией."""


class RolledBack(DatabaseError):
    """Сервер подтвердил откат транзакции применения."""


class Unknown(DatabaseError):
    """Не удалось подтвердить итог транзакции."""


def _verify(cur, rule, *, admin):
    from .access_policy import SESSION_SQL, verify_session

    cur.execute("SET LOCAL search_path = pg_catalog, pg_temp")
    cur.execute(SESSION_SQL)
    facts = cur.fetchone()
    verify_session(rule, facts, admin=admin)
    return facts[2]


def _open_registration(connect, rule):
    if rule.role_mode == "single":
        return connect(rule.conn_id), None
    if rule.role_mode != "split":
        raise DatabaseError(Issue("session", "mode"))
    # Не запрашиваем административное подключение при подмене runner.
    with closing(connect(rule.conn_id)) as runner:
        runner.set_session(readonly=True, autocommit=False)
        with runner.cursor() as cur:
            login = _verify(cur, rule, admin=False)
        runner.rollback()
    return connect(rule.admin_conn_id), login


@contextmanager
def transaction(*, connect, rule, readonly=True):
    """Выдаёт курсор владельца после проверки сеансов, режима БД и прав.

    Требует правило политики и фабрику свежих подключений по ID.
    В split предварительно проверяет отдельный сеанс исполнителя.
    DatabaseError различает занятость, подтверждённый откат и потерю
    ответа при завершении транзакции чтения или записи.
    """
    if connect is None or rule is None:
        raise DatabaseError(Issue("session", "session"))
    conn = None
    stage = "session"
    try:
        conn, runner_login = _open_registration(connect, rule)
        conn.set_session(isolation_level="READ COMMITTED", readonly=readonly, autocommit=False)
        try:
            with conn.cursor() as cur:
                login = _verify(cur, rule, admin=True)
                assume_owner(cur, rule.role_mode, login, runner_login)
                # Старое ядро с отключённой проверкой привязки нельзя
                # регистрировать даже при совпадении объектов и подключений.
                cur.execute("SELECT project_mode FROM etl.oracle_policy")
                if cur.fetchall() != [(True,)]:
                    raise DatabaseError(Issue("session", "installation"))
                stage = "registration"
                yield cur
        except Exception as exc:
            try:
                conn.rollback()
            except Exception as failure:
                state = sql_issue(failure, "transaction").sqlstate
                reason = "unknown_read_rollback" if readonly else "unknown_rollback"
                raise Unknown(Issue("transaction", reason, sqlstate=state)) from None
            if not readonly and not isinstance(exc, Busy):
                error = _failure(exc, stage)
                raise RolledBack(error.issue, failures=error.failures) from None
            raise
        try:
            conn.commit()
        except Exception as exc:
            state = sql_issue(exc, "transaction").sqlstate
            reason = "unknown_read_end" if readonly else "unknown_commit"
            raise Unknown(Issue("transaction", reason, sqlstate=state)) from None
    except DatabaseError:
        raise
    except Exception as exc:
        raise _failure(exc, stage) from None
    finally:
        if conn is not None:
            # Ошибка закрытия уже подтверждённую фиксацию не отменяет.
            with suppress(Exception):
                conn.close()


def _failure(exc, stage):
    if isinstance(exc, DatabaseError):
        return exc
    if stage == "session" or lost_session(exc):
        return DatabaseError(Issue("session", "session", sqlstate=sql_issue(exc, "session").sqlstate))
    return DatabaseError(sql_issue(exc, stage))


def assume_owner(cur, role_mode, login, runner_login):
    """Проверяет установку от владельца. Переходит в его роль только в split.

    При расхождении владельцев, ролей или прав вызывает DatabaseError до
    регистрации. Имена логинов поступают из проверенных сеансов.
    """
    # Администратору достаточно SET на владельца. Поиск через regprocedure
    # до перехода потребовал бы ещё прямого USAGE на схему.
    cur.execute("""
        SET LOCAL search_path = pg_catalog, pg_temp;
        SET LOCAL row_security = off;
        SET LOCAL IntervalStyle = postgres;
        SET LOCAL TimeZone = 'UTC';
        SET LOCAL lock_timeout = '3s';
        SELECT r.rolname, pg_has_role(session_user, r.oid, 'SET')
        FROM pg_namespace n JOIN pg_roles r ON r.oid = n.nspowner
        JOIN pg_proc p ON p.pronamespace = n.oid AND p.proowner = n.nspowner
        WHERE n.nspname = 'etl' AND p.proname = 'load' AND p.prokind = 'p' AND p.prosecdef
          AND p.pronargs = 4 AND 'text'::regtype = ALL(p.proargtypes)
          AND 4 = (SELECT count(*) FROM pg_class c
                   WHERE c.relnamespace = n.oid AND c.relowner = n.nspowner AND c.relkind = 'r'
                     AND c.relname IN ('table_config', 'oracle_policy', 'core_version', 'schema_migrations'))
    """)
    row = cur.fetchone()
    if not row:
        raise DatabaseError(Issue("session", "owner"))
    owner, can_set = row
    if role_mode == "single":
        if owner != login:
            raise DatabaseError(Issue("session", "owner"))
    elif role_mode == "split" and can_set is True:
        cur.execute(sql.SQL("SET LOCAL ROLE {}").format(sql.Identifier(owner)))
    else:
        raise DatabaseError(Issue("session", "owner"))

    cur.execute("""
        SELECT role_mode, owner_role, runner_role, current_user, singleton AND schema_revision >= 3
        FROM etl.core_version
    """)
    versions = cur.fetchall()
    if len(versions) != 1 or versions[0][4] is not True:
        raise DatabaseError(Issue("session", "mode"))
    mode, saved_owner, runner, current, _ = versions[0]
    if (mode != role_mode or saved_owner != owner or current != owner
            or (owner == runner) != (mode == "single")):
        raise DatabaseError(Issue("session", "mode"))
    _check_runner(cur, login if mode == "single" else runner_login, runner, mode)


def _check_runner(cur, login, runner, mode):
    # Владелец тоже может отозвать у себя USAGE и EXECUTE. В split проверяем
    # и роль, и логин. ADMIN позволяет выдать себе роль, в том числе через
    # наследуемую группу. Для SET требуется собственное право перехода.
    cur.execute("""
        WITH RECURSIVE principals AS (
            SELECT l.oid AS login_oid, r.oid AS runner_oid
            FROM pg_roles l, pg_roles r
            WHERE l.rolname::text = %s AND r.rolname::text = %s
        ), actors(oid) AS (
            SELECT login_oid FROM principals UNION SELECT runner_oid FROM principals
        ), reachable(oid) AS (
            SELECT oid FROM actors WHERE %s = 'split'
            UNION
            SELECT m.roleid FROM pg_auth_members m JOIN reachable r
                ON (m.member = r.oid AND m.set_option)
                OR (m.admin_option AND pg_has_role(r.oid, m.member, 'USAGE'))
        ), api(routine) AS (
            VALUES ('etl.load(text,text,text,text)'::regprocedure),
                   ('etl.retention(text)'::regprocedure),
                   ('etl.retention_batch(text,timestamptz,text)'::regprocedure),
                   ('etl.log_load_error(text,timestamptz,text,text,text,text)'::regprocedure)
        )
        SELECT pg_has_role(i.login_oid, i.runner_oid, 'USAGE')
           AND NOT EXISTS (
               SELECT FROM actors a
               WHERE has_schema_privilege(a.oid, n.oid, 'USAGE') IS NOT TRUE
                  OR EXISTS (SELECT FROM api WHERE has_function_privilege(a.oid, routine, 'EXECUTE') IS NOT TRUE)
           )
           AND NOT EXISTS (
               SELECT FROM pg_roles a JOIN reachable USING (oid)
               WHERE a.rolsuper
                   OR pg_has_role(a.oid, n.nspowner, 'USAGE')
                   OR EXISTS (SELECT FROM pg_roles powerful
                              WHERE powerful.rolname IN ('pg_read_all_data', 'pg_write_all_data', 'pg_maintain',
                                      'pg_read_server_files', 'pg_write_server_files', 'pg_execute_server_program')
                                AND pg_has_role(a.oid, powerful.oid, 'USAGE'))
                   OR has_schema_privilege(a.oid, n.oid, 'CREATE,USAGE WITH GRANT OPTION')
                   OR EXISTS (SELECT FROM pg_type t WHERE t.typnamespace = n.oid
                              AND has_type_privilege(a.oid, t.oid, 'USAGE'))
                   OR EXISTS (
                        SELECT FROM pg_class c WHERE c.relnamespace = n.oid AND CASE
                            WHEN c.relkind = 'S' THEN has_sequence_privilege(a.oid, c.oid, 'SELECT,UPDATE,USAGE')
                            WHEN c.relkind IN ('r','v','m','f','p') THEN
                                has_any_column_privilege(a.oid, c.oid, 'SELECT,INSERT,UPDATE,REFERENCES')
                                OR has_table_privilege(a.oid, c.oid, 'DELETE,TRUNCATE,TRIGGER,MAINTAIN')
                        END)
                   OR EXISTS (SELECT FROM pg_proc p WHERE p.pronamespace = n.oid
                              AND has_function_privilege(a.oid, p.oid, 'EXECUTE')
                              AND (p.oid NOT IN (SELECT routine FROM api)
                                OR has_function_privilege(a.oid, p.oid, 'EXECUTE WITH GRANT OPTION')))
           )
        FROM principals i, pg_namespace n WHERE n.nspname = 'etl'
    """, (login, runner, mode))
    if cur.fetchone() != (True,):
        raise DatabaseError(Issue("session", "runner"))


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


def _require(condition, stage, reason, field=None):
    if not condition:
        raise DatabaseError(Issue(stage, reason, field or stage))


def _lookup(cur, name, field):
    # Для заготовки DDL схема и таблица могут ещё не существовать.
    # Регистр и двойные кавычки разбирает сам PostgreSQL.
    cur.execute("""
        SELECT c.oid, parts[1], parts[2], c.relkind, has_schema_privilege(n.oid, 'USAGE')
        FROM parse_ident(%s) AS x(parts)
        LEFT JOIN pg_namespace n ON n.nspname::text = parts[1]
        LEFT JOIN pg_class c ON c.relnamespace = n.oid AND c.relname::text = parts[2]
        WHERE cardinality(parts) = 2 AND c.relpersistence IS DISTINCT FROM 't'
    """, (name,))
    rel = cur.fetchone()
    _require(rel, field, "object_name")
    oid, schema, table, kind, usage = rel
    _require(schema not in ("etl", "information_schema") and not schema.startswith("pg_"),
             field, "object_name")
    return oid, sql.Identifier(schema, table), kind, usage


def _lock_local_view(cur, table, oid, identifier, project):
    with sql_stage("relations", "source"):
        modes = table.profile, table.load_mode, table.write_mode, table.delete_check_mode
        if modes != ("State-replace", "full", "replace", "none"):
            # Как в CALL, ядро отклоняет тип источника до разбора представления
            # и проверки цели. Передаём входной профиль, даже если ID уже занят.
            source = dict(id=table.id, source=oid, profile=table.profile, load_mode=table.load_mode,
                          write_mode=table.write_mode, delete_check_mode=table.delete_check_mode)
            cur.execute("""
                SELECT etl.validate_pg2oracle(c)
                FROM jsonb_populate_record(NULL::etl.table_config, %s) c
                WHERE c.source = to_regclass(%s)
            """, (Json(source), table.source))
            _require(cur.fetchone(), "source", "object_changed")
            # При расхождении с правилами ядра разбирать источник небезопасно.
            raise DatabaseError(Issue("source", "db_error", "source"))

        _require(identifier.strings[0] == project, "source", "view_project")
        # Без предварительной проверки разбор запроса к базе MV с RLS
        # оборвётся общей ошибкой прав. После ожидания всё проверяется снова.
        cur.execute("SELECT etl.validate_local_view(%s, %s::oid)", (table.id, oid))
        cur.execute("SELECT etl.lock_local_view(%s::oid)", (oid,))


def _relation(cur, name, field, *, local_project=None, table=None):
    oid, identifier, kind, usage = _lookup(cur, name, field)
    _require(oid, field, "object_missing")
    _require(usage, field, "schema_usage")
    _require(kind in ("r", "f", "v") or (kind == "m" and local_project is not None),
             field, "object_kind")
    # Разбор удерживает AccessShareLock и для foreign table, где LOCK TABLE
    # недоступен. Проверяем OID после возможного ожидания параллельного DDL.
    if local_project is not None and kind in ("v", "m"):
        _lock_local_view(cur, table, oid, identifier, local_project)
    elif field == "source" and kind != "f":
        try:
            cur.execute(sql.SQL("LOCK TABLE {} IN ACCESS SHARE MODE").format(identifier))
        except psycopg2.errors.InsufficientPrivilege as exc:
            raise DatabaseError(Issue("source", "select", "source", exc.pgcode)) from None
    else:
        cur.execute(sql.SQL("PREPARE etl_relation AS SELECT FROM {}").format(identifier))
        cur.execute("DEALLOCATE etl_relation")
    cur.execute("SELECT to_regclass(%s)::oid", (name,))
    _require(cur.fetchone()[0] == oid, field, "object_changed")
    return oid, identifier


def _binding(cur, row, src, dst, grant):
    # validate_relations и oracle_sources уже проверили OID, oracle_fdw,
    # права и mapping владельца view либо invoker. Сверяем ту же зависимость
    # с разрешением конкретного проекта, не читая опции подключения.
    from .access_policy import Binding, verify_catalog

    if row["direction"] == "pg2oracle":
        cur.execute("""
            SELECT server_name, remote_schema, remote_table
            FROM etl.oracle_routes WHERE oid = %s::oid
        """, (row["target"],))
        routes = cur.fetchall()
        _require(len(routes) == 1, "target", "fdw_route")
        bindings = [Binding(dst.strings, *routes[0])]
        view = False
    else:
        cur.execute("""
            WITH deps AS (
                SELECT %s::oid AS oid
                UNION
                SELECT d.refobjid FROM pg_rewrite r
                JOIN pg_depend d ON d.classid = 'pg_rewrite'::regclass AND d.objid = r.oid
                                AND d.refclassid = 'pg_class'::regclass
                WHERE r.ev_class = %s AND r.rulename = '_RETURN'
            )
            SELECT c.oid, n.nspname, c.relname, s.srvname,
                   (SELECT option_value FROM pg_options_to_table(f.ftoptions) WHERE option_name = 'schema'),
                   (SELECT option_value FROM pg_options_to_table(f.ftoptions) WHERE option_name = 'table')
            FROM deps d JOIN pg_foreign_table f ON f.ftrelid = d.oid
            JOIN pg_foreign_server s ON s.oid = f.ftserver
            JOIN pg_class c ON c.oid = d.oid JOIN pg_namespace n ON n.oid = c.relnamespace
        """, (row["source"], row["source"]))
        facts = cur.fetchall()
        bindings = [Binding((schema, name), *route) for _, schema, name, *route in facts]
        view = any(oid != row["source"] for oid, *_ in facts)
    verify_catalog(grant, source=src.strings, target=dst.strings, bindings=bindings, view=view)


def group_rule(tables, grants):
    """Возвращает единое правило группы или отклоняет смешение маршрутов."""
    if not tables or not grants or any(grants.get(table.id) is None for table in tables):
        raise DatabaseError(Issue("policy", "policy"))
    rule = grants[tables[0].id].rule
    for table in tables:
        grant = grants[table.id]
        if (grant.rule != rule or grant.flow_id != table.id or grant.direction != table.direction
                or grant.retention != (table.retention_col is not None)):
            raise DatabaseError(Issue("policy", "policy"))
    return rule


def expected_binding(grant, target):
    """Возвращает ожидаемую строку oracle_bindings без id из разрешения записи."""
    route, = (b for b in grant.rule.writes if b.relation == grant.target)
    return target, route.server, route.schema, route.table


def binding_matches(cur, grant, target):
    """Проверяет подтверждение в той же БД, включая отсутствие его у чтения."""
    cur.execute("""
        SELECT target, server_name, remote_schema, remote_table
        FROM etl.oracle_bindings WHERE id = %s
    """, (grant.flow_id,))
    expected = expected_binding(grant, target) if grant.direction == "pg2oracle" else None
    return cur.fetchone() == expected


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


def _reads(row, cols, source):
    # History-diff хэширует весь снимок, включая поля вне load_cols.
    reads = set(source if row["write_mode"] == "diff_append" else cols)
    if row["load_mode"] == "incremental":
        reads.add(row["watermark_col"])
    return reads


class _SourceColumn(NamedTuple):
    typ: str
    read: bool
    watermark: bool
    retention: bool


def _source_columns(cur, oid, identifier):
    # information_schema скрывает недоступные поля. Начинаем с pg_attribute,
    # чтобы не потерять их молча и сохранить модификаторы фактического типа.
    cur.execute("""
        SELECT a.attname, format_type(a.atttypid, a.atttypmod),
               i.column_name IS NOT NULL AND has_column_privilege(a.attrelid, a.attnum, 'SELECT'),
               pg_basetype(a.atttypid) = 'timestamp'::regtype,
               a.atttypid IN ('date'::regtype, 'timestamp'::regtype, 'timestamptz'::regtype)
        FROM pg_attribute a
        LEFT JOIN information_schema.columns i ON i.table_schema = %s AND i.table_name = %s
            AND i.ordinal_position = a.attnum
        WHERE a.attrelid = %s AND a.attnum > 0 AND NOT a.attisdropped
    """, (*identifier.strings, oid))
    return {name: _SourceColumn(*attr) for name, *attr in cur}


def _check_primary_key(cur, src, keys):
    cur.execute("SELECT current_setting('max_index_keys')::int")
    limit, = cur.fetchone()
    _require(len(keys) <= limit, "key_cols", "key_limit")
    # Разбор ORDER BY требует стандартного порядка B-tree для каждого
    # типа ключа. PREPARE без EXECUTE не планирует чтение удалённых строк.
    names = sql.SQL(", ").join(map(sql.Identifier, keys))
    cur.execute(sql.SQL("PREPARE etl_ddl_key AS SELECT FROM {} ORDER BY {}").format(src, names))
    cur.execute("DEALLOCATE etl_ddl_key")


def _ddl_period(cur, stage, mode, interval):
    # Оба периода проверяет одна функция. При сверке удалений её метки
    # относятся к delete_check, как и в etl.validate_delete_check.
    try:
        cur.execute("SELECT etl.retention_bound(%s, %s::interval, statement_timestamp())", (mode, interval))
    except psycopg2.Error as exc:
        if lost_session(exc):
            raise
        issue = sql_issue(exc, "retention")
        if issue.reason not in {"retention_mode", "retention_interval", "retention_calendar"}:
            issue = Issue(stage, "db_error", sqlstate=issue.sqlstate)
        elif stage == "delete_check":
            if issue.reason == "retention_mode":
                issue = Issue(stage, "delete_period_mode", "delete_check_period_mode", issue.sqlstate)
            else:
                issue = Issue(stage, "delete_interval", "delete_check_interval", issue.sqlstate)
        raise DatabaseError(issue) from None


def ddl_columns(cur, table: TableConfig, *, grant) -> tuple[sql.Identifier, dict[str, str]]:
    """Возвращает имя локальной цели и типы источника в порядке будущей таблицы.

    Требует проверенный YAML и курсор transaction(). При ошибке привязки,
    проекции или прав возбуждает DatabaseError. Регистрация потока не нужна.
    """
    if table.direction != "oracle2pg":
        raise DatabaseError("Генератор поддерживает только oracle2pg, DDL для pg2oracle недоступен")
    with sql_stage("source", "source"):
        source, src = _relation(cur, table.source, "source")
        cur.execute("SELECT EXISTS (SELECT FROM etl.oracle_sources WHERE oid = %s)", (source,))
        _require(cur.fetchone()[0], "source", "fdw_route")
    row = asdict(table)
    row["source"] = source
    with sql_stage("target", "target"):
        target, dst, kind, _ = _lookup(cur, table.target, "target")
    with sql_stage("source", "source"):
        try:
            _binding(cur, row, src, dst, grant)
        except PolicyError:
            raise DatabaseError(Issue("source", "catalog_binding", "source")) from None
    _require(kind in (None, "r"), "target", "target_kind")

    # Пока цели нет, пересечение источника с самим собой сохраняет порядок
    # источника и использует тот же перечень исключений, что и etl.load.
    cols = table.load_cols
    if cols is None:
        with sql_stage("load_cols", "load_cols"):
            cur.execute("""
                SELECT a.attname FROM jsonb_populate_record(NULL::etl.table_config, %s) c
                CROSS JOIN LATERAL etl.projected_attributes(c) a ORDER BY a.attnum
            """, (Json(dict(source=source, target=target or source)),))
            cols = tuple(name for name, in cur)
        # В READ COMMITTED между поиском и пересечением цель могли
        # переименовать и заменить. Не печатаем поля чужого OID.
        with sql_stage("target", "target"):
            if _lookup(cur, table.target, "target")[0] != target:
                raise DatabaseError(Issue("target", "object_changed"))
    _require(cols, "load_cols", "load_cols")
    _require(set(table.key_cols or ()).issubset(cols), "key_cols", "key_cols")

    with sql_stage("load_cols", "load_cols"):
        attrs = _source_columns(cur, source, src)
    for name in cols:
        _require(name in attrs, "load_cols", "load_cols")
        # Представление допускает такие псевдонимы, а локальная таблица уже
        # содержит одноимённые системные колонки.
        _require(name not in {"ctid", "xmin", "xmax", "cmin", "cmax", "tableoid"},
                 "load_cols", "system_column")
    if table.load_mode == "incremental":
        mark = table.watermark_col
        _require(mark in attrs and attrs[mark].watermark, "watermark_col", "watermark_col")
    for name in _reads(row, cols, attrs):
        _require(attrs[name].read, "source", "select")
    if table.write_mode == "upsert":
        with sql_stage("key_cols", "key_cols"):
            _check_primary_key(cur, src, table.key_cols)
    if table.delete_check_col is not None:
        name = table.delete_check_col
        _require(name in cols and attrs[name].retention, "delete_check", "delete_col", "delete_check_col")
        _ddl_period(cur, "delete_check", table.delete_check_period_mode, table.delete_check_interval)
    if table.retention_col is not None:
        name = table.retention_col
        _require(name in cols and attrs[name].retention, "retention", "retention_col", "retention_col")
        _ddl_period(cur, "retention", table.retention_mode, table.retention_interval)
    with sql_stage("safety_lag", "safety_lag"):
        cur.execute("SELECT isfinite(lag) AND lag >= interval '0' FROM (SELECT %s::interval lag) s",
                    (table.safety_lag,))
        _require(cur.fetchone()[0] is not False, "safety_lag", "safety_lag")
    return dst, {name: attrs[name].typ for name in cols}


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
    _require(temp, "permissions", "temp")
    _require(not src_rls, "source", "source_rls")
    _require(not dst_rls, "target", "target_rls")
    if local:
        _require(lock, "target", "lock_target")
    if mode == "replace" or (not local and mode == "upsert") or row["delete_check_mode"] in KEY_CHECKS:
        _require(delete, "target", "delete_privilege" if row["delete_check_mode"] in KEY_CHECKS else "delete")
    for name in _reads(row, cols, source):
        _require(source[name].read, "source", "select")
    writes = set(cols)
    if mode in ("generation", "diff_append"):
        writes.update(("load_id", "loaded_at"))
    if mode == "diff_append":
        writes.add("row_hash")
    # Замена старой версии в Oracle заново вставляет также непереносимые поля.
    replacement = not local and mode == "upsert"
    for name, attr in target.items():
        if name not in writes:
            _require(not attr.required, "target", "required")
            _require(attr.sequence_access, "target", "sequence")
            if not replacement:
                continue
        _require(attr.insert and not attr.generated, "target",
                 "generated" if attr.generated else "insert")
        if mode in ("upsert", "replace"):
            _require(attr.read, "target", "select")
        if local and mode == "upsert" and name not in row["key_cols"]:
            _require(attr.update, "target", "update")


def _types(cur, row, cols, src, dst):
    # Только синтаксический и семантический разбор PostgreSQL. Без EXECUTE
    # не вычисляются DEFAULT, не запускаются триггеры и не читаются данные FDW.
    names = sql.SQL(", ").join(map(sql.Identifier, cols))
    statements = ["INSERT INTO {dst} ({cols}) SELECT {cols} FROM {src}"]
    if row["write_mode"] in ("replace", "upsert"):
        statements.append("SELECT {cols} FROM {src} EXCEPT ALL SELECT {cols} FROM {dst}")
    for index, statement in enumerate(statements):
        try:
            cur.execute(sql.SQL("PREPARE etl_type_check AS " + statement).format(
                src=src, dst=dst, cols=names))
            cur.execute("DEALLOCATE etl_type_check")
        except psycopg2.Error as exc:
            if exc.pgcode not in {"42804", "42846"}:
                raise
            reason = "insert_type" if index == 0 else "compare_type"
            raise DatabaseError(Issue("load_cols", reason, "load_cols", exc.pgcode)) from None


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
    _require(state and local and (row["retention_batch"] or 0) > 0, "retention", "retention_profile", "retention_batch")


def _project(cur, table, ids, grant):
    values = asdict(table)
    with sql_stage("source", "source"):
        values["source"], src = _relation(
            cur, table.source, "source", table=table,
            local_project=grant.rule.project if table.direction == "pg2oracle" else None,
        )
    with sql_stage("target", "target"):
        values["target"], dst = _relation(cur, table.target, "target")
    with sql_stage("registration"):
        cur.execute(_RECORD + "jsonb_populate_record(NULL::etl.table_config, %s) c", (Json(values),))
        row, profile = cur.fetchone()
    # При сверке по ключам load_columns планирует запрос через oracle_fdw.
    # До планирования проверяем разрешение проекта на фактический маршрут.
    route = "source" if table.direction == "oracle2pg" else "target"
    with sql_stage("relations", route):
        cur.execute("""
            SELECT etl.validate_relations(c, %s::text[])
            FROM jsonb_populate_record(NULL::etl.table_config, %s) c
        """, (ids, Json(row)))
    with sql_stage(route, route):
        _binding(cur, row, src, dst, grant)
    with sql_stage("load_cols"):
        cur.execute("""
            SELECT etl.load_columns(c),
                   ARRAY(SELECT attname FROM etl.projected_attributes(c)
                         ORDER BY array_position(c.load_cols, attname), attnum),
                   isfinite(c.safety_lag) AND c.safety_lag >= interval '0'
            FROM jsonb_populate_record(NULL::etl.table_config, %s) c
        """, (Json(row),))
        _, columns, lag = cur.fetchone()
    _require(lag is not False, "safety_lag", "safety_lag")
    _require(set(table.key_cols or ()).issubset(columns), "key_cols", "key_cols")
    with sql_stage("permissions"):
        source = _attributes(cur, row["source"])
        target = _attributes(cur, row["target"])
        _permissions(cur, row, columns, source, target)
    with sql_stage("load_cols", "load_cols"):
        _types(cur, row, columns, src, dst)
    with sql_stage("retention"):
        _retention(cur, row)
    row = {key: row[key] for key in values}
    return Project(row, columns), profile


def _group_error(group):
    if sum(row["retention_col"] is not None for row, _ in group) > 1:
        return Issue("retention", "retention_shared")
    if len(group) > 1 and any(row["delete_check_mode"] in KEY_CHECKS for row, _ in group):
        return Issue("delete_check", "delete_shared", "target")
    if len(group) > 1 and any(row["profile"] == "History-generation" for row, _ in group):
        return Issue("target", "history_shared")
    rules = {(r["retention_col"], r["retention_interval"], r["retention_mode"])
             for r, _ in group if r["retention_col"] is not None or r["retention_interval"] is not None}
    if rules and (not all(profile for _, profile in group) or len(rules) != 1
                  or any(None in rule for rule in rules)):
        return Issue("retention", "retention_shared")
    return None


def check_objects(cur, tables: list[TableConfig], *, grants) -> tuple[dict[str, Project], dict[str, Issue]]:
    """Сверяет выбранные потоки и соседей по OID без записи.

    Возвращает проекты и ошибки по id. При любой ошибке набор применять нельзя.
    Используйте курсор transaction(). Сбой сеанса прерывает проверку целиком.
    """
    ids = [table.id for table in tables]
    projects, errors = {}, {}
    groups = defaultdict(list)
    for table in tables:
        cur.execute("SAVEPOINT etl_check")
        try:
            project, profile = _project(cur, table, ids, grants[table.id])
        except (DatabaseError, psycopg2.Error, PolicyError) as exc:
            if lost_session(exc):
                raise
            cur.execute("ROLLBACK TO SAVEPOINT etl_check")
            if isinstance(exc, PolicyError):
                # Только verify_catalog выполняется внутри этой точки сохранения.
                route = "source" if table.direction == "oracle2pg" else "target"
                issue = Issue(route, "catalog_binding", route)
            elif isinstance(exc, DatabaseError):
                issue = exc.issue
            else:
                issue = sql_issue(exc, "objects")
            errors[table.id] = issue
        else:
            projects[table.id] = project
            groups[project.row["target"]].append((project.row, profile))
        cur.execute("RELEASE SAVEPOINT etl_check")
    cur.execute(_RECORD + "etl.table_config c WHERE c.id <> ALL(%s::text[]) "
                "AND c.target::oid = ANY(%s::oid[])", (ids, list(groups)))
    for row, profile in cur:
        groups[row["target"]].append((row, profile))
    for group in groups.values():
        reason = _group_error(group)
        if reason:
            for row, _ in group:
                if row["id"] in projects:
                    errors[row["id"]] = reason
    return projects, errors
