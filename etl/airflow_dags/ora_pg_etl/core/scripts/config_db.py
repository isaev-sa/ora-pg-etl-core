"""Сверка проектов TableConfig в PostgreSQL без запуска потоков."""

from __future__ import annotations

from collections import defaultdict
from contextlib import closing, contextmanager, suppress
from dataclasses import asdict, dataclass
from typing import NamedTuple

import psycopg2
from psycopg2 import sql
from psycopg2.extras import Json

from .config import KEY_CHECKS, TableConfig


class DatabaseError(ValueError):
    """Диагностика, которую можно вывести без реквизитов подключения."""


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
        raise DatabaseError("Неизвестный режим подключения")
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
    ответа на COMMIT.
    """
    if connect is None or rule is None:
        raise DatabaseError("Для проекта нужны фабрика подключений и правило доступа")
    conn = None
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
                    raise DatabaseError("Требуется проектная установка SQL-ядра")
                yield cur
        except Exception as exc:
            try:
                conn.rollback()
            except Exception:
                raise Unknown("Нет подтверждения отката. Сверьте конфигурацию.") from None
            if not readonly and not isinstance(exc, Busy):
                reason = str(exc) if isinstance(exc, DatabaseError) else "Проверьте доступ, объекты и БД."
                raise RolledBack(reason) from None
            raise
        try:
            conn.commit()
        except Exception:
            raise Unknown("Нет подтверждения COMMIT. До повтора сверьте конфигурацию.") from None
    except DatabaseError:
        raise
    except psycopg2.Error as exc:
        code = exc.pgcode or "соединение"
        raise DatabaseError(f"PostgreSQL ({code}). Проверьте подключение, права и состояние БД.") from None
    except Exception:
        raise DatabaseError("Проверьте доступ, идентичность БД и логины подключений.") from None
    finally:
        if conn is not None:
            # Ошибка закрытия уже подтверждённую фиксацию не отменяет.
            with suppress(Exception):
                conn.close()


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
        raise DatabaseError("Не найден общий владелец схемы etl, etl.load и таблиц ядра")
    owner, can_set = row
    if role_mode == "single":
        if owner != login:
            raise DatabaseError("В single логин должен быть владельцем ядра")
    elif role_mode == "split" and can_set is True:
        cur.execute(sql.SQL("SET LOCAL ROLE {}").format(sql.Identifier(owner)))
    else:
        raise DatabaseError("В split администратору требуется право SET на владельца ядра")

    cur.execute("""
        SELECT role_mode, owner_role, runner_role, current_user, singleton AND schema_revision >= 3
        FROM etl.core_version
    """)
    versions = cur.fetchall()
    if len(versions) != 1 or versions[0][4] is not True:
        raise DatabaseError("Требуется одна запись версии ядра с режимом установки")
    mode, saved_owner, runner, current, _ = versions[0]
    if (mode != role_mode or saved_owner != owner or current != owner
            or (owner == runner) != (mode == "single")):
        raise DatabaseError("Режим или роли etl.core_version расходятся с политикой и владельцем")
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
        raise DatabaseError("Проверьте права роли исполнителя и её логина")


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
    _require(rel, field, name, "неверное имя или временный объект")
    oid, schema, table, kind, usage = rel
    _require(schema not in ("etl", "information_schema") and not schema.startswith("pg_"),
             field, "прикладная схема", schema)
    return oid, sql.Identifier(schema, table), kind, usage


def _relation(cur, name, field):
    oid, identifier, kind, usage = _lookup(cur, name, field)
    _require(oid, field, name, "объект отсутствует")
    _require(usage, field, f"USAGE на {identifier.strings[0]}", "нет права")
    _require(kind in ("r", "f", "v"), field, "таблица или представление", f"relkind={kind}")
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
        _require(len(routes) == 1, "target", "маршрут записи oracle_fdw", "нет привязки")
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
        raise DatabaseError("Требуется правило доступа для каждого потока")
    rule = grants[tables[0].id].rule
    for table in tables:
        grant = grants[table.id]
        if (grant.rule != rule or grant.flow_id != table.id or grant.direction != table.direction
                or grant.retention != (table.retention_col is not None)):
            raise DatabaseError("Потоки должны соответствовать одному маршруту политики")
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
    _require(len(keys) <= limit, "key_cols", f"не более {limit} колонок", len(keys))
    # Разбор ORDER BY требует стандартного порядка B-tree для каждого
    # типа ключа. PREPARE без EXECUTE не планирует чтение удалённых строк.
    names = sql.SQL(", ").join(map(sql.Identifier, keys))
    try:
        cur.execute(sql.SQL("PREPARE etl_ddl_key AS SELECT FROM {} ORDER BY {}").format(src, names))
        cur.execute("DEALLOCATE etl_ddl_key")
    except psycopg2.Error as exc:
        raise DatabaseError(f"key_cols — ожидаются типы с порядком B-tree, получено {keys} "
                            f"(SQLSTATE {exc.pgcode})") from None


def ddl_columns(cur, table: TableConfig, *, grant) -> tuple[sql.Identifier, dict[str, str]]:
    """Возвращает имя локальной цели и типы источника в порядке будущей таблицы.

    Требует проверенный YAML и курсор transaction(). При ошибке привязки,
    проекции или прав возбуждает DatabaseError. Регистрация потока не нужна.
    """
    if table.direction != "oracle2pg":
        raise DatabaseError("Генератор поддерживает только oracle2pg, DDL для pg2oracle недоступен")
    source, src = _relation(cur, table.source, "source")
    cur.execute("SELECT EXISTS (SELECT FROM etl.oracle_sources WHERE oid = %s)", (source,))
    _require(cur.fetchone()[0], "source", "доверенный источник oracle_fdw", table.source)
    row = asdict(table)
    row["source"] = source
    target, dst, kind, _ = _lookup(cur, table.target, "target")
    _binding(cur, row, src, dst, grant)
    _require(kind in (None, "r"), "target", "локальная таблица", table.target)

    # Пока цели нет, пересечение источника с самим собой сохраняет порядок
    # источника и использует тот же перечень исключений, что и etl.load.
    cols = table.load_cols
    if cols is None:
        cur.execute("""
            SELECT a.attname FROM jsonb_populate_record(NULL::etl.table_config, %s) c
            CROSS JOIN LATERAL etl.projected_attributes(c) a ORDER BY a.attnum
        """, (Json(dict(source=source, target=target or source)),))
        cols = tuple(name for name, in cur)
        # В READ COMMITTED между поиском и пересечением цель могли
        # переименовать и заменить. Не печатаем поля чужого OID.
        if _lookup(cur, table.target, "target")[0] != target:
            raise DatabaseError("target — объект изменился при чтении проекции, повторите генерацию")
    _require(cols, "load_cols", "непустая проекция", cols)
    _require(set(table.key_cols or ()).issubset(cols), "key_cols", cols, table.key_cols)

    attrs = _source_columns(cur, source, src)
    for name in cols:
        _require(name in attrs, "load_cols", "колонка источника", name)
        # Представление допускает такие псевдонимы, а локальная таблица уже
        # содержит одноимённые системные колонки.
        _require(name not in {"ctid", "xmin", "xmax", "cmin", "cmax", "tableoid"},
                 "load_cols", "несистемное имя колонки", name)
    if table.load_mode == "incremental":
        mark = table.watermark_col
        _require(mark in attrs and attrs[mark].watermark, "watermark_col", "timestamp в источнике", mark)
    for name in _reads(row, cols, attrs):
        _require(attrs[name].read, f"source.{name}", "SELECT", "нет права")
    if table.write_mode == "upsert":
        _check_primary_key(cur, src, table.key_cols)
    if table.delete_check_col is not None:
        name = table.delete_check_col
        _require(name in cols and attrs[name].retention, "delete_check_col", "дата или время в проекции", name)
        cur.execute("SELECT etl.retention_bound(%s, %s::interval, statement_timestamp())",
                    (table.delete_check_period_mode, table.delete_check_interval))
    if table.retention_col is not None:
        name = table.retention_col
        _require(name in cols and attrs[name].retention, "retention_col", "дата или время в проекции", name)
        cur.execute("SELECT etl.retention_bound(%s, %s::interval, statement_timestamp())",
                    (table.retention_mode, table.retention_interval))
    cur.execute("SELECT isfinite(lag) AND lag >= interval '0' FROM (SELECT %s::interval lag) s",
                (table.safety_lag,))
    _require(cur.fetchone()[0] is not False, "safety_lag", "конечный неотрицательный интервал", table.safety_lag)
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
    _require(temp, "TEMP", "право создавать снимки", "нет права")
    _require(not src_rls and not dst_rls, "RLS", "нет активной политики", (src_rls, dst_rls))
    if local:
        _require(lock, "target", "право SHARE ROW EXCLUSIVE", "нет права")
    if mode == "replace" or (not local and mode == "upsert") or row["delete_check_mode"] in KEY_CHECKS:
        _require(delete, "target", "DELETE", "нет права")
    for name in _reads(row, cols, source):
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


def _project(cur, table, ids, grant):
    values = asdict(table)
    values["source"], src = _relation(cur, table.source, "source")
    values["target"], dst = _relation(cur, table.target, "target")
    cur.execute(_RECORD + "jsonb_populate_record(NULL::etl.table_config, %s) c", (Json(values),))
    row, profile = cur.fetchone()
    # При сверке по ключам load_columns планирует запрос через oracle_fdw.
    # До планирования проверяем разрешение проекта на фактический маршрут.
    cur.execute("""
        SELECT etl.validate_relations(c, %s::text[])
        FROM jsonb_populate_record(NULL::etl.table_config, %s) c
    """, (ids, Json(row)))
    _binding(cur, row, src, dst, grant)
    cur.execute("""
        SELECT etl.load_columns(c),
               ARRAY(SELECT attname FROM etl.projected_attributes(c)
                     ORDER BY array_position(c.load_cols, attname), attnum),
               isfinite(c.safety_lag) AND c.safety_lag >= interval '0'
        FROM jsonb_populate_record(NULL::etl.table_config, %s) c
    """, (Json(row),))
    _, columns, lag = cur.fetchone()
    _require(lag is not False, "safety_lag", "конечный неотрицательный интервал", table.safety_lag)
    _require(set(table.key_cols or ()).issubset(columns), "key_cols", columns, table.key_cols)
    source = _attributes(cur, row["source"])
    target = _attributes(cur, row["target"])
    _permissions(cur, row, columns, source, target)
    _types(cur, row, columns, src, dst, source, target)
    _retention(cur, row)
    row = {key: row[key] for key in values}
    return Project(row, columns), profile


def _group_error(group):
    if sum(row["retention_col"] is not None for row, _ in group) > 1:
        return "несколько владельцев retention"
    if len(group) > 1 and any(row["delete_check_mode"] in KEY_CHECKS for row, _ in group):
        return "сверка удалений требует отдельной цели"
    if len(group) > 1 and any(row["profile"] == "History-generation" for row, _ in group):
        return "несовместимые настройки общей цели"
    rules = {(r["retention_col"], r["retention_interval"], r["retention_mode"])
             for r, _ in group if r["retention_col"] is not None or r["retention_interval"] is not None}
    if rules and (not all(profile for _, profile in group) or len(rules) != 1
                  or any(None in rule for rule in rules)):
        return "несовместимые настройки общей цели"
    return None


def check_objects(cur, tables: list[TableConfig], *, grants) -> tuple[dict[str, Project], dict[str, str]]:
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
        except (DatabaseError, psycopg2.Error):
            cur.execute("ROLLBACK TO SAVEPOINT etl_check")
            errors[table.id] = f"{table.id} — проверьте объекты, ключи, типы и права"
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
                    errors[row["id"]] = f"{row['id']} — {reason}"
    return projects, errors
