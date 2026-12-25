"""Маршрут из YAML и проверка фактического сеанса владельца ядра."""

from dataclasses import dataclass

from .config import _RELATION, _qualified


class RouteError(ValueError):
    """Ошибка маршрута без реквизитов подключения."""


def _require(condition, field):
    if not condition:
        raise RouteError(f"Маршрут потока: {field}")


Name = tuple[str, str]


def relation(value: str) -> Name:
    """Возвращает точные части имени из YAML или вызывает RouteError."""
    _require(isinstance(value, str) and _qualified(value), "имя объекта")
    # В UTF-8 PostgreSQL приводит к нижнему регистру только ASCII.
    fold = str.maketrans("ABCDEFGHIJKLMNOPQRSTUVWXYZ", "abcdefghijklmnopqrstuvwxyz")
    schema, table = (part[1:-1].replace('""', '"') if part.startswith('"')
                     else part.translate(fold) for part in _RELATION.fullmatch(value).groups())
    _require(schema not in {"etl", "information_schema"} and not schema.startswith("pg_"),
             "служебная схема")
    return schema, table


@dataclass(frozen=True)
class Connection:
    project: str
    conn_id: str


@dataclass(frozen=True)
class Grant:
    rule: Connection
    flow_id: str
    direction: str
    source: Name
    target: Name
    retention: bool


SESSION_SQL = "SELECT session_user, current_user"


def verify_session(facts):
    """Требует прямого входа под ролью, владеющей ядром."""
    _require(facts and len(facts) == 2 and facts[0] == facts[1], "прямой вход владельца")


# Сначала проверяем владельца схемы, процедур и таблиц через каталог.
# Только после этого читаем версию из самой схемы etl.
OWNER_SQL = """
    SELECT l.rolcanlogin AND n.nspowner = l.oid
       AND pg_catalog.has_schema_privilege(l.oid, n.oid, 'USAGE')
       AND pg_catalog.has_database_privilege(l.oid, pg_catalog.current_database(), 'CONNECT')
       AND pg_catalog.has_database_privilege(l.oid, pg_catalog.current_database(), 'TEMPORARY')
       AND NOT EXISTS (SELECT FROM pg_catalog.pg_class c
                       WHERE c.relnamespace = n.oid AND c.relowner <> l.oid)
       AND NOT EXISTS (SELECT FROM pg_catalog.pg_proc p
                       WHERE p.pronamespace = n.oid AND p.proowner <> l.oid)
       AND NOT EXISTS (SELECT FROM pg_catalog.pg_type t
                       WHERE t.typnamespace = n.oid AND t.typowner <> l.oid)
       AND 3 = (SELECT count(*) FROM pg_catalog.pg_class c
                WHERE c.relnamespace = n.oid AND c.relkind = 'r'
                  AND c.relname IN ('core_version','schema_migrations','table_config')
                  AND pg_catalog.has_table_privilege(l.oid, c.oid, 'SELECT'))
       AND 4 = (SELECT count(*) FROM pg_catalog.pg_proc p
                WHERE p.pronamespace = n.oid AND p.oid IN (
                    pg_catalog.to_regprocedure('etl.load(pg_catalog.text,pg_catalog.text,pg_catalog.text,pg_catalog.text)'),
                    pg_catalog.to_regprocedure('etl.retention(pg_catalog.text)'),
                    pg_catalog.to_regprocedure('etl.retention_batch(pg_catalog.text,pg_catalog.timestamptz,pg_catalog.text)'),
                    pg_catalog.to_regprocedure('etl.log_load_error(pg_catalog.text,pg_catalog.timestamptz,pg_catalog.text,pg_catalog.text,pg_catalog.text,pg_catalog.text)'))
                  AND ((p.proname = 'retention_batch' AND p.prokind = 'f')
                       OR (p.proname <> 'retention_batch' AND p.prokind = 'p'))
                  AND p.prosecdef = (p.proname <> 'retention')
                  AND pg_catalog.has_function_privilege(l.oid, p.oid, 'EXECUTE')), CURRENT_TIMESTAMP
    FROM pg_catalog.pg_namespace n JOIN pg_catalog.pg_roles l ON l.rolname = current_user
    WHERE n.nspname = 'etl'
"""
VERSION_SQL = """
    SELECT owner_role, singleton AND schema_revision = 11 AND release_version = '0.13.0'
    FROM etl.core_version
"""


def verify_owner(cursor, login):
    """Возвращает время начала транзакции. При отказе до CALL вызывает RouteError."""
    cursor.execute(OWNER_SQL)
    row = cursor.fetchone()
    _require(row and len(row) == 2 and row[0] is True, "владелец или права ядра")
    cursor.execute(VERSION_SQL)
    _require(cursor.fetchall() == [(login, True)], "владелец или версия ядра")
    return row[1]
