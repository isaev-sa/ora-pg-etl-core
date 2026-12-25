"""Политика владельца поставки. Решения не зависят от Airflow или драйвера БД."""

from dataclasses import dataclass, field
from hashlib import sha256
import json
from pathlib import Path
import re

from .config import _RELATION, _qualified


class PolicyError(ValueError):
    """Отказ без включения значений из файла или ответа сервера."""


def _require(condition, field):
    if not condition:
        raise PolicyError(f"Политика доступа: {field}")


def _pairs(items):
    result = dict(items)
    _require(len(result) == len(items), "повтор поля")
    return result


def _fields(row, names):
    _require(isinstance(row, dict) and row.keys() == set(names.split()), "состав полей")


def _string(value):
    _require(isinstance(value, str) and value.isprintable() and value.strip()
             and len(value.encode()) <= 63, "идентификатор")
    return value


def _token(value):
    _require(re.fullmatch(r"[a-zA-Z0-9_][a-zA-Z0-9_.-]*", _string(value)), "логическое имя")
    return value


def _installation(value):
    # Фиксируем точное текстовое представление bigint, чтобы одна и та же БД
    # не получила несколько ключей в политике из-за знака или ведущих нулей.
    _require(isinstance(value, str) and re.fullmatch(r"-?[1-9][0-9]{0,18}", value)
             and -(2**63) <= int(value) < 2**63, "installation (system_identifier PostgreSQL)")
    return value


Name = tuple[str, str]


def relation(value: str) -> Name:
    """Возвращает точные части имени из YAML или вызывает PolicyError."""
    _require(isinstance(value, str) and _qualified(value), "имя объекта")
    # В UTF-8 PostgreSQL приводит к нижнему регистру только ASCII.
    fold = str.maketrans("ABCDEFGHIJKLMNOPQRSTUVWXYZ", "abcdefghijklmnopqrstuvwxyz")
    schema, table = (part[1:-1].replace('""', '"') if part.startswith('"')
                     else part.translate(fold) for part in _RELATION.fullmatch(value).groups())
    _require(schema not in {"etl", "information_schema"} and not schema.startswith("pg_"),
             "служебная схема")
    return schema, table


@dataclass(frozen=True)
class Binding:
    """Факты FDW после сверки oracle_fdw и прав. Имена точные, без SQL-кавычек."""

    relation: Name
    server: str
    schema: str
    table: str
    labelled: bool = field(default=True, compare=False)


@dataclass(frozen=True)
class ReadSchema:
    """Разрешённая пара локальной схемы и схемы Oracle на одном сервере."""

    local_schema: str
    server: str
    schema: str
    labelled: bool = field(default=True, compare=False)


@dataclass(frozen=True)
class Rule:
    """Правило для одного подключения к физической БД."""

    project: str
    env: str
    postgres: str
    installation: str
    database: str
    conn_id: str
    login_sha256: str
    sources: tuple[str, ...]
    targets: tuple[str, ...]
    reads: tuple[Binding, ...]
    writes: tuple[Binding, ...]
    # Прежние логические метки сохраняют поколения зарегистрированных потоков.
    destinations: tuple[tuple[str, str | None, str | None], ...]

    read_schemas: tuple[ReadSchema, ...] = ()

    current_fdw: bool = False

    @property
    def identity(self):
        """Ключ сравнения объектов PostgreSQL, в том числе между алиасами."""
        return self.installation, self.database


@dataclass(frozen=True)
class Grant:
    rule: Rule
    flow_id: str
    direction: str
    source: Name
    target: Name
    retention: bool


    def local_route(self):
        """Имена из YAML сохраняются при пересоздании foreign table."""
        return {"mode": "current_fdw", "source": list(self.source), "target": list(self.target),
                "direction": self.direction}


SESSION_SQL = """
    SELECT system_identifier::pg_catalog.text, pg_catalog.current_database(), session_user, current_user
    FROM pg_catalog.pg_control_system()
"""


def verify_session(rule: Rule, facts):
    """Сверяет БД и точный логин владельца. При подмене вызывает PolicyError."""
    _require(isinstance(facts, tuple) and len(facts) == 4 and facts[:2] == rule.identity
             and facts[2] == facts[3] and isinstance(facts[2], str)
             and sha256(facts[2].encode()).hexdigest() == rule.login_sha256, "идентичность БД или роли")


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
       AND 4 = (SELECT count(*) FROM pg_catalog.pg_class c
                WHERE c.relnamespace = n.oid AND c.relkind = 'r'
                  AND c.relname IN ('core_version','schema_migrations','table_config','oracle_policy')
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
    SELECT owner_role, singleton AND schema_revision = 10 AND release_version = '0.11.0'
    FROM etl.core_version
"""


def verify_owner(cursor, login):
    """Возвращает время начала транзакции. При отказе до CALL вызывает PolicyError."""
    cursor.execute(OWNER_SQL)
    row = cursor.fetchone()
    _require(row and len(row) == 2 and row[0] is True, "владелец или права ядра")
    cursor.execute(VERSION_SQL)
    _require(cursor.fetchall() == [(login, True)], "владелец или версия ядра")
    return row[1]


def _unique(index, key, value, field):
    _require(index.setdefault(key, value) == value, field)


def _schemas(names):
    _require(isinstance(names, list) and names, "схемы")
    values = tuple(map(_string, names))
    _require(len(set(values)) == len(values), "повтор схемы")
    return values


def load_policy(path: str | Path) -> tuple[Rule, ...]:
    """Загружает целый JSON доверенной команды. Ошибки чтения и конфликты дают PolicyError."""
    try:
        content = Path(path).read_bytes()
    except (OSError, ValueError):
        raise PolicyError("Ошибка чтения политики доступа") from None
    try:
        return parse_policy(content)
    except PolicyError as exc:
        raise PolicyError(f"{Path(path).name}: {exc}") from None


def parse_policy(content: bytes) -> tuple[Rule, ...]:
    """Проверяет снимок политики в UTF-8, возвращает правила или вызывает PolicyError."""
    try:
        rows = json.loads(content.decode("utf-8"), object_pairs_hook=_pairs)
    except (ValueError, RecursionError):
        raise PolicyError("Ошибка чтения политики доступа") from None
    _require(isinstance(rows, list) and rows, "список разрешений")
    rules, sessions, physical, objects, servers, databases = {}, {}, {}, {}, {}, {}
    for row in rows:
        _require(isinstance(row, dict), "состав полей")
        for obsolete in ("role_mode", "admin_conn_id", "admin_sha256", "runner_sha256"):
            _require(obsolete not in row, f"устаревшее поле {obsolete}")
        current_fdw = "reads" not in row and "writes" not in row
        if current_fdw:
            row = dict(row, reads=[], writes=[])
        _fields(row, "project env postgres installation database conn_id login_sha256 sources targets reads writes")
        key = tuple(_token(row[k]) for k in ("project", "env", "postgres"))
        _require(key not in rules and row["env"] in ("DEV", "STAGE", "PROD"), "маршрут")
        db = _installation(row["installation"]), _string(row["database"])
        login = row["login_sha256"]
        _require(isinstance(login, str) and re.fullmatch("[a-f0-9]{64}", login), "login_sha256")
        conn_id = _token(row["conn_id"])
        _unique(databases, db, (row["env"], conn_id, login), "разные среда, Connection или логин одной БД")
        _unique(sessions, conn_id, (db, login), "назначение Connection")
        values = dict(row, current_fdw=current_fdw, sources=_schemas(row["sources"]), targets=_schemas(row["targets"]))
        destinations = {}
        read_schemas = set()
        for mode in ("reads", "writes"):
            _require(isinstance(row[mode], list), mode)
            bindings = []
            for item in row[mode]:
                broad = isinstance(item, dict) and "local_schema" in item
                _require(isinstance(item, dict), "разрешение FDW")
                labels = {field: item[field] for field in ("system", "pdb") if field in item}
                binding = {field: value for field, value in item.items() if field not in labels}
                if broad:
                    _require(mode == "reads", "local_schema только для чтения")
                    _fields(binding, "local_schema server schema")
                else:
                    _fields(binding, "relation server schema table")
                server = _string(item["server"])
                if labels:
                    _fields(labels, "system pdb")
                    destination = _token(labels["system"]), _string(labels["pdb"])
                    _unique(servers, (db, server), destination, "назначение сервера")
                    destinations[server] = destination
                else:
                    destinations.setdefault(server, (None, None))
                schema = _string(item["schema"])
                if broad:
                    local = _string(item["local_schema"])
                    _require(local in values["sources"] and not any(c in local + schema for c in "*?%"),
                             "local_schema или схема Oracle")
                    permission = ReadSchema(local, server, schema, bool(labels))
                    _require(permission not in read_schemas, "повтор local_schema")
                    read_schemas.add(permission)
                    continue
                obj = relation(item["relation"])
                _require(obj[0] in values["sources" if mode == "reads" else "targets"], mode)
                table = _string(item["table"])
                _unique(objects, (db, obj), (server, schema, table), "назначение foreign table")
                bindings.append(Binding(obj, server, schema, table, bool(labels)))
            _require(len(set(bindings)) == len(bindings), "повтор объекта")
            values[mode] = tuple(bindings)
        values["read_schemas"] = tuple(sorted(read_schemas, key=lambda x: (x.local_schema, x.server, x.schema)))
        rules[key] = Rule(**values, destinations=tuple((srv, *destinations[srv]) for srv in sorted(destinations)))
    by_name = {}
    for rule in rules.values():
        for binding in rule.writes:
            target = servers.get((rule.identity, binding.server))
            writer = (rule.identity, binding.relation, binding.server)
            group = by_name.setdefault((rule.env, binding.schema, binding.table), {})
            group[writer] = target
            if target is not None:
                _unique(physical, (*target, binding.schema, binding.table), writer, "второй маршрут записи")
    # Два разных пути к одноимённой цели одной среды требуют различимых назначений.
    for group in by_name.values():
        _require(len(group) == 1 or None not in group.values(), "второй маршрут записи")
    return tuple(rules.values())


def connection_rule(policy, *, project, env, postgres, conn_id) -> Rule:
    """Возвращает согласованное правило логической БД или вызывает PolicyError."""
    rule = next((r for r in policy if (r.project, r.env, r.postgres) == (project, env, postgres)), None)
    _require(rule is not None, "проект, среда или БД")
    _require(rule.conn_id == conn_id, "подключение к БД")
    return rule


def authorize(policy, *, project, env, postgres, conn_id, flow_id,
              direction, source, target, retention=False) -> Grant:
    """Разрешает эффективное направление и объекты до подключения или вызывает PolicyError."""
    rule = connection_rule(policy, project=project, env=env, postgres=postgres,
                           conn_id=conn_id)
    _require(isinstance(flow_id, str) and flow_id.startswith(project + "__")
             and len(flow_id) > len(project) + 2, "проект или поток")
    src, dst = relation(source), relation(target)
    _require(src[0] in rule.sources and dst[0] in rule.targets, "схема вне проекта")
    _require(direction == "oracle2pg" and (rule.current_fdw or rule.reads or rule.read_schemas) or
             direction == "pg2oracle" and not retention and (rule.current_fdw or any(
                 b.relation == dst for b in rule.writes)), "направление или назначение")
    return Grant(rule, flow_id, direction, src, dst, retention)


def _read_permission(rule, binding):
    exact = [entry for entry in rule.reads if entry.relation == binding.relation]
    if exact:
        return next((entry for entry in exact if entry == binding), None)
    # Разрешение схемы охватывает только именованные объекты.
    if not isinstance(binding.table, str) or not binding.table.strip() or binding.table.lstrip().startswith("("):
        return None
    schema = ReadSchema(binding.relation[0], binding.server, binding.schema)
    return next((entry for entry in rule.read_schemas if entry == schema), None)


def read_allowed(rule, binding):
    """Проверяет конкретный объект из каталога, включая фактическое имя таблицы Oracle."""
    return _read_permission(rule, binding) is not None


def policy_destination(grant, binding):
    """Возвращает сервер и метки использованного разрешения для сохранения поколения."""
    if grant.direction == "oracle2pg":
        permission = _read_permission(grant.rule, binding)
    else:
        permission = next((entry for entry in grant.rule.writes
                           if entry == binding and entry.relation == grant.target), None)
    if permission is None:
        return None
    if not permission.labelled:
        return binding.server, None, None
    return next((d for d in grant.rule.destinations if d[0] == binding.server), None)


def verify_catalog(grant: Grant, *, source: Name, target: Name, bindings, view=False):
    """Сверяет полные факты под блокировкой, включая все зависимости view, иначе PolicyError."""
    _require((source, target) == (grant.source, grant.target), "подмена объекта")
    facts = set(bindings)
    if grant.direction == "oracle2pg":
        _require(facts and all(read_allowed(grant.rule, b) for b in facts)
                 and (view or {b.relation for b in facts} == {source}), "источник FDW")
    else:
        _require(not view and len(facts) == 1 and facts.issubset(grant.rule.writes)
                 and next(iter(facts)).relation == target, "приёмник FDW")


def verify_retention(grants):
    """Отклоняет конфликт владельцев очистки в полном наборе, включая отключённые потоки."""
    owners = {}
    for grant in grants:
        if grant.retention:
            _unique(owners, (grant.rule.identity, grant.target),
                    (grant.rule.project, grant.flow_id), "несколько владельцев retention")
