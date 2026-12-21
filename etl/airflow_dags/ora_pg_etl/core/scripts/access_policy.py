"""Политика владельца поставки. Решения не зависят от Airflow или драйвера БД."""

from dataclasses import dataclass
from hashlib import sha256
import json
from pathlib import Path
import re

from .config import _RELATION, _qualified


ROLE_MODES = ("split", "single")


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


@dataclass(frozen=True)
class Rule:
    """Правило после проверки. В single обе операции используют один ID и отпечаток."""

    project: str
    env: str
    postgres: str
    installation: str
    database: str
    conn_id: str
    admin_conn_id: str
    runner_sha256: str
    admin_sha256: str
    sources: tuple[str, ...]
    targets: tuple[str, ...]
    reads: tuple[Binding, ...]
    writes: tuple[Binding, ...]
    # Система и PDB задаются доверенной командой. Даже при прежних именах
    # сервера и таблицы их смена должна отменять прежнее подтверждение.
    destinations: tuple[tuple[str, str, str], ...]
    role_mode: str = "split"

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


SESSION_SQL = """
    SELECT system_identifier::pg_catalog.text, pg_catalog.current_database(), session_user, current_user
    FROM pg_catalog.pg_control_system()
"""


def verify_session(rule: Rule, facts, *, admin: bool):
    """Проверяет результат SESSION_SQL до SET ROLE. При несовпадении вызывает PolicyError."""
    expected = rule.admin_sha256 if admin else rule.runner_sha256
    _require(isinstance(facts, tuple) and len(facts) == 4 and facts[:2] == rule.identity
             and facts[2] == facts[3] and isinstance(facts[2], str)
             and sha256(facts[2].encode()).hexdigest() == expected, "идентичность БД или роли")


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
    return parse_policy(content)


def _normalize_logins(row):
    _require(isinstance(row, dict), "состав полей")
    mode = row.setdefault("role_mode", "split")
    _require(mode in ROLE_MODES, "неизвестный role_mode")
    common = "project env postgres installation database role_mode conn_id sources targets reads writes"
    if mode == "single":
        # На входе запрещаем даже пустые поля split. Внутри пакета проверка
        # каждого сеанса по его назначению остаётся общей для двух режимов.
        _fields(row, common + " login_sha256")
        digest = row.pop("login_sha256")
        row.update(admin_conn_id=row["conn_id"], runner_sha256=digest, admin_sha256=digest)
        return (("single", row["conn_id"], digest),)
    _fields(row, common + " admin_conn_id runner_sha256 admin_sha256")
    return (("runner", row["conn_id"], row["runner_sha256"]),
            ("admin", row["admin_conn_id"], row["admin_sha256"]))


def parse_policy(content: bytes) -> tuple[Rule, ...]:
    """Проверяет снимок политики в UTF-8, возвращает правила или вызывает PolicyError."""
    try:
        rows = json.loads(content.decode("utf-8"), object_pairs_hook=_pairs)
    except (ValueError, RecursionError):
        raise PolicyError("Ошибка чтения политики доступа") from None
    _require(isinstance(rows, list) and rows, "список разрешений")
    rules, sessions, physical, objects, servers, databases = {}, {}, {}, {}, {}, {}
    roles, single_connections = {}, {}
    for row in rows:
        logins = _normalize_logins(row)
        key = tuple(_token(row[k]) for k in ("project", "env", "postgres"))
        _require(key not in rules and row["env"] in ("DEV", "STAGE", "PROD"), "маршрут")
        db = _installation(row["installation"]), _string(row["database"])
        _unique(databases, db, (row["env"], row["role_mode"]), "среда БД или role_mode")
        for kind, conn_id, digest in logins:
            _require(isinstance(digest, str) and re.fullmatch("[a-f0-9]{64}", digest), "SHA-256 роли")
            _unique(roles, (db, digest), kind, "разделение ролей")
            _unique(sessions, _token(conn_id), (db, kind, digest), "назначение Connection")
            if kind == "single":
                _unique(single_connections, db, conn_id, "разные Connection для БД в single")
        values = dict(row, sources=_schemas(row["sources"]), targets=_schemas(row["targets"]))
        destinations = set()
        for mode in ("reads", "writes"):
            _require(isinstance(row[mode], list), mode)
            bindings = []
            for item in row[mode]:
                _fields(item, "relation server system pdb schema table")
                obj = relation(item["relation"])
                _require(obj[0] in values["sources" if mode == "reads" else "targets"], mode)
                server = _string(item["server"])
                remote = (_token(item["system"]), _string(item["pdb"]),
                          _string(item["schema"]), _string(item["table"]))
                # Общий сервер ведёт в одну систему и PDB даже у разных проектов.
                # Разрешения на сами объекты проверяются отдельно в reads и writes.
                _unique(servers, (db, server), remote[:2], "назначение сервера")
                destinations.add((server, *remote[:2]))
                _unique(objects, (db, obj), (server, remote), "назначение foreign table")
                if mode == "writes":
                    # Конкуренция разрешается общей блокировкой только на одном локальном OID.
                    _unique(physical, remote, (db, obj, server), "второй маршрут записи")
                bindings.append(Binding(obj, server, *remote[2:]))
            _require(len(set(bindings)) == len(bindings), "повтор объекта")
            values[mode] = tuple(bindings)
        _require(values["reads"] or values["writes"], "нет разрешённых направлений")
        rules[key] = Rule(**values, destinations=tuple(sorted(destinations)))
    return tuple(rules.values())


def connection_rule(policy, *, project, env, postgres, conn_id, admin_conn_id, role_mode) -> Rule:
    """Возвращает согласованное правило логической БД или вызывает PolicyError."""
    rule = next((r for r in policy if (r.project, r.env, r.postgres) == (project, env, postgres)), None)
    _require(rule is not None, "проект, среда или БД")
    _require(rule.role_mode == role_mode, "расхождение role_mode в YAML и политике")
    _require((rule.conn_id, rule.admin_conn_id) == (conn_id, admin_conn_id), "подключения к БД")
    return rule


def authorize(policy, *, project, env, postgres, conn_id, admin_conn_id, flow_id,
              direction, source, target, retention=False, role_mode="split") -> Grant:
    """Разрешает эффективное направление и объекты до подключения или вызывает PolicyError."""
    rule = connection_rule(policy, project=project, env=env, postgres=postgres,
                           conn_id=conn_id, admin_conn_id=admin_conn_id, role_mode=role_mode)
    _require(isinstance(flow_id, str) and flow_id.startswith(project + "__")
             and len(flow_id) > len(project) + 2, "проект или поток")
    src, dst = relation(source), relation(target)
    _require(src[0] in rule.sources and dst[0] in rule.targets, "схема вне проекта")
    _require(direction == "oracle2pg" and rule.reads or
             direction == "pg2oracle" and not retention and any(
                 b.relation == dst for b in rule.writes), "направление или назначение")
    return Grant(rule, flow_id, direction, src, dst, retention)


def verify_catalog(grant: Grant, *, source: Name, target: Name, bindings, view=False):
    """Сверяет полные факты под блокировкой, включая все зависимости view, иначе PolicyError."""
    _require((source, target) == (grant.source, grant.target), "подмена объекта")
    facts = set(bindings)
    if grant.direction == "oracle2pg":
        _require(facts and facts.issubset(grant.rule.reads)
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
