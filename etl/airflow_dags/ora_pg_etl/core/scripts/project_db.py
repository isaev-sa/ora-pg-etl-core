"""Административные операции проекта. Граница транзакции — одна логическая БД проекта."""

from collections import defaultdict
from dataclasses import dataclass

from .access_policy import PolicyError, connection_rule
from .apply_config import apply
from .config_db import Busy, DatabaseError, RolledBack, Unknown, transaction
from .diagnostics import Issue, message
from .generate_ddl import generate_ddl
from .project_config import (
    ProjectIntegration, confirmed_database, conflicting_names, diagnostic_id, grant_for, target_conflicts,
)


@dataclass(frozen=True)
class GroupResult:
    """Итог отдельной БД без реквизитов подключения и текстов ошибок сервера."""

    postgres: str
    status: str
    messages: tuple[str, ...]
    failed_ids: tuple[str, ...] = ()

    @property
    def ok(self):
        """True только для успешного чтения или подтверждённого COMMIT."""
        return self.status in {"ok", "committed"}


def read_session(flow: ProjectIntegration, policy, connect):
    """Возвращает фабрику контекста READ ONLY для диагностики конкретного потока.

    Без разрешения возбуждает PolicyError. Каждый вход заново сверяет режим
    и сеансы, выдаёт курсор владельца либо возбуждает DatabaseError.
    """
    grant = grant_for(policy, flow)

    def session():
        return transaction(readonly=True, connect=connect, rule=grant.rule)

    return session


def _policy_issue(policy, flow):
    # При прямом вызове подключение могло не пройти проверку в парсере.
    # Уточняем отказ по тому же снимку политики без разбора текста исключения.
    try:
        connection_rule(policy, project=flow.project, env=flow.env, postgres=flow.postgres,
                        conn_id=flow.planning.postgres_conn_id, admin_conn_id=flow.admin_conn_id,
                        role_mode=flow.role_mode)
    except PolicyError:
        return Issue("policy", "policy_connection")
    return Issue("policy", "policy_flow")


def _authorize_all(flows, policy, selected):
    if not policy or len({flow.env for flow in flows}) != 1:
        return None, []
    denied = [(flow, Issue("policy", "policy_names")) for flow, _ in conflicting_names(flows)]
    if denied:
        return None, denied
    grants, neighbors = {}, defaultdict(list)
    for flow in flows:
        try:
            grant = grant_for(policy, flow)
        except PolicyError:
            denied.append((flow, _policy_issue(policy, flow)))
            continue
        grants[flow.table.id] = grant
        neighbors[grant.rule.identity, grant.target].append(flow)
    if denied:
        return None, denied
    for group in neighbors.values():
        # Проверяем только выбранные цели, но с соседями из всех проектов.
        if any(flow.table.id in selected for flow in group):
            denied.extend((flow, issue) for flow, issue, _ in target_conflicts(group, grants=grants))
    return (None if denied else grants), denied


def _rejected(operation, flows, project, groups, policy, denied):
    # Отказ до открытия сеансов касается всей операции. Называем причины
    # только в их группе и не сужаем отзыв допуска через failed_ids.
    reports = defaultdict(list)
    for flow, issue in denied:
        if flow.project == project and flow.postgres in groups:
            key = diagnostic_id(project, flow.table.id)
            reports[flow.postgres].append(message(operation, issue, key))
    fallback = Issue("policy", "policy_scope" if denied else "policy")
    # При смешанных средах одноимённая БД невыбранного потока не подтверждает имя группы.
    selected = {(name, table.id) for name, tables in groups.items() for table in tables}
    environments = defaultdict(set)
    for flow in flows:
        if flow.project == project and (flow.postgres, flow.table.id) in selected:
            environments[flow.postgres].add(flow.env)
    results = []
    for name in groups:
        database = "metadata"
        if len(environments[name]) == 1:
            env, = environments[name]
            database = confirmed_database(policy, project, env, name)
        results.append(GroupResult(database, "rejected", tuple(reports[name]) or (message(operation, fallback),)))
    return tuple(results)


def _execute(operation, postgres, tables, grants, connect):
    try:
        if operation == "generate_ddl":
            table, = tables
            ddl = generate_ddl(table, connect=connect, grant=grants[table.id])
            return GroupResult(postgres, "ok", (ddl,))
        if operation == "check":
            # Только полная проверка требует pglast. Ошибку импорта нельзя
            # подменять автономной проверкой YAML.
            from .check_db import check_registered

            errors = check_registered(tables, connect=connect, grants=grants)
            messages = []
            for table in tables:
                key = table.id
                if errors[key]:
                    messages.extend(message(operation, issue, key) for issue in errors[key])
                elif table.direction == "pg2oracle":
                    messages.append(f"{key} — check / registration — OK. PK и UNIQUE в Oracle проверяет администратор.")
                else:
                    messages.append(f"{key} — check / pushdown — OK, передача условий подтверждена.")
            failed = tuple(key for key, issues in errors.items() if issues)
            return GroupResult(postgres, "failed" if failed else "ok", tuple(messages), failed)
        preview = operation == "preview"
        report = apply(tables, dry_run=preview, connect=connect, grants=grants)
        return GroupResult(postgres, "ok" if preview else "committed", tuple(report))
    except ImportError:
        issue = Issue("dependencies", "dependencies")
        return GroupResult(postgres, "failed", (message(operation, issue),))
    except DatabaseError as exc:
        status = "failed"
        if isinstance(exc, Busy):
            status = "busy"
        elif isinstance(exc, RolledBack):
            status = "rolled_back"
        elif isinstance(exc, Unknown):
            status = "unknown"
        # Общий отказ не сужает отзыв допуска до произвольного потока.
        failed = tuple(t.id for t in tables if t.id in exc.failures)
        if failed:
            messages = tuple(message(operation, issue, key)
                             for key in failed for issue in exc.failures[key])
        else:
            messages = (message(operation, exc.issue),)
        return GroupResult(postgres, status, messages, failed)


def run_groups(operation, flows, policy, connect, *, project, flow_id=None, postgres=None, ids=None):
    """Выполняет запрос к одной среде и возвращает кортеж GroupResult в порядке YAML.

    Передайте записи исправных проектов текущей среды, включая отключённые,
    целую политику load_policy и фабрику connect(conn_id). Сначала проверяются
    права и общие цели. Недопустимый выбор даёт PolicyError. Отказы отдельных
    БД не отменяют уже подтверждённые группы. После сверки можно ограничить
    повтор логическим именем postgres либо полным flow_id.
    """
    if operation not in ("preview", "apply", "check", "generate_ddl"):
        raise PolicyError("Неизвестная операция с БД")
    flows = tuple(flows)
    groups = defaultdict(list)
    for flow in flows:
        if (flow.project == project and (ids is None or flow.table.id in ids)
                and (flow_id is None or flow_id == flow.table.id)
                and (postgres is None or postgres == flow.postgres)):
            groups[flow.postgres].append(flow.table)
    if not groups:
        raise PolicyError("Не найден запрошенный проект, поток или группа")
    if operation == "generate_ddl" and (flow_id is None or any(
            t.direction != "oracle2pg" for tables in groups.values() for t in tables)):
        raise PolicyError("DDL требует полный ID одного потока oracle2pg")
    grants, denied = _authorize_all(flows, policy, {t.id for tables in groups.values() for t in tables})
    if grants is None:
        return _rejected(operation, flows, project, groups, policy, denied)
    return tuple(_execute(operation, name, tables, grants, connect) for name, tables in groups.items())
