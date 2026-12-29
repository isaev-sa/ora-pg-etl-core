"""Административные операции проекта. Граница транзакции — полный ID потока."""

from collections import defaultdict
from dataclasses import dataclass

from .routes import RouteError
from .apply_config import apply
from .config_db import Busy, DatabaseError, RolledBack, Unknown, transaction
from .diagnostics import Issue, message
from .generate_ddl import generate_ddl
from .project_config import (
    ProjectIntegration, conflicting_names, diagnostic_id, grant_for, target_conflicts,
)


@dataclass(frozen=True)
class GroupResult:
    """Итог отдельной БД без реквизитов подключения и текстов ошибок сервера."""

    postgres: str
    status: str
    messages: tuple[str, ...]
    failed_ids: tuple[str, ...] = ()
    confirmed: dict | None = None
    changed_sources: tuple[str, ...] = ()

    @property
    def ok(self):
        """True только для успешного чтения или подтверждённого COMMIT."""
        return self.status in {"ok", "committed"}


def read_session(flow: ProjectIntegration, connect):
    """Возвращает фабрику контекста READ ONLY для диагностики конкретного потока.

    Без разрешения возбуждает RouteError. Каждый вход заново сверяет версию ядра
    и прямой вход владельца, выдаёт курсор владельца либо возбуждает DatabaseError.
    """
    grant = grant_for(flow)

    def session():
        return transaction(readonly=True, connect=connect, rule=grant.rule)

    return session


def _authorize_all(flows, selected):
    if len({flow.env for flow in flows}) != 1:
        return None, []
    denied = [(flow, Issue("config", "names")) for flow, _ in conflicting_names(flows)]
    grants, neighbors = {}, defaultdict(list)
    for flow in flows:
        try:
            grant = grant_for(flow)
        except RouteError:
            denied.append((flow, Issue("config", "route")))
            continue
        grants[flow.table.id] = grant
        neighbors[grant.rule.conn_id, grant.target].append(flow)
    for group in neighbors.values():
        # Проверяем только выбранные цели, но с соседями из всех проектов.
        if any(flow.table.id in selected for flow in group):
            denied.extend((flow, issue) for flow, issue, _ in target_conflicts(group))
    return grants, denied


def _execute(operation, postgres, tables, grants, connect):
    key = diagnostic_id(grants[tables[0].id].rule.project, tables[0].id)
    try:
        if operation == "generate_ddl":
            table, = tables
            ddl = generate_ddl(table, connect=connect, grant=grants[table.id])
            return GroupResult(postgres, "ok", (ddl,))
        if operation == "check":
            # Только полная проверка требует pglast. Ошибку импорта нельзя
            # подменять автономной проверкой YAML.
            from .check_db import check_registered

            confirmed = {}
            errors = check_registered(tables, connect=connect, grants=grants, confirmed=confirmed)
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
            source_mismatch = Issue("registration", "registration_mismatch", "source")
            changed_sources = tuple(key for key in failed if source_mismatch in errors[key])
            return GroupResult(postgres, "failed" if failed else "ok", tuple(messages), failed,
                               confirmed, changed_sources)
        preview = operation == "preview"
        report = apply(tables, dry_run=preview, connect=connect, grants=grants)
        return GroupResult(postgres, "ok" if preview else "committed", tuple(report))
    except ImportError:
        issue = Issue("dependencies", "dependencies")
        return GroupResult(postgres, "failed", (message(operation, issue, key),))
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
            messages = (message(operation, exc.issue, key),)
        return GroupResult(postgres, status, messages, failed)


def run_groups(operation, flows, connect, *, project, flow_id=None, postgres=None, ids=None):
    """Выполняет запрос к одной среде и возвращает кортеж GroupResult в порядке YAML.

    Передайте записи исправных проектов текущей среды, включая отключённые,
    и фабрику connect(conn_id). Сначала проверяются
    права и общие цели. Недопустимый выбор даёт RouteError. Отказы отдельных
    ID не отменяют уже подтверждённые регистрации. После сверки можно ограничить
    повтор логическим именем postgres либо полным flow_id.
    """
    if operation not in ("preview", "apply", "check", "generate_ddl"):
        raise RouteError("Неизвестная операция с БД")
    flows = tuple(flows)
    groups = defaultdict(list)
    for flow in flows:
        if (flow.project == project and (ids is None or flow.table.id in ids)
                and (flow_id is None or flow_id == flow.table.id)
                and (postgres is None or postgres == flow.postgres)):
            groups[flow.postgres].append(flow.table)
    if not groups:
        raise RouteError("Не найден запрошенный проект, поток или группа")
    if operation == "generate_ddl" and (flow_id is None or any(
            t.direction != "oracle2pg" for tables in groups.values() for t in tables)):
        raise RouteError("DDL требует полный ID одного потока oracle2pg")
    grants, denied = _authorize_all(flows, {t.id for tables in groups.values() for t in tables})
    results = []
    for flow in flows:
        table = flow.table
        if flow.project != project or table not in groups.get(flow.postgres, ()):
            continue
        issues = [issue for denied_flow, issue in denied if denied_flow == flow]
        if grants is None or issues:
            name = flow.postgres if diagnostic_id(project, table.id) else "metadata"
            if len({f.env for f in flows if f.project == project and f.postgres == flow.postgres
                    and f.table in groups[flow.postgres]}) > 1:
                name = "metadata"
            key = diagnostic_id(project, table.id) if issues else None
            messages = tuple(message(operation, issue, key) for issue in issues or [Issue("config", "scope")])
            results.append(GroupResult(name, "rejected", messages))
        else:
            results.append(_execute(operation, flow.postgres, [table], grants, connect))
    return tuple(results)
