"""Административные операции проекта. Граница транзакции — одна логическая БД проекта."""

from collections import defaultdict
from dataclasses import dataclass

from .access_policy import PolicyError, verify_retention
from .apply_config import apply
from .config_db import Busy, DatabaseError, RolledBack, Unknown, transaction
from .diagnostics import Issue, message
from .generate_ddl import generate_ddl
from .project_config import ProjectIntegration, grant_for, name_conflicts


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


class _Conflict(PolicyError):
    """Несовместимые правила общей цели до открытия сеансов."""

    def __init__(self, issue):
        self.issue = issue
        super().__init__(issue.reason)


def _authorize_all(flows, policy, selected):
    if len({flow.env for flow in flows}) != 1 or name_conflicts(flows):
        raise PolicyError("Требуется одна среда и уникальные имена потоков")
    grants, neighbors = {}, defaultdict(list)
    for flow in flows:
        grant = grant_for(policy, flow)
        grants[flow.table.id] = grant
        neighbors[grant.rule.identity, grant.target].append(flow.table)
    for tables in neighbors.values():
        # Для каждой затронутой цели учитываем всех соседей, даже из
        # других проектов. Конфликт у отдельной цели не мешает запросу.
        if not any(t.id in selected for t in tables):
            continue
        try:
            verify_retention(grants[t.id] for t in tables)
        except PolicyError:
            raise _Conflict(Issue("retention", "retention_shared")) from None
        if len(tables) > 1 and any(t.checks_keys for t in tables):
            raise _Conflict(Issue("delete_check", "delete_shared"))
        if len(tables) > 1 and any(t.profile == "History-generation" for t in tables):
            raise _Conflict(Issue("target", "history_shared"))
        if (any(t.retention_col is not None for t in tables)
                and not all(t.write_mode == "upsert" for t in tables)):
            raise _Conflict(Issue("retention", "retention_shared"))
    return grants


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
    try:
        grants = _authorize_all(flows, policy, {t.id for tables in groups.values() for t in tables})
    except PolicyError as exc:
        issue = exc.issue if isinstance(exc, _Conflict) else Issue("policy", "policy")
        return tuple(GroupResult(name, "rejected", (message(operation, issue),)) for name in groups)
    return tuple(_execute(operation, name, tables, grants, connect) for name, tables in groups.items())
