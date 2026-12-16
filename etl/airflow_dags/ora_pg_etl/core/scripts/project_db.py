"""Административные операции Р10. Граница транзакции — одна логическая БД проекта."""

from collections import defaultdict
from dataclasses import dataclass

from .access_policy import PolicyError, authorize, verify_retention
from .apply_config import apply
from .config_db import Busy, DatabaseError, RolledBack, Unknown, transaction
from .generate_ddl import generate_ddl
from .project_config import ProjectIntegration, name_conflicts


@dataclass(frozen=True)
class GroupResult:
    """Итог отдельной БД без реквизитов подключения и текстов ошибок сервера."""

    postgres: str
    status: str
    messages: tuple[str, ...]

    @property
    def ok(self):
        """True только для успешного чтения или подтверждённого COMMIT."""
        return self.status in {"ok", "committed"}


def _authorize(flow, policy):
    table = flow.table
    return authorize(
        policy, project=flow.project, env=flow.env, postgres=flow.postgres,
        conn_id=flow.planning.postgres_conn_id, admin_conn_id=flow.admin_conn_id,
        flow_id=table.id, direction=table.direction, source=table.source, target=table.target,
        retention=table.retention_col is not None,
    )


def read_session(flow: ProjectIntegration, policy, connect):
    """Возвращает фабрику контекста READ ONLY для диагностики конкретного потока.

    Без разрешения возбуждает PolicyError. Каждый вход заново сверяет оба
    подключения и выдаёт курсор владельца либо возбуждает DatabaseError.
    """
    grant = _authorize(flow, policy)

    def session():
        return transaction(readonly=True, connect=connect, rule=grant.rule)

    return session


def _authorize_all(flows, policy, selected):
    if len({flow.env for flow in flows}) != 1 or name_conflicts(flows):
        raise PolicyError("Требуется одна среда и уникальные имена потоков")
    grants, neighbors = {}, defaultdict(list)
    for flow in flows:
        grant = _authorize(flow, policy)
        grants[flow.table.id] = grant
        neighbors[grant.rule.identity, grant.target].append(flow.table)
    for tables in neighbors.values():
        # Для каждой затронутой цели учитываем всех соседей, даже из
        # других проектов. Конфликт у отдельной цели не мешает запросу.
        if not any(t.id in selected for t in tables):
            continue
        verify_retention(grants[t.id] for t in tables)
        if len(tables) > 1 and any(t.profile == "History-generation" for t in tables):
            raise PolicyError("Для History-generation требуется отдельная цель")
        if (any(t.retention_col is not None for t in tables)
                and not all(t.write_mode == "upsert" for t in tables)):
            raise PolicyError("Для общей цели retention допустимы только потоки State-upsert")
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
                    messages.append(f"{key} — ошибка сверки объектов или регистрации")
                    if any(e.startswith("pushdown") for e in errors[key]):
                        messages.append(f"{key} — pushdown не подтверждён")
                elif table.direction == "pg2oracle":
                    messages.append(f"{key} — OK. PK и UNIQUE в Oracle проверяет администратор.")
                else:
                    messages.append(f"{key} — OK, pushdown подтверждён")
            return GroupResult(postgres, "failed" if any(errors.values()) else "ok", tuple(messages))
        preview = operation == "preview"
        report = apply(tables, dry_run=preview, connect=connect, grants=grants)
        return GroupResult(postgres, "ok" if preview else "committed", tuple(report))
    except ImportError:
        return GroupResult(postgres, "failed", ("Проверьте зависимости requirements-db.txt, включая pglast.",))
    except Busy as exc:
        return GroupResult(postgres, "busy", (str(exc),))
    except RolledBack as exc:
        return GroupResult(postgres, "rolled_back", (str(exc),))
    except Unknown as exc:
        return GroupResult(postgres, "unknown", (str(exc),))
    except DatabaseError:
        return GroupResult(postgres, "failed", ("Проверьте пару подключений, режим ядра и объекты БД.",))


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
        return tuple(GroupResult(name, "rejected", (str(exc),)) for name in groups)
    return tuple(_execute(operation, name, tables, grants, connect) for name, tables in groups.items())
