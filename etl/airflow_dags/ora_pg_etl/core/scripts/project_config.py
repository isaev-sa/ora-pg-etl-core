"""Чтение проектов и проверка связей между потоками без Airflow и драйвера БД."""

from collections import defaultdict
from collections.abc import Container, Iterable
from dataclasses import dataclass
from pathlib import Path
import re

from yaml.nodes import MappingNode, Node, SequenceNode

from . import config, access_policy as access
from .config import ConfigError, Planning, TableConfig
from .diagnostics import Issue, message


ENVIRONMENTS = ("DEV", "STAGE", "PROD")
SERVICE_DAGS = frozenset({"ora_pg_etl_admin", "ora_pg_etl_retention", "ora_pg_etl_sync"})
_FIELDS = (config._FIELDS.keys() - {"postgres_conn_id"}) | {"postgres"}
_NAME = re.compile(r"[A-Za-z0-9_.-]+")


@dataclass(frozen=True)
class ProjectIntegration:
    """Поток в одной среде. В single для регистрации используется тот же ID из planning."""

    project: str
    env: str
    table: TableConfig
    planning: Planning
    postgres: str
    admin_conn_id: str
    dag_id: str
    role_mode: str = "split"

    @property
    def retention_task_id(self) -> str:
        """Имя задачи в общем DAG очистки при наличии правила хранения."""
        return f"clean_{self.table.id}"


@dataclass(frozen=True)
class _Rejection:
    postgres: str
    flow_id: str | None
    issue: Issue


class _ConnectionRejected(ConfigError):
    """Отказ до построения ProjectIntegration. Текст ошибки нужен только offline."""

    def __init__(self, detail, rejections):
        super().__init__(detail)
        self.rejections = rejections


def confirmed_database(policy, project, env, postgres):
    """Возвращает логическое имя только из правила этой среды и проекта."""
    return next((rule.postgres for rule in policy
                 if (rule.project, rule.env, rule.postgres) == (project, env, postgres)), "metadata")


def diagnostic_id(project, flow_id):
    """Проверяет полный ID для журнала даже при отказе до валидации DAG."""
    prefix = f"{project}__"
    if isinstance(flow_id, str) and _NAME.fullmatch(flow_id) and flow_id.startswith(prefix):
        short = flow_id.removeprefix(prefix)
        if short and len(f"DAG:{project}_load_{short}") <= 250:
            return flow_id
    return None


def _paths(project: str, env: str, directory: Path) -> tuple[Path, Path]:
    folder = directory.parent.parent
    if (not isinstance(project, str) or not _NAME.fullmatch(project)
            or project.startswith(".") or project in {"ora_pg_etl", "__pycache__"}):
        raise ConfigError(f"{directory}: project: недопустимое или служебное имя")
    if (folder.name != project or directory != folder / "etl/config"
            or ".." in directory.parts):
        raise ConfigError(f"{directory}: project: требуется каталог <project>/etl/config")
    if not isinstance(env, str) or env not in ENVIRONMENTS:
        raise ConfigError(f"{directory}: env: требуется DEV, STAGE или PROD")

    base = directory / "integrations.base.yaml"
    override = directory / "envs" / f"{env.lower()}.yaml"
    for path in (base, override):
        try:
            # Проверяем весь путь от корня проектов. Ссылка даже на соседний
            # файл той же директории могла бы подменить выбранную среду.
            expected = folder.parent.resolve() / path.relative_to(folder.parent)
            actual = path.resolve()
            valid = actual == expected and path.is_file()
        except (OSError, RuntimeError, ValueError):
            raise ConfigError(f"{path}: config_dir: не удалось разрешить путь") from None
        if not valid:
            raise ConfigError(f"{path}: config_dir: требуется обычный файл YAML без подмены пути")
    return base, override


def _mapping(node: Node | None, location: str, fields: Container[str] | None = None) -> dict[str, Node]:
    if not isinstance(node, MappingNode) or node.tag != config._TAG + "map":
        raise ConfigError(f"{location}: требуется словарь")
    result = {}
    for key, value in node.value:
        if not config._string(key) or not _NAME.fullmatch(key.value):
            raise ConfigError(f"{location}: требуется строковое имя поля")
        name = key.value
        if fields is not None and name not in fields:
            raise ConfigError(f"{location}: неизвестное поле {name!r}")
        if name in result:
            raise ConfigError(f"{location}: повтор поля {name!r}")
        result[name] = value
    return result


def _rows(node: Node | None, location: str, project: str, *, base: bool) -> dict[str, dict]:
    if not isinstance(node, SequenceNode) or node.tag != config._TAG + "seq":
        raise ConfigError(f"{location}: требуется список потоков")
    result = {}
    for index, row in enumerate(node.value, 1):
        where = f"{location}: поток #{index}"
        if not isinstance(row, MappingNode):
            raise ConfigError(f"{where}: требуется словарь")
        # Сначала извлекаем только пригодный для диагностики ID. Остальные
        # значения YAML, включая недопустимые реквизиты, в ошибки не попадают.
        flow_id = next((v.value for k, v in row.value if config._string(k) and k.value == "id"
                        and config._string(v) and _NAME.fullmatch(v.value)), None)
        if flow_id is None:
            raise ConfigError(f"{where}: id: требуется полный ID потока")
        where = f"{location}: поток {flow_id!r}"
        prefix = f"{project}__"
        if not flow_id.startswith(prefix) or not flow_id.removeprefix(prefix):
            raise ConfigError(f"{where}: id: требуется {prefix}<flow_id>")
        if flow_id in result:
            raise ConfigError(f"{where}: повтор id")
        fields = _mapping(row, where, _FIELDS)
        values = {k: config._value(v, k, f"{where}: {k}") for k, v in fields.items()}
        if (base or "postgres" in values) and not _NAME.fullmatch(values.get("postgres", "")):
            raise ConfigError(f"{where}: postgres: требуется логическое имя БД")
        result[flow_id] = values
    return result


def _connection(settings: Node, where: str) -> tuple[str, str, str]:
    fields = _mapping(settings, where, ("conn_id", "admin_conn_id", "role_mode"))
    mode = fields.get("role_mode")
    if mode is not None and (not config._string(mode) or mode.value not in access.ROLE_MODES):
        raise ConfigError(f"{where}: role_mode: требуется split или single")

    def connection_id(key):
        value = fields.get(key)
        if not config._string(value) or not config._CONNECTION_ID.fullmatch(value.value):
            raise ConfigError(f"{where}: {key}: требуется идентификатор подключения")
        return value.value

    runner = connection_id("conn_id")
    if mode is not None and mode.value == "single":
        if "admin_conn_id" in fields:
            raise ConfigError(f"{where}: admin_conn_id запрещён в single")
        return runner, runner, "single"
    admin = connection_id("admin_conn_id")
    if runner == admin:
        raise ConfigError(f"{where}: в split нужны разные conn_id и admin_conn_id")
    return runner, admin, "split"


def _connections(
    node: Node, merged: dict[str, dict], path: Path, *, project: str, env: str, policy,
) -> dict[str, tuple[str, str, str]]:
    # Проверяем и неиспользуемые подключения. Для занятой БД указываем потоки,
    # которым помешала бы загрузиться ошибка в общей настройке.
    users = defaultdict(list)
    for flow_id, values in merged.items():
        users[values["postgres"]].append(flow_id)
    databases = _mapping(node, f"{path}: postgres")
    for name, ids in users.items():
        if name not in databases:
            raise ConfigError(f"{path}: поток {', '.join(ids)}: postgres: неизвестная БД")

    result = {}
    for name, settings in databases.items():
        where = f"{path}: postgres.{name}"
        if name in users:
            where += f": поток {', '.join(users[name])}"
        runner, admin, role_mode = _connection(settings, where)
        if policy is not None:
            try:
                access.connection_rule(policy, project=project, env=env, postgres=name,
                                       conn_id=runner, admin_conn_id=admin, role_mode=role_mode)
            except access.PolicyError as exc:
                database = confirmed_database(policy, project, env, name)
                reasons = tuple(_Rejection(database, diagnostic_id(project, key), Issue("policy", "policy_connection"))
                                for key in users.get(name, (None,)))
                raise _ConnectionRejected(f"{where}: {exc}", reasons) from None
        result[name] = runner, admin, role_mode
    return result


def _load(project: str, env: str, directory: Path, policy) -> tuple[ProjectIntegration, ...]:
    base_path, env_path = _paths(project, env, directory)
    base = _rows(config._compose(base_path), str(base_path), project, base=True)
    document = _mapping(config._compose(env_path), str(env_path), ("postgres", "integrations"))
    for key in ("postgres", "integrations"):
        if key not in document:
            raise ConfigError(f"{env_path}: отсутствует поле {key}")
    overrides = _rows(document["integrations"], f"{env_path}: integrations", project, base=False)
    for flow_id in overrides:
        if flow_id not in base:
            raise ConfigError(f"{env_path}: поток {flow_id!r}: неизвестный id")
    merged = {key: values | overrides.get(key, {}) for key, values in base.items()}
    connections = _connections(document["postgres"], merged, env_path, project=project, env=env, policy=policy)

    result = []
    errors = []
    for flow_id, values in merged.items():
        where = f"{base_path} + {env_path}: поток {flow_id!r}"
        name = values.pop("postgres")
        runner, admin, role_mode = connections[name]
        values["postgres_conn_id"] = runner
        flow = config._integration(values, where, errors)
        if flow is None:
            continue
        # У названий проекта и потока могут быть свои __ и _load_.
        short_id = flow_id.removeprefix(f"{project}__")
        dag_id = f"{project}_load_{short_id}"
        entry = ProjectIntegration(project, env, flow.table, flow.planning, name, admin, dag_id, role_mode)
        if len(f"DAG:{dag_id}") > 250:
            errors.append(f"{where}: id: разрешение DAG:<dag_id> длиннее 250 символов")
        if len(entry.retention_task_id) > 250:
            errors.append(f"{where}: id: слишком длинное имя задачи очистки")
        result.append(entry)
    if errors:
        raise ConfigError("\n".join(errors))
    return tuple(result)


def _label(value: str) -> str:
    return repr(value) if isinstance(value, str) and _NAME.fullmatch(value) else "<недопустимое имя>"


def load_project(project: str, env: str, config_dir: str | Path, *, policy=None) -> tuple[ProjectIntegration, ...]:
    """Читает <project>/etl/config и файл указанной среды в порядке базы.

    Включает отключённые потоки. При ошибках пути, YAML, имён или настроек
    вызывает ConfigError без частичного результата. При передаче политики
    сверяет все подключения, включая БД без потоков. Права потоков проверяет grant_for.
    """
    context = f"проект {_label(project)}, среда {_label(env)}"
    try:
        directory = Path(config_dir).absolute()
    except (TypeError, ValueError, OSError):
        raise ConfigError(f"{context}: config_dir: требуется путь") from None
    try:
        return _load(project, env, directory, policy)
    except _ConnectionRejected as exc:
        raise _ConnectionRejected(f"{context}: {exc}", exc.rejections) from None
    except ConfigError as exc:
        raise ConfigError(f"{context}: {exc}") from None


def conflicting_names(flows):
    """Возвращает пары из записи с конфликтом имён и пояснения только для offline."""
    owners = defaultdict(list)
    for flow in flows:
        owners["id", flow.table.id].append(flow)
        owners["dag_id", flow.dag_id].append(flow)
    for (field, name), entries in owners.items():
        ids = {(flow.project, flow.table.id) for flow in entries}
        if field == "dag_id" and name in SERVICE_DAGS:
            issue = "служебное имя"
        elif len(ids) > 1 or len({flow.env for flow in entries}) < len(entries):
            issue = "совпадение имён"
        else:
            continue
        for flow in entries:
            yield flow, (
                f"проект {flow.project}, среда {flow.env}: {flow.project}/etl/config/integrations.base.yaml: "
                f"поток {flow.table.id}: {field} {name}: {issue}"
            )


def name_conflicts(flows: Iterable[ProjectIntegration]) -> dict[str, tuple[str, ...]]:
    """Возвращает сообщения для всех проектов с совпадением id или dag_id.

    Передавайте все записи поставки, включая выключенные. Один и тот же
    поток в разных средах одного проекта занимает имя один раз.
    """
    errors = defaultdict(list)
    for flow, detail in conflicting_names(flows):
        errors[flow.project].append(detail)
    return {project: tuple(messages) for project, messages in errors.items()}


def target_conflicts(flows, *, grants=None):
    """Для одной физической цели выдаёт поток, код отказа и пояснение offline.

    При разборе проекта проверяет также направление. При прямом запросе
    run_groups проверяет владельцев по переданным допускам.
    """
    owners = [flow for flow in flows if flow.table.retention_col is not None]
    if grants is None:
        conflict = len(owners) > 1
        incompatible = any(f.table.direction != "oracle2pg" for f in flows)
    else:
        incompatible = False
        try:
            access.verify_retention(grants[f.table.id] for f in flows)
            conflict = False
        except access.PolicyError:
            conflict = True
    if conflict:
        for flow in owners:
            yield flow, Issue("retention", "retention_owners"), "несколько владельцев retention"
    if owners and (incompatible or any(f.table.write_mode != "upsert" for f in flows)):
        for flow in flows:
            yield flow, Issue("retention", "retention_incompatible"), "несовместимая цель retention"
    if len(flows) > 1 and any(f.table.checks_keys for f in flows):
        for flow in flows:
            yield flow, Issue("delete_check", "delete_shared"), "сверка удалений требует отдельной цели"
    if len(flows) > 1 and any(f.table.profile == "History-generation" for f in flows):
        for flow in flows:
            yield flow, Issue("target", "history_shared"), "History-generation требует отдельной цели"


@dataclass(frozen=True)
class Project:
    """Все потоки одного проекта либо диагностика без частичной конфигурации."""

    project: str
    config_dir: Path
    flows: tuple[ProjectIntegration, ...]
    errors: tuple[str, ...] = ()
    rejections: tuple[_Rejection, ...] = ()


def rejection_messages(item: Project, operation: str) -> tuple[tuple[str, tuple[str, ...]], ...]:
    """Группирует подтверждённые причины для служебных DAG. Без них возвращает пустой кортеж."""
    groups = defaultdict(list)
    for reason in item.rejections:
        groups[reason.postgres].append(message(operation, reason.issue, reason.flow_id))
    return tuple((name, tuple(messages)) for name, messages in groups.items())


def grant_for(policy, flow: ProjectIntegration, direction=None) -> access.Grant:
    """Проверяет режим, подключения, объекты и направление до получения Connection."""
    table = flow.table
    return access.authorize(
        policy, project=flow.project, env=flow.env, postgres=flow.postgres,
        conn_id=flow.planning.postgres_conn_id, admin_conn_id=flow.admin_conn_id, role_mode=flow.role_mode,
        flow_id=table.id, direction=table.direction if direction is None else direction,
        source=table.source, target=table.target, retention=table.retention_col is not None,
    )


def read_policy(root: Path) -> tuple[access.Rule, ...]:
    """Читает только доверенный файл рядом с пакетом, отказ блокирует всю среду."""
    path = root / "ora_pg_etl/policy.json"
    try:
        if path.resolve() != path or not path.is_file():
            raise ConfigError("Недоступна доверенная политика")
    except (OSError, RuntimeError):
        raise ConfigError("Ошибка пути к политике") from None
    return access.load_policy(path)


def projects(root: Path, env: str, policy, *, only=None) -> tuple[Project, ...]:
    """Один проход по выбранной среде. Для фабрики only ограничивает чтение её проектом.

    Общие DAG проверяют все пересечения, включая выключенных соседей. Ошибка
    одного проекта сохраняется у него и не исключает независимые проекты.
    """
    if env not in ENVIRONMENTS:
        raise ConfigError("Неизвестная среда")
    issues = defaultdict(list)
    rejections = defaultdict(list)
    if only is not None:
        names = {only}
    else:
        names = {rule.project for rule in policy if rule.env == env}
        try:
            folders = list(root.iterdir())
        except OSError:
            raise ConfigError("Ошибка чтения каталога DAG") from None
        for folder in folders:
            name = folder.name
            if name.startswith(".") or name in {"ora_pg_etl", "__pycache__"}:
                continue
            try:
                if (folder / "etl/config").exists() or (folder / "etl" / f"dag_{name}_etl.py").exists():
                    names.add(name)
            except OSError:
                names.add(name)
                issues[name].append("Нет доступа к каталогу проекта")
    entries = {}
    targets = defaultdict(list)
    for name in sorted(names):
        try:
            rows = load_project(name, env, root / name / "etl/config", policy=policy)
        except ConfigError as exc:
            issues[name].append(str(exc))
            if isinstance(exc, _ConnectionRejected):
                rejections[name].extend(exc.rejections)
            continue
        grants = []
        for flow in rows:
            try:
                grants.append(grant_for(policy, flow))
            except access.PolicyError as exc:
                # ID уже проверен в _rows. Значения Connection и YAML не выводим.
                issues[name].append(f"{flow.table.id}: {exc}")
                rejections[name].append(_Rejection(flow.postgres, flow.table.id, Issue("policy", "policy_flow")))
        if issues[name]:
            continue
        entries[name] = rows
        for flow, grant in zip(rows, grants):
            targets[grant.rule.identity, grant.target].append(flow)
    for flow, detail in conflicting_names(f for group in entries.values() for f in group):
        issues[flow.project].append(detail)
        rejections[flow.project].append(_Rejection(flow.postgres, flow.table.id, Issue("policy", "policy_names")))
    for group in targets.values():
        for flow, issue, detail in target_conflicts(group):
            issues[flow.project].append(f"{flow.table.id}: {detail}")
            rejections[flow.project].append(_Rejection(flow.postgres, flow.table.id, issue))
    return tuple(Project(name, root / name / "etl/config", () if issues[name] else entries[name],
                         tuple(issues[name]), tuple(rejections[name])) for name in sorted(names))
