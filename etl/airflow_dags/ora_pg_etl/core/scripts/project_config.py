"""Чтение проектов и проверка связей между потоками без Airflow и драйвера БД."""

from collections import defaultdict
from collections.abc import Container, Iterable
from dataclasses import dataclass
from pathlib import Path
import re

from yaml.nodes import MappingNode, Node

from . import config, access_policy as access
from .config import ConfigError, Planning, TableConfig
from .diagnostics import Issue, message


ENVIRONMENTS = ("DEV", "STAGE", "PROD")
SERVICE_DAGS = frozenset({"ora_pg_etl_admin", "ora_pg_etl_retention", "ora_pg_etl_sync"})
_FIELDS = (config._FIELDS.keys() - {"postgres_conn_id", "id"}) | {"postgres"}
_NAME = re.compile(r"[A-Za-z0-9_.-]+")


@dataclass(frozen=True)
class ProjectIntegration:
    """Поток в одной среде. Подключение для всех операций задано в planning."""

    project: str
    env: str
    table: TableConfig
    planning: Planning
    postgres: str
    dag_id: str

    @property
    def retention_task_id(self) -> str:
        """Имя задачи в общем DAG очистки при наличии правила хранения."""
        return f"clean_{self.table.id}"


@dataclass(frozen=True)
class Rejection:
    postgres: str
    flow_id: str | None
    issue: Issue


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

    base = directory / "flows"
    override = directory / "envs" / f"{env.lower()}.yaml"
    if (directory / "integrations.base.yaml").exists() or (directory / "integrations.base.yaml").is_symlink():
        raise ConfigError(f"{directory}: перенесите integrations.base.yaml в flows/<project>__<flow_id>.yaml")
    for path in (base, override):
        try:
            # Проверяем весь путь от корня проектов. Ссылка даже на соседний
            # файл той же директории могла бы подменить выбранную среду.
            expected = folder.parent.resolve() / path.relative_to(folder.parent)
            actual = path.resolve()
            valid = actual == expected and (path.is_dir() if path == base else path.is_file())
        except (OSError, RuntimeError, ValueError):
            raise ConfigError(f"{path}: config_dir: не удалось разрешить путь") from None
        if not valid:
            raise ConfigError(f"{path}: config_dir: требуется каталог flows и обычный файл среды без подмены пути")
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


def _fields(path, env):
    location = f"{path}: поток {path.stem}"
    base = _mapping(config._compose(path), location, _FIELDS | {"envs"})
    overrides = _mapping(base.pop("envs"), location, ENVIRONMENTS) if "envs" in base else {}
    values = {k: config._value(v, k, f"{location}: {k}") for k, v in base.items()}
    if not _NAME.fullmatch(values.get("postgres", "")):
        raise ConfigError(f"{location}: postgres: требуется логическое имя БД")
    if env in overrides:
        specific = _mapping(overrides[env], f"{location}: {env}", _FIELDS)
        values.update({k: config._value(v, k, f"{location}: {env}: {k}") for k, v in specific.items()})
    return values


def _connection(settings: Node, where: str) -> str:
    fields = _mapping(settings, where, ("conn_id",))
    value = fields.get("conn_id")
    if not config._string(value) or not config._CONNECTION_ID.fullmatch(value.value):
        raise ConfigError(f"{where}: conn_id: требуется идентификатор подключения")
    return value.value


def _load(project, env, directory, policy, errors, rejections, names):
    folder, env_path = _paths(project, env, directory)
    document = _mapping(config._compose(env_path), str(env_path), ("postgres", "integrations"))
    if "integrations" in document:
        raise ConfigError(f"{env_path}: перенесите integrations в envs отдельных файлов flows/")
    databases = _mapping(document.get("postgres"), f"{env_path}: postgres")
    connections, denied = {}, {}
    for alias, settings in databases.items():
        where = f"{env_path}: postgres.{alias}"
        try:
            conn = _connection(settings, where)
            if policy is not None:
                access.connection_rule(policy, project=project, env=env, postgres=alias, conn_id=conn)
            connections[alias] = conn
        except (ConfigError, access.PolicyError) as exc:
            denied[alias] = f"{where}: {exc}"

    # Сначала завершаем перечисление. Сбой iterdir не подтверждает удаления.
    paths = sorted(folder.iterdir())
    result, used = [], set()
    for path in paths:
        key = diagnostic_id(project, path.stem) if path.suffix == ".yaml" else None
        if key is None:
            errors.append(f"{path}: id: требуется {project}__<flow_id>.yaml, DAG:<dag_id> до 250 символов")
            rejections.append(Rejection("metadata", None, Issue("config", "filename")))
            continue
        dag = project + "_load_" + key.removeprefix(project + "__")
        names.append((project, key, dag))
        where = f"{path}: поток {key}"
        alias, issue = None, Issue("config", "yaml")
        try:
            if path.is_symlink() or not path.is_file() or path.resolve() != folder.resolve() / path.name:
                raise ConfigError(f"{path}: config_dir: требуется обычный файл без ссылок")
            values = _fields(path, env)
            alias = values.pop("postgres")
            used.add(alias)
            if alias not in connections:
                issue = Issue("policy", "policy_connection")
                raise ConfigError(f"{where}: " + denied.get(alias, f"{env_path}: postgres: неизвестная БД"))
            local = []
            values.update(id=key, postgres_conn_id=connections[alias])
            flow = config._integration(values, where, local)
            if local:
                raise ConfigError("\n".join(local))
            result.append(ProjectIntegration(project, env, flow.table, flow.planning, alias, dag))
        except (ConfigError, OSError, RuntimeError) as exc:
            errors.append(str(exc) if isinstance(exc, ConfigError) else f"{path}: ошибка чтения")
            database = confirmed_database(policy or (), project, env, alias)
            rejections.append(Rejection(database, key, issue))
    for alias in sorted(denied.keys() - used):
        errors.append(denied[alias])
        database = confirmed_database(policy or (), project, env, alias)
        rejections.append(Rejection(database, None, Issue("policy", "policy_connection")))
    return tuple(result)


def _label(value: str) -> str:
    return repr(value) if isinstance(value, str) and _NAME.fullmatch(value) else "<недопустимое имя>"


def load_project(project: str, env: str, config_dir: str | Path, *, policy=None) -> tuple[ProjectIntegration, ...]:
    """Читает <project>/etl/config и файл указанной среды в порядке имён файлов.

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
        errors = []
        rows = _load(project, env, directory, policy, errors, [], [])
        if errors:
            raise ConfigError("\n".join(errors))
        return rows
    except (OSError, RuntimeError):
        raise ConfigError(f"{context}: {directory}: ошибка чтения каталога") from None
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
                f"проект {flow.project}, среда {flow.env}: {flow.project}/etl/config/flows/{flow.table.id}.yaml: "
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
    """Независимые корректные потоки и локальные отказы."""

    project: str
    config_dir: Path
    flows: tuple[ProjectIntegration, ...]
    errors: tuple[str, ...] = ()
    rejections: tuple[Rejection, ...] = ()
    unavailable: bool = False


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
        conn_id=flow.planning.postgres_conn_id,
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
    """Один проход по выбранной среде. Для фабрики only ограничивает результат после проверки конфликтов.

    Общие DAG проверяют все пересечения, включая выключенных соседей. Ошибка
    одного проекта сохраняется у него и не исключает независимые проекты.
    """
    if env not in ENVIRONMENTS:
        raise ConfigError("Неизвестная среда")
    issues = defaultdict(list)
    rejections = defaultdict(list)
    names = {rule.project for rule in policy if rule.env == env}
    if only is not None:
        names.add(only)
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
    entries, declared, unavailable = {}, [], set()
    targets = defaultdict(list)
    for name in sorted(names):
        try:
            directory = (root / name / "etl/config").absolute()
            rows = _load(name, env, directory, policy, issues[name], rejections[name], declared)
        except (ConfigError, OSError, RuntimeError) as exc:
            unavailable.add(name)
            issues[name].append(str(exc) if isinstance(exc, ConfigError) else "Недоступен каталог проекта")
            continue
        accepted = []
        for flow in rows:
            try:
                grant = grant_for(policy, flow)
            except access.PolicyError as exc:
                # ID уже проверен по имени файла. Значения Connection и YAML не выводим.
                issues[name].append(f"{flow.table.id}: {exc}")
                rejections[name].append(Rejection(flow.postgres, flow.table.id, Issue("policy", "policy_flow")))
            else:
                accepted.append(flow)
                targets[grant.rule.identity, grant.target].append(flow)
        entries[name] = tuple(accepted)
    # Имя занимает даже файл, содержимое которого не удалось прочитать.
    owners = defaultdict(set)
    for project, key, dag in declared:
        owners["id", key].add((project, key))
        owners["dag_id", dag].add((project, key))
    conflicted = set()
    for (field, value), group in owners.items():
        if len(group) > 1 or (field == "dag_id" and value in SERVICE_DAGS):
            for project, key in sorted(group):
                conflicted.add((project, key))
                issues[project].append(f"{key}: {field} {value}: совпадение имён")
                db = next((f.postgres for f in entries.get(project, ()) if f.table.id == key), "metadata")
                rejections[project].append(Rejection(db, key, Issue("policy", "policy_names")))
    for group in targets.values():
        for flow, issue, detail in target_conflicts(group):
            conflicted.add((flow.project, flow.table.id))
            issues[flow.project].append(f"{flow.table.id}: {detail}")
            rejections[flow.project].append(Rejection(flow.postgres, flow.table.id, issue))
    return tuple(Project(name, root / name / "etl/config",
                         tuple(f for f in entries.get(name, ()) if (name, f.table.id) not in conflicted),
                         tuple(issues[name]), tuple(rejections[name]), name in unavailable)
                 for name in sorted(names) if only in (None, name))
