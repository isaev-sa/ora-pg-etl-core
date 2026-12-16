"""Сборка и чтение проверенной конфигурации Р10 без Airflow и драйверов БД."""

from collections import defaultdict
from dataclasses import asdict, dataclass
from hashlib import sha256
import json
from pathlib import Path
import re
import stat
from tempfile import TemporaryDirectory

from . import access_policy as access
from .config import ConfigError, Planning, TableConfig
from .project_config import ENVIRONMENTS, ProjectIntegration, load_project, name_conflicts


_CORE = Path("ora_pg_etl/core")
_CATALOG = Path("ora_pg_etl/catalog")
_BASE = "integrations.base.yaml"
_RESERVED = {"ora_pg_etl", "__pycache__"}


@dataclass(frozen=True)
class Build:
    """При errors поставка неполна. Для генерации файлов достаточно одной среды."""

    version: str
    entries: tuple[ProjectIntegration, ...]
    errors: dict[str, tuple[str, ...]]


def _encode(data):
    return (json.dumps(data, ensure_ascii=False, sort_keys=True, separators=(",", ":")) + "\n").encode()


def _digest(content):
    return sha256(content).hexdigest()


def _override(env):
    if env not in ENVIRONMENTS:
        raise ConfigError("Требуется DEV, STAGE или PROD")
    return f"envs/{env.lower()}.yaml"


def config_path(project: str) -> Path:
    """Относительный каталог настроек. При подмене имени вызывает ConfigError."""
    if (not isinstance(project, str) or not re.fullmatch("[a-zA-Z0-9_.-]+", project)
            or project.startswith(".") or project in _RESERVED):
        raise ConfigError("Недопустимое имя проекта")
    return Path(project) / "etl/config"


def _file(root, relative):
    path = root / relative
    try:
        if (root in path.parents and ".." not in path.parts and path.resolve() == path
                and path.is_file()):
            return path
    except (OSError, RuntimeError, ValueError):
        pass
    raise ConfigError(f"{relative}: требуется обычный файл внутри каталога без ссылок")


def _read(root, relative, expected=None):
    try:
        content = _file(root, relative).read_bytes()
    except OSError:
        raise ConfigError(f"{relative}: ошибка чтения") from None
    if expected is not None and _digest(content) != expected:
        raise ConfigError(f"{relative}: контрольная сумма не совпадает")
    return content


def _write(root, relative, content):
    # Корень создаёт сборщик. Никогда не пишем в прежний каталог проекта.
    path = root / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("xb") as stream:
        stream.write(content)
    return _digest(content)


def prepare_package(dags_root: str | Path) -> Path:
    """Копирует доступные модули в пустой каталог и возвращает путь к core.

    Для проб до шага 11 допустим неполный состав фабрик. Непустой каталог
    отклоняется с ConfigError, ошибка файловой системы прерывает сборку.
    """
    root = Path(dags_root).resolve()
    root.mkdir(parents=True, exist_ok=True)
    if any(root.iterdir()):
        raise ConfigError("Для сборки нужен пустой каталог")
    etl = Path(__file__).resolve().parents[1]
    for directory in (_CORE.parent, _CORE, _CORE / "scripts"):
        _write(root, directory / "__init__.py", b"")
    for name in ("etl_load.py", "etl_retention.py", "etl_reconcile.py"):
        _write(root, _CORE / name, _read(etl, Path("dags") / name))
    for source, target in (("scripts", _CORE / "scripts"), ("airflow_dags", _CORE)):
        for path in sorted((etl / source).glob("*.py")):
            if path.name not in {"__init__.py", "build_dags.py"}:
                _write(root, target / path.name, _read(etl, path.relative_to(etl)))
    return root / _CORE


def grant_for(policy, flow: ProjectIntegration, direction=None) -> access.Grant:
    """Проверяет пару, объекты и эффективное направление, при отказе вызывает PolicyError."""
    table = flow.table
    return access.authorize(
        policy, project=flow.project, env=flow.env, postgres=flow.postgres,
        conn_id=flow.planning.postgres_conn_id, admin_conn_id=flow.admin_conn_id,
        flow_id=table.id, direction=table.direction if direction is None else direction,
        source=table.source, target=table.target, retention=table.retention_col is not None,
    )


def _validate(projects, policy, scratch):
    rows, sources = {}, {}
    problems = defaultdict(list)
    targets = defaultdict(list)
    for folder in sorted(projects.iterdir()):
        project = folder.name
        if project in _RESERVED or project.startswith("."):
            continue
        try:
            if not stat.S_ISLNK(folder.lstat().st_mode):
                (folder / "etl").lstat()
        except (FileNotFoundError, NotADirectoryError):
            continue
        except OSError:
            rows[project] = {}
            problems[project].append(
                f"проект {project}, среды DEV, STAGE, PROD: {project}/etl: каталог недоступен"
            )
            continue
        rows[project], sources[project] = {}, {}
        for env in ENVIRONMENTS:
            try:
                # Проверяем ровно те байты, которые затем попадут в поставку.
                directory = config_path(project)
                for name in (_BASE, _override(env)):
                    if name not in sources[project]:
                        content = _read(projects, directory / name)
                        _write(scratch, directory / name, content)
                        sources[project][name] = content
                flows = load_project(project, env, scratch / directory)
            except ConfigError as exc:
                message = str(exc).replace(str(scratch) + "/", "")
                if not message.startswith("проект "):
                    message = f"проект {project}, среда {env}: {message}"
                problems[project].append(message)
                continue
            rows[project][env] = flows
            for flow in flows:
                where = (f"проект {project}, среда {env}: {directory}/{_BASE} + "
                         f"{_override(env)}: поток {flow.table.id}")
                try:
                    grant = grant_for(policy, flow)
                except access.PolicyError as exc:
                    problems[project].append(f"{where}: {exc}")
                    continue
                targets[grant.rule.identity, grant.target].append((grant, flow.table, where))

    all_flows = (flow for group in rows.values() for flows in group.values() for flow in flows)
    for project, messages in name_conflicts(all_flows).items():
        problems[project].extend(messages)
    # Проверяем каждую физическую цель отдельно, чтобы исключить всех
    # конфликтующих владельцев и сохранить независимые проекты.
    for members in targets.values():
        claims = [(grant, where) for grant, _, where in members if grant.retention]
        if not claims:
            continue
        try:
            access.verify_retention(grant for grant, _ in claims)
        except access.PolicyError as exc:
            for grant, where in claims:
                problems[grant.rule.project].append(f"{where}: {exc}")

        # Р7 сверяет всех соседей по OID, в том числе выключенных без правила.
        # Оси load/write/delete уже проверены по профилю при чтении YAML.
        incompatible = [
            (grant, where) for grant, table, where in members
            if table.direction != "oracle2pg" or table.profile not in ("State-incremental", "State-full")
        ]
        if incompatible:
            for grant, where in claims + incompatible:
                problems[grant.rule.project].append(
                    f"{where}: retention общей цели требует oracle2pg State-upsert у всех соседей"
                )
    return rows, sources, {p: tuple(messages) for p, messages in problems.items()}


def _compact(project, env):
    return config_path(project) / "catalog" / env.lower()


def _flow_file(flow_id):
    # Полный id может занимать 242 символа. Не используем аргумент как часть пути.
    return _digest(flow_id.encode()) + ".json"


def compile_catalog(projects: str | Path, policy: str | Path, dags_root: str | Path) -> Build:
    """Собирает пакет и данные всех сред в отдельном пустом dags_root.

    Ошибки проектов возвращаются в Build.errors, их файлы не публикуются.
    Ошибки политики, чтения корня или записи прерывают всю сборку. В этом
    случае промежуточный каталог нельзя использовать как готовую поставку.
    """
    projects, policy, root = (Path(path).resolve() for path in (projects, policy, dags_root))
    if (root.is_relative_to(projects) or projects.is_relative_to(root)
            or policy.is_relative_to(projects) or policy.is_relative_to(root)):
        raise ConfigError("Проекты, доверенная политика и сборка должны быть разделены")
    core = prepare_package(root)
    content = policy.read_bytes()
    rules = access.parse_policy(content)
    policy_hash = _write(root, _CATALOG / "policy.json", content)
    with TemporaryDirectory() as tmp:
        rows, sources, errors = _validate(projects, rules, Path(tmp).resolve())

    entries, metadata = [], {}
    for project, environments in rows.items():
        if project in errors:
            metadata[project] = {"errors": errors[project]}
            continue
        entries.extend(environments["DEV"])
        files = {name: _write(root, config_path(project) / name, data)
                 for name, data in sources[project].items()}
        manifests = {}
        for env, flows in environments.items():
            directory = _compact(project, env)
            hashes = {f.table.id: _write(root, directory / _flow_file(f.table.id), _encode(asdict(f)))
                      for f in flows}
            manifests[env] = _write(root, directory / "flows.json", _encode(hashes))
        metadata[project] = dict(files=files, manifests=manifests)

    code = {str(path.relative_to(root)): _digest(path.read_bytes())
            for path in sorted(core.parent.rglob("*.py"))}
    index = _encode(dict(code=code, policy=policy_hash, projects=metadata))
    version = _write(root, _CATALOG / "index.json", index)
    _write(root, _CATALOG / "version", version.encode())
    return Build(version, tuple(entries), errors)


def _decode(content):
    try:
        return json.loads(content)
    except (ValueError, RecursionError):
        raise ConfigError("Ошибка формата каталога") from None


def _integration(content):
    data = _decode(content)
    table = data["table"]
    for key in ("key_cols", "load_cols"):
        if table[key] is not None:
            table[key] = tuple(table[key])
    data.update(table=TableConfig(**table), planning=Planning(**data["planning"]))
    return ProjectIntegration(**data)


@dataclass(frozen=True)
class Catalog:
    """Снимок индекса одного разбора. Файлы выбираются только по именам из контракта."""

    root: Path
    version: str
    index: dict

    @classmethod
    def open(cls, dags_root: str | Path):
        """Читает индекс и проверяет его целостность. При повреждении вызывает ConfigError."""
        root = Path(dags_root).resolve()
        version = _read(root, _CATALOG / "version")
        content = _read(root, _CATALOG / "index.json")
        if _digest(content).encode() != version:
            raise ConfigError("ora_pg_etl/catalog/index.json: версия поставки не совпадает")
        return cls(root, version.decode(), _decode(content))

    def verify(self):
        """Сверяет код и политику перед выполнением. Возвращает проверенные правила 03."""
        for relative, expected in self.index["code"].items():
            path = Path(relative)
            if path.suffix != ".py" or not path.is_relative_to(_CORE.parent):
                raise ConfigError("Неверный путь в индексе модулей")
            _read(self.root, path, expected)
        # При смене поставки второе открытие могло бы вернуть другие правила.
        return access.parse_policy(_read(self.root, _CATALOG / "policy.json", self.index["policy"]))

    def load_version(self, project, env):
        """Изменение YAML соседа не инвалидирует работающий DAG загрузки."""
        return _digest(_encode([self.index["code"], self.index["policy"], project, env, self._metadata(project)]))

    def _metadata(self, project):
        if not isinstance(project, str) or project not in self.index["projects"]:
            raise ConfigError("Неизвестный проект")
        meta = self.index["projects"][project]
        if "errors" in meta:
            raise ConfigError("\n".join(meta["errors"]))
        return meta

    def flows(self, project, env, flow_id=None, *, verify_sources=False):
        """Возвращает одну запись либо все записи проекта, включая отключённые.

        При разборе проверяет наличие YAML без чтения, при исполнении сверяет
        байты обоих файлов. Ошибка проекта вызывает ConfigError.
        """
        meta = self._metadata(project)
        try:
            for name in (_BASE, _override(env)):
                path = config_path(project) / name
                if verify_sources:
                    _read(self.root, path, meta["files"][name])
                else:
                    _file(self.root, path)
            directory = _compact(project, env)
            hashes = _decode(_read(self.root, directory / "flows.json", meta["manifests"][env]))
            if flow_id is not None and (not isinstance(flow_id, str) or flow_id not in hashes):
                raise ConfigError(f"{directory}/flows.json: неизвестный поток")
            flows = []
            for name in (hashes if flow_id is None else [flow_id]):
                path = directory / _flow_file(name)
                row = _integration(_read(self.root, path, hashes[name]))
                if (row.project, row.env, row.table.id) != (project, env, name):
                    raise ConfigError(f"{path}: несоответствие записи")
                flows.append(row)
            return tuple(flows)
        except ConfigError as exc:
            raise ConfigError(f"проект {project}, среда {env}: {exc}") from None
