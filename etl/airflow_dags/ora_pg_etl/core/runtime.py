"""Выбор среды при разборе DAG и допуск конкретного запуска до получения Connection."""

from dataclasses import dataclass
from pathlib import Path

from .scripts import access_policy as access, catalog
from .scripts.config import ConfigError
from .scripts.project_config import ENVIRONMENTS, SERVICE_DAGS, ProjectIntegration, load_project


@dataclass(frozen=True)
class Binding:
    """Идентификатор среды и проверяемой части поставки без реквизитов подключения."""

    env: str
    version: str

    def task_display_name(self, task_id: str) -> str:
        """Передайте это значение каждому оператору как task_display_name при создании DAG."""
        return f"{task_id} [{self.env} {self.version}]"


@dataclass(frozen=True)
class Load:
    binding: Binding
    flow: ProjectIntegration


@dataclass(frozen=True)
class Project:
    project: str
    config_dir: Path | None
    flows: tuple[ProjectIntegration, ...]
    errors: tuple[str, ...] = ()


@dataclass(frozen=True)
class Projects:
    binding: Binding
    projects: tuple[Project, ...]


@dataclass(frozen=True)
class Run:
    run_id: str
    run_type: str
    conf: dict


@dataclass(frozen=True)
class Route:
    flow: ProjectIntegration
    grant: access.Grant
    dag_run: Run


def _environment():
    from airflow.models import Variable

    try:
        value = Variable.get("environment")
    except Exception:
        raise ConfigError("Airflow Variable environment недоступна") from None
    if not isinstance(value, str) or value not in ENVIRONMENTS:
        raise ConfigError("Airflow Variable environment должна быть DEV, STAGE или PROD")
    return value


def _open(dags_root):
    root = Path(dags_root).resolve()
    if __package__ == "ora_pg_etl.core" and Path(__file__).resolve() != root / "ora_pg_etl/core/runtime.py":
        raise ConfigError("Библиотека и настройки из разных каталогов поставки")
    return catalog.Catalog.open(root)


def _load(project, flow_id, config_dir, *, execute):
    env = _environment()
    directory = Path(config_dir).absolute()
    root = directory.parent.parent.parent
    if directory != root / catalog.config_path(project) or ".." in directory.parts:
        raise ConfigError("Ожидается каталог <project>/etl/config")
    data = _open(root)
    if not isinstance(flow_id, str):
        raise ConfigError("Требуется полный ID потока")
    flow, = data.flows(project, env, flow_id, verify_sources=execute)
    return data, Load(Binding(env, data.load_version(project, env)), flow)


def parse_loads(project, config_dir) -> tuple[Load, ...]:
    """Читает одну пару YAML и проверяет все потоки проекта до создания DAG.

    Ошибки конфигурации и политики прерывают разбор всего проекта.
    """
    from .scripts import project_config

    env = _environment()
    directory = Path(config_dir).absolute()
    root = directory.parent.parent.parent
    if directory != root / project / "etl/config" or ".." in directory.parts:
        raise ConfigError("Ожидается каталог <project>/etl/config")
    policy = project_config.read_policy(root)
    parsed, = project_config.projects(root, env, policy, only=project)
    if parsed.errors:
        raise ConfigError("\n".join(parsed.errors))
    return tuple(Load(Binding(env, "pending"), flow) for flow in parsed.flows)


def parse_flow(project, flow_id, config_dir) -> Load:
    """Читает одну запись, включая выключенную. Ошибки среды и проекта вызывают ConfigError."""
    return _load(project, flow_id, config_dir, execute=False)[1]


def parse_projects(dags_root) -> Projects:
    """Читает общий индекс один раз. Ошибка проекта сохраняется отдельно, без его потоков."""
    env = _environment()
    data = _open(dags_root)
    projects = []
    for project in sorted(data.index["projects"]):
        try:
            flows = data.flows(project, env)
            projects.append(Project(project, data.root / catalog.config_path(project), flows))
        except ConfigError as exc:
            projects.append(Project(project, None, (), tuple(str(exc).splitlines())))
    return Projects(Binding(env, data.version), tuple(projects))


def _metadata(dag_id, run_id):
    from airflow.models import DagRun, TaskInstance
    from airflow.utils.session import create_session

    # Airflow 2.9.3 может заменить dag_hash при verify_integrity. В штатном
    # insert_mapping TaskInstance получает task_display_name из DAG при создании
    # запуска. refresh_from_task не меняет это поле при импорте исполнителем.
    with create_session() as session:
        dr = session.query(DagRun).filter_by(dag_id=dag_id, run_id=run_id).one()
        tasks = session.query(TaskInstance).filter_by(dag_id=dag_id, run_id=run_id).all()
        names = {ti.task_id: ti.task_display_name for ti in tasks}
        return Run(dr.run_id, dr.run_type, dr.conf if dr.conf is not None else {}), names


def _check_run(binding, dag_id, task_id, run_id, allowed_conf):
    if not isinstance(run_id, str) or not run_id:
        raise ConfigError("Требуется run_id из контекста задачи")
    try:
        run, names = _metadata(dag_id, run_id)
    except Exception:
        raise ConfigError("Не удалось подтвердить привязку DagRun в Airflow") from None
    # Учитываем и удалённые задачи. При смене состава общей очистки scheduler
    # может создать новые TaskInstance в старом запуске.
    if task_id not in names or any(binding.task_display_name(key) != name for key, name in names.items()):
        raise ConfigError("Среда или версия поставки не совпадает с исходным DagRun")
    if (not isinstance(run.conf, dict) or set(run.conf) - set(allowed_conf)
            or {"env", "environment"} & set(run.conf) or (run.run_type != "manual" and run.conf)):
        raise ConfigError("Недопустимые параметры dag_run.conf")
    return run


def check_load(project, flow_id, config_dir, *, run_id) -> Route:
    """Повторно проверяет среду, задачу load, исходники и эффективное направление.

    До создания Guard и получения Connection передайте run_id из контекста.
    При ConfigError или PolicyError на этом запуске нельзя выполнять CALL.
    """
    data, parsed = _load(project, flow_id, config_dir, execute=True)
    flow = parsed.flow
    if not flow.table.enabled:
        raise ConfigError("Загрузка выключена")
    run = _check_run(parsed.binding, flow.dag_id, "load", run_id, ("load_mode", "delete_check", "direction"))
    grant = catalog.grant_for(data.verify(), flow, run.conf.get("direction"))
    return Route(flow, grant, run)


@dataclass(frozen=True)
class Service:
    env: str
    version: str
    dag_run: Run
    policy: tuple[access.Rule, ...]
    _catalog: catalog.Catalog

    def project(self, project: str) -> Project:
        """Для admin проверяет исходный YAML и возвращает записи 02 в порядке базы.

        При повреждении проекта, несовпадении с каталогом или отказе политики
        вызывает ConfigError или PolicyError до обращения к ETL.
        """
        flows = self._catalog.flows(project, self.env, verify_sources=True)
        directory = self._catalog.root / catalog.config_path(project)
        source = load_project(project, self.env, directory)
        if sorted(source, key=lambda f: f.table.id) != list(flows):
            raise ConfigError(f"проект {project}, среда {self.env}: {directory}: YAML расходится с каталогом")
        for flow in source:
            catalog.grant_for(self.policy, flow)
        return Project(project, directory, source)


def check_service(dags_root, dag_id, task_id, run_id, *, allowed_conf=()) -> Service:
    """Сверяет служебный DagRun, его параметры и поставку до выбора проекта.

    Используйте постоянные dag_id, task_id и run_id запуска Airflow. Ошибки
    среды, версии, доступа и контекста вызывают ConfigError либо PolicyError.
    """
    if dag_id not in SERVICE_DAGS:
        raise ConfigError("Неизвестный служебный DAG")
    env = _environment()
    data = _open(dags_root)
    run = _check_run(Binding(env, data.version), dag_id, task_id, run_id, allowed_conf)
    return Service(env, data.version, run, data.verify(), data)


def check_retention(dags_root, project, flow_id, *, run_id) -> Route:
    """Подтверждает допуск задачи очистки до подключения, иначе ConfigError или PolicyError."""
    if not isinstance(flow_id, str):
        raise ConfigError("Требуется полный ID потока")
    service = check_service(dags_root, "ora_pg_etl_retention", "clean_" + flow_id, run_id)
    flow, = service._catalog.flows(project, service.env, flow_id, verify_sources=True)
    grant = catalog.grant_for(service.policy, flow)
    if not flow.table.enabled or not grant.retention:
        raise ConfigError("Очистка выключена")
    return Route(flow, grant, service.dag_run)


def verify_runner(cursor, grant: access.Grant) -> None:
    """Проверяет установку, БД и роль на том же курсоре до CALL, иначе PolicyError.

    Вызывающая сторона настраивает сеанс (для очистки с autocommit) и
    закрывает его при любой ошибке. Здесь нет управления транзакциями.
    """
    cursor.execute(access.SESSION_SQL)
    access.verify_session(grant.rule, cursor.fetchone(), admin=False)
