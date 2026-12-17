"""Привязка запуска к YAML, версии кода и подтверждению в метаданных Airflow."""

from dataclasses import asdict, dataclass
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import sys
from uuid import uuid4

from .scripts import access_policy as access, project_config as config
from .scripts.config import ConfigError
from .scripts.project_config import ENVIRONMENTS, SERVICE_DAGS, Project, ProjectIntegration


def admin_python() -> str:
    """Возвращает Python Airflow или явно выбранный абсолютный путь для admin и sync.

    Ошибка настройки блокирует разбор служебного DAG. Доступность интерпретатора
    проверяет ExternalPythonOperator на исполнителе.
    """
    path = os.environ.get("ORA_PG_ETL_ADMIN_PYTHON", sys.executable)
    if not path or not Path(path).is_absolute():
        raise ConfigError("Для ORA_PG_ETL_ADMIN_PYTHON нужен абсолютный путь")
    return path


def digest(value):
    """Стабильный SHA-256. Порядок полей и оформление исходного YAML несущественны."""
    return sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


@dataclass(frozen=True)
class Binding:
    env: str
    version: str

    def task_display_name(self, task_id: str) -> str:
        """Метка исходного TaskInstance переживает повторный разбор DAG исполнителем."""
        return f"{task_id} [{self.env} {self.version}]"


@dataclass(frozen=True)
class Load:
    binding: Binding
    flow: ProjectIntegration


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


@dataclass(frozen=True)
class Snapshot:
    root: Path
    env: str
    policy: tuple[access.Rule, ...]
    projects: tuple[Project, ...]
    code: str

    @property
    def flows(self):
        return tuple(f for p in self.projects for f in p.flows)

    @property
    def binding(self):
        """Привязка административной операции к проверяемому набору."""
        return Binding(self.env, digest([self.code, [asdict(r) for r in self.policy],
                                         [asdict(f) for f in self.flows]]))


@dataclass(frozen=True)
class Record:
    """Состояние допуска. Только ready разрешает CALL после снятия паузы."""

    env: str
    project: str
    flow_id: str
    dag_id: str
    database: str
    registration: str
    schedule: str
    generation: str
    phase: str

    @property
    def key(self):
        return record_key(self.env, self.flow_id)


def record_key(env, flow_id):
    """Пространство ключей отделено от признаков неопределённого исхода загрузки."""
    return f"ora_pg_etl_sync_{env}_" + digest(flow_id)


def candidate(flow, policy):
    """Версия регистрации включает только правило выбранной БД проекта."""
    rule = config.grant_for(policy, flow).rule
    registration = digest([flow.env, flow.project, asdict(flow.table), asdict(rule)])
    schedule = digest([flow.planning.schedule, flow.planning.timezone])
    return Record(flow.env, flow.project, flow.table.id, flow.dag_id, digest(rule.identity),
                  registration, schedule, uuid4().hex, "pending")


def _decode(row, env):
    record = Record(**json.loads(row.val))
    if (record.env != env or record.key != row.key
            or record.phase not in {"pending", "applying", "unknown", "verify", "ready",
                                    "disabled", "removed", "blocked"}
            or not all(re.fullmatch("[a-f0-9]{64}", token)
                       for token in (record.database, record.registration, record.schedule))
            or not re.fullmatch("[a-f0-9]{32}", record.generation)
            or not record.flow_id.startswith(record.project + "__")
            or record.dag_id != record.project + "_load_" + record.flow_id[len(record.project) + 2:]):
        raise ConfigError("Повреждена запись допуска")
    return record


def records(env, ids=None, *, corrupt=None):
    """Читает допуски за один запрос без кэша и резервных backend.

    По умолчанию повреждённое значение блокирует вызов. При обходе нескольких
    проектов передают множество для сбора ключей, требующих ручной проверки.
    """
    from airflow.models.variable import Variable
    from airflow.utils.session import create_session

    try:
        with create_session() as session:
            query = session.query(Variable)
            if ids is None:
                query = query.filter(Variable.key.startswith(f"ora_pg_etl_sync_{env}_", autoescape=True))
            else:
                query = query.filter(Variable.key.in_([record_key(env, key) for key in ids]))
            result = {}
            for row in query:
                try:
                    record = _decode(row, env)
                except (ValueError, TypeError, AttributeError, ConfigError):
                    if corrupt is None:
                        raise
                    corrupt.add(row.key)
                else:
                    result[record.flow_id] = record
            return result
    except Exception:
        raise ConfigError("Недоступна подтверждённая версия потока") from None


def _pause(model, new):
    expected = Path(__file__).resolve().parents[2] / new.project / "etl" / f"dag_{new.project}_etl.py"
    if model.fileloc and Path(model.fileloc).resolve() == expected:
        model.is_paused = True
    elif new.phase not in {"blocked", "removed"}:
        raise ConfigError("Имя DAG уже занято другой фабрикой")
    # Отзыв прежнего допуска возможен и после смены владельца имени DAG.
    # Чужой DagModel нельзя приостанавливать или считать подтверждённым.


def transition(changes, *, pause=True):
    """Сохраняет пары (прежняя запись или None, новая) вместе с паузами.

    Изменившееся поколение отменяет всю группу. При гонке первого INSERT
    ограничение уникальности Variable также откатит всю транзакцию.
    """
    from airflow.models.dag import DagModel
    from airflow.models.variable import Variable
    from airflow.utils.session import create_session

    with create_session() as session:
        for old, new in sorted(changes, key=lambda pair: pair[1].key):
            row = session.query(Variable).filter_by(key=new.key).with_for_update().one_or_none()
            if (None if row is None else _decode(row, new.env)) != old:
                raise ConfigError("Конкурирующее изменение версии потока")
            if pause:
                model = session.query(DagModel).filter_by(dag_id=new.dag_id).with_for_update().one_or_none()
                if model is not None:
                    _pause(model, new)
            value = json.dumps(asdict(new), sort_keys=True)
            if row is None:
                session.add(Variable(key=new.key, val=value))
            elif old != new:
                row.val = value


def active(dag_id):
    """Возвращает True только для активного DAG со снятой паузой."""
    from airflow.models.dag import DagModel
    from airflow.utils.session import create_session

    with create_session() as session:
        return session.query(DagModel).filter_by(dag_id=dag_id, is_active=True, is_paused=False).first() is not None


def _environment():
    from airflow.models import Variable
    try:
        value = Variable.get("environment")
    except Exception:
        raise ConfigError("Airflow Variable environment недоступна") from None
    if not isinstance(value, str) or value not in ENVIRONMENTS:
        raise ConfigError("Airflow Variable environment должна быть DEV, STAGE или PROD")
    return value


def parse_projects(dags_root, *, only=None):
    """Загружает доступные проекты. Ошибки отдельных проектов остаются в снимке."""
    root = Path(dags_root).resolve()
    if Path(__file__).resolve() != root / "ora_pg_etl/core/runtime.py":
        raise ConfigError("Библиотека и настройки из разных каталогов")
    env = _environment()
    policy = config.read_policy(root)
    package = root / "ora_pg_etl/core"
    code = digest([(str(p.relative_to(package)), sha256(p.read_bytes()).hexdigest())
                   for p in sorted(package.rglob("*.py"))])
    return Snapshot(root, env, policy, config.projects(root, env, policy, only=only), code)


def binding(snapshot, flow, record, *, require=False):
    """Связывает задачу с конкретным поколением. Черновик доступен только для разбора."""
    wanted = candidate(flow, snapshot.policy)
    ready = (record is not None and record.phase == "ready" and record.registration == wanted.registration
             and record.dag_id == flow.dag_id and record.project == flow.project and flow.table.enabled)
    if require and not ready:
        raise ConfigError("Нет подтверждения действующей регистрации")
    token = record.generation if ready else "pending"
    return Binding(flow.env, digest([snapshot.code, wanted.registration, wanted.schedule, token]))


def _project(project, config_dir):
    directory = Path(config_dir).absolute()
    root = directory.parents[2]
    if directory != root / project / "etl/config" or ".." in directory.parts:
        raise ConfigError("Ожидается каталог <project>/etl/config")
    snapshot = parse_projects(root, only=project)
    if snapshot.projects[0].errors:
        raise ConfigError(f"Проект {project}: проверьте YAML и политику")
    return snapshot


def parse_loads(project, config_dir):
    """Один снимок проекта и одна выборка допусков независимо от числа загрузок."""
    snapshot = _project(project, config_dir)
    known = records(snapshot.env, [f.table.id for f in snapshot.flows])
    return tuple(Load(binding(snapshot, f, known.get(f.table.id)), f) for f in snapshot.flows)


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
    """Запрещает чужой или устаревший запуск до запроса Connection."""
    snapshot = _project(project, config_dir)
    flow = next((f for f in snapshot.flows if f.table.id == flow_id), None)
    if flow is None:
        raise ConfigError("Поток отсутствует")
    record = records(flow.env, [flow_id]).get(flow_id)
    original = binding(snapshot, flow, record, require=True)
    run = _check_run(original, flow.dag_id, "load", run_id, ("load_mode", "delete_check", "direction"))
    if not active(flow.dag_id):
        raise ConfigError("Загрузка приостановлена")
    return Route(flow, config.grant_for(snapshot.policy, flow, run.conf.get("direction")), run)


def verify_runner(cursor, grant):
    """Сверяет БД и роль на каждом соединении, включая сеанс записи ошибки."""
    cursor.execute(access.SESSION_SQL)
    access.verify_session(grant.rule, cursor.fetchone(), admin=False)


def lock_runner(cursor, flow_id):
    """Удерживает допуск до закрытия соединения, включая COMMIT порций очистки."""
    cursor.execute("SELECT pg_catalog.pg_try_advisory_lock_shared(pg_catalog.hashtextextended(%s, 0))",
                   (flow_id,))
    if cursor.fetchone() != (True,):
        raise ConfigError("Регистрация занята")
