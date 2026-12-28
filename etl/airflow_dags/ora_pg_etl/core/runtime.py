"""Привязка запуска к YAML, версии кода и подтверждению в метаданных Airflow."""

from dataclasses import asdict, dataclass, replace
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import sys
from uuid import uuid4

from .scripts import routes as access, project_config as config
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
        """Метка для проверки запусков прежней поставки."""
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
    snapshots: tuple[dict, ...] = ()


@dataclass(frozen=True)
class Route:
    flow: ProjectIntegration
    grant: access.Grant
    dag_run: Run
    confirmed: dict | None = None


@dataclass(frozen=True)
class Snapshot:
    root: Path
    env: str
    projects: tuple[Project, ...]
    code: str

    @property
    def flows(self):
        return tuple(f for p in self.projects for f in p.flows)

    @property
    def binding(self):
        """Состав запуска хранится в исходных TaskInstance и не зависит от dag_hash."""
        return Queue(self.env, self.code, _manifest(self))


@dataclass(frozen=True)
class Queue(Binding):
    entries: list

    def labels(self, task_id):
        """Представляет снимок в формате меток до появления служебной задачи snapshot."""
        payload = json.dumps(self.entries, separators=(",", ":"))
        chunks = [payload[n:n+1800] for n in range(0, len(payload), 1800)]
        header = super().task_display_name(task_id)
        result = {task_id: f"{header} {len(chunks)} {digest(payload)} {chunks[0]}"}
        for index, chunk in enumerate(chunks[1:], 1):
            result[f"scope_{index}"] = chunk
        return result

    def task_display_name(self, task_id):
        """Возвращает заголовок исходного запуска с первой частью состава."""
        return self.labels(task_id)[task_id]


def publish_snapshot(dag, env, versions, *, entries=None):
    """Фиксирует допуски DagRun в одной служебной задаче без исполнения на worker."""
    from airflow.operators.empty import EmptyOperator

    payload = {"dag_id": dag.dag_id, "env": env, "tasks": versions}
    if entries is not None:
        payload["entries"] = entries
    # Clear обновляет executor_config из DAG. Версия в ID гарантирует, что
    # задача с тем же ключом может содержать только прежний снимок.
    # Пустая карта оставляет один TI с map_index=-1. Scheduler помечает его
    # skipped без start_date: штатная db clean по start_date не удалит
    # исходную привязку, даже когда рабочая задача долго стоит в очереди.
    EmptyOperator.partial(
        dag=dag, task_id="snapshot_" + digest(payload), task_display_name="snapshot",
        executor_config={"ora_pg_etl": payload}, retries=0, do_xcom_push=False,
        doc_md=("Служебная задача хранит исходную конфигурацию этого DagRun. "
                "Её состоянием управляет scheduler. Если состояние snapshot меняли вручную "
                "или удалили его метаданные, создайте новый DagRun для повторного запуска."),
    ).expand_kwargs([])


def _manifest(snapshot):
    rejected = [(p.project, r.flow_id) for p in snapshot.projects for r in p.rejections
                if r.flow_id and r.postgres == "metadata"]
    ids = [f.table.id for f in snapshot.flows] + [key for _, key in rejected]
    known = records(snapshot.env, ids=ids, corrupt=set())
    entries = []
    # Даже до создания DagRun YAML мог уже не читаться. Берём известную
    # область из регистрации, но не разрешаем операцию по прежней версии.
    for project, key in rejected:
        old = known.get(key)
        if old and old.project == project:
            entries.append([project, key, old.postgres or "metadata", None])
    for flow in snapshot.flows:
        previous = known.get(flow.table.id)
        route = previous.route if previous and previous.project == flow.project else None
        record = candidate(flow, route)
        token = digest([record.registration, record.schedule])
        entries.append([flow.project, flow.table.id, flow.postgres, token])
    return entries


def _original_entries(run, names, snapshot, task_id):
    binding = Binding(snapshot.env, snapshot.code)
    scopes = []
    if names[task_id] != task_id:
        # До перехода на snapshot исходные данные хранились в подписи и scope_N.
        prefix = binding.task_display_name(task_id) + " "
        header = names[task_id]
        if not header.startswith(prefix):
            raise ValueError
        count, expected, first = header[len(prefix):].split(" ", 2)
        if set(names) != {task_id, *(f"scope_{n}" for n in range(1, len(names)))} or int(count) != len(names):
            raise ValueError
        payload = first + "".join(names[f"scope_{n}"] for n in range(1, len(names)))
        if digest(payload) != expected:
            raise ValueError
        scopes.append(json.loads(payload))
    elif set(names) != {task_id}:
        raise ValueError
    for saved in run.snapshots:
        if saved["env"] != binding.env or saved["tasks"] != {task_id: binding.version}:
            raise ValueError
        scopes.append(saved["entries"])
    if not scopes:
        raise ValueError

    # verify_integrity может добавить снимок к исходному. Очерёдность строк БД
    # не определяет исходный: разрешаем только совпадения во всех снимках.
    variants = {}
    for scope in scopes:
        seen = set()
        for project, key, db, token in scope:
            pair = project, key
            if pair in seen:
                raise ValueError
            seen.add(pair)
            variants.setdefault(pair, []).append((db, token))
    agreed = {pair: values[0] for pair, values in variants.items()
              if len(values) == len(scopes) and len(set(values)) == 1}
    aliases = {pair: {db for db, _ in values} for pair, values in variants.items()}
    return agreed, aliases


def queued(snapshot, dag_id, task_id, run_id, allowed_conf):
    """Проверяет среду и код запуска, оставляет только неизменившиеся ID из очереди."""
    if not isinstance(run_id, str) or not run_id:
        raise ConfigError("Требуется исходный DagRun")
    try:
        run, names = _metadata(dag_id, run_id)
        agreed, aliases = _original_entries(run, names, snapshot, task_id)
    except Exception:
        raise ConfigError("Не удалось подтвердить исходный состав, среду или код DagRun") from None
    _check_conf(run, allowed_conf)
    current = {(project, key): (db, token) for project, key, db, token in _manifest(snapshot)}
    projects = []
    for item in snapshot.projects:
        flows, errors, rejected = [], list(item.errors), []
        # Для нечитаемого YAML используем все известные БД его ID. Ошибка
        # останется в области этих БД, даже если между снимками изменился алиас.
        for rejection in item.rejections:
            databases = aliases.get((item.project, rejection.flow_id)) if rejection.postgres == "metadata" else None
            rejected.extend(replace(rejection, postgres=db) for db in sorted(databases or {rejection.postgres}))
        for flow in item.flows:
            pair = item.project, flow.table.id
            if agreed.get(pair) == current[pair]:
                flows.append(flow)
            else:
                errors.append(f"{flow.table.id}: изменён состав запуска")
                databases = aliases.get(pair, set()) | {flow.postgres}
                rejected.extend(config.Rejection(db, flow.table.id, config.Issue("config", "stale"))
                                for db in sorted(databases))
        for (project, key), databases in aliases.items():
            if (project == item.project and (project, key) not in current
                    and not any(r.flow_id == key for r in rejected) and not item.unavailable):
                errors.append(f"{key}: изменён состав запуска")
                rejected.extend(config.Rejection(db, key, config.Issue("config", "stale"))
                                for db in sorted(databases))
        projects.append(replace(item, flows=tuple(flows), errors=tuple(errors), rejections=tuple(rejected)))
    return replace(snapshot, projects=tuple(projects)), run


@dataclass(frozen=True)
class Record:
    """Состояние допуска. Только ready разрешает CALL после снятия паузы."""

    env: str
    project: str
    flow_id: str
    dag_id: str
    registration: str
    schedule: str
    generation: str
    phase: str
    route: dict | None = None
    postgres: str | None = None

    @property
    def key(self):
        return record_key(self.env, self.flow_id)


def record_key(env, flow_id):
    """Пространство ключей отделено от признаков неопределённого исхода загрузки."""
    return f"ora_pg_etl_sync_{env}_" + digest(flow_id)


def candidate(flow, route=None):
    """Связывает поколение с YAML, Connection и зарегистрированным маршрутом."""
    parameters = [flow.postgres, flow.planning.postgres_conn_id, route]
    table = asdict(flow.table)
    # Значение по умолчанию сохраняет поколение потоков, зарегистрированных до миграции.
    if table["delete_check_strategy"] == "batches":
        del table["delete_check_strategy"]
    if table["oracle_bulk_delete"] is False:
        del table["oracle_bulk_delete"]
    registration = digest([flow.env, flow.project, table, parameters])
    schedule = digest([flow.planning.schedule, flow.planning.timezone])
    return Record(flow.env, flow.project, flow.table.id, flow.dag_id,
                  registration, schedule, uuid4().hex, "pending", route, flow.postgres)


def _decode(row, env):
    fields = json.loads(row.val)
    fields.pop("database", None)  # Прежний digest БД не участвует в допуске.
    record = Record(**fields)
    if isinstance(record.route, dict) and record.route.get("mode") == "current_fdw":
        route = record.route
        if (set(route) != {"mode", "source", "target", "direction"}
                or route["direction"] not in {"oracle2pg", "pg2oracle"}
                or not all(isinstance(route[k], list) and len(route[k]) == 2
                           and all(isinstance(p, str) and p for p in route[k]) for k in ("source", "target"))):
            raise ConfigError("Повреждены имена объектов регистрации")
    elif record.route is not None:
        route = record.route
        if (not isinstance(route, dict) or not isinstance(route.get("relation"), list)
                or len(route["relation"]) != 2 or not all(isinstance(part, str) for part in route["relation"])
                or not all(isinstance(route.get(key), str) and route[key] for key in ("server", "schema", "table"))
                or not re.fullmatch("[a-f0-9]{64}", route.get("endpoint", ""))):
            raise ConfigError("Повреждена привязка маршрута")
    if (record.env != env or record.key != row.key
            or (record.postgres is not None and (not isinstance(record.postgres, str)
                                                or not config._NAME.fullmatch(record.postgres)))
            or record.phase not in {"pending", "applying", "unknown", "verify", "ready",
                                    "disabled", "removed", "blocked"}
            or not all(re.fullmatch("[a-f0-9]{64}", token)
                       for token in (record.registration, record.schedule))
            or not re.fullmatch("[a-f0-9]{32}", record.generation)
            or not config.diagnostic_id(record.project, record.flow_id)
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
                except Exception:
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
    package = root / "ora_pg_etl/core"
    code = digest([(str(p.relative_to(package)), sha256(p.read_bytes()).hexdigest())
                   for p in sorted(package.rglob("*.py"))])
    return Snapshot(root, env, config.projects(root, env, only=only), code)


def binding(snapshot, flow, record, *, require=False):
    """Связывает задачу с конкретным поколением. Черновик доступен только для разбора."""
    wanted = candidate(flow, record.route if record else None)
    ready = (record is not None and record.route is not None and record.phase == "ready"
             and record.registration == wanted.registration
             and record.env == flow.env and record.flow_id == flow.table.id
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
    if snapshot.projects[0].errors and not snapshot.flows:
        raise ConfigError(f"Проект {project}: проверьте YAML")
    return snapshot


def parse_loads(project, config_dir):
    """Один снимок проекта и одна выборка допусков независимо от числа загрузок."""
    snapshot = _project(project, config_dir)
    corrupt = set()
    known = records(snapshot.env, [f.table.id for f in snapshot.flows], corrupt=corrupt)
    return tuple(Load(binding(snapshot, f, known.get(f.table.id)), f) for f in snapshot.flows
                 if record_key(snapshot.env, f.table.id) not in corrupt)


def _metadata(dag_id, run_id):
    from airflow.models import DagRun, TaskInstance
    from airflow.utils.session import create_session

    # dag_hash меняется при verify_integrity. Читаем также удалённые TI:
    # добавленный при новом разборе снимок не может расширить исходный допуск.
    with create_session() as session:
        dr = session.query(DagRun).filter_by(dag_id=dag_id, run_id=run_id).one()
        tasks = session.query(TaskInstance).filter_by(dag_id=dag_id, run_id=run_id)
        names, snapshots = {}, []
        for ti in tasks:
            if ti.task_id.startswith("snapshot_"):
                saved = ti.executor_config["ora_pg_etl"]
                if (ti.map_index != -1 or ti.start_date is not None or saved["dag_id"] != dag_id
                        or ti.task_id != "snapshot_" + digest(saved)):
                    raise ConfigError("Повреждён снимок DagRun")
                snapshots.append(saved)
            else:
                # Свойство task_display_name подставляет task_id при SQL NULL.
                # Такая подстановка не доказывает, в каком формате создан TI.
                names[ti.task_id] = ti._task_display_property_value
        return Run(dr.run_id, dr.run_type, dr.conf if dr.conf is not None else {}, tuple(snapshots)), names


def verifies_task(run, binding, task_id):
    """Проверяет допуск задачи по всем сохранённым снимкам DagRun."""
    return all(saved["env"] == binding.env and saved["tasks"].get(task_id) == binding.version
               for saved in run.snapshots)


def _check_run(binding, dag_id, task_id, run_id, allowed_conf):
    if not isinstance(run_id, str) or not run_id:
        raise ConfigError("Требуется run_id из контекста задачи")
    try:
        run, names = _metadata(dag_id, run_id)
    except Exception:
        raise ConfigError("Не удалось подтвердить привязку DagRun в Airflow") from None
    label = names.get(task_id)
    if (set(names) != {task_id} or not verifies_task(run, binding, task_id)
            or (label != binding.task_display_name(task_id) and not (run.snapshots and label == task_id))):
        raise ConfigError("Среда или версия поставки не совпадает с исходным DagRun")
    _check_conf(run, allowed_conf)
    return run


def _check_conf(run, allowed_conf):
    if (not isinstance(run.conf, dict) or set(run.conf) - set(allowed_conf)
            or {"env", "environment"} & set(run.conf) or (run.run_type != "manual" and run.conf)):
        raise ConfigError("Недопустимые параметры dag_run.conf")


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
    return Route(flow, config.grant_for(flow, run.conf.get("direction")), run, record.route)


def verify_runner(cursor):
    """Сверяет подключение, версию и права до CALL и наблюдения за загрузкой.

    Возвращает начало транзакции проверенного сеанса, при подмене вызывает RouteError.
    """
    cursor.execute(access.SESSION_SQL)
    facts = cursor.fetchone()
    access.verify_session(facts)
    return access.verify_owner(cursor, facts[0])


def lock_runner(cursor, flow_id):
    """Удерживает допуск до закрытия соединения, включая COMMIT порций очистки."""
    cursor.execute("SELECT pg_catalog.pg_try_advisory_lock_shared(pg_catalog.hashtextextended(%s, 0))",
                   (flow_id,))
    if cursor.fetchone() != (True,):
        raise ConfigError("Регистрация занята")


def verify_registered_route(cursor, route):
    """Проверяет подтверждение Airflow и каталог PostgreSQL под блокировкой потока."""
    from psycopg2.extras import Json

    cursor.execute("""
        SELECT registered_route = %s::pg_catalog.jsonb
           AND registered_route = etl.flow_route(source, target, direction)
        FROM etl.table_config WHERE id = %s
    """, (Json(route.confirmed), route.flow.table.id))
    if cursor.fetchone() != (True,):
        raise ConfigError("Изменился подтверждённый маршрут потока")
