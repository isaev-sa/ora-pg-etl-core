"""Привязка запуска к YAML, версии кода и подтверждению в метаданных Airflow."""

from dataclasses import asdict, dataclass, replace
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
    confirmed: dict | None = None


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
        """Состав запуска хранится в исходных TaskInstance и не зависит от dag_hash."""
        return Queue(self.env, self.code, _manifest(self))


@dataclass(frozen=True)
class Queue(Binding):
    entries: list

    def labels(self, task_id):
        """Разбивает снимок по границе task_display_name Airflow 2.9.3 (2000 символов)."""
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

    def publish(self, task_id):
        """Добавляет при необходимости служебные задачи без исполнения на worker."""
        labels = self.labels(task_id)
        primary = labels.pop(task_id)
        if labels:
            from airflow.operators.empty import EmptyOperator
            for key, name in labels.items():
                EmptyOperator(task_id=key, task_display_name=name, retries=0, do_xcom_push=False)
        return primary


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
            aliases = {rule.postgres for rule in snapshot.policy
                       if rule.project == project and rule.env == snapshot.env
                       and digest(rule.identity) == old.database}
            if len(aliases) == 1:
                entries.append([project, key, aliases.pop(), None])
    for flow in snapshot.flows:
        previous = known.get(flow.table.id)
        route = previous.route if previous and previous.project == flow.project else None
        record = candidate(flow, snapshot.policy, route)
        permissions = []
        if route is None and flow.table.direction == "oracle2pg":
            # До первой регистрации фактическая таблица за VIEW ещё неизвестна.
            rule = config.grant_for(snapshot.policy, flow).rule
            permissions = sorted((asdict(x) for x in (*rule.reads, *rule.read_schemas)), key=digest)
            permissions.append(rule.destinations)
        token = digest([record.registration, record.schedule, permissions])
        entries.append([flow.project, flow.table.id, flow.postgres, token])
    return entries


def queued(snapshot, dag_id, task_id, run_id, allowed_conf):
    """Проверяет среду и код запуска, оставляет только неизменившиеся ID из очереди."""
    if not isinstance(run_id, str) or not run_id:
        raise ConfigError("Требуется исходный DagRun")
    try:
        run, names = _metadata(dag_id, run_id)
        prefix = Binding(snapshot.env, snapshot.code).task_display_name(task_id) + " "
        header = names[task_id]
        if not header.startswith(prefix) or any(k != task_id and not re.fullmatch(r"scope_\d+", k) for k in names):
            raise ValueError
        count, expected, first = header[len(prefix):].split(" ", 2)
        payload = first + "".join(names[f"scope_{n}"] for n in range(1, int(count)))
        if digest(payload) != expected:
            raise ValueError
        original = {(project, key): (db, token) for project, key, db, token in json.loads(payload)}
    except Exception:
        raise ConfigError("Не удалось подтвердить исходный состав, среду или код DagRun") from None
    _check_conf(run, allowed_conf)
    current = {(project, key): (db, token) for project, key, db, token in _manifest(snapshot)}
    projects = []
    for item in snapshot.projects:
        flows, errors, rejected = [], list(item.errors), list(item.rejections)
        for flow in item.flows:
            pair = item.project, flow.table.id
            if original.get(pair) == current[pair]:
                flows.append(flow)
            else:
                errors.append(f"{flow.table.id}: изменён состав запуска")
                db = original.get(pair, current[pair])[0]
                rejected.append(config.Rejection(db, flow.table.id, config.Issue("config", "stale")))
        for (project, key), (db, _) in original.items():
            if (project == item.project and (project, key) not in current
                    and not any(r.flow_id == key for r in rejected) and not item.unavailable):
                errors.append(f"{key}: изменён состав запуска")
                rejected.append(config.Rejection(db, key, config.Issue("config", "stale")))
        # В очереди известен исходный алиас даже при нечитаемом YAML.
        rejected = [replace(r, postgres=original[item.project, r.flow_id][0])
                    if r.postgres == "metadata" and (item.project, r.flow_id) in original else r
                    for r in rejected]
        projects.append(replace(item, flows=tuple(flows), errors=tuple(errors), rejections=tuple(rejected)))
    return replace(snapshot, projects=tuple(projects)), run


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
    route: dict | None = None

    @property
    def key(self):
        return record_key(self.env, self.flow_id)


def record_key(env, flow_id):
    """Пространство ключей отделено от признаков неопределённого исхода загрузки."""
    return f"ora_pg_etl_sync_{env}_" + digest(flow_id)


def candidate(flow, policy, route=None):
    """Связывает поколение только с разрешением на подтверждённый объект."""
    grant = config.grant_for(policy, flow)
    rule = grant.rule
    fact = None
    if route and route.get("mode") == "current_fdw":
        route = None
    if rule.current_fdw:
        route = grant.local_route()
    elif route is None and grant.direction == "pg2oracle":
        fact = next(b for b in rule.writes if b.relation == grant.target)
    elif route is not None:
        fact = access.Binding(tuple(route["relation"]), route["server"], route["schema"], route["table"])
    destination = None
    if fact is not None:
        allowed = (access.read_allowed(rule, fact) if grant.direction == "oracle2pg"
                   else fact in rule.writes and fact.relation == grant.target)
        if allowed:
            destination = next(d for d in rule.destinations if d[0] == fact.server)
    parameters = [rule.identity, rule.postgres, rule.conn_id, rule.login_sha256,
                  grant.source, grant.target, destination, route]
    table = asdict(flow.table)
    # Значение по умолчанию сохраняет поколение потоков, зарегистрированных до миграции.
    if table["delete_check_strategy"] == "batches":
        del table["delete_check_strategy"]
    if table["oracle_bulk_delete"] is False:
        del table["oracle_bulk_delete"]
    registration = digest([flow.env, flow.project, table, parameters])
    schedule = digest([flow.planning.schedule, flow.planning.timezone])
    return Record(flow.env, flow.project, flow.table.id, flow.dag_id, digest(rule.identity),
                  registration, schedule, uuid4().hex, "pending", route)


def _decode(row, env):
    record = Record(**json.loads(row.val))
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
            or record.phase not in {"pending", "applying", "unknown", "verify", "ready",
                                    "disabled", "removed", "blocked"}
            or not all(re.fullmatch("[a-f0-9]{64}", token)
                       for token in (record.database, record.registration, record.schedule))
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
    policy = config.read_policy(root)
    package = root / "ora_pg_etl/core"
    code = digest([(str(p.relative_to(package)), sha256(p.read_bytes()).hexdigest())
                   for p in sorted(package.rglob("*.py"))])
    return Snapshot(root, env, policy, config.projects(root, env, policy, only=only), code)


def binding(snapshot, flow, record, *, require=False):
    """Связывает задачу с конкретным поколением. Черновик доступен только для разбора."""
    wanted = candidate(flow, snapshot.policy, record.route if record else None)
    ready = (record is not None and record.route is not None and record.phase == "ready" and record.registration == wanted.registration
             and record.database == wanted.database and record.env == flow.env and record.flow_id == flow.table.id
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
        raise ConfigError(f"Проект {project}: проверьте YAML и политику")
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
    return Route(flow, config.grant_for(snapshot.policy, flow, run.conf.get("direction")), run, record.route)


def verify_runner(cursor, grant):
    """Сверяет подключение, версию и права до CALL и наблюдения за загрузкой.

    Возвращает начало транзакции проверенного сеанса, при подмене вызывает PolicyError.
    """
    cursor.execute(access.SESSION_SQL)
    facts = cursor.fetchone()
    access.verify_session(grant.rule, facts)
    return access.verify_owner(cursor, facts[2])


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
           AND (registered_route->>'mode' = 'current_fdw'
                OR registered_route = etl.flow_route(source, target, direction))
        FROM etl.table_config WHERE id = %s
    """, (Json(route.confirmed), route.flow.table.id))
    if cursor.fetchone() != (True,):
        raise ConfigError("Изменился подтверждённый маршрут потока")
