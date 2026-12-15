"""Автономное чтение конфигурации потоков для утилит ETL и DAG factory."""

from dataclasses import MISSING, dataclass, fields
from datetime import datetime
from pathlib import Path
import re
from typing import TypeGuard
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from croniter import croniter
import yaml
from yaml.nodes import MappingNode, Node, ScalarNode, SequenceNode


@dataclass(frozen=True)
class TableConfig:
    """Поля etl.table_config. Ссылки на объекты и интервалы ещё в текстовом виде."""

    id: str
    source: str
    target: str
    profile: str
    load_mode: str
    write_mode: str
    delete_check_mode: str
    direction: str = "oracle2pg"
    key_cols: tuple[str, ...] | None = None
    watermark_col: str | None = None
    safety_lag: str | None = "5 minutes"
    load_cols: tuple[str, ...] | None = None
    row_hash: bool = False
    retention_col: str | None = None
    retention_interval: str | None = None
    retention_batch: int | None = 10000
    enabled: bool = True
    retention_mode: str = "rolling"


@dataclass(frozen=True)
class Planning:
    """Параметры для Airflow, которые остаются в YAML."""

    schedule: str
    timezone: str
    postgres_conn_id: str = "lab"


@dataclass(frozen=True)
class Integration:
    """Объединённая запись одного потока, в том числе отключённого."""

    table: TableConfig
    planning: Planning


class ConfigError(ValueError):
    """Ошибка файла или записи без вывода исходных строк YAML."""


_CONFIG_DIR = Path(__file__).resolve().parents[1] / "config"
_TABLE = {f.name: f for f in fields(TableConfig)}
_PLANNING = {f.name: f for f in fields(Planning)}
_FIELDS = _TABLE | _PLANNING
_NULLABLE = {"key_cols", "load_cols", "watermark_col", "safety_lag",
             "retention_col", "retention_interval", "retention_batch"}
_TAG = "tag:yaml.org,2002:"
_PROFILES = {
    "State-incremental": ("incremental", "upsert", "none"),
    "State-full": ("full", "upsert", "none"),
    "State-replace": ("full", "replace", "none"),
    "Event-append": ("incremental", "append_only", "none"),
    "History-diff": ("full", "diff_append", "by_hash"),
    "History-generation": ("full", "generation", "generation"),
}
_SERVICE_COLUMNS = {"load_id", "loaded_at", "row_hash"}


def _string(node: Node) -> TypeGuard[ScalarNode]:
    return (isinstance(node, ScalarNode) and node.tag == _TAG + "str"
            and not re.search(r"[\x00\ud800-\udfff]", node.value))


def _value(node: Node, field: str, location: str):
    # Читаем только простые узлы нашей схемы. В частности, теги объектов,
    # вложенные словари и рекурсивные ссылки не передаются конструкторам.
    if isinstance(node, ScalarNode) and node.tag == _TAG + "null":
        if field in _NULLABLE and node.value.lower() in ("", "null", "~"):
            return None
        raise ConfigError(f"{location}: недопустимый NULL")
    if field in ("key_cols", "load_cols"):
        if (isinstance(node, SequenceNode) and node.tag == _TAG + "seq"
                and all(_string(item) for item in node.value)):
            return tuple(item.value for item in node.value)
        raise ConfigError(f"{location}: требуется список строк")
    if field in ("enabled", "row_hash"):
        if isinstance(node, ScalarNode) and node.tag == _TAG + "bool":
            if node.value.lower() in ("true", "false"):
                return node.value.lower() == "true"
        raise ConfigError(f"{location}: требуется true или false")
    if field == "retention_batch":
        if (isinstance(node, ScalarNode) and node.tag == _TAG + "int"
                and re.fullmatch(r"[+-]?(?:0|[1-9][0-9]{0,9})", node.value)):
            return int(node.value)
        raise ConfigError(f"{location}: требуется десятичное целое число")
    if field == "safety_lag" and node.tag == _TAG + "int" and node.value == "0":
        return "0"
    if not _string(node):
        raise ConfigError(f"{location}: требуется строка")
    return node.value


def _read_file(path: Path) -> dict[str, dict]:
    try:
        # До построения dict сохраняются все вхождения ключей, включая повторы.
        root = yaml.compose(path.read_text(encoding="utf-8"), Loader=yaml.SafeLoader)
    except (OSError, ValueError, OverflowError, yaml.YAMLError, RecursionError) as exc:
        mark = getattr(exc, "problem_mark", None)
        where = f":{mark.line + 1}:{mark.column + 1}" if mark else ""
        reason = exc.strerror if isinstance(exc, OSError) else "ошибка YAML или UTF-8"
        raise ConfigError(f"{path}{where}: {reason}") from None

    if not isinstance(root, SequenceNode) or root.tag != _TAG + "seq":
        raise ConfigError(f"{path}: требуется список потоков")
    result = {}
    for index, row in enumerate(root.value, 1):
        location = f"{path}: поток #{index}"
        if not isinstance(row, MappingNode) or row.tag != _TAG + "map":
            raise ConfigError(f"{location}: требуется словарь")
        flow_id = next((v.value for k, v in row.value
                        if _string(k) and k.value == "id" and _string(v)), None)
        if not flow_id or not flow_id.strip():
            raise ConfigError(f"{location}: id: требуется непустая строка")
        location = f"{path}: поток {flow_id!r}"
        if flow_id in result:
            raise ConfigError(f"{location}: повтор id")
        values = {}
        for key, node in row.value:
            if not _string(key):
                raise ConfigError(f"{location}: требуется строковое имя поля")
            field = key.value
            if field not in _FIELDS:
                raise ConfigError(f"{location}: неизвестное поле {field!r}")
            if field in values:
                raise ConfigError(f"{location}: повтор поля {field!r}")
            values[field] = _value(node, field, f"{location}: {field}")
        result[flow_id] = values
    return result


def _environment_path(directory: Path, env: str) -> Path:
    if not isinstance(env, str) or not re.fullmatch(r"[A-Za-z0-9_-]+", env):
        raise ConfigError(f"{directory}: env: недопустимое имя окружения")
    path = directory / "envs" / f"{env}.yaml"
    try:
        if path.resolve().parent != directory.resolve() / "envs":
            raise ConfigError(f"{path}: env: выход за каталог окружений")
    except (OSError, RuntimeError):
        raise ConfigError(f"{path}: env: не удалось разрешить путь") from None
    return path


def _apply_profile(values: dict, location: str) -> None:
    profile = values.get("profile")
    if profile not in _PROFILES:
        raise ConfigError(f"{location}: profile: требуется известный профиль")
    load, write, delete = _PROFILES[profile]
    expected = dict(load_mode=load, write_mode=write, delete_check_mode=delete,
                    row_hash=profile == "History-diff")
    for name, mode in expected.items():
        actual = values.setdefault(name, mode)
        if actual != mode:
            raise ConfigError(f"{location}: {name}: для {profile} ожидается {mode!r}, получено {actual!r}")


def _check_planning(flow: Integration, location: str) -> None:
    plan = flow.planning
    if not re.fullmatch(r"[A-Za-z0-9_.-]+", flow.table.id) or len("etl_load_" + flow.table.id) > 250:
        raise ConfigError(f"{location}: id: недопустимое имя DAG etl_load_<id>")
    if not re.fullmatch(r"[A-Za-z0-9_.-]{1,250}", plan.postgres_conn_id):
        raise ConfigError(f"{location}: postgres_conn_id: требуется имя подключения")
    try:
        if len(plan.schedule.split()) != 5:
            raise ValueError
        # Проверяем достижимость даты (например, 31 февраля) независимо от дня запуска.
        croniter(plan.schedule, datetime(2000, 1, 1)).get_next(datetime)
    except (ValueError, TypeError, ArithmeticError, LookupError):
        raise ConfigError(f"{location}: schedule: требуется допустимый cron из пяти полей") from None
    try:
        # При поиске в пакете tzdata точка в имени каталога может
        # интерпретироваться как разделитель модулей вместо слеша IANA.
        if not re.fullmatch(r"[A-Za-z0-9_+-]+(?:/[A-Za-z0-9_+-]+)*", plan.timezone):
            raise ValueError
        if plan.timezone.split("/")[0] in {"posix", "right", "localtime", "posixrules"}:
            raise ValueError
        ZoneInfo(plan.timezone)
    except (ZoneInfoNotFoundError, ValueError, OSError):
        raise ConfigError(f"{location}: timezone: требуется часовой пояс IANA") from None


# regclass принимает квалифицированные имена с двойными кавычками.
# В массивах text[] ядро ожидает точные имена из каталога без SQL-экранирования.
_IDENTIFIER = r'(?:[^\W\d][\w$]*|"(?:[^"\x00-\x1f]|"")+")'
_RELATION = re.compile(rf"({_IDENTIFIER})\.({_IDENTIFIER})")


def _valid_name(name: str) -> bool:
    return bool(name.strip()) and name.isprintable() and len(name.encode()) <= 63


def _qualified(value: str) -> bool:
    match = _RELATION.fullmatch(value)
    if not match:
        return False
    for part in match.groups():
        name = part[1:-1].replace('""', '"') if part.startswith('"') else part
        if not _valid_name(name):
            return False
    return True


def _check_columns(table: TableConfig, location: str) -> None:
    for field in ("source", "target"):
        if not _qualified(getattr(table, field)):
            raise ConfigError(f"{location}: {field}: требуется имя схема.объект")
    for field in ("watermark_col", "retention_col"):
        name = getattr(table, field)
        if name is not None and not _valid_name(name):
            raise ConfigError(f"{location}: {field}: требуется имя колонки")
    for field in ("key_cols", "load_cols"):
        names = getattr(table, field)
        if names is not None and (not names or len(names) != len(set(names)) or not all(map(_valid_name, names))):
            raise ConfigError(f"{location}: {field}: требуется непустой список имён без повторов")

    if table.load_mode == "incremental" and table.watermark_col is None:
        raise ConfigError(f"{location}: watermark_col: обязательна для incremental")
    if table.write_mode == "upsert" and not table.key_cols:
        raise ConfigError(f"{location}: key_cols: обязательны для upsert")
    keys = set(table.key_cols or ())
    if table.load_cols is not None and not keys.issubset(table.load_cols):
        raise ConfigError(f"{location}: load_cols: должны включать все key_cols")
    if table.load_cols is None and keys & _SERVICE_COLUMNS:
        raise ConfigError(f"{location}: key_cols: пересечение исключает служебные колонки")
    if table.delete_check_mode != "none" and _SERVICE_COLUMNS.intersection(table.load_cols or ()):
        raise ConfigError(f"{location}: load_cols: служебные колонки истории запрещены")


def _check_interval(value: str, mode: str, location: str, *, allow_zero: bool = False) -> None:
    """Проверяет знак и единицы YAML. Точное приведение к interval остаётся за БД."""
    if mode == "rolling":
        if allow_zero and value.strip() == "0":
            return
        unit = r"(?:microsecond|millisecond|second|sec|minute|min|hour|day|week|month|mon|year)s?"
        part = rf"[0-9]+(?:\.[0-9]+)?\s*{unit}"
        clock = r"[0-9]+:[0-5][0-9](?::[0-5][0-9](?:\.[0-9]+)?)?"
        if re.fullmatch(rf"(?:{part}\s+)*(?:{part}|{clock})", value.strip(), re.IGNORECASE):
            if allow_zero or re.search("[1-9]", value):
                return
        raise ConfigError(f"{location}: требуется {'неотрицательный' if allow_zero else 'положительный'} интервал")

    # PostgreSQL хранит годы и месяцы в общем числе месяцев.
    match = re.fullmatch(r"(?:([0-9]{1,10})\s*years?\s*)?(?:([0-9]{1,10})\s*(?:month|mon)s?)?",
                         value.strip(), re.IGNORECASE)
    if match:
        months = int(match[1] or 0) * 12 + int(match[2] or 0)
        if months and (mode == "calendar_month" or months % 12 == 0):
            return
    raise ConfigError(f"{location}: для {mode} требуется целое положительное число периодов")


def _check_retention(table: TableConfig, location: str) -> None:
    if table.retention_mode not in ("rolling", "calendar_month", "calendar_year"):
        raise ConfigError(f"{location}: retention_mode: неизвестный режим хранения")
    if table.retention_batch is not None and not 0 < table.retention_batch <= 2147483647:
        raise ConfigError(f"{location}: retention_batch: требуется положительное int4")
    if (table.retention_col is None) != (table.retention_interval is None):
        raise ConfigError(f"{location}: retention_col и retention_interval задаются вместе")
    if table.retention_interval is None:
        return
    if table.direction != "oracle2pg" or table.write_mode != "upsert":
        raise ConfigError(f"{location}: retention_col и retention_interval допустимы только для локального State-upsert")
    if table.retention_batch is None:
        raise ConfigError(f"{location}: retention_batch: NULL недопустим при включённой очистке")
    _check_interval(table.retention_interval, table.retention_mode, f"{location}: retention_interval")


def _integration(values: dict, location: str) -> Integration:
    _apply_profile(values, location)
    for name, field in _FIELDS.items():
        if name not in values and field.default is MISSING:
            raise ConfigError(f"{location}: отсутствует поле {name}")
    table = TableConfig(**{k: v for k, v in values.items() if k in _TABLE})
    flow = Integration(table, Planning(**{k: v for k, v in values.items() if k in _PLANNING}))
    if table.direction not in ("oracle2pg", "pg2oracle"):
        raise ConfigError(f"{location}: direction: неизвестное направление")
    if table.direction == "pg2oracle" and table.delete_check_mode != "none":
        raise ConfigError(f"{location}: direction: для {table.profile} ожидается oracle2pg, получено pg2oracle")
    _check_planning(flow, location)
    _check_columns(table, location)
    if table.safety_lag is not None:
        _check_interval(table.safety_lag, "rolling", f"{location}: safety_lag", allow_zero=True)
    _check_retention(table, location)
    return flow


def load_config(env: str | None = None, *, config_dir: str | Path = _CONFIG_DIR) -> tuple[Integration, ...]:
    """Читает базу и при заданном env накладывает envs/<env>.yaml по id.

    Возвращает проверенные потоки в порядке базы с режимами по профилю.
    При ошибке чтения, структуры, объединения или параметров возбуждает
    ConfigError без частичного результата. К БД не обращается.
    """
    directory = Path(config_dir)
    base_path = directory / "integrations.base.yaml"
    base = _read_file(base_path)
    overrides = {}
    path = _environment_path(directory, env) if env is not None else None
    if path is not None:
        overrides = _read_file(path)
        for flow_id in overrides:
            if flow_id not in base:
                raise ConfigError(f"{path}: поток {flow_id!r}: неизвестный id")

    flows = []
    for flow_id, original in base.items():
        # При конфликте двух полей важны оба файла, например профиль
        # из оверрайда и явно заданный режим из базы.
        files = f"{base_path} + {path}" if flow_id in overrides else str(base_path)
        flows.append(_integration(original | overrides.get(flow_id, {}), f"{files}: поток {flow_id!r}"))
    return tuple(flows)


def select_tables(env: str, *, config_dir: Path, flow_id: str | None) -> list[TableConfig]:
    """Возвращает поля БД всех потоков или одного id. Ошибки YAML и неизвестный id дают ConfigError."""
    flows = load_config(env, config_dir=config_dir)
    tables = [f.table for f in flows if flow_id is None or f.table.id == flow_id]
    if flow_id is not None and not tables:
        raise ConfigError(f"Неизвестный id {flow_id!r}")
    return tables
