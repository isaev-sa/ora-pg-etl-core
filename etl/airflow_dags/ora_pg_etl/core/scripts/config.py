"""Автономное чтение конфигурации потоков для утилит ETL и DAG factory."""

from dataclasses import MISSING, dataclass, fields
from datetime import datetime
from pathlib import Path
import re
from typing import TypeGuard
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from croniter import croniter
import yaml
from yaml.nodes import Node, ScalarNode, SequenceNode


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
    delete_check_col: str | None = None
    delete_check_interval: str | None = None
    delete_check_period_mode: str = "rolling"
    delete_check_strategy: str = "batches"
    oracle_bulk_delete: bool = False

    @property
    def checks_keys(self) -> bool:
        """Возвращает True для физического удаления исчезнувших ключей."""
        return self.delete_check_mode in KEY_CHECKS


@dataclass(frozen=True)
class Planning:
    """Параметры для Airflow, которые остаются в YAML."""

    schedule: str
    timezone: str
    postgres_conn_id: str


@dataclass(frozen=True)
class Integration:
    """Объединённая запись одного потока, в том числе отключённого."""

    table: TableConfig
    planning: Planning


class ConfigError(ValueError):
    """Ошибка файла или записи без вывода исходных строк YAML."""


_TABLE = {f.name: f for f in fields(TableConfig)}
_PLANNING = {f.name: f for f in fields(Planning)}
_FIELDS = _TABLE | _PLANNING
KEY_CHECKS = ("by_key_full", "by_key_period")
_NULLABLE = {"delete_check_col", "delete_check_interval", "key_cols", "load_cols", "watermark_col", "safety_lag",
             "retention_col", "retention_interval", "retention_batch"}
_TAG = "tag:yaml.org,2002:"
_CONNECTION_ID = re.compile(r"[A-Za-z0-9_.-]{1,250}")
_PROFILES = {
    "State-incremental": ("incremental", "upsert", "none"),
    "State-full": ("full", "upsert", "none"),
    "State-replace": ("full", "replace", "none"),
    "Event-append": ("incremental", "append_only", "none"),
    "History-diff": ("full", "diff_append", "by_hash"),
    "History-generation": ("full", "generation", "generation"),
}
_SERVICE_COLUMNS = {"load_id", "loaded_at", "row_hash"}


def _string(node: Node | None) -> TypeGuard[ScalarNode]:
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
    if field in ("enabled", "row_hash", "oracle_bulk_delete"):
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


def _compose(path: Path) -> Node | None:
    try:
        # До построения dict сохраняются все вхождения ключей, включая повторы.
        return yaml.compose(path.read_text(encoding="utf-8"), Loader=yaml.SafeLoader)
    except (OSError, ValueError, OverflowError, yaml.YAMLError, RecursionError) as exc:
        mark = getattr(exc, "problem_mark", None)
        where = f":{mark.line + 1}:{mark.column + 1}" if mark else ""
        reason = exc.strerror if isinstance(exc, OSError) else "ошибка YAML или UTF-8"
        raise ConfigError(f"{path}{where}: {reason}") from None


def _apply_profile(values: dict, location: str, errors: list[str]) -> None:
    profile = values["profile"]
    load, write, delete = _PROFILES[profile]
    expected = dict(load_mode=load, write_mode=write, delete_check_mode=delete,
                    row_hash=profile == "History-diff")
    for name, mode in expected.items():
        actual = values.setdefault(name, mode)
        if name == "delete_check_mode" and write == "upsert" and actual in KEY_CHECKS:
            continue
        if actual != mode:
            errors.append(f"{location}: {name}: для {profile} ожидается {mode!r}")


def _check_planning(plan: Planning, location: str, errors: list[str]) -> None:
    if not _CONNECTION_ID.fullmatch(plan.postgres_conn_id):
        errors.append(f"{location}: postgres_conn_id: требуется имя подключения")
    try:
        if len(plan.schedule.split()) != 5:
            raise ValueError
        # Проверяем достижимость даты (например, 31 февраля) независимо от дня запуска.
        croniter(plan.schedule, datetime(2000, 1, 1)).get_next(datetime)
    except (ValueError, TypeError, ArithmeticError, LookupError):
        errors.append(f"{location}: schedule: требуется допустимый cron из пяти полей")
    try:
        # При поиске в пакете tzdata точка в имени каталога может
        # интерпретироваться как разделитель модулей вместо слеша IANA.
        if not re.fullmatch(r"[A-Za-z0-9_+-]+(?:/[A-Za-z0-9_+-]+)*", plan.timezone):
            raise ValueError
        if plan.timezone.split("/")[0] in {"posix", "right", "localtime", "posixrules"}:
            raise ValueError
        ZoneInfo(plan.timezone)
    except (ZoneInfoNotFoundError, ValueError, OSError, RecursionError):
        errors.append(f"{location}: timezone: требуется часовой пояс IANA")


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


def _check_columns(table: TableConfig, location: str, errors: list[str]) -> None:
    for field in ("source", "target"):
        if not _qualified(getattr(table, field)):
            errors.append(f"{location}: {field}: требуется имя схема.объект")
    for field in ("watermark_col", "retention_col", "delete_check_col"):
        name = getattr(table, field)
        if name is not None and not _valid_name(name):
            errors.append(f"{location}: {field}: требуется имя колонки")
    for field in ("key_cols", "load_cols"):
        names = getattr(table, field)
        if names is not None and (not names or len(names) != len(set(names)) or not all(map(_valid_name, names))):
            errors.append(f"{location}: {field}: требуется непустой список имён без повторов")

    if table.load_mode == "incremental" and table.watermark_col is None:
        errors.append(f"{location}: watermark_col: обязательна для incremental")
    if table.write_mode == "upsert" and not table.key_cols:
        errors.append(f"{location}: key_cols: обязательны для upsert")
    keys = set(table.key_cols or ())
    if table.load_cols is not None and not keys.issubset(table.load_cols):
        errors.append(f"{location}: load_cols: должны включать все key_cols")
    if table.load_cols is None and keys & _SERVICE_COLUMNS:
        errors.append(f"{location}: key_cols: пересечение исключает служебные колонки")
    if table.profile in ("History-diff", "History-generation") and _SERVICE_COLUMNS.intersection(table.load_cols or ()):
        errors.append(f"{location}: load_cols: служебные колонки истории запрещены")


def _check_interval(value: str, mode: str, location: str, errors: list[str], *, allow_zero: bool = False) -> None:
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
        errors.append(f"{location}: требуется {'неотрицательный' if allow_zero else 'положительный'} интервал")
        return

    # PostgreSQL хранит годы и месяцы в общем числе месяцев.
    match = re.fullmatch(r"(?:([0-9]{1,10})\s*years?\s*)?(?:([0-9]{1,10})\s*(?:month|mon)s?)?",
                         value.strip(), re.IGNORECASE)
    if match:
        months = int(match[1] or 0) * 12 + int(match[2] or 0)
        if months and (mode == "calendar_month" or months % 12 == 0):
            return
    errors.append(f"{location}: для {mode} требуется целое положительное число периодов")


def _check_deletions(table: TableConfig, location: str, errors: list[str]) -> None:
    mode, col, interval = table.delete_check_period_mode, table.delete_check_col, table.delete_check_interval
    if table.oracle_bulk_delete and (table.direction, table.profile) != ("pg2oracle", "State-replace"):
        errors.append(f"{location}: oracle_bulk_delete допустим для pg2oracle State-replace")
    strategy = table.delete_check_strategy
    if strategy not in ("batches", "range"):
        errors.append(f"{location}: delete_check_strategy: требуется batches или range")
    elif strategy == "range":
        if (table.direction, table.profile, table.delete_check_mode) != (
            "oracle2pg", "State-incremental", "by_key_period"
        ):
            errors.append(f"{location}: delete_check_strategy: range допустим для oracle2pg State-incremental by_key_period")
        elif col not in (table.key_cols or ()):
            errors.append(f"{location}: delete_check_strategy: range требует delete_check_col в key_cols")
    if table.delete_check_mode != "by_key_period":
        if col is not None or interval is not None or mode != "rolling":
            errors.append(f"{location}: параметры периода допустимы только для delete_check_mode=by_key_period")
        return
    if col is None or interval is None:
        errors.append(f"{location}: для by_key_period нужны delete_check_col и delete_check_interval")
    if col is not None and (col not in table.load_cols if table.load_cols is not None else col in _SERVICE_COLUMNS):
        errors.append(f"{location}: delete_check_col должна входить в переносимые колонки")
    if mode not in ("rolling", "calendar_month"):
        errors.append(f"{location}: delete_check_period_mode: требуется rolling или calendar_month")
    elif interval is not None:
        _check_interval(interval, mode, f"{location}: delete_check_interval", errors)


def _check_retention(table: TableConfig, location: str, errors: list[str]) -> None:
    valid_mode = table.retention_mode in ("rolling", "calendar_month", "calendar_year")
    if not valid_mode:
        errors.append(f"{location}: retention_mode: неизвестный режим хранения")
    if table.retention_batch is not None and not 0 < table.retention_batch <= 2147483647:
        errors.append(f"{location}: retention_batch: требуется положительное int4")
    if (table.retention_col is None) != (table.retention_interval is None):
        errors.append(f"{location}: retention_col и retention_interval задаются вместе")
    if table.retention_interval is None:
        return
    if table.direction != "oracle2pg" or table.write_mode != "upsert":
        errors.append(f"{location}: retention_col и retention_interval допустимы только для локального State-upsert")
    if table.retention_batch is None:
        errors.append(f"{location}: retention_batch: NULL недопустим при включённой очистке")
    if valid_mode:
        _check_interval(table.retention_interval, table.retention_mode, f"{location}: retention_interval", errors)


def _integration(values: dict, location: str, errors: list[str]) -> Integration | None:
    start = len(errors)
    if values.get("profile") not in _PROFILES:
        errors.append(f"{location}: profile: требуется известный профиль")
        return None
    _apply_profile(values, location, errors)
    missing = [name for name, field in _FIELDS.items() if name not in values and field.default is MISSING]
    if missing:
        errors.extend(f"{location}: отсутствует поле {name}" for name in missing)
        return None
    table = TableConfig(**{k: v for k, v in values.items() if k in _TABLE})
    flow = Integration(table, Planning(**{k: v for k, v in values.items() if k in _PLANNING}))
    if table.direction not in ("oracle2pg", "pg2oracle"):
        errors.append(f"{location}: direction: неизвестное направление")
    if table.direction == "pg2oracle" and table.profile in ("History-diff", "History-generation"):
        errors.append(f"{location}: direction: для {table.profile} ожидается oracle2pg, получено pg2oracle")
    _check_planning(flow.planning, location, errors)
    _check_columns(table, location, errors)
    if table.safety_lag is not None:
        _check_interval(table.safety_lag, "rolling", f"{location}: safety_lag", errors, allow_zero=True)
    _check_deletions(table, location, errors)
    _check_retention(table, location, errors)
    return flow if len(errors) == start else None
