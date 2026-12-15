"""Автономное чтение конфигурации потоков для утилит ETL и DAG factory."""

from dataclasses import MISSING, dataclass, fields
from pathlib import Path
import re
from typing import TypeGuard

import yaml
from yaml.nodes import MappingNode, Node, ScalarNode, SequenceNode


@dataclass(frozen=True)
class TableConfig:
    """Поля etl.table_config. Ссылки на объекты и интервалы ещё в текстовом виде."""

    id: str
    source: str
    target: str
    profile: str
    direction: str = "oracle2pg"
    key_cols: tuple[str, ...] | None = None
    load_mode: str | None = None
    write_mode: str | None = None
    delete_check_mode: str | None = None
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


def load_config(env: str | None = None, *, config_dir: str | Path = _CONFIG_DIR) -> tuple[Integration, ...]:
    """Читает базу и при заданном env накладывает envs/<env>.yaml по id.

    Возвращает потоки в порядке базы. При ошибке чтения, структуры или
    объединения возбуждает ConfigError без частичного результата.
    """
    directory = Path(config_dir)
    base_path = directory / "integrations.base.yaml"
    base = _read_file(base_path)
    overrides = {}
    if env is not None:
        path = _environment_path(directory, env)
        overrides = _read_file(path)
        for flow_id in overrides:
            if flow_id not in base:
                raise ConfigError(f"{path}: поток {flow_id!r}: неизвестный id")

    flows = []
    for flow_id, original in base.items():
        values = original | overrides.get(flow_id, {})
        for name, field in _FIELDS.items():
            if name not in values and field.default is MISSING:
                raise ConfigError(f"{base_path}: поток {flow_id!r}: отсутствует поле {name}")
        flows.append(Integration(
            TableConfig(**{k: v for k, v in values.items() if k in _TABLE}),
            Planning(**{k: v for k, v in values.items() if k in _PLANNING}),
        ))
    return tuple(flows)
