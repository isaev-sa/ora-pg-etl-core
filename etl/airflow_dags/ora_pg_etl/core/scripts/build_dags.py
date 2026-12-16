"""Локальная сборка дерева Airflow из проектов, политики и библиотек одной версии."""

import argparse
import ast
from hashlib import sha256
from pathlib import Path
import re
import shutil
import stat
import sys
from tempfile import TemporaryDirectory, mkdtemp

from . import catalog
from .access_policy import PolicyError
from .config import ConfigError
from .project_config import ENVIRONMENTS


_MANIFEST = "ora_pg_etl.sha256"
_CORE = Path("ora_pg_etl/core")
_FACTORIES = {"factory": "build_load", "admin": "build_admin", "retention": "build_retention"}
_LIBRARY = {
    *(_CORE / f"{name}.py" for name in (
        "__init__", "etl_load", "etl_reconcile", "etl_retention", "runtime", "reconcile", *_FACTORIES,
    )),
    *(_CORE / "scripts" / f"{name}.py" for name in (
        "__init__", "access_policy", "apply_config", "catalog", "check", "check_db", "config",
        "config_db", "generate_ddl", "project_config", "project_db", "pushdown",
    )),
    _CORE.parent / "__init__.py",
}


def _check_catalog(root, build):
    data = catalog.Catalog.open(root)
    if data.version != build.version:
        raise ConfigError("Версия каталога изменилась при сборке")
    if set(data.index["code"]) != {str(path) for path in _LIBRARY}:
        raise ConfigError("Неверный состав модулей ora_pg_etl")
    data.verify()
    for path in sorted(_LIBRARY):
        source = (root / path).read_bytes()
        compile(source, str(path), "exec")
        if path.stem in _FACTORIES:
            names = {node.name for node in ast.parse(source).body if isinstance(node, ast.FunctionDef)}
            if _FACTORIES[path.stem] not in names:
                raise ConfigError(f"{path}: нет фабрики {_FACTORIES[path.stem]}")
    for project in data.index["projects"]:
        if project not in build.errors:
            for env in ENVIRONMENTS:
                data.flows(project, env, verify_sources=True)


def _entry(path, module, args, version):
    # Safe mode ищет оба слова в самом файле. Одна переменная уровня модуля
    # регистрирует ровно один DAG либо остаётся None для выключенного потока.
    source = f'''"""Airflow DAG. Файл сформирован при сборке ora_pg_etl."""

from pathlib import Path

from ora_pg_etl.core.{module} import {_FACTORIES[module]}


_root = Path(__file__).resolve().parents[2]
if (_root / "ora_pg_etl/catalog/version").read_bytes() != {version.encode()!r}:
    raise RuntimeError("Версии точки входа и каталога ora_pg_etl не совпадают")

dag = {_FACTORIES[module]}({args})
'''
    compile(source, str(path), "exec")
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("x", encoding="utf-8", newline="\n") as stream:
        stream.write(source)


def _generate(root, build):
    with (root / "ora_pg_etl/.airflowignore").open("xb") as stream:
        stream.write(b"(^|/)ora_pg_etl/core(/|$)\n")
    for module in ("admin", "retention"):
        path = root / "ora_pg_etl" / f"etl_{module}" / f"dag_ora_pg_etl_{module}.py"
        _entry(path, module, "_root", build.version)
    for flow in build.entries:
        folder = root / catalog.config_path(flow.project).parent
        if not re.fullmatch(r"dag_[a-zA-Z0-9_.-]+\.py", flow.dag_filename):
            raise ConfigError("Недопустимое имя файла загрузки")
        args = f'{flow.project!r}, {flow.table.id!r}, Path(__file__).with_name("config")'
        _entry(folder / flow.dag_filename, "factory", args, build.version)


def _checksums(root):
    # Обходим также скрытые файлы. Отказ чтения, пустой каталог или ссылка
    # означает, что безопасно удалить прежний результат уже нельзя.
    def entries(folder):
        children = list(folder.iterdir())
        if not children:
            raise ConfigError("В поставке появился пустой каталог")
        for file in children:
            mode = file.lstat().st_mode
            if stat.S_ISDIR(mode):
                yield from entries(file)
            elif stat.S_ISREG(mode) and re.fullmatch("[a-zA-Z0-9_.-]+", file.name):
                yield str(file.relative_to(root)), sha256(file.read_bytes()).hexdigest()
            else:
                raise ConfigError("В поставке обнаружен посторонний объект")

    return "".join(f"{digest}  ./{name}\n" for name, digest in sorted(entries(root))).encode()


def _check_output(output, diagnostic):
    if not output.exists():
        return
    if diagnostic or not output.is_dir():
        raise ConfigError("Требуется новый каталог сборки")
    files = {p.name for p in output.iterdir()}
    if not files:
        return
    dags, manifest = output / "dags", output / _MANIFEST
    if (files != {"dags", _MANIFEST} or not stat.S_ISDIR(dags.lstat().st_mode)
            or not stat.S_ISREG(manifest.lstat().st_mode)
            or manifest.read_bytes() != _checksums(dags)):
        raise ConfigError("Каталог занят или прежняя сборка изменена")
    catalog.Catalog.open(dags).verify()


def _replace(new, output):
    if not output.exists():
        new.rename(output)
        return
    # Храним прежнюю сборку вне временного каталога. При отказе даже
    # обратного rename она останется у владельца в .ora_pg_etl-old-*.
    backup = Path(mkdtemp(prefix=".ora_pg_etl-old-", dir=output.parent))
    output.rename(backup)
    try:
        new.rename(output)
    except BaseException:
        backup.rename(output)
        raise
    try:
        shutil.rmtree(backup)
    except OSError:
        # Второе переименование уже состоялось. Старая копия могла
        # удалиться частично, поэтому возвращать её на место нельзя.
        print(f"Сборка установлена. Проверьте остатки прежней копии рядом с результатом ({backup.name}).",
              file=sys.stderr)


def build_dags(projects, policy, output, *, diagnostic=False) -> catalog.Build:
    """Готовит <output>/dags и возвращает результат компиляции 06.

    При ошибках проектов возвращает Build.errors без замены результата.
    diagnostic=True сохраняет неполный комплект только по новому пути.
    Ошибки состава, путей и политики прерывают сборку с ConfigError,
    PolicyError или ошибкой файловой системы. Каталог заменяет один автор.
    """
    projects, policy = Path(projects).resolve(), Path(policy).resolve()
    output = Path(output).absolute()
    if (output.resolve() != output or output.is_relative_to(projects)
            or projects.is_relative_to(output) or policy.is_relative_to(output)):
        raise ConfigError("Нужен отдельный каталог сборки без ссылок")
    _check_output(output, diagnostic)
    output.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix=".ora_pg_etl-", dir=output.parent) as tmp:
        new = Path(tmp) / "release"
        root = new / "dags"
        build = catalog.compile_catalog(projects, policy, root)
        if build.errors and not diagnostic:
            return build
        _check_catalog(root, build)
        _generate(root, build)
        (new / _MANIFEST).write_bytes(_checksums(root))
        _check_output(output, diagnostic)
        _replace(new, output)
        return build


def main(argv=None):
    """Собирает локальный комплект. Ненулевой статус запрещает выкладку."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--projects", required=True, type=Path)
    parser.add_argument("--policy", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--diagnostic", action="store_true",
                        help="сохранить также неполную сборку в новом каталоге для диагностики")
    args = parser.parse_args(argv)
    try:
        build = build_dags(args.projects, args.policy, args.output, diagnostic=args.diagnostic)
    except (ConfigError, PolicyError) as exc:
        print(f"Ошибка сборки: {exc}", file=sys.stderr)
        return 1
    except (OSError, RuntimeError, SyntaxError, ValueError) as exc:
        print(f"Ошибка сборки: {type(exc).__name__}", file=sys.stderr)
        return 1
    if build.errors:
        print("Неполная сборка. Выкладка запрещена.", file=sys.stderr)
        for messages in build.errors.values():
            for message in messages:
                print(message, file=sys.stderr)
        return 1
    print(f"Потоков: {len(build.entries)}. Версия каталога: {build.version}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
