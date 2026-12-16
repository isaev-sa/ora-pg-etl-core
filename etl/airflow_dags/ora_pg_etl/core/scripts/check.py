"""Проверяет YAML и сверяет зарегистрированные потоки без запуска загрузки."""

import argparse
from pathlib import Path
import sys

if __package__:
    from .config import ConfigError, select_tables
else:
    from config import ConfigError, select_tables


def _online(tables):
    # Автономному запуску нужны только зависимости общего модуля YAML.
    try:
        if __package__:
            from .check_db import DatabaseError, check_registered
        else:
            from check_db import DatabaseError, check_registered
    except ImportError:
        raise ConfigError("установите зависимости из etl/scripts/requirements-db.txt") from None
    try:
        return check_registered(tables)
    except DatabaseError as exc:
        raise ConfigError(str(exc)) from None


def main(argv=None):
    """Печатает статусы и итог в stdout, диагностику в stderr. Ошибки дают код 1."""
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--env", required=True, help="имя среды в envs/")
    parser.add_argument("--config-dir", type=Path, default=Path(__file__).resolve().parents[1] / "config",
                        help="каталог с integrations.base.yaml и envs/")
    parser.add_argument("--id", action="append", help="проверить один поток")
    parser.add_argument("--offline", action="store_true", help="только проверка YAML")
    args = parser.parse_args(argv)
    if args.id and len(args.id) > 1:
        parser.error("укажите --id только один раз")
    if args.offline:
        print("Автономно — только YAML. БД, права и pushdown не проверялись, Airflow не используется.")
    else:
        print("Полная проверка — YAML, регистрация, объекты и pushdown для oracle2pg (READ ONLY).")

    issues = []
    try:
        tables = select_tables(args.env, config_dir=args.config_dir,
                               flow_id=args.id[0] if args.id else None, errors=issues)
    except ConfigError as exc:
        issues.append(str(exc))
        tables = []
    for issue in issues:
        print("YAML —", issue, file=sys.stderr)
    total, passed = len(issues), 0
    try:
        results = _online(tables) if tables and not args.offline else {}
    except ConfigError as exc:
        print("БД —", exc, file=sys.stderr)
        total += 1
    else:
        for table in tables:
            errors = results.get(table.id, [])
            context = f"{table.id} ({table.source} → {table.target})"
            status = "включён" if table.enabled else "отключён"
            print(f"{context} — {status}, " + ("ошибка" if errors else "OK"))
            for error in errors:
                print(context, "—", error, file=sys.stderr)
            total += len(errors)
            passed += not errors
    print(f"Потоков из корректных записей YAML {len(tables)}, успешно {passed}, "
          f"отключено {sum(not t.enabled for t in tables)}, ошибок {total}")
    return int(total != 0)


if __name__ == "__main__":
    sys.exit(main())
