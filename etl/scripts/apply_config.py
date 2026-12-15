"""Предварительная сверка или атомарное применение выбранных потоков YAML."""

import argparse
from dataclasses import fields
from pathlib import Path
import sys

import psycopg2
from psycopg2 import sql
from psycopg2.extras import Json

if __package__:
    from .config import ConfigError, TableConfig, load_config
    from .config_db import DatabaseError, check_objects, differences, registered, transaction
else:
    from config import ConfigError, TableConfig, load_config
    from config_db import DatabaseError, check_objects, differences, registered, transaction


def _lock(cur):
    # load читает config ДО advisory lock, retention берёт SHARE уже ПОСЛЕ него.
    # Не ждём ни одного из них и не занимаем advisory lock. Даже читатель,
    # ещё не создавший первое состояние, удерживает AccessShare до конца
    # транзакции. Состояние дополнительно защищаем от прямого DML.
    try:
        cur.execute("LOCK TABLE etl.table_config IN ACCESS EXCLUSIVE MODE NOWAIT")
        cur.execute("LOCK TABLE etl.table_state, etl.row_state IN SHARE MODE NOWAIT")
    except psycopg2.errors.LockNotAvailable:
        raise DatabaseError("Конфигурация или состояние заняты. Повторите после завершения операции.") from None


def _state_error(previous, row):
    if previous is None:
        return "есть состояние без конфигурации"
    protected = ("source", "target", "direction", "profile", "watermark_col")
    changed = [key for key in protected if row[key] != previous[key]]
    old_keys = previous["key_cols"] or []
    if (not all(isinstance(k, str) for k in old_keys)
            or set(old_keys) != set(row["key_cols"] or [])):
        changed.append("key_cols")
    if changed:
        return "есть состояние, нельзя менять " + ", ".join(changed)
    return None


def _display(value):
    return "NULL" if value is None else repr(value)


def _plan(cur, tables):
    projects, errors = check_objects(cur, tables)
    previous = registered(cur, projects)
    # Начинаем с выбранных id. У осиротевшего состояния строки config нет.
    cur.execute("""
        SELECT id FROM unnest(%s::text[]) AS t(id) WHERE
            EXISTS (SELECT FROM etl.table_state s WHERE s.id = t.id) OR
            EXISTS (SELECT FROM etl.row_state r WHERE r.id = t.id)
    """, (list(projects),))
    for key, in cur:
        reason = _state_error(previous.get(key), projects[key].row)
        if reason:
            errors[key] = f"{key} — {reason}. Используйте новый id или отдельную миграцию."
    if errors:
        raise DatabaseError("\n".join(errors.values()))

    changes, report = [], []
    for table in tables:
        key = table.id
        project = projects[key]
        old = previous.get(key)
        diff = differences(project, old)
        if old is None:
            status = "новый"
        elif not diff:
            status = "без изменений"
        elif old["enabled"] and not project.row["enabled"]:
            status = "отключение"
        else:
            status = "изменение"
        report.append(f"{key} — {status}")
        for field, (before, after) in diff.items():
            value = _display(after)
            if field in ("source", "target"):
                value = f"{getattr(table, field)} (OID {value})"
            if old is not None:
                value = f"{_display(before)} → {value}"
            report.append(f"  {field}  {value}")
        if old and "load_cols" in diff:
            report.append("  Изменение load_cols может потребовать дозагрузки данных.")
        if diff:
            changes.append(project)
    return changes, report


def _write(cur, changes):
    # Явный перечень полей не затрагивает будущие колонки с DEFAULT (ФТ-42).
    names = [field.name for field in fields(TableConfig)]
    columns = sql.SQL(", ").join(map(sql.Identifier, names))
    assignments = sql.SQL(", ").join(
        sql.SQL("{0} = EXCLUDED.{0}").format(sql.Identifier(name)) for name in names if name != "id")
    statement = sql.SQL("""
        INSERT INTO etl.table_config ({columns})
        SELECT {columns} FROM jsonb_populate_record(NULL::etl.table_config, %s)
        ON CONFLICT (id) DO UPDATE SET {assignments}
    """).format(columns=columns, assignments=assignments)
    for project in changes:
        try:
            cur.execute(statement, (Json(project.row),))
        except psycopg2.Error as exc:
            raise DatabaseError(f"{project.row['id']} — ошибка записи etl.table_config "
                                f"(SQLSTATE {exc.pgcode}).") from None
        if cur.rowcount != 1:
            raise DatabaseError(f"{project.row['id']} — запись не выполнена")
    actual = registered(cur, (project.row["id"] for project in changes))
    for project in changes:
        key = project.row["id"]
        if differences(project, actual.get(key)):
            raise DatabaseError(f"{key} — фактические поля отличаются от проекта после записи")


def apply(tables: list[TableConfig], *, dry_run: bool) -> list[str]:
    """Возвращает отчёт по выбранным потокам только после завершения транзакции.

    В dry_run не выполняет DML. При ошибке сверки или записи возбуждает
    DatabaseError и откатывает весь набор.
    """
    with transaction(readonly=dry_run) as cur:
        if not dry_run:
            _lock(cur)
        changes, report = _plan(cur, tables)
        if not dry_run and changes:
            _write(cur, changes)
    return report


def main(argv=None):
    """Читает общий YAML и возвращает код 1 при ошибке конфигурации или PostgreSQL."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--env", required=True, help="имя среды в envs/")
    parser.add_argument("--config-dir", type=Path, default=Path(__file__).resolve().parents[1] / "config",
                        help="каталог с integrations.base.yaml и envs/")
    parser.add_argument("--id", help="только один поток")
    parser.add_argument("--dry-run", action="store_true", help="сверить без записи")
    args = parser.parse_args(argv)
    try:
        flows = load_config(args.env, config_dir=args.config_dir)
        tables = [f.table for f in flows if args.id is None or f.table.id == args.id]
        if args.id is not None and not tables:
            raise ConfigError(f"Неизвестный id {args.id!r}")
        report = apply(tables, dry_run=args.dry_run)
    except (ConfigError, DatabaseError) as exc:
        print(exc, file=sys.stderr)
        return 1
    print("Предпросмотр" if args.dry_run else "Применено")
    print("\n".join(report))
    return 0


if __name__ == "__main__":
    sys.exit(main())
