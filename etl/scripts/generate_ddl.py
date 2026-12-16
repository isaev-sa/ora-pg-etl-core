"""Печатает заготовку CREATE TABLE для одного локального приёмника oracle2pg."""

import argparse
from pathlib import Path
import sys

from psycopg2 import sql

if __package__:
    from .config import ConfigError, TableConfig, select_tables
    from .config_db import DatabaseError, ddl_columns, transaction
else:
    from config import ConfigError, TableConfig, select_tables
    from config_db import DatabaseError, ddl_columns, transaction


def generate_ddl(table: TableConfig, *, connect=None, grant=None) -> str:
    """Возвращает SQL по проверенному потоку YAML, не выполняя его.

    При неверном направлении, недоступном источнике или несовместимой
    проекции возбуждает DatabaseError. Сеанс закрывается до возврата текста.
    """
    if table.direction != "oracle2pg":
        raise DatabaseError("Генератор поддерживает только oracle2pg, DDL для pg2oracle недоступен")
    with transaction(connect=connect, rule=grant.rule if grant is not None else None) as cur:
        target, columns = ddl_columns(cur, table, grant=grant)
        # Единственный фрагмент SQL без экранирования приходит из format_type
        # при фиксированном search_path. Имена всегда экранируем по отдельности.
        definitions = [
            sql.SQL("{} {}").format(sql.Identifier(name), sql.SQL(typ))
            for name, typ in columns.items()
        ]
        if table.write_mode == "upsert":
            keys = sql.SQL(", ").join(map(sql.Identifier, table.key_cols))
            definitions.append(sql.SQL("PRIMARY KEY ({})").format(keys))
        if table.write_mode in ("generation", "diff_append"):
            definitions.extend([sql.SQL('"load_id" bigint NOT NULL'),
                                sql.SQL('"loaded_at" timestamptz NOT NULL')])
        if table.write_mode == "diff_append":
            definitions.append(sql.SQL('"row_hash" text NOT NULL'))
        if table.write_mode in ("generation", "diff_append") and len(definitions) > 1600:
            raise DatabaseError("load_cols — вместе со служебными полями допустимо не более 1600 колонок")
        return sql.SQL("CREATE TABLE {} (\n    {}\n);").format(
            target, sql.SQL(",\n    ").join(definitions)).as_string(cur)


def main(argv=None):
    """Пишет один CREATE TABLE в stdout или диагностику в stderr с ненулевым кодом."""
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--env", required=True, help="имя среды в envs/")
    parser.add_argument("--config-dir", type=Path, default=Path(__file__).resolve().parents[1] / "config",
                        help="каталог с integrations.base.yaml и envs/")
    parser.add_argument("--id", required=True, action="append", help="идентификатор потока oracle2pg")
    args = parser.parse_args(argv)
    if len(args.id) != 1:
        parser.error("укажите --id ровно один раз")
    flow_id, = args.id
    try:
        table, = select_tables(args.env, config_dir=args.config_dir, flow_id=flow_id)
        ddl = generate_ddl(table)
    except (ConfigError, DatabaseError) as exc:
        print(f"{flow_id} — {exc}", file=sys.stderr)
        return 1
    print(ddl)
    return 0


if __name__ == "__main__":
    sys.exit(main())
