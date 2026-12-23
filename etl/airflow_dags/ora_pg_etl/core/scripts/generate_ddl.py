"""Формирует заготовку CREATE TABLE для одного локального приёмника oracle2pg."""

from psycopg2 import sql

from .config import TableConfig
from .config_db import DatabaseError, ddl_columns, group_rule, transaction
from .diagnostics import Issue
from .project_config import diagnostic_id


def generate_ddl(table: TableConfig, *, connect, grant) -> str:
    """Возвращает SQL по проверенному потоку YAML, не выполняя его.

    При неверном направлении, недоступном источнике или несовместимой
    проекции возбуждает DatabaseError. Сеанс закрывается до возврата текста.
    """
    if table.direction != "oracle2pg":
        raise DatabaseError("Генератор поддерживает только oracle2pg, DDL для pg2oracle недоступен")
    rule = group_rule([table], {table.id: grant})
    with transaction(connect=connect, rule=rule) as cur:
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
            issue = Issue("load_cols", "ddl_column_limit", "load_cols")
            key = diagnostic_id(rule.project, table.id)
            raise DatabaseError(issue, failures={key: [issue]} if key else None)
        return sql.SQL("CREATE TABLE {} (\n    {}\n);").format(
            target, sql.SQL(",\n    ").join(definitions)).as_string(cur)
