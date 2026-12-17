"""Собирает автономную установку PostgreSQL из штатных файлов psql."""

import argparse
from hashlib import sha256
from pathlib import Path
import re
import sys

from pglast import ast, parse_plpgsql, parse_sql, scan, split


SQL = Path(__file__).resolve().parents[1] / "etl" / "sql"
SOURCES = ("01_schema.sql", "02_load_oracle2pg.sql", "03_load_pg2oracle.sql", "04_retention.sql")
OUTPUT = SQL / "install.sql"
SET_OWNER = "EXECUTE format('SET LOCAL ROLE %I', v_etl_owner);"
RESTORE_ROLE = "PERFORM pg_catalog.set_config('role', v_original_role, true);"

HEADER = """\
-- Установка и обновление ядра ETL в одной БД PostgreSQL 17.5.
-- В локальной копии заполните параметры ниже и выполните весь файл одним запросом.
-- Исходники для разработки — 01…04 и migrations/. Пересборка — python tools/build_install_sql.py
DO $etl_install$
DECLARE
    -- При обновлении укажите прежние имена групповых ролей.
    v_etl_owner text := 'etl_owner';
    v_etl_runner text := 'etl_runner';
    -- Замените все три NULL на JSON-массивы. Пустой массив '[]' отключает категорию.
    v_read_servers jsonb := NULL;    -- например '["crm_read","billing_read"]'
    v_write_servers jsonb := NULL;   -- например '["crm_write"]'
    v_filter_schemas jsonb := NULL;  -- например '["filter_crm"]'
    -- Разрешайте замену действующих списков только после сверки с политикой Airflow.
    v_allow_policy_change boolean := false;

    -- Конец параметров. Не оставляем клиенту роль владельца и изменённый путь поиска.
    v_original_role text := pg_catalog.current_setting('role');
    v_original_path text := pg_catalog.current_setting('search_path');
    v_role text;
BEGIN
    SET LOCAL search_path = pg_catalog, pg_temp;
    IF v_read_servers IS NULL OR v_write_servers IS NULL OR v_filter_schemas IS NULL THEN
        RAISE EXCEPTION 'Заполните v_read_servers, v_write_servers и v_filter_schemas в начале файла';
    END IF;
    IF v_etl_owner = v_etl_runner THEN
        RAISE EXCEPTION 'Владелец ядра и исполнитель должны быть разными ролями';
    END IF;
    RAISE NOTICE 'Установка ETL в БД %, владелец %, исполнитель %',
        current_database(), v_etl_owner, v_etl_runner;
"""

ROLE_SETUP = """\
    FOREACH v_role IN ARRAY ARRAY[v_etl_owner, v_etl_runner] LOOP
        IF v_role IS NULL OR v_role !~ '[^[:space:]]'
           OR octet_length(v_role) > current_setting('max_identifier_length')::int THEN
            RAISE EXCEPTION 'Пустое или слишком длинное имя роли ETL';
        END IF;
        IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = v_role) THEN
            EXECUTE format('CREATE ROLE %I NOLOGIN', v_role);
        END IF;
    END LOOP;
    IF EXISTS (SELECT FROM pg_namespace WHERE nspname = 'etl'
               AND pg_get_userbyid(nspowner)::text <> v_etl_owner) THEN
        RAISE EXCEPTION 'Схема etl принадлежит другому владельцу. Проверьте v_etl_owner';
    END IF;
"""

POLICY_GUARD = """\
-- Проверка и замена списков выполняются под одной блокировкой.
LOCK TABLE etl.oracle_policy IN SHARE ROW EXCLUSIVE MODE;
IF v_allow_policy_change IS NOT TRUE AND EXISTS (
    SELECT FROM etl.oracle_policy
    WHERE (read_servers, write_servers, filter_schemas) IS DISTINCT FROM
          (etl.fdw_names(v_read_servers), etl.fdw_names(v_write_servers),
           etl.fdw_names(v_filter_schemas))
) THEN
    RAISE EXCEPTION 'Списки FDW отличаются от действующих'
        USING HINT = 'Сверьте все три списка. Для намеренной замены задайте v_allow_policy_change = true.';
END IF;
"""

FOOTER = """\
    PERFORM pg_catalog.set_config('search_path', v_original_path, true);
    RAISE NOTICE 'Установка ядра ETL в БД % выполнена', current_database();
END;
$etl_install$;
"""


# Заменяем только известные команды psql. Изменение их логики требует
# проверить эквивалентный код в DO перед выпуском нового install.sql.
PSQL_ROLES = r"""\if :{?etl_owner}
\else
  \set etl_owner etl_owner
\endif
\if :{?etl_runner}
\else
  \set etl_runner etl_runner
\endif

SELECT format('CREATE ROLE %I NOLOGIN', role_name)
FROM (VALUES (:'etl_owner'), (:'etl_runner')) AS roles(role_name)
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = role_name)
\gexec
"""

PSQL_LISTS = r"""SELECT :{?rs} OR :{?ws} OR :{?filt} AS obsolete_parameters,
       :{?read_servers} AND :{?write_servers} AND :{?filter_schemas} AS complete_lists \gset
\if :obsolete_parameters
    DO $$ BEGIN RAISE EXCEPTION 'Параметры rs, ws и filt запрещены. Задайте read_servers, write_servers и filter_schemas'; END $$;
\elif :complete_lists
"""

PSQL_MISSING_LISTS = r"""\else
    DO $$ BEGIN RAISE EXCEPTION 'Задайте read_servers, write_servers и filter_schemas вместе'; END $$;
\endif
"""

RUNNER_CHECK = "pg_catalog.has_function_privilege(:'etl_runner', 'etl.validate_relations(etl.table_config)', 'EXECUTE')"
RUNNER_ERROR = ("RAISE EXCEPTION 'У исполнителя осталось EXECUTE на etl.validate_relations(etl.table_config). "
                "Проверьте членство в ролях.';")
PSQL_RUNNER = rf"""SELECT {RUNNER_CHECK} AS runner_access \gset
\if :runner_access
    DO $$ BEGIN {RUNNER_ERROR} END $$;
\endif
"""


def _split_psql(source: str, block: str) -> tuple[str, str]:
    # Убираем с командой только прилегающие комментарии о поведении psql.
    parts = re.split(r"(?m)(?:^--.*\n)*^" + re.escape(block), source)
    if len(parts) != 2:
        raise ValueError(f"Изменился блок psql, проверьте сборку: {block.splitlines()[0]}")
    return parts[0], parts[1]


def _statement(query: str) -> str:
    # split оставляет комментарии при следующей команде. Они не должны
    # превращать SET LOCAL ROLE в смену роли на весь сеанс клиента.
    first = next((t for t in scan(query) if t.name not in ("SQL_COMMENT", "C_COMMENT")), None)
    if first is None:
        return query
    comments, sql = query[:first.start], query[first.start:]
    if sql == 'SET ROLE :"etl_owner"':
        return comments + SET_OWNER
    if sql == "RESET ROLE":
        return comments + RESTORE_ROLE
    if sql == "CALL pg_temp.etl_migrate(:'etl_runner'::text)":
        return comments + "CALL pg_temp.etl_migrate(v_etl_runner);"
    if sql.startswith("INSERT INTO etl.oracle_policy "):
        return comments + POLICY_GUARD + sql + ";"
    # DDL не принимает параметры запроса. Форматируем только идентификатор роли.
    if first.name in ("CREATE", "GRANT", "REVOKE"):
        for role in ("etl_owner", "etl_runner"):
            suffix = f':"{role}"'
            if sql.endswith(suffix):
                prefix = sql.removesuffix(suffix).replace("%", "%%").replace("'", "''")
                return comments + f"EXECUTE format('{prefix}%I', v_{role});"
    return query + ";"


def _statements(source: str) -> list[str]:
    # Лексер PostgreSQL сохраняет вложенные блоки, комментарии и тела процедур.
    return [_statement(query) for query in split(source, with_parser=False)]


def target(schema: str) -> tuple[str, int]:
    """Возвращает целевую пару выпуска и ревизии из 01_schema.sql или сообщает об ошибке объявления."""
    releases = re.findall(r"^    v_target_release constant text := '([^']+)';$", schema, re.M)
    revisions = re.findall(r"^    v_target_revision constant integer := ([1-9][0-9]{0,2});$", schema, re.M)
    if len(releases) != 1 or not re.fullmatch(r"(0|[1-9][0-9]*)(\.(0|[1-9][0-9]*)){2}", releases[0]):
        raise ValueError("Проверьте версию выпуска в 01_schema.sql")
    if len(revisions) != 1:
        raise ValueError("Целевая ревизия должна быть целым числом от 1 до 999")
    return releases[0], int(revisions[0])


def _include_migrations(directory: Path, schema: str) -> str:
    """Подставляет те же миграции, что читает psql, проверяя порядок и неизменную форму обёртки."""
    include = re.compile(r"^\\ir (migrations/\S+)$", re.M)
    paths = include.findall(schema)
    _, revision = target(schema)
    if revision != len(paths):
        raise ValueError("Целевая ревизия должна совпадать с числом миграций")
    if sorted(p.relative_to(directory).as_posix() for p in (directory / "migrations").glob("*.sql")) != paths:
        raise ValueError("Список миграций в 01_schema.sql отличается от каталога migrations")
    bodies = {}
    for index, path in enumerate(paths, 1):
        if not re.fullmatch(rf"migrations/{index:03d}_[a-z0-9_]+\.sql", path):
            raise ValueError(f"Нарушена нумерация миграций: {path}")
        body = (directory / path).read_text(encoding="utf-8")
        # Сервер сверяет prosrc. Вне тела допустима только стандартная обёртка.
        prefix = (f"CREATE FUNCTION pg_temp.etl_migration_{index:03d}() RETURNS void LANGUAGE plpgsql\n"
                  "SET search_path = pg_catalog, pg_temp AS $migration$\n-- ")
        if (not body.startswith(prefix) or not body.endswith("\n$migration$;\n")
                or body.count("$migration$") != 2 or len(parse_sql(body)) != 1):
            raise ValueError(f"Проверьте оформление миграции: {path}")
        parse_plpgsql(body)
        bodies[path] = body.rstrip()
    return include.sub(lambda match: bodies[match[1]], schema)


def _section(name: str, source: str) -> list[str]:
    if name == "01_schema.sql":
        prefix, suffix = _split_psql(source, PSQL_ROLES)
        return [*_statements(prefix), ROLE_SETUP.rstrip(), *_statements(suffix)]
    if name == "02_load_oracle2pg.sql":
        # Сохраняем сам INSERT и проверку etl.fdw_names из ветки с тремя списками.
        prefix, complete = _split_psql(source, PSQL_LISTS)
        insert, suffix = _split_psql(complete, PSQL_MISSING_LISTS)
        for key in ("read_servers", "write_servers", "filter_schemas"):
            insert = insert.replace(f":'{key}'::jsonb", f"v_{key}")
        before, after = _split_psql(suffix, PSQL_RUNNER)
        check = RUNNER_CHECK.replace(":'etl_runner'", "v_etl_runner")
        guard = f"IF {check} THEN\n    {RUNNER_ERROR}\nEND IF;\n"
        return [*_statements(prefix + insert.strip() + "\n" + before), guard, *_statements(after)]
    return _statements(source)


def build(directory: Path = SQL) -> str:
    """Возвращает один блок DO. При несовместимом синтаксисе прерывает сборку."""
    parts = [HEADER.rstrip()]
    for name in SOURCES:
        source = (directory / name).read_text(encoding="utf-8")
        digest = sha256(source.encode()).hexdigest()
        parts.append(f"-- {name} SHA-256 {digest}\n    RAISE NOTICE '{name}';")
        if name == "01_schema.sql":
            source = _include_migrations(directory, source)
        section = "\n\n".join(_section(name, source))
        if (section.count(SET_OWNER) != 1 or section.count(RESTORE_ROLE) != 1
                or section.index(SET_OWNER) > section.index(RESTORE_ROLE)):
            raise ValueError(f"Проверьте смену и восстановление роли в {name}")
        parts.append(section)
    parts.append(FOOTER)
    result = "\n\n".join(parts)
    statement, = parse_sql(result)
    if not isinstance(statement.stmt, ast.DoStmt) or result.count(POLICY_GUARD) != 1:
        raise ValueError("Ожидался один блок установки с проверкой политики FDW")
    parse_plpgsql(result)
    return result


def main() -> int:
    """Записывает install.sql или возвращает 1 при расхождении в режиме проверки."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="проверить файл без перезаписи")
    args = parser.parse_args()
    result = build().encode("utf-8")
    if args.check:
        if not OUTPUT.exists() or OUTPUT.read_bytes() != result:
            print("Обновите etl/sql/install.sql командой python tools/build_install_sql.py", file=sys.stderr)
            return 1
    else:
        OUTPUT.write_bytes(result)
    return 0


if __name__ == "__main__":
    sys.exit(main())
